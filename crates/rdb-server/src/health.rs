//! `GET /_health_report`: what is wrong with the cluster, what it means and what to do about it, as Elasticsearch says it.
//!
//! Each indicator is looked up when it is asked for: in the state of the cluster, and at the nodes for what only they know
//! ([`tell`]: their disks, the repositories they cannot use, the data streams whose lifecycle fails).
use crate::api::{ok, Server};
use crate::btree::{BTreeMap, BTreeSet};
use crate::error::{EsError, EsResult};
use crate::http::{Request, Response};
use crate::layout::{self, Layout, Member};
use serde_json::{json, Map, Value as J};

/// The indicators, in the order Elasticsearch gives them.
const ALL: [&str; 10] = [
    "master_is_stable",
    "repository_integrity",
    "disk",
    "shards_capacity",
    "file_settings",
    "cluster_state_encryption",
    "data_stream_lifecycle",
    "slm",
    "shards_availability",
    "ilm",
];

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
enum Status {
    Green,
    Unknown,
    Yellow,
    Red,
}

impl Status {
    fn name(self) -> &'static str {
        match self {
            Status::Green => "green",
            Status::Unknown => "unknown",
            Status::Yellow => "yellow",
            Status::Red => "red",
        }
    }
}

/// What an indicator says.
struct Said {
    status: Status,
    symptom: String,
    details: J,
    impacts: Vec<J>,
    diagnoses: Vec<Diagnosis>,
}

struct Diagnosis {
    id: String,
    cause: String,
    action: String,
    help: &'static str,
    /// the kinds of what is affected, with their names
    affected: Vec<(&'static str, Vec<J>)>,
}

impl Said {
    fn green(symptom: &str, details: J) -> Said {
        Said {
            status: Status::Green,
            symptom: symptom.into(),
            details,
            impacts: vec![],
            diagnoses: vec![],
        }
    }

    /// `size`: of what is affected so many are named.
    fn shown(self, name: &str, verbose: bool, size: usize) -> J {
        let mut out = json!({"status": self.status.name(), "symptom": self.symptom});
        if verbose && !self.details.is_null() {
            out["details"] = self.details;
        }
        if !self.impacts.is_empty() {
            out["impacts"] = J::Array(self.impacts);
        }
        let shown = self.diagnoses.into_iter().map(|d| {
            let mut o = json!({
                "id": format!("elasticsearch:health:{name}:diagnosis:{}", d.id),
                "cause": d.cause, "action": d.action, "help_url": d.help,
            });
            if !d.affected.is_empty() {
                let some = d.affected.into_iter().map(|(kind, all)| {
                    let some: Vec<J> = all.into_iter().take(size).collect();
                    (kind.to_string(), J::Array(some))
                });
                o["affected_resources"] = J::Object(some.collect());
            }
            o
        });
        // (as there: those of the shards are of nothing then)
        let shown: Vec<J> = shown.filter(|_| size > 0 || name != "shards_availability").collect();
        if verbose && !shown.is_empty() {
            out["diagnosis"] = J::Array(shown);
        }
        out
    }
}

fn impact(name: &str, id: &str, severity: u8, description: String, areas: &[&str]) -> J {
    json!({
        "id": format!("elasticsearch:health:{name}:impact:{id}"), "severity": severity, "description": description,
        "impact_areas": areas
    })
}

/// `1 index`, `2 indices`.
fn count(n: usize, one: &str, more: &str) -> String {
    format!("{n} {}", if n == 1 { one } else { more })
}

/// The names of what is affected, ten of them.
fn some_of<'a>(names: impl ExactSizeIterator<Item = &'a String>) -> String {
    const MOST: usize = 10;
    let more = if names.len() > MOST { ", ..." } else { "" };
    let some: Vec<&str> = names.take(MOST).map(String::as_str).collect();
    format!("{}{more}", some.join(", "))
}

pub(crate) fn route(srv: &Server, req: &Request, one: Option<&str>) -> EsResult<Response> {
    crate::api::only_parameters(req, &["verbose", "size"])?;
    let verbose = crate::api::strict_flag(req, "verbose", true)?;
    let size = match req.param("size") {
        None => 1000,
        Some(s) => match s.parse::<i32>() {
            Ok(n) => usize::try_from(n).map_err(|_| {
                let why = "Validation Failed: 1: The size parameter must be a positive integer;";
                EsError::new(400, "action_request_validation_exception", why)
            })?,
            Err(_) => {
                let mut e = EsError::illegal(format!("Failed to parse int parameter [size] with value [{s}]"));
                let why = json!({"type": "number_format_exception", "reason": format!("For input string: \"{s}\"")});
                e.extra.push(("caused_by".into(), why));
                return Err(e);
            }
        },
    };
    let wanted: Vec<&str> = match one {
        None => ALL.to_vec(),
        Some(one) => match ALL.iter().find(|a| **a == one) {
            Some(a) => vec![a],
            None => {
                let why = format!("Did not find indicator {one}");
                return Err(EsError::new(404, "resource_not_found_exception", why));
            }
        },
    };
    let said = look(srv, &wanted)?;
    let worst = said.iter().map(|s| s.1.status).max().unwrap_or(Status::Green);
    let mut out = Map::new();
    if one.is_none() {
        out.insert("status".into(), json!(worst.name()));
    }
    out.insert("cluster_name".into(), json!(srv.conf.cluster_name));
    let shown = said
        .into_iter()
        .map(|(name, s)| (name.to_string(), s.shown(name, verbose, size)));
    out.insert("indicators".into(), J::Object(shown.collect()));
    ok(J::Object(out))
}

fn look<'a>(srv: &Server, wanted: &[&'a str]) -> EsResult<Vec<(&'a str, Said)>> {
    let leader = layout::elected(srv);
    let members = layout::members(srv);
    // (each node is asked once, whatever is wanted of it)
    let of_nodes = ["repository_integrity", "disk", "data_stream_lifecycle"];
    let told: Vec<EsResult<J>> = match leader.is_some() && wanted.iter().any(|w| of_nodes.contains(w)) {
        true => layout::ask(srv, &members, layout::Ask::Health),
        false => vec![],
    };
    let layout = match leader.is_some() && wanted.iter().any(|w| ["disk", "shards_availability"].contains(w)) {
        true => Some(Layout::of(srv, None, false)?),
        false => None,
    };
    wanted
        .iter()
        .map(|name| {
            let said = match *name {
                "master_is_stable" => master(srv, leader.as_deref(), &members),
                // (what this node knows of the cluster may be long past)
                _ if leader.is_none() => Said {
                    status: Status::Unknown,
                    details: json!({"reasons": {"master_is_stable": "red"}}),
                    ..Said::green(
                        "Could not determine health status. Check details on critical issues preventing the health status \
                         from reporting.",
                        J::Null,
                    )
                },
                "repository_integrity" => repositories(srv, &told),
                "disk" => disks(srv, &members, &told, layout.as_ref()),
                "shards_capacity" => capacity(srv),
                "file_settings" => Said::green("No file-based setting changes have occurred", J::Null),
                "cluster_state_encryption" => Said::green(
                    "Cluster state encryption is not configured.",
                    json!({"encryption_required": true, "active_password_id": "(unset)", "state": "disabled"}),
                ),
                "data_stream_lifecycle" => streams(srv, &told),
                "slm" => slm(srv),
                "shards_availability" => shards(srv, layout.as_ref()),
                _ => ilm(srv),
            };
            Ok((*name, said))
        })
        .collect()
}

/// What a node says of itself to the one that was asked.
pub(crate) fn tell(srv: &Server) -> J {
    let repos: Vec<(String, &str)> = crate::snapshot::unusable(srv);
    json!({
        "disk": crate::obs::disk_space().map(|(all, free)| [all, free]),
        "repositories": repos,
        "streams": crate::dslife::failing(srv),
    })
}

// ------------------------------------------------------------------ the indicators

fn master(srv: &Server, leader: Option<&str>, members: &[Member]) -> Said {
    /// The changes within [`WINDOW`] from which on a master is not stable.
    const MANY: usize = 4;
    const WINDOW: std::time::Duration = std::time::Duration::from_secs(1800);
    let name = |id: &str| {
        members
            .iter()
            .find(|m| m.id == id)
            .map_or(id.to_string(), |m| m.name.clone())
    };
    let of = |id: &str| json!({"node_id": id, "name": name(id)});
    // (only a node that may be elected sees them come and go)
    let raft = srv.node.get().and_then(|n| n.raft.as_ref());
    let mut recent = raft.map_or_else(Vec::new, |r| r.recent_leaders(WINDOW));
    if let Some(l) = leader.filter(|l| recent.last().is_none_or(|r| r != l)) {
        recent.push(l.to_string());
    }
    let changes = recent.len().saturating_sub(1);
    let recent: Vec<J> = recent.iter().map(|l| of(l)).collect();
    let (status, symptom) = match leader {
        Some(_) if changes < MANY => {
            let details = json!({"current_master": leader.map(of), "recent_masters": recent});
            return Said::green("The cluster has a stable master node", details);
        }
        Some(_) => (
            Status::Yellow,
            format!("The elected master node has changed {changes} times in the last 30m"),
        ),
        None => (Status::Red, "No master has been observed recently".to_string()),
    };
    let i = |id, severity, text: &str, area| impact("master_is_stable", id, severity, text.into(), &[area]);
    Said {
        status,
        symptom,
        details: json!({"current_master": leader.map(of).unwrap_or(json!({"node_id": null, "name": null})),
            "recent_masters": recent}),
        impacts: vec![
            i(
                "ingest_disabled",
                1,
                "The cluster cannot create, delete, or rebalance indices, and cannot insert or update documents.",
                "ingest",
            ),
            i(
                "automation_disabled",
                1,
                "Scheduled tasks such as Index Lifecycle Management and Snapshot Lifecycle Management will not work.",
                "deployment_management",
            ),
            i(
                "backup_disabled",
                3,
                "Snapshot and restore will not work, including automated snapshot policies.",
                "backup",
            ),
        ],
        diagnoses: vec![Diagnosis {
            id: "contact_support".into(),
            cause: "The cluster does not have a stable master node.".into(),
            action:
                "Check that most of the nodes that may be elected run, reach each other and have a disk that is not \
                     overloaded."
                    .into(),
            help: "https://ela.st/getting-help",
            affected: vec![],
        }],
    }
}

fn repositories(srv: &Server, told: &[EsResult<J>]) -> Said {
    let all = crate::snapshot::repo_names(srv);
    if all.is_empty() {
        return Said::green("No snapshot repositories configured.", J::Null);
    }
    let of = |kind: &str| -> BTreeSet<String> {
        let said = told
            .iter()
            .flatten()
            .flat_map(|t| t["repositories"].as_array().into_iter().flatten());
        said.filter(|r| r[1] == kind)
            .filter_map(|r| r[0].as_str().map(String::from))
            .filter(|r| all.contains(r))
            .collect()
    };
    let (damaged, invalid) = (of("corrupted"), of("invalid"));
    if damaged.is_empty() && invalid.is_empty() {
        return Said::green(
            "All repositories are healthy.",
            json!({"total_repositories": all.len()}),
        );
    }
    let found = [(&damaged, "corrupted"), (&invalid, "invalid")];
    let parts = found.iter().filter(|f| !f.0.is_empty()).map(|(names, kind)| {
        let n = names.len();
        format!("[{n}] {kind} snapshot repositor{}", if n == 1 { "y" } else { "ies" })
    });
    let parts: Vec<String> = parts.collect();
    let names = |s: &BTreeSet<String>| s.iter().map(|n| json!(n)).collect::<Vec<J>>();
    let mut details = json!({
        "corrupted": damaged, "unknown_repositories": 0, "total_repositories": all.len(),
        "invalid_repositories": invalid.len(), "corrupted_repositories": damaged.len()
    });
    if damaged.is_empty() {
        details.as_object_mut().map(|o| o.shift_remove("corrupted"));
    }
    let mut diagnoses = Vec::new();
    if !damaged.is_empty() {
        diagnoses.push(Diagnosis {
            id: "corrupt_repo_integrity".into(),
            cause: "The file of the repository that says which one it is cannot be read: it was changed or cut off.".into(),
            action: "Restore the file from a backup of the repository, or register another, empty place. Nothing is written \
                     to the repository until then."
                .into(),
            help: "https://ela.st/fix-repository-integrity",
            affected: vec![("snapshot_repositories", names(&damaged))],
        });
    }
    if !invalid.is_empty() {
        diagnoses.push(Diagnosis {
            id: "invalid_repositories".into(),
            cause: "A node of the cluster refuses the definition of the repository.".into(),
            action: "Check with [POST _snapshot/<repository>/_verify] why, and make the settings of the nodes the same: the \
                     allowed places [path.repo] and endpoints, and the credentials."
                .into(),
            help: "https://ela.st/snapshot-verify-repository",
            affected: vec![("snapshot_repositories", names(&invalid))],
        });
    }
    Said {
        status: Status::Yellow,
        symptom: format!("Detected {}.", parts.join(", and ")),
        details,
        impacts: vec![impact(
            "repository_integrity",
            "backups_at_risk",
            2,
            "Data in the affected snapshot repositories may be lost and cannot be restored.".into(),
            &["backup"],
        )],
        diagnoses,
    }
}

/// How full a disk is, by the watermarks of Elasticsearch: 90% (95%), but not as long as 150 (100) gigabytes are free.
/// (This server itself writes on to the end.)
fn fullness(all: u64, free: u64) -> Status {
    const GB: u64 = 1 << 30;
    let below = |percent: u64, most: u64| free < (all / 100 * percent).min(most);
    match (below(5, 100 * GB), below(10, 150 * GB)) {
        (true, _) => Status::Red,
        (_, true) => Status::Yellow,
        _ => Status::Green,
    }
}

fn disks(srv: &Server, members: &[Member], told: &[EsResult<J>], layout: Option<&Layout>) -> Said {
    let of = |t: &EsResult<J>| {
        let d = &t.as_ref().ok()?["disk"];
        Some(fullness(d[0].as_u64()?, d[1].as_u64()?))
    };
    let found: Vec<(&Member, Option<Status>)> = members.iter().zip(told.iter().map(of)).collect();
    let blocked: BTreeSet<String> = {
        let cat = srv.cat();
        let all = cat.indices.values();
        let of = all.filter(|i| i.check_blocks(&["read_only_allow_delete"]).is_err());
        of.map(|i| i.name.clone()).collect()
    };
    disk_says(&found, &blocked, layout)
}

fn disk_says(found: &[(&Member, Option<Status>)], blocked: &BTreeSet<String>, layout: Option<&Layout>) -> Said {
    const NAME: &str = "disk";
    let n = |s: Option<Status>| found.iter().filter(|f| f.1 == s).count();
    let (high, flood) = (n(Some(Status::Yellow)), n(Some(Status::Red)));
    let details = json!({
        "indices_with_readonly_block": blocked.len(),
        "nodes_with_enough_disk_space": n(Some(Status::Green)),
        "nodes_with_unknown_disk_status": n(None),
        "nodes_over_high_watermark": high,
        "nodes_over_flood_stage_watermark": flood,
    });
    if high + flood == 0 && blocked.is_empty() {
        return match n(None) == found.len() {
            true => Said {
                status: Status::Unknown,
                ..Said::green("No disk usage data.", details)
            },
            false => Said::green("The cluster has enough available disk space.", details),
        };
    }
    let full: Vec<&(&Member, Option<Status>)> = found.iter().filter(|f| f.1 > Some(Status::Green)).collect();
    let (data, others): (Vec<&Member>, Vec<&Member>) = full.iter().map(|f| f.0).partition(|m| m.data);
    // what may be written to on these nodes
    let on = |m: &[&Member]| -> BTreeSet<String> {
        let all = layout.into_iter().flat_map(|l| &l.indices);
        let of = all.filter(|i| {
            let mut copies = i.shards.iter().flat_map(|s| &s.copies);
            copies.any(|c| m.iter().any(|m| m.id == c.node))
        });
        of.map(|i| i.name.clone()).collect()
    };
    let affected: BTreeSet<String> = match blocked.is_empty() {
        true => on(&data),
        false => blocked.clone(),
    };
    let roles: BTreeSet<&str> = full.iter().flat_map(|f| f.0.roles()).collect();
    let roles: Vec<&str> = roles.into_iter().collect();
    let out = format!(
        "{} out of disk or running low on disk space.",
        count(full.len(), "node is", "nodes are")
    );
    let symptom = match (blocked.is_empty(), full.is_empty()) {
        (true, _) => format!(
            "{} with roles: [{}] {} out of disk or running low on disk space.",
            count(full.len(), "node", "nodes"),
            roles.join(", "),
            if full.len() == 1 { "is" } else { "are" }
        ),
        (_, whole) => format!(
            "{} not allowed to be updated. {}",
            count(blocked.len(), "index is", "indices are"),
            match whole {
                true =>
                    "The cluster is recovering and ingest capabilities should be restored within a few minutes.".into(),
                false => out.clone(),
            }
        ),
    };
    let mut impacts = Vec::new();
    if !affected.is_empty() {
        let names = some_of(affected.iter());
        impacts.push(match blocked.is_empty() {
            true => impact(
                NAME,
                "ingest_capability_at_risk",
                1,
                format!(
                    "The cluster is at risk of not being able to insert or update documents in the affected indices [{names}]."
                ),
                &["ingest"],
            ),
            false => impact(
                NAME,
                "ingest_capability_unavailable",
                1,
                format!("Cannot insert or update documents in the affected indices [{names}]."),
                &["ingest"],
            ),
        });
    }
    if full.iter().any(|f| f.0.master) {
        let text = "Cluster stability might be impaired.";
        let areas = ["deployment_management"];
        impacts.push(impact(NAME, "cluster_stability_at_risk", 1, text.into(), &areas));
    }
    if high > 0 && !data.is_empty() {
        let these = if full.len() == 1 { "this node" } else { "these nodes" };
        let text = format!("{out} {these} cannot be used to store data anymore.");
        let areas = ["deployment_management"];
        impacts.push(impact(NAME, "ingest_capability_at_risk", 2, text, &areas));
    }
    if flood > 0 {
        let rest: Vec<&str> = roles
            .iter()
            .copied()
            .filter(|r| !["data", "master"].contains(r))
            .collect();
        let text = format!("The [{}] functionality might be impaired.", rest.join(", "));
        let areas = ["deployment_management"];
        impacts.push(impact(NAME, "cluster_functionality_unavailable", 3, text, &areas));
    }
    let nodes = |m: &[&Member]| {
        m.iter()
            .map(|m| json!({"id": m.id, "name": m.name}))
            .collect::<Vec<J>>()
    };
    let mut diagnoses = Vec::new();
    if !data.is_empty() || !blocked.is_empty() {
        let (reside, writing) = match affected.len() {
            1 => ("resides", "this index"),
            _ => ("reside", "these indices"),
        };
        let mut of = Vec::new();
        if !data.is_empty() {
            of.push(("nodes", nodes(&data)));
        }
        of.push(("indices", affected.iter().map(|n| json!(n)).collect()));
        diagnoses.push(Diagnosis {
            id: "add_disk_capacity_data_nodes".into(),
            cause: format!(
                "{} {reside} on nodes that have run or are likely to run out of disk space, this can temporarily disable \
                 writing on {writing}.",
                count(affected.len(), "index", "indices")
            ),
            action: "Enable autoscaling (if applicable), add disk capacity or free up disk space to resolve this. If you \
                     have already taken action please wait for the rebalancing to complete."
                .into(),
            help: "https://ela.st/fix-data-disk",
            affected: of,
        });
    }
    if !others.is_empty() {
        diagnoses.push(Diagnosis {
            id: "add_disk_capacity_master_nodes".into(),
            cause: "Disk is almost full.".into(),
            action: "Please add capacity to the current nodes, or replace them with ones with higher capacity.".into(),
            help: "https://ela.st/fix-master-disk",
            affected: vec![("nodes", nodes(&others))],
        });
    }
    Said {
        // (an index that cannot be written to is worse than a disk that may become full)
        status: match blocked.is_empty() && flood == 0 {
            true => Status::Yellow,
            false => Status::Red,
        },
        symptom,
        details,
        impacts,
        diagnoses,
    }
}

fn capacity(srv: &Server) -> Said {
    let (used, most) = match srv.node.get() {
        Some(n) => crate::cluster::shard_room(n),
        None => {
            let all = srv.cat().indices.values().map(|i| i.shard_count() as u64).sum();
            (all, crate::api::MAX_SHARDS)
        }
    };
    capacity_says(used, most)
}

fn capacity_says(used: u64, most: u64) -> Said {
    const NAME: &str = "shards_capacity";
    // (as many as five, and ten, indices of a shard and its replica need)
    let (few, some) = (10, 20);
    let room = most.saturating_sub(used);
    if room >= some {
        let details = json!({"data": {"max_shards_in_cluster": most}});
        return Said::green("The cluster has enough room to add new shards.", details);
    }
    let i = |id, severity, text: &str, area| impact(NAME, id, severity, text.into(), &[area]);
    let (status, impacts) = match room < few {
        true => (
            Status::Red,
            vec![
                i(
                    "upgrade_blocked",
                    1,
                    "The cluster has too many used shards to be able to upgrade.",
                    "deployment_management",
                ),
                i(
                    "creation_of_new_indices_blocked",
                    1,
                    "The cluster is running low on room to add new shards. Adding data to new indices is at risk",
                    "ingest",
                ),
            ],
        ),
        false => (
            Status::Yellow,
            vec![
                i(
                    "upgrade_at_risk",
                    2,
                    "The cluster is running low on room to add new shard. Upgrading to a new version is at risk.",
                    "deployment_management",
                ),
                i(
                    "creation_of_new_indices_at_risk",
                    2,
                    "The cluster is running low on room to add new shards. Adding data to new indices might soon fail.",
                    "ingest",
                ),
            ],
        ),
    };
    Said {
        status,
        symptom: "Cluster is close to reaching the configured maximum number of shards for data nodes.".into(),
        details: json!({"data": {"max_shards_in_cluster": most, "current_used_shards": used}}),
        impacts,
        diagnoses: vec![Diagnosis {
            id: "decrease_shards_per_non_frozen_node".into(),
            cause: "Elasticsearch is about to reach the maximum number of shards it can host as set by \
                    [cluster.max_shards_per_node]."
                .into(),
            action: "Increase the number of nodes in your cluster or remove some non-frozen indices to reduce the number of \
                     shards in the cluster."
                .into(),
            help: "https://www.elastic.co/docs/reference/elasticsearch/configuration-reference/miscellaneous-cluster-settings?version=9.5#cluster-shard-limit",
            affected: vec![],
        }],
    }
}

/// How often the lifecycle of an index has to fail until it is told (`data_streams.lifecycle.signalling.error_retry_interval`).
const TELL_AFTER: u64 = 10;

fn streams(srv: &Server, told: &[EsResult<J>]) -> Said {
    let mut all: BTreeMap<String, (u64, u64)> = BTreeMap::new();
    for t in told.iter().flatten() {
        for f in t["streams"].as_array().into_iter().flatten() {
            let (Some(name), Some(since), Some(n)) = (f[0].as_str(), f[1].as_u64(), f[2].as_u64()) else {
                continue;
            };
            if srv.cat().indices.contains_key(name) {
                all.insert(name.into(), (since, n));
            }
        }
    }
    streams_say(&all)
}

fn streams_say(all: &BTreeMap<String, (u64, u64)>) -> Said {
    let mut stuck: Vec<(&String, u64, u64)> = all.iter().map(|(name, (since, n))| (name, *since, *n)).collect();
    stuck.retain(|s| s.2 >= TELL_AFTER);
    stuck.sort_by_key(|s| std::cmp::Reverse(s.2));
    if stuck.is_empty() {
        return Said::green(
            "Data streams are executing their lifecycles without issues",
            json!({"stagnating_backing_indices_count": 0, "total_backing_indices_in_error": all.len()}),
        );
    }
    let of = |(name, since, n): &(&String, u64, u64)| json!({"index_name": name, "first_occurrence_timestamp": since, "retry_count": n});
    Said {
        status: Status::Yellow,
        symptom: match stuck.len() {
            1 => "A backing index has repeatedly encountered errors whilst trying to advance in its lifecycle".into(),
            n => format!("{n} backing indices have repeatedly encountered errors whilst trying to advance in its lifecycle"),
        },
        details: json!({
            "stagnating_backing_indices_count": stuck.len(),
            "stagnating_backing_indices": stuck.iter().take(10).map(of).collect::<Vec<J>>(),
            "total_backing_indices_in_error": all.len()
        }),
        impacts: vec![impact(
            "data_stream_lifecycle",
            "stagnating_backing_index",
            3,
            "Data streams backing indices cannot make progress in their lifecycle. The performance and stability of the \
             indices and/or the cluster could be impacted."
                .into(),
            &["deployment_management"],
        )],
        diagnoses: vec![Diagnosis {
            id: "stagnating_dsl_backing_index".into(),
            cause: "Some backing indices are repeatedly encountering errors in their lifecycle execution.".into(),
            action: "Check the current status of the affected indices using the [GET /<affected_index_name>/_lifecycle/explain] \
                     API. Please replace the <affected_index_name> in the API with the actual index name (or the data stream \
                     name for a wider overview)."
                .into(),
            help: "https://ela.st/explain-data-stream-lifecycle",
            affected: vec![("indices", stuck.iter().map(|s| json!(s.0)).collect())],
        }],
    }
}

fn slm(srv: &Server) -> Said {
    use crate::slmrun;
    const NAME: &str = "slm";
    let (policies, mode) = (srv.meta(crate::slm::POLICIES), slmrun::mode(srv));
    let mut details = json!({"slm_status": mode, "policies": policies.len()});
    if policies.is_empty() {
        return Said::green("No Snapshot Lifecycle Management policies configured", details);
    }
    if mode != "RUNNING" {
        return Said {
            status: Status::Yellow,
            symptom: "Snapshot Lifecycle Management is not running".into(),
            details,
            impacts: vec![impact(
                NAME,
                "automation_disabled",
                3,
                "Scheduled snapshots are not running. New backup snapshots will not be created automatically.".into(),
                &["backup"],
            )],
            diagnoses: vec![Diagnosis {
                id: "slm_disabled".into(),
                cause: "Snapshot Lifecycle Management is stopped".into(),
                action: "Start Snapshot Lifecycle Management using [POST /_slm/start].".into(),
                help: "https://ela.st/fix-slm",
                affected: vec![],
            }],
        };
    }
    let most = slmrun::setting_number(srv, slmrun::WARN_THRESHOLD).unwrap_or(5);
    let states = srv.meta(slmrun::STATE);
    let now = crate::util::now_ms() as i64;
    let date = crate::util_fmt::date_string;
    // (the name of a policy, how often it has failed since, what is said of it)
    let (mut failed, mut late): (Vec<(&String, u64, String)>, Vec<(&String, u64, String)>) = (vec![], vec![]);
    for (id, policy) in policies.iter() {
        let Some(st) = states.get(id) else { continue };
        let n = st["since"].as_u64().unwrap_or(0);
        let good = st["last_success"]["time"].as_i64();
        if n >= most {
            let since = good.map_or(String::new(), |t| format!(" since [{}]", date(t)));
            let text = format!("- [{id}] had [{n}] repeated failures without successful execution{since}");
            failed.push((id, n, text));
        }
        let within = policy["policy"]["unhealthy_if_no_snapshot_within"].as_str();
        let within = within.or_else(|| policy["unhealthy_if_no_snapshot_within"].as_str());
        if let (Some(w), Some(t)) = (within, good) {
            let ms = slmrun::millis(w);
            if ms >= 0 && now.saturating_sub(t) > ms {
                let text = format!("- [{id}] has not had a snapshot for {w}, since [{}]", date(t));
                late.push((id, n, text));
            }
        }
    }
    if failed.is_empty() && late.is_empty() {
        return Said::green("Snapshot Lifecycle Management is running", details);
    }
    let bad: BTreeMap<&String, u64> = failed.iter().chain(&late).map(|f| (f.0, f.1)).collect();
    details["unhealthy_policies"] = json!({"invocations_since_last_success": bad, "count": bad.len()});
    let diagnosis = |id: &str, of: &[(&String, u64, String)], help| {
        let (one, texts) = (
            of.len() == 1,
            of.iter().map(|f| f.2.as_str()).collect::<Vec<_>>().join("\n"),
        );
        let asks: Vec<String> = of.iter().map(|f| format!("- GET /_slm/policy/{}?human", f.0)).collect();
        Diagnosis {
            id: id.into(),
            cause: match one {
                true => format!("An automated snapshot policy is unhealthy:\n{texts}"),
                false => format!("Several automated snapshot policies are unhealthy:\n{texts}"),
            },
            action: format!(
                "Check the snapshot lifecycle {} for detailed failure info:\n{}",
                if one { "policy" } else { "policies" },
                asks.join("\n")
            ),
            help,
            affected: vec![("slm_policies", of.iter().map(|f| json!(f.0)).collect())],
        }
    };
    let (mut impacts, mut diagnoses) = (vec![], vec![]);
    if !failed.is_empty() {
        let text =
            "Some automated snapshots have not had a successful execution recently. Indices restored from affected \
                    snapshots may not contain recent changes.";
        impacts.push(impact(NAME, "stale_snapshots", 2, text.into(), &["backup"]));
        let help = "https://ela.st/fix-recent-snapshot-failures";
        diagnoses.push(diagnosis("check_recent_snapshot_failures", &failed, help));
    }
    if !late.is_empty() {
        let text = "Some snapshot lifecycle policies have not had a snapshot for some time";
        impacts.push(impact(NAME, "missing_snapshot", 2, text.into(), &["backup"]));
        let help = "https://www.elastic.co/docs/troubleshoot?version=9.5#contact-us";
        diagnoses.push(diagnosis("contact_support", &late, help));
    }
    Said {
        status: Status::Yellow,
        symptom: format!(
            "Encountered [{}] unhealthy snapshot lifecycle management policies",
            bad.len()
        ),
        details,
        impacts,
        diagnoses,
    }
}

fn ilm(srv: &Server) -> Said {
    const NAME: &str = "ilm";
    /// So long an action, and a step of it, may take; so often a step may be tried again.
    const DAY: u64 = 86_400_000;
    const TRIES: u64 = 100;
    let (policies, mode) = (srv.meta("ilm_policies").len(), crate::ilmrun::mode(srv));
    if mode != "RUNNING" {
        let details = json!({"policies": policies, "stagnating_indices": 0, "ilm_status": mode});
        return Said {
            status: Status::Yellow,
            symptom: "Index Lifecycle Management is not running".into(),
            details,
            impacts: vec![impact(
                NAME,
                "automation_disabled",
                3,
                "Automatic index lifecycle and data retention management is disabled. The performance and stability of the \
                 cluster could be impacted."
                    .into(),
                &["deployment_management"],
            )],
            diagnoses: vec![Diagnosis {
                id: "ilm_disabled".into(),
                cause: "Index Lifecycle Management is stopped".into(),
                action: "Start Index Lifecycle Management using [POST /_ilm/start].".into(),
                help: "https://ela.st/fix-ilm",
                affected: vec![],
            }],
        };
    }
    let now = crate::util::now_ms() as u64;
    let mut stuck: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for (index, st) in srv.meta(crate::ilmrun::STATE).iter() {
        let uuid = srv.cat().indices.get(index).map(|i| i.uuid.clone());
        if uuid.is_none() || st["uuid"].as_str() != uuid.as_deref() {
            continue;
        }
        let long = |k: &str| st[k].as_u64().is_some_and(|t| now.saturating_sub(t) > DAY);
        let (action, step) = (st["action"].as_str().unwrap_or(""), st["step"].as_str().unwrap_or(""));
        // (these wait for what may come in a year)
        let waits = ["check-rollover-ready", "wait-for-snapshot", "complete"].contains(&step);
        let tried = st["failed_step_retry_count"].as_u64().unwrap_or(0) > TRIES;
        if !action.is_empty() && action != "complete" && long("action_time") && (tried || !waits && long("step_time")) {
            stuck.entry(action.into()).or_default().insert(index.clone());
        }
    }
    let n: usize = stuck.values().map(|i| i.len()).sum();
    let mut details = json!({"policies": policies, "stagnating_indices": n, "ilm_status": mode});
    if n == 0 {
        return Said::green("Index Lifecycle Management is running", details);
    }
    let each: BTreeMap<&String, usize> = stuck.iter().map(|(a, i)| (a, i.len())).collect();
    details["stagnating_indices_per_action"] = json!(each);
    Said {
        status: Status::Yellow,
        symptom: format!(
            "{} stayed on the same action longer than expected.",
            match n {
                1 => "An index has".to_string(),
                n => format!("{n} indices have"),
            }
        ),
        details,
        impacts: vec![impact(
            NAME,
            "stagnating_index",
            3,
            "Automatic index lifecycle and data retention management cannot make progress on one or more indices. The \
             performance and stability of the indices and/or the cluster could be impacted."
                .into(),
            &["deployment_management"],
        )],
        diagnoses: stuck
            .iter()
            .map(|(action, indices)| Diagnosis {
                id: format!("stagnating_action:{action}"),
                cause: format!(
                    "Some indices have been stagnated on the action [{action}] longer than the expected time."
                ),
                action: "Check the current status of the Index Lifecycle Management for every affected index using the [GET \
                         /<affected_index_name>/_ilm/explain] API. Please replace the <affected_index_name> in the API with \
                         the actual index name."
                    .into(),
                help: "https://ela.st/fix-ilm",
                affected: vec![("indices", indices.iter().map(|i| json!(i)).collect())],
            })
            .collect(),
    }
}

/// The copies of one kind, by how they are.
#[derive(Default, Clone, Copy)]
struct Copies {
    unassigned: usize,
    initializing: usize,
    creating: usize,
    started: usize,
}

fn shards(srv: &Server, layout: Option<&Layout>) -> Said {
    let now = crate::util::now_ms() as u64;
    let made: BTreeMap<String, u64> = {
        let cat = srv.cat();
        let of = cat
            .indices
            .iter()
            .map(|(n, i)| (n.clone(), now.saturating_sub(crate::ilmrun::created(i))));
        of.collect()
    };
    match layout {
        Some(l) => shards_say(l, |index| made.get(index).copied().unwrap_or(u64::MAX)),
        None => Said::green("This cluster has all shards available.", J::Null),
    }
}

/// `age`: of an index, in milliseconds.
fn shards_say(l: &Layout, age: impl Fn(&str) -> u64) -> Said {
    const NAME: &str = "shards_availability";
    let (mut primaries, mut replicas) = (Copies::default(), Copies::default());
    let (mut no_primary, mut no_replica) = (BTreeSet::new(), BTreeSet::new());
    let (mut begun, mut narrow, mut others) = (BTreeSet::new(), BTreeSet::new(), BTreeSet::new());
    for i in &l.indices {
        let age = age(&i.name);
        // (a new index gets its copies in its first moments)
        let (new_primary, new_replica) = (age < 5_000, age < 25_000);
        for s in &i.shards {
            for c in &s.copies {
                let (of, new, without) = match c.primary {
                    true => (&mut primaries, new_primary, &mut no_primary),
                    false => (&mut replicas, new_replica, &mut no_replica),
                };
                if c.started {
                    of.started += 1;
                    continue;
                }
                of.initializing += 1;
                begun.insert(i.name.clone());
                if !new {
                    without.insert(i.name.clone());
                }
            }
            let lost = !s.copies.iter().any(|c| c.primary);
            if lost {
                match new_primary {
                    true => primaries.creating += 1,
                    false => {
                        primaries.unassigned += 1;
                        no_primary.insert(i.name.clone());
                    }
                }
                others.insert(i.name.clone());
            }
            if s.missing > 0 {
                match new_replica {
                    true => replicas.creating += s.missing,
                    false => {
                        replicas.unassigned += s.missing;
                        no_replica.insert(i.name.clone());
                    }
                }
                let may = |m: &&Member| m.data && !m.draining && !s.copies.iter().any(|c| c.node == m.id);
                // (without a primary there is nothing to copy)
                match l.nodes.iter().any(|m| may(&m)) || lost {
                    true => others.insert(i.name.clone()),
                    false => narrow.insert(i.name.clone()),
                };
            }
        }
    }
    let part = |n: usize, how: &str, kind: &str| {
        let what = if n == 1 { "shard" } else { "shards" };
        (n > 0).then(|| format!("{n} {how} {kind} {what}"))
    };
    let parts: Vec<String> = [
        part(primaries.unassigned, "unavailable", "primary"),
        part(primaries.creating, "creating", "primary"),
        part(replicas.unassigned, "unavailable", "replica"),
        part(replicas.creating, "creating", "replica"),
        part(primaries.initializing, "initializing", "primary"),
        part(replicas.initializing, "initializing", "replica"),
    ]
    .into_iter()
    .flatten()
    .collect();
    let status = match (no_primary.is_empty(), no_replica.is_empty()) {
        (false, _) => Status::Red,
        (_, false) => Status::Yellow,
        _ => Status::Green,
    };
    let mut details = Map::new();
    for (of, kind) in [(&primaries, "primaries"), (&replicas, "replicas")] {
        let all = [
            ("unassigned", of.unassigned),
            ("initializing", of.initializing),
            ("creating", of.creating),
            ("restarting", 0),
            ("started", of.started),
        ];
        details.extend(all.map(|(how, n)| (format!("{how}_{kind}"), json!(n))));
    }
    let mut impacts = Vec::new();
    if !no_primary.is_empty() {
        let text = format!(
            "Cannot add data to {} [{}]. Searches might return incomplete results.",
            count(no_primary.len(), "index", "indices"),
            some_of(no_primary.iter())
        );
        impacts.push(impact(NAME, "primary_unassigned", 1, text, &["ingest", "search"]));
    }
    // (those that cannot be written to at all are named above)
    let fewer: BTreeSet<&String> = no_replica.difference(&no_primary).collect();
    if !fewer.is_empty() {
        let text = format!(
            "Searches might be slower than usual. Fewer redundant copies of the data exist on {} [{}].",
            count(fewer.len(), "index", "indices"),
            some_of(fewer.iter().copied())
        );
        impacts.push(impact(NAME, "replica_unassigned", 2, text, &["search"]));
    }
    let of = |id: &str, cause: &str, action: &str, help, indices: &BTreeSet<String>| {
        (!indices.is_empty()).then(|| Diagnosis {
            id: id.into(),
            cause: cause.into(),
            action: action.into(),
            help,
            affected: vec![("indices", indices.iter().map(|i| json!(i)).collect())],
        })
    };
    let diagnoses = [
        of(
            "initializing_shards",
            "Elasticsearch is currently initializing the unavailable shards. Please wait for the initialization to finish.",
            "The shards will become available when the initialization completes. No action is required by the user, you can \
             monitor the progress of the initializing shards at https://ela.st/wait-for-shard-initialization.",
            "https://ela.st/wait-for-shard-initialization",
            &begun,
        ),
        of(
            "increase_tier_capacity_for_allocations:tier:data_content",
            "Elasticsearch isn't allowed to allocate some shards from these indices to any of the nodes in the desired data \
             tier because there are not enough nodes in the [data_content] tier to allocate each shard copy on a different \
             node.",
            "Increase the number of nodes in this tier or decrease the number of replica shards in the affected indices.",
            "https://ela.st/tier-capacity",
            &narrow,
        ),
        of(
            "explain_allocations",
            "Elasticsearch isn't allowed to allocate some shards from these indices to any of the nodes in the cluster.",
            "Diagnose the issue by calling the allocation explain API for an index [GET _cluster/allocation/explain]. Choose \
             a node to which you expect a shard to be allocated, find this node in the node-by-node explanation, and address \
             the reasons which prevent Elasticsearch from allocating the shard.",
            "https://ela.st/diagnose-shards",
            &others,
        ),
    ];
    Said {
        status,
        symptom: match parts.is_empty() {
            true => "This cluster has all shards available.".into(),
            false => format!("This cluster has {}.", parts.join(", ")),
        },
        details: J::Object(details),
        impacts,
        diagnoses: diagnoses.into_iter().flatten().collect(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::layout::{CopyOf, IndexOf, ShardOf};
    use crate::snaptests::{bad, call, fs, good, server, Dir, Reg};

    /// What Elasticsearch 9.5.7 said of such a cluster: `indicator|symptom`.
    fn recorded(case: &str) -> J {
        let all: J = crate::jsonin::from_str(include_str!("testdata/es_recorded_health.json")).unwrap();
        assert!(all[case].is_object(), "{case}");
        all[case].clone()
    }

    fn node(id: &str) -> Member {
        Member {
            id: id.into(),
            name: format!("name-{id}"),
            addr: "127.0.0.1:9300".into(),
            zone: String::new(),
            master: true,
            data: true,
            draining: false,
        }
    }

    /// An index of one shard, whose primary is `on` a node, with so many replicas that no node has.
    fn index(name: &str, on: Option<(&str, bool)>, missing: usize) -> IndexOf {
        let copies = on.map(|(node, started)| CopyOf {
            node: node.into(),
            primary: true,
            started,
            id: String::new(),
        });
        IndexOf {
            name: name.into(),
            shards: vec![ShardOf {
                copies: copies.into_iter().collect(),
                missing,
                numbers: None,
            }],
        }
    }

    fn of(nodes: &[&str], indices: Vec<IndexOf>) -> Layout {
        Layout {
            nodes: nodes.iter().map(|n| node(n)).collect(),
            indices,
        }
    }

    #[test]
    fn shards_are_told_as_elasticsearch_does() {
        const OLD: u64 = 1 << 40;
        let started = |n: usize| (0..n).map(|i| index(&format!("s{i}"), Some(("a", true)), 0));
        let narrow = || ["fa_dst", "fa_rep"].map(|n| index(n, Some(("a", true)), 1));
        let all = |more: Vec<IndexOf>, n| of(&["a"], started(n).chain(narrow()).chain(more).collect());
        let said = |l: &Layout, new: &str| {
            let age = |i: &str| if i == new { 10_000 } else { OLD };
            shards_say(l, age).shown("shards_availability", true, 1000)
        };
        let symptom = |s: &str| recorded(&format!("shards_availability|This cluster has {s}"));
        let lost = || index("fa_half", None, 0);
        assert_eq!(
            said(&all(vec![lost()], 10), ""),
            symptom("1 unavailable primary shard, 2 unavailable replica shards.")
        );
        let two = all(vec![lost(), index("fa_np", None, 0)], 10);
        assert_eq!(
            said(&two, ""),
            symptom("2 unavailable primary shards, 2 unavailable replica shards.")
        );
        // (a replica of a new index is being made for a while)
        let new = all(vec![lost(), index("fa_rr", Some(("a", true)), 1)], 10);
        assert_eq!(
            said(&new, "fa_rr"),
            symptom("1 unavailable primary shard, 2 unavailable replica shards, 1 creating replica shard.")
        );
        let l = of(&["a"], started(9).collect());
        assert_eq!(said(&l, ""), symptom("all shards available."));
        // shards of a new index, some of which have begun
        let mut big = index("fa_in", Some(("a", false)), 0);
        big.shards
            .extend((0..3).flat_map(|_| index("", Some(("a", false)), 0).shards));
        big.shards.extend((0..26).flat_map(|_| index("", None, 0).shards));
        let l = of(&["a"], started(9).chain([big]).collect());
        let got = shards_say(&l, |_| 0).shown("shards_availability", true, 1000);
        assert_eq!(got, recorded("shards_availability|creating"));
        // where there is a node that could have the copy, it is not for want of nodes
        let l = of(&["a", "b"], vec![index("i", Some(("a", true)), 1)]);
        let got = said(&l, "");
        assert_eq!(got["status"], "yellow");
        let id = got["diagnosis"][0]["id"].as_str().unwrap();
        assert!(id.ends_with("explain_allocations"), "{got}");
        // one that was lost and comes back
        let got = said(&of(&["a"], vec![index("i", Some(("a", false)), 0)]), "");
        assert_eq!(
            (&got["status"], &got["details"]["initializing_primaries"]),
            (&json!("red"), &json!(1))
        );
        assert!(got["diagnosis"][0]["id"]
            .as_str()
            .unwrap()
            .ends_with("initializing_shards"));
    }

    #[test]
    fn many_names_are_cut() {
        let l = of(
            &["a"],
            (10..36)
                .map(|i| index(&format!("i{i}"), Some(("a", true)), 1))
                .collect(),
        );
        let got = shards_say(&l, |_| u64::MAX).shown("shards_availability", true, 3);
        let text = got["impacts"][0]["description"].as_str().unwrap();
        assert!(
            text.ends_with("on 26 indices [i10, i11, i12, i13, i14, i15, i16, i17, i18, i19, ...]."),
            "{text}"
        );
        assert_eq!(
            got["diagnosis"][0]["affected_resources"]["indices"],
            json!(["i10", "i11", "i12"])
        );
        let none = shards_say(&l, |_| u64::MAX).shown("shards_availability", true, 0);
        assert!(none.get("diagnosis").is_none());
        let brief = shards_say(&l, |_| u64::MAX).shown("shards_availability", false, 1000);
        assert_eq!(
            brief.as_object().unwrap().keys().collect::<Vec<_>>(),
            ["status", "symptom", "impacts"]
        );
    }

    #[test]
    fn disks_are_told_as_elasticsearch_does() {
        let gb = |n: u64| n << 30;
        assert_eq!(fullness(gb(1000), gb(101)), Status::Green);
        assert_eq!(fullness(gb(1000), gb(99)), Status::Yellow);
        assert_eq!(fullness(gb(1000), gb(49)), Status::Red);
        // (much is free of a large one)
        assert_eq!(fullness(gb(20_000), gb(151)), Status::Green);
        assert_eq!(fullness(gb(20_000), gb(149)), Status::Yellow);
        assert_eq!(fullness(gb(20_000), gb(99)), Status::Red);
        // the node there has more roles, and its indices other names
        let level = |mut v: J| {
            let text = v.to_string();
            let text = text
                .replace("data, data_cold, data_content, data_frozen, data_hot, data_warm, ingest, master, ml, remote_cluster_client, transform", "data, ingest, master, transform")
                .replace("ingest, ml, remote_cluster_client, transform", "ingest, transform");
            v = crate::jsonin::from_str(&text).unwrap();
            if let Some(n) = v.pointer_mut("/diagnosis/0/affected_resources/nodes") {
                *n = json!([{"id": "a", "name": "name-a"}]);
            }
            v
        };
        let names = [
            ".ds-.logs-elasticsearch.deprecation-default-2027.01.01-000001",
            ".ds-.slm-history-7-2027.01.01-000001",
            ".ds-ilm-history-7-2027.01.01-000001",
            "fa_i",
            "fa_rep",
        ];
        let l = of(&["a"], names.iter().map(|n| index(n, Some(("a", true)), 0)).collect());
        let a = node("a");
        let say = |s: Option<Status>, blocked: &[&str]| {
            let blocked = blocked.iter().map(|b| b.to_string()).collect();
            disk_says(&[(&a, s)], &blocked, Some(&l)).shown("disk", true, 1000)
        };
        let there = |symptom: &str| level(recorded(&format!("disk|{symptom}")));
        assert_eq!(
            say(Some(Status::Green), &[]),
            there("The cluster has enough available disk space.")
        );
        assert_eq!(say(Some(Status::Yellow), &[]), there("1 node with roles: [data, data_cold, data_content, data_frozen, data_hot, data_warm, ingest, master, ml, remote_cluster_client, transform] is out of disk or running low on disk space."));
        assert_eq!(
            say(Some(Status::Red), &names),
            there("5 indices are not allowed to be updated. 1 node is out of disk or running low on disk space.")
        );
        assert_eq!(say(Some(Status::Green), &["fa_i"]), there("1 index is not allowed to be updated. The cluster is recovering and ingest capabilities should be restored within a few minutes."));
        // a full disk where nothing is blocked: this server does not
        let got = say(Some(Status::Red), &[]);
        assert_eq!(got["status"], "red");
        assert_eq!(
            got["impacts"][0]["id"],
            "elasticsearch:health:disk:impact:ingest_capability_at_risk"
        );
        assert_eq!(say(None, &[])["status"], "unknown");
    }

    #[test]
    fn capacity_and_streams_are_told_as_elasticsearch_does() {
        for (used, most, case) in [(6, 12, "red"), (6, 17, "yellow")] {
            let mut want = recorded(&format!("shards_capacity|{case}"));
            want["details"].as_object_mut().unwrap().shift_remove("frozen");
            want["details"]["data"]["max_shards_in_cluster"] = json!(most);
            assert_eq!(capacity_says(used, most).shown("shards_capacity", true, 1000), want);
        }
        // (the borders there)
        let status = |used, most| capacity_says(used, most).status;
        assert_eq!((status(13, 22), status(13, 23)), (Status::Red, Status::Yellow));
        assert_eq!((status(13, 32), status(13, 33)), (Status::Yellow, Status::Green));
        assert_eq!(status(30, 20), Status::Red);

        let want = recorded(
            "data_stream_lifecycle|3 backing indices have repeatedly encountered errors whilst trying to advance in its lifecycle",
        );
        let of = want["details"]["stagnating_backing_indices"].as_array().unwrap();
        let all: BTreeMap<String, (u64, u64)> = of
            .iter()
            .map(|o| {
                let since = o["first_occurrence_timestamp"].as_u64().unwrap();
                (
                    o["index_name"].as_str().unwrap().into(),
                    (since, o["retry_count"].as_u64().unwrap()),
                )
            })
            .collect();
        let got = streams_say(&all).shown("data_stream_lifecycle", true, 1000);
        // (they are in no order there)
        let sorted = |v: &J, p: &str| {
            let mut all: Vec<String> = v
                .pointer(p)
                .unwrap()
                .as_array()
                .unwrap()
                .iter()
                .map(J::to_string)
                .collect();
            all.sort();
            all
        };
        for p in [
            "/details/stagnating_backing_indices",
            "/diagnosis/0/affected_resources/indices",
        ] {
            assert_eq!(sorted(&got, p), sorted(&want, p));
        }
        assert_eq!((&got["symptom"], &got["impacts"]), (&want["symptom"], &want["impacts"]));
        assert_eq!(got["diagnosis"][0]["action"], want["diagnosis"][0]["action"]);
        let few = BTreeMap::from_iter([("i".to_string(), (1, 9))]);
        let got = streams_say(&few).shown("data_stream_lifecycle", true, 1000);
        assert_eq!(
            (&got["status"], &got["details"]["total_backing_indices_in_error"]),
            (&json!("green"), &json!(1))
        );
    }

    #[test]
    fn the_report_of_a_server() {
        let dir = Dir::new("health");
        let s = server(&dir.0);
        let v = good(&s, "GET", "/_health_report", J::Null);
        assert_eq!(
            v.as_object().unwrap().keys().collect::<Vec<_>>(),
            ["status", "cluster_name", "indicators"]
        );
        assert_eq!(v["indicators"].as_object().unwrap().keys().collect::<Vec<_>>(), ALL);
        let one = |name: &str| good(&s, "GET", &format!("/_health_report/{name}"), J::Null)["indicators"][name].clone();
        for (name, symptom) in [
            ("file_settings", "No file-based setting changes have occurred"),
            (
                "cluster_state_encryption",
                "Cluster state encryption is not configured.",
            ),
            (
                "data_stream_lifecycle",
                "Data streams are executing their lifecycles without issues",
            ),
            ("slm", "No Snapshot Lifecycle Management policies configured"),
        ] {
            assert_eq!(one(name), recorded(&format!("{name}|{symptom}")), "{name}");
        }
        assert_eq!(
            one("repository_integrity"),
            json!({"status": "green", "symptom": "No snapshot repositories configured."})
        );
        let m = one("master_is_stable");
        assert_eq!(
            (&m["status"], &m["details"]["current_master"]["name"]),
            (&json!("green"), &json!("n"))
        );
        assert_eq!(m["details"]["recent_masters"][0], m["details"]["current_master"]);
        // what is wrong with the request
        let why = |path: &str| bad(&s, "GET", path, J::Null);
        let (illegal, size) = (
            "illegal_argument_exception".to_string(),
            "Failed to parse int parameter [size] with value",
        );
        assert_eq!(
            why("/_health_report/foo"),
            (
                404,
                "resource_not_found_exception".into(),
                "Did not find indicator foo".into()
            )
        );
        assert_eq!(
            why("/_health_report?size=x"),
            (400, illegal.clone(), format!("{size} [x]"))
        );
        let text = "Validation Failed: 1: The size parameter must be a positive integer;";
        assert_eq!(why("/_health_report?size=-1").2, text);
        let text = "Failed to parse value [x] as only [true] or [false] are allowed.";
        assert_eq!(why("/_health_report?verbose=x"), (400, illegal.clone(), text.into()));
        let text = "request [/_health_report/disk] contains unrecognized parameter: [foo]";
        assert_eq!(why("/_health_report/disk?foo=1"), (400, illegal, text.into()));
        assert_eq!(call(&s, "POST", "/_health_report", J::Null).0, 405);
        // an index that misses its replica
        good(&s, "PUT", "/i", json!({"settings": {"number_of_replicas": 1}}));
        let v = one("shards_availability");
        assert_eq!(
            (&v["status"], &v["details"]["creating_replicas"]),
            (&json!("green"), &json!(1))
        );
    }

    #[test]
    fn lifecycle_policies_that_stand_still_are_told() {
        let (dir, at) = (Dir::new("health-slm"), Dir::new("health-slm-repo"));
        let s = server(&dir.0);
        let reg = Reg::new(fs(&at.0));
        good(&s, "PUT", "/_snapshot/r", reg.def());
        let one = |name: &str| good(&s, "GET", &format!("/_health_report/{name}"), J::Null)["indicators"][name].clone();
        let whole = recorded("repository_integrity|All repositories are healthy.");
        assert_eq!(one("repository_integrity")["symptom"], whole["symptom"]);
        let policy = json!({"name": "s", "schedule": "0 0 1 1 1 ? 2090", "repository": "r",
            "unhealthy_if_no_snapshot_within": "4s"});
        good(&s, "PUT", "/_slm/policy/h4", policy.clone());
        good(&s, "PUT", "/_slm/policy/other", policy);
        assert_eq!(one("slm")["symptom"], "Snapshot Lifecycle Management is running");
        let want = recorded("slm|missing");
        let now = crate::util::now_ms() as i64;
        let good_one = json!({"snapshot_name": "x", "start_time": now - 9000, "time": now - 8000});
        let state = crate::slmrun::STATE;
        s.meta_put(state, "h4", json!({"since": 2, "last_success": good_one}))
            .unwrap();
        let got = one("slm");
        assert_eq!((&got["details"], &got["impacts"]), (&want["details"], &want["impacts"]));
        let (got, want) = (&got["diagnosis"][0], &want["diagnosis"][0]);
        let before = |v: &J| {
            v["cause"]
                .as_str()
                .unwrap()
                .split(", since [")
                .next()
                .unwrap()
                .to_string()
        };
        assert_eq!(before(got), before(want));
        for k in ["id", "action", "help_url", "affected_resources"] {
            assert_eq!(got[k], want[k]);
        }
        // several that fail, one of them from the beginning
        s.meta_put(
            state,
            "h4",
            json!({"since": 7, "last_success": {"time": 1_798_834_958_929_i64}}),
        )
        .unwrap();
        s.meta_put(state, "other", json!({"since": 6})).unwrap();
        let got = one("slm");
        assert_eq!(
            got["symptom"],
            "Encountered [2] unhealthy snapshot lifecycle management policies"
        );
        let d = &got["diagnosis"][0];
        assert_eq!(d["cause"], "Several automated snapshot policies are unhealthy:\n- [h4] had [7] repeated failures without successful execution since [2027-01-01T20:22:38.929Z]\n- [other] had [6] repeated failures without successful execution");
        assert_eq!(d["action"], "Check the snapshot lifecycle policies for detailed failure info:\n- GET /_slm/policy/h4?human\n- GET /_slm/policy/other?human");
        good(
            &s,
            "PUT",
            "/_cluster/settings",
            json!({"persistent": {"slm.health.failed_snapshot_warn_threshold": 7}}),
        );
        assert_eq!(
            one("slm")["diagnosis"][0]["affected_resources"]["slm_policies"],
            json!(["h4"])
        );
        good(&s, "POST", "/_slm/stop", J::Null);
        s.meta_put(crate::slmrun::STATUS, "mode", json!({"mode": "STOPPED"}))
            .unwrap();
        let mut want = recorded("slm|Snapshot Lifecycle Management is not running");
        want["details"]["policies"] = json!(2);
        assert_eq!(one("slm"), want);
        s.meta_put("ilm_status", "mode", json!("STOPPED")).unwrap();
        let mut want = recorded("ilm|Index Lifecycle Management is not running");
        want["details"]["policies"] = one("ilm")["details"]["policies"].clone();
        assert_eq!(one("ilm"), want);
    }

    #[test]
    fn an_index_that_stagnates_is_told() {
        let dir = Dir::new("health-ilm");
        let s = server(&dir.0);
        good(&s, "PUT", "/i", J::Null);
        let uuid = s.cat().indices["i"].uuid.clone();
        let old = crate::util::now_ms() as u64 - 2 * 86_400_000;
        let set = |step: &str, tries: u64, since: u64| {
            let st = json!({"uuid": uuid, "action": "rollover", "step": step, "action_time": old, "step_time": since,
                "failed_step_retry_count": tries});
            s.meta_put(crate::ilmrun::STATE, "i", st).unwrap();
            good(&s, "GET", "/_health_report/ilm", J::Null)["indicators"]["ilm"].clone()
        };
        let now = crate::util::now_ms() as u64;
        for (step, tries, since) in [("check-rollover-ready", 100, old), ("wait-for-active-shards", 0, now)] {
            assert_eq!(set(step, tries, since)["status"], "green", "{step}");
        }
        for (step, tries, since) in [("check-rollover-ready", 101, now), ("wait-for-active-shards", 0, old)] {
            let v = set(step, tries, since);
            assert_eq!(
                v["symptom"], "An index has stayed on the same action longer than expected.",
                "{step}"
            );
            assert_eq!(v["diagnosis"][0]["affected_resources"]["indices"], json!(["i"]));
        }
    }

    #[test]
    fn a_damaged_repository_is_told() {
        let (dir, at) = (Dir::new("health-rep"), Dir::new("health-rep-repo"));
        let s = server(&dir.0);
        good(&s, "PUT", "/i", J::Null);
        let reg = Reg::new(fs(&at.0));
        good(&s, "PUT", "/_snapshot/fa_x", reg.def());
        good(&s, "PUT", "/_snapshot/fa_x/a?wait_for_completion=true", J::Null);
        let path = at.0.join(crate::snaprepo::REPO_FILE);
        let was = std::fs::read(&path).unwrap();
        std::fs::write(&path, "{").unwrap();
        assert!(call(&s, "PUT", "/_snapshot/fa_x/b?wait_for_completion=true", J::Null).0 >= 400);
        let one = || {
            good(&s, "GET", "/_health_report/repository_integrity", J::Null)["indicators"]["repository_integrity"]
                .clone()
        };
        let (got, mut want) = (
            one(),
            recorded("repository_integrity|Detected [1] corrupted snapshot repository."),
        );
        want["details"]["total_repositories"] = json!(1);
        for k in ["status", "symptom", "details", "impacts"] {
            assert_eq!(got[k], want[k]);
        }
        assert_eq!(
            got["diagnosis"][0]["affected_resources"],
            want["diagnosis"][0]["affected_resources"]
        );
        std::fs::write(&path, was).unwrap();
        good(&s, "PUT", "/_snapshot/fa_x/b?wait_for_completion=true", J::Null);
        assert_eq!(one()["status"], "green");
    }
}
