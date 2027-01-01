//! Replication and cluster.
//!
//! Segments are immutable, so replication is file delivery: a replica downloads missing segments and
//! deletion maps, verifies checksums, writes manifests and, as the last step, atomically switches
//! its `CURRENT`. Until the switch, its readers see the previous version in full.
//!
//! Cluster catalog, shard placement and failure detection are behind interfaces; this is a single-process implementation.
//! Metadata agreement between nodes (Raft) is described in ADR-0014 and is not implemented.
use crate::batch::Batch;
use crate::query::{exec_agg, exec_topn, AggQuery, AggResult, ExecCtx, TopNQuery, TopNResult};
use crate::scan::{Pred, SegmentView};
use crate::schema::TableSchema;
use crate::table::{Table, TableOptions, TableState};
use rdb_common::log::{Level, Module};
use rdb_common::metrics::{METRICS, TABLES};
use rdb_common::{log, Error, Result};
use rdb_format::manifest::{self, ShardManifest};
use rdb_format::storage::{MemStorage, Storage};
use rdb_format::BlockCache;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard, RwLock};

pub type NodeId = u32;

/// Placement: for each shard — replica nodes in order of preference.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Placement {
    pub shards: Vec<Vec<NodeId>>,
}

/// Cluster catalog: node membership, shard placement and the published table version.
/// In a distributed setup this data is held by a consensus log (Raft).
pub trait ClusterCatalog: Send + Sync {
    fn nodes(&self) -> Vec<NodeId>;
    fn placement(&self, table: &str) -> Result<Placement>;
    fn set_placement(&self, table: &str, p: Placement) -> Result<()>;
    /// Table version that readers must serve.
    fn table_version(&self, table: &str) -> Result<u64>;
    fn publish_version(&self, table: &str, version: u64) -> Result<()>;
}

/// Shard-to-node placement strategy.
pub trait PlacementStrategy: Send + Sync {
    fn place(&self, nodes: &[NodeId], shards: u32, replicas: u32) -> Result<Placement>;
}

/// Node failure detection.
pub trait FailureDetector: Send + Sync {
    fn is_alive(&self, node: NodeId) -> bool;
    fn mark_down(&self, node: NodeId);
    fn mark_up(&self, node: NodeId);
}

/// Shard copies are laid out round-robin: copy r of shard s — on node (s + r) mod N.
pub struct RoundRobinPlacement;
impl PlacementStrategy for RoundRobinPlacement {
    fn place(&self, nodes: &[NodeId], shards: u32, replicas: u32) -> Result<Placement> {
        let copies = replicas as usize + 1;
        if nodes.is_empty() || copies > nodes.len() {
            return Err(Error::invalid(format!(
                "{} copies per shard need at least {copies} nodes, cluster has {}",
                copies,
                nodes.len()
            )));
        }
        Ok(Placement {
            shards: (0..shards as usize)
                .map(|s| (0..copies).map(|r| nodes[(s + r) % nodes.len()]).collect())
                .collect(),
        })
    }
}

#[derive(Default)]
pub struct MemCatalog {
    nodes: Mutex<Vec<NodeId>>,
    placements: Mutex<HashMap<String, Placement>>,
    versions: Mutex<HashMap<String, u64>>,
}
impl MemCatalog {
    pub fn new(nodes: Vec<NodeId>) -> Self {
        MemCatalog {
            nodes: Mutex::new(nodes),
            ..Default::default()
        }
    }
}
fn poisoned<T>(_: T) -> Error {
    Error::Unavailable("catalog lock poisoned".into())
}
impl ClusterCatalog for MemCatalog {
    fn nodes(&self) -> Vec<NodeId> {
        self.nodes.lock().map(|n| n.clone()).unwrap_or_default()
    }
    fn placement(&self, table: &str) -> Result<Placement> {
        self.placements
            .lock()
            .map_err(poisoned)?
            .get(table)
            .cloned()
            .ok_or_else(|| Error::NotFound(format!("placement of table '{table}'")))
    }
    fn set_placement(&self, table: &str, p: Placement) -> Result<()> {
        self.placements.lock().map_err(poisoned)?.insert(table.to_string(), p);
        Ok(())
    }
    fn table_version(&self, table: &str) -> Result<u64> {
        self.versions
            .lock()
            .map_err(poisoned)?
            .get(table)
            .copied()
            .ok_or_else(|| Error::NotFound(format!("table '{table}' in catalog")))
    }
    fn publish_version(&self, table: &str, version: u64) -> Result<()> {
        self.versions
            .lock()
            .map_err(poisoned)?
            .insert(table.to_string(), version);
        Ok(())
    }
}

/// Manually controlled failure detector (in a distributed setup — heartbeat/gossip).
#[derive(Default)]
pub struct ManualFailureDetector {
    down: Mutex<HashSet<NodeId>>,
}
impl FailureDetector for ManualFailureDetector {
    fn is_alive(&self, node: NodeId) -> bool {
        self.down.lock().map(|d| !d.contains(&node)).unwrap_or(false)
    }
    fn mark_down(&self, node: NodeId) {
        if let Ok(mut d) = self.down.lock() {
            d.insert(node);
        }
    }
    fn mark_up(&self, node: NodeId) {
        if let Ok(mut d) = self.down.lock() {
            d.remove(&node);
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReplicationStats {
    pub version: u64,
    pub files_copied: u64,
    pub bytes_copied: u64,
    pub files_present: u64,
}

/// CRC32 of a file as it is stored.
fn stored_crc(st: &dyn Storage, file: &str, bytes: u64) -> Result<u32> {
    let (mut hasher, mut off) = (crc32fast::Hasher::new(), 0);
    while off < bytes {
        let n = (bytes - off).min(4 << 20);
        hasher.update(&st.read_at(file, off, n as usize)?);
        off += n;
    }
    Ok(hasher.finalize())
}

/// Copy a file verifying size and CRC32; the file appears at the destination only after verification. One that is there
/// already is read once (`known` — the files that were), and comes again if it is not what it should be.
fn copy_verified(
    src: &dyn Storage,
    dst: &dyn Storage,
    file: &str,
    bytes: u64,
    crc32: u32,
    stats: &mut ReplicationStats,
    known: &mut HashSet<String>,
) -> Result<()> {
    if dst.exists(file)? && dst.size(file)? == bytes {
        if known.contains(file) || stored_crc(dst, file, bytes).is_ok_and(|c| c == crc32) {
            known.insert(file.to_string());
            stats.files_present += 1;
            return Ok(()); // the immutable file has already been delivered
        }
        METRICS.checksum_failures_total.inc();
        log!(Module::Repl, Level::Warn, "a file of the replica is damaged and is fetched again"; file = file);
    }
    let tmp = format!("{file}.tmp");
    let mut hasher = crc32fast::Hasher::new();
    let mut w = dst.create(&tmp)?;
    let mut off = 0u64;
    let total = src.size(file)?;
    while off < total {
        let n = ((total - off) as usize).min(4 << 20);
        let chunk = src.read_at(file, off, n)?;
        hasher.update(&chunk);
        w.write_all(&chunk)?;
        off += n as u64;
    }
    w.finish()?;
    if total != bytes || hasher.finalize() != crc32 {
        dst.delete(&tmp)?;
        METRICS.checksum_failures_total.inc();
        return Err(Error::corrupt(format!(
            "replication of {file}: checksum or size mismatch, file rejected"
        )));
    }
    dst.rename(&tmp, file)?;
    known.insert(file.to_string());
    stats.files_copied += 1;
    stats.bytes_copied += bytes;
    TABLES.replication_files_total.inc();
    TABLES.replication_bytes_total.add(bytes);
    Ok(())
}

/// Bring a replica (`dst`) up to the source's (`src`) current version for the listed shards.
/// Only what is missing is downloaded; the replica's `CURRENT` is switched atomically and at the very end.
pub fn replicate_shards(src: &dyn Storage, dst: &dyn Storage, table: &str, shards: &[u32]) -> Result<ReplicationStats> {
    replicate_known(src, dst, table, shards, &mut HashSet::new())
}

/// [`replicate_shards`], where the files of `known` have been verified at `dst` before.
fn replicate_known(
    src: &dyn Storage,
    dst: &dyn Storage,
    table: &str,
    shards: &[u32],
    known: &mut HashSet<String>,
) -> Result<ReplicationStats> {
    let version =
        manifest::read_current(src, table)?.ok_or_else(|| Error::NotFound(format!("table '{table}' on source")))?;
    let tm = manifest::read_table_manifest(src, table, version)?;
    let mut stats = ReplicationStats {
        version,
        ..Default::default()
    };
    if let Some(bad) = shards.iter().find(|s| **s >= tm.num_shards) {
        return Err(Error::invalid(format!(
            "shard {bad} out of range: table '{table}' has {} shards",
            tm.num_shards
        )));
    }
    let path = |s: &u32| manifest::shard_manifest_path(table, *s, tm.shard_versions[*s as usize]);
    let placed = shards.iter().all(|s| dst.exists(&path(s)).unwrap_or(false));
    if placed && manifest::read_current(dst, table)? == Some(version) {
        return Ok(stats);
    }
    for &shard in shards {
        let sv = *tm
            .shard_versions
            .get(shard as usize)
            .ok_or_else(|| Error::invalid(format!("shard {shard} out of range")))?;
        let sm: ShardManifest = manifest::read_shard_manifest(src, table, shard, sv)?;
        for e in &sm.segments {
            copy_verified(src, dst, &e.file, e.bytes, e.crc32, &mut stats, known)?;
            if let Some(d) = &e.deletes {
                copy_verified(src, dst, &d.file, d.bytes, d.crc32, &mut stats, known)?;
            }
        }
        manifest::write_shard_manifest(dst, table, &sm)?;
    }
    manifest::write_json(dst, &manifest::table_manifest_path(table, version), &tm)?;
    manifest::publish_current(dst, table, version)?;
    log!(Module::Repl, Level::Info, "replica switched to new version"; table = table, version = version, files = stats.files_copied, bytes = stats.bytes_copied);
    Ok(stats)
}

/// Cluster node: its own storage, its own cache and a set of placed shards.
pub struct Node {
    pub id: NodeId,
    pub storage: Arc<dyn Storage>,
    cache: Arc<BlockCache>,
    hosted: Vec<u32>,
    /// The newest version, last, and before it those that are still read, or that the catalog names until all nodes
    /// have the new one.
    tables: RwLock<Vec<Arc<Table>>>,
    /// Files whose checksum was verified here.
    verified: Mutex<HashSet<String>>,
}

impl Node {
    pub fn hosted(&self) -> &[u32] {
        &self.hosted
    }
    pub fn version(&self) -> Option<u64> {
        self.tables.read().ok().and_then(|t| t.last().map(|t| t.version()))
    }
    fn at(&self, version: u64) -> Option<Arc<TableState>> {
        let tables = self.tables.read().ok()?;
        tables.iter().map(|t| t.snapshot()).find(|t| t.version() == version)
    }
    /// Takes `table` as the newest version.
    fn switch_to(&self, table: Arc<Table>) -> Result<()> {
        self.tables.write().map_err(poisoned)?.push(table);
        Ok(())
    }
    /// The catalog names `version`, or a later one: deletes what only older versions that nobody reads need. A node
    /// that lags behind keeps the newest it has: it catches up from there.
    fn release_before(&self, version: u64) -> Result<()> {
        let mut tables = self.tables.write().map_err(poisoned)?;
        let newest = tables.len().saturating_sub(1);
        let mut i = 0;
        tables.retain(|t| {
            i += 1;
            let state = t.snapshot();
            let mut segs = state.shards.iter().flatten().flat_map(|s| s.segments.iter());
            // (the table has one of them, and this is the second)
            i > newest
                || state.version() >= version
                || Arc::strong_count(&state) > 2
                || segs.any(|s| Arc::strong_count(&s.reader) > 1)
        });
        let kept: Vec<Arc<TableState>> = tables.iter().map(|t| t.snapshot()).collect();
        if let Some(t) = tables.last() {
            t.sweep(&kept.iter().map(|s| &**s).collect::<Vec<_>>())?;
        }
        Ok(())
    }
}

/// Single-process cluster: several "nodes" with their own storages in one process.
/// Loading goes to the primary copy; nodes receive shards through replication; reads come only from replica nodes.
pub struct InProcessCluster {
    pub table: String,
    pub catalog: Arc<dyn ClusterCatalog>,
    pub detector: Arc<dyn FailureDetector>,
    pub nodes: Vec<Arc<Node>>,
    primary_storage: Arc<dyn Storage>,
    primary: Arc<Table>,
    schema: Arc<TableSchema>,
    ctx: ExecCtx,
    /// A version is committed and delivered before the next one: the nodes are sent the same one.
    publishing: Mutex<()>,
}

impl InProcessCluster {
    pub fn create(
        n_nodes: u32,
        table: &str,
        schema: TableSchema,
        opts: TableOptions,
        replicas: u32,
        ctx: ExecCtx,
    ) -> Result<Self> {
        let in_memory = |_| Arc::new(MemStorage::new()) as Arc<dyn Storage>;
        Self::create_on(n_nodes, table, schema, opts, replicas, ctx, &in_memory)
    }

    /// [`Self::create`] with a storage of its own choice for each node.
    pub fn create_on(
        n_nodes: u32,
        table: &str,
        schema: TableSchema,
        opts: TableOptions,
        replicas: u32,
        ctx: ExecCtx,
        storage: &dyn Fn(NodeId) -> Arc<dyn Storage>,
    ) -> Result<Self> {
        let ids: Vec<NodeId> = (0..n_nodes).collect();
        let catalog: Arc<dyn ClusterCatalog> = Arc::new(MemCatalog::new(ids.clone()));
        let placement = RoundRobinPlacement.place(&ids, opts.shards, replicas)?;
        catalog.set_placement(table, placement.clone())?;
        let primary_storage: Arc<dyn Storage> = Arc::new(MemStorage::new());
        let primary = Table::create(
            primary_storage.clone(),
            table,
            schema,
            opts,
            BlockCache::unbounded(64 << 20),
            ctx.clone(),
        )?;
        let nodes = ids
            .iter()
            .map(|id| {
                let hosted: Vec<u32> = placement
                    .shards
                    .iter()
                    .enumerate()
                    .filter(|(_, r)| r.contains(id))
                    .map(|(s, _)| s as u32)
                    .collect();
                Arc::new(Node {
                    id: *id,
                    storage: storage(*id),
                    cache: BlockCache::unbounded(64 << 20),
                    hosted,
                    tables: Default::default(),
                    verified: Default::default(),
                })
            })
            .collect();
        let c = InProcessCluster {
            table: table.to_string(),
            catalog,
            detector: Arc::new(ManualFailureDetector::default()),
            nodes,
            primary_storage,
            schema: primary.schema().clone(),
            primary,
            ctx,
            publishing: Mutex::new(()),
        };
        c.publish(&c.turn()?)?;
        Ok(c)
    }

    fn turn(&self) -> Result<MutexGuard<'_, ()>> {
        self.publishing.lock().map_err(poisoned)
    }

    /// Bring one node up to the source version and reopen the table on it.
    pub fn sync_node(&self, node: &Node) -> Result<ReplicationStats> {
        self.sync_node_from(node, &*self.primary_storage)
    }

    /// Same, but from an arbitrary source (corruption-in-transfer tests).
    pub fn sync_node_from(&self, node: &Node, src: &dyn Storage) -> Result<ReplicationStats> {
        self.deliver(node, src, &self.turn()?)
    }

    fn deliver(&self, node: &Node, src: &dyn Storage, _turn: &MutexGuard<'_, ()>) -> Result<ReplicationStats> {
        let mut known = node.verified.lock().map_err(poisoned)?;
        let stats = replicate_known(src, &*node.storage, &self.table, &node.hosted, &mut known)?;
        if node.version() != Some(stats.version) {
            let t = Table::open_node(
                node.storage.clone(),
                &self.table,
                node.cache.clone(),
                self.ctx.clone(),
                node.hosted.clone(),
            )?;
            node.switch_to(t)?;
        }
        Ok(stats)
    }

    /// Send the current version to live nodes and publish it in the catalog. A node that cannot take it serves nothing
    /// until it can, which is no failure while each shard has another copy.
    fn publish(&self, turn: &MutexGuard<'_, ()>) -> Result<ReplicationStats> {
        let version = self.primary.version();
        let mut total = ReplicationStats::default();
        let mut failed = None;
        for n in &self.nodes {
            if self.detector.is_alive(n.id) {
                match self.deliver(n, &*self.primary_storage, turn) {
                    Ok(s) => {
                        total.files_copied += s.files_copied;
                        total.bytes_copied += s.bytes_copied;
                        total.files_present += s.files_present;
                    }
                    Err(e) => {
                        log!(Module::Repl, Level::Warn, "a node did not take the new version"; table = &self.table, node = n.id, version = version, error = &e.to_string());
                        failed = failed.or(Some(e));
                    }
                }
            }
        }
        if let Some(e) = failed {
            let has = |id: &NodeId| {
                self.detector.is_alive(*id) && self.nodes.iter().any(|n| n.id == *id && n.at(version).is_some())
            };
            if !self
                .catalog
                .placement(&self.table)?
                .shards
                .iter()
                .all(|r| r.iter().any(has))
            {
                return Err(e);
            }
        }
        // the version is announced to readers only after the replicas have received it
        self.catalog.publish_version(&self.table, version)?;
        for n in &self.nodes {
            if let Err(e) = n.release_before(version) {
                log!(Module::Repl, Level::Warn, "files of old versions are left"; table = &self.table, node = n.id, error = &e.to_string());
            }
        }
        total.version = version;
        Ok(total)
    }

    pub fn write(&self, batch: &Batch) -> Result<ReplicationStats> {
        let txn = self.primary.begin();
        txn.stage(batch)?;
        let turn = self.turn()?;
        txn.commit()?;
        self.publish(&turn)
    }
    pub fn delete(&self, pred: &Pred) -> Result<u64> {
        let turn = self.turn()?;
        let n = self.primary.delete(pred)?;
        self.publish(&turn)?;
        Ok(n)
    }
    pub fn compact_all(&self) -> Result<ReplicationStats> {
        let turn = self.turn()?;
        self.primary.compact_all()?;
        self.publish(&turn)
    }

    /// "Shut down" a node: the failure detector stops considering it alive.
    pub fn kill(&self, node: NodeId) {
        self.detector.mark_down(node);
    }
    /// Return a node to service: it catches up on what it missed and serves reads again.
    pub fn revive(&self, node: NodeId) -> Result<ReplicationStats> {
        self.detector.mark_up(node);
        let n = self
            .nodes
            .iter()
            .find(|n| n.id == node)
            .ok_or_else(|| Error::NotFound(format!("node {node}")))?;
        self.sync_node(n)
    }

    /// Segments for a query: for each shard — the first live replica with the published version.
    /// Also returns which node served each shard.
    pub fn route(&self) -> Result<(Vec<SegmentView>, Vec<NodeId>)> {
        let mut version = self.catalog.table_version(&self.table)?;
        loop {
            let routed = self.route_at(version);
            // (a version may have been published since the catalog was asked, and the nodes let go of this one)
            let now = self.catalog.table_version(&self.table)?;
            if routed.is_ok() || now == version {
                return routed;
            }
            version = now;
        }
    }

    fn route_at(&self, version: u64) -> Result<(Vec<SegmentView>, Vec<NodeId>)> {
        let placement = self.catalog.placement(&self.table)?;
        let mut segs = Vec::new();
        let mut served = Vec::with_capacity(placement.shards.len());
        for (shard, replicas) in placement.shards.iter().enumerate() {
            let mut found = false;
            for id in replicas {
                if !self.detector.is_alive(*id) {
                    continue;
                }
                let Some(node) = self.nodes.iter().find(|n| n.id == *id) else {
                    continue;
                };
                // (a lagging replica does not take part in reads)
                let Some(snap) = node.at(version) else { continue };
                segs.extend(snap.segments(Some(&[shard as u32]))?);
                served.push(*id);
                found = true;
                break;
            }
            if !found {
                return Err(Error::Unavailable(format!(
                    "shard {shard} of table '{}': no live replica at version {version}",
                    self.table
                )));
            }
        }
        Ok((segs, served))
    }

    pub fn topn(&self, q: &TopNQuery) -> Result<TopNResult> {
        let (segs, _) = self.route()?;
        exec_topn(&self.ctx, &self.schema, &segs, q)
    }
    pub fn agg(&self, q: &AggQuery) -> Result<AggResult> {
        let (segs, _) = self.route()?;
        exec_agg(&self.ctx, &self.schema, &segs, q)
    }
    pub fn primary_storage(&self) -> &Arc<dyn Storage> {
        &self.primary_storage
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn round_robin_placement() {
        let p = RoundRobinPlacement.place(&[10, 11, 12], 4, 1).unwrap();
        assert_eq!(p.shards, vec![vec![10, 11], vec![11, 12], vec![12, 10], vec![10, 11]]);
        assert!(
            RoundRobinPlacement.place(&[1, 2], 4, 2).is_err(),
            "more replicas than nodes"
        );
        assert!(RoundRobinPlacement.place(&[], 1, 0).is_err());
        let d = ManualFailureDetector::default();
        assert!(d.is_alive(3));
        d.mark_down(3);
        assert!(!d.is_alive(3));
        d.mark_up(3);
        assert!(d.is_alive(3));
        let c = MemCatalog::new(vec![1, 2]);
        assert!(c.table_version("t").is_err());
        c.publish_version("t", 7).unwrap();
        assert_eq!(c.table_version("t").unwrap(), 7);
        assert_eq!(c.nodes(), vec![1, 2]);
    }
}
