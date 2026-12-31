//! `index.auto_expand_replicas`: the number of replicas follows the number of data nodes, within a range.

use rdb_common::sync::Arc;
use serde_json::{json, Value as J};

use crate::api::Server;
use crate::error::{EsError, EsResult};
use crate::index::Index;
use crate::mapping::Settings;

pub(crate) const SETTING: &str = "index.auto_expand_replicas";

/// The least and the most replicas of a value (`0-1`, `0-all`); `None` for `false`.
pub(crate) fn range(text: &str) -> EsResult<Option<(u32, u32)>> {
    if text == "false" {
        return Ok(None);
    }
    let dash = text.find('-');
    let bad = || {
        let at = dash.map_or(-1, |d| d as i64);
        EsError::illegal(format!(
            "failed to parse [{SETTING}] from value: [{text}] at index {at}"
        ))
    };
    let (min, max) = text.split_once('-').ok_or_else(bad)?;
    let min = min.parse::<u32>().ok().filter(|n| *n >> 31 == 0).ok_or_else(bad)?;
    let max: u32 = match max {
        "all" => u32::MAX,
        n => n.parse::<u32>().ok().filter(|n| *n >> 31 == 0).ok_or_else(bad)?,
    };
    if min > max {
        return Err(EsError::illegal(format!(
            "[{SETTING}] minReplicas must be =< maxReplicas but wasn't {min} > {max}"
        )));
    }
    Ok(Some((min, max)))
}

/// The replicas that an index with these settings has on so many data nodes; `None`: as many as it says.
pub(crate) fn wanted(s: &Settings, nodes: u32) -> Option<u32> {
    let text = crate::mapping::json_word(s.raw.get(SETTING)?);
    let (min, max) = range(&text).ok()??;
    Some(nodes.saturating_sub(1).clamp(min, max))
}

/// Gives those of the indices another number of replicas that should have one by now.
pub(crate) fn adjust(srv: &Server, list: &[Arc<Index>]) -> EsResult<()> {
    let nodes = srv.data_nodes();
    let mut by_number: crate::btree::BTreeMap<u32, Vec<Arc<Index>>> = Default::default();
    for i in list {
        let r = i
            .settings
            .read()
            .map_or(None, |s| wanted(&s, nodes).filter(|w| *w != s.replicas));
        if let Some(r) = r {
            by_number.entry(r).or_default().push(i.clone());
        }
    }
    let mut done = Ok(());
    for (r, list) in &by_number {
        let v: J = json!({ "index.number_of_replicas": r });
        done = done.and(srv.update_all_settings_shared(list, &v));
    }
    done
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn values() {
        assert_eq!(range("0-1").unwrap(), Some((0, 1)));
        assert_eq!(range("1-all").unwrap(), Some((1, u32::MAX)));
        assert_eq!(range("false").unwrap(), None);
        // (the texts of Elasticsearch 9.5.7)
        assert_eq!(
            range("x").unwrap_err().reason,
            "failed to parse [index.auto_expand_replicas] from value: [x] at index -1"
        );
        assert_eq!(
            range("1-0").unwrap_err().reason,
            "[index.auto_expand_replicas] minReplicas must be =< maxReplicas but wasn't 1 > 0"
        );
        let s = |v: &str| Settings::parse(&json!({ SETTING: v }), "u".into(), 0).unwrap();
        assert_eq!(wanted(&s("0-1"), 1), Some(0));
        assert_eq!(wanted(&s("0-1"), 3), Some(1));
        assert_eq!(wanted(&s("0-all"), 3), Some(2));
        assert_eq!(wanted(&s("2-all"), 1), Some(2));
        assert_eq!(wanted(&s("false"), 3), None);
    }
}
