//! The settings of an index that Elasticsearch 9.5.7 has: which there are, which of them may be changed after the index is
//! made, and what they take. What a request sets is checked here, before it is stored; what is stored already is read by
//! [`crate::mapping::Settings`], which refuses nothing.
use crate::btree::BTreeMap;
use crate::error::{EsError, EsResult};
use serde_json::{Map, Value as J};
use std::time::Duration;

/// Name (after `index.`), then whether it may be changed (`d` at any time, `s` on a closed index, `f` never, `p`: it is
/// not for users), then what it takes (`b` true or false, `t` a time, `z` a size, `n` a number, `r` a range of replicas, `e` one of a list, `w`
/// anything), then the least value, `f` for a number with a fraction, or the list. Taken from the answers of
/// Elasticsearch to each of them.
const KNOWN: &str = "\
allocation.existing_shards_allocator p;\
allocation.max_retries dn 0;\
analyze.max_char_count dn 1;\
analyze.max_token_count dn 1;\
auto_expand_replicas dr;\
blocks.metadata db;\
blocks.read db;\
blocks.read_only db;\
blocks.read_only_allow_delete db;\
blocks.write db;\
bloom_filter_for_id_field.enabled db;\
codec se default,best_compression,legacy_default,legacy_best_compression,lucene_default;\
compound_format dz;\
data_path sw;\
default_pipeline dw;\
dense_vector.experimental_features fb;\
dense_vector.hnsw_enable_early_termination db;\
dense_vector.hnsw_filter_heuristic dw;\
dense_vector.post_filter_selectivity_threshold p;\
dimensions p;\
dimensions_tsid_strategy_enabled fb;\
disable_sequence_numbers fb;\
dlm.frozen.created p;\
downsample.interval p;\
downsample.origin.name p;\
downsample.origin.uuid p;\
downsample.sampling_method p;\
downsample.source.name p;\
downsample.source.uuid p;\
downsample.status p;\
esql.stored_fields_sequential_proportion dn 0;\
failure_store.version sn;\
fast_refresh fb;\
fielddata.cache sw;\
final_pipeline dw;\
flush_after_merge dz;\
force_memory_term_dictionary sb;\
format fn;\
gc_deletes dt -1;\
hidden db;\
highlight.max_analyzed_offset dn 1;\
highlight.weight_matches_mode.enabled db;\
indexing.slowlog.include.user db;\
indexing.slowlog.reformat db;\
indexing.slowlog.source db;\
indexing.slowlog.threshold.index.debug dt -1;\
indexing.slowlog.threshold.index.info dt -1;\
indexing.slowlog.threshold.index.trace dt -1;\
indexing.slowlog.threshold.index.warn dt -1;\
lifecycle.indexing_complete db;\
lifecycle.name dw;\
lifecycle.origination_date dn -1;\
lifecycle.parse_origination_date db;\
lifecycle.prefer_ilm db;\
lifecycle.rollover_alias dw;\
lifecycle.skip db;\
lifecycle.step.wait_time_threshold dt;\
load_fixed_bitset_filters_eagerly sb;\
logsdb.add_host_name_field p;\
logsdb.default_sort_on_message_template fb;\
logsdb.route_on_sort_fields fb;\
logsdb.sort_on_host_name p;\
logsdb.sort_on_message_template p;\
look_ahead_time dt;\
look_back_time dt;\
mapping.array_objects.limit dn 1;\
mapping.coerce sb;\
mapping.depth.limit dn 1;\
mapping.dimension_fields.limit dn 0;\
mapping.doc_values.multi_value fb;\
mapping.doc_values.nullability fb;\
mapping.dynamic_strings.auto_text db;\
mapping.exclude_source_vectors fb;\
mapping.field_name_length.ignore_dynamic_beyond_limit db;\
mapping.field_name_length.limit dn 1;\
mapping.flattened.store_root_doc_values fb;\
mapping.ignore_above sn 0;\
mapping.ignore_malformed sb;\
mapping.index_disabled_by_default fb;\
mapping.nested_fields.limit dn 0;\
mapping.nested_objects.limit dn 0;\
mapping.nested_parents.limit dn 0;\
mapping.pattern_text.disable_templating p;\
mapping.semantic_text.use_legacy_format p;\
mapping.source.mode fw;\
mapping.synthetic_id fb;\
mapping.synthetic_source.skip_ignored_source_read db;\
mapping.synthetic_source.skip_ignored_source_write db;\
mapping.synthetic_source_keep sw;\
mapping.total_fields.ignore_dynamic_beyond_limit db;\
mapping.total_fields.limit dn 0;\
mapping.use_columnar_id_mode_by_default fb;\
mapping.use_doc_values_skipper fb;\
max_docvalue_fields_search dn 0;\
max_inner_result_window dn 1;\
max_ngram_diff dn 1;\
max_refresh_listeners dn 0;\
max_regex_length dn 1;\
max_rescore_window dn 1;\
max_result_window dn 1;\
max_script_fields dn 0;\
max_shingle_diff dn 0;\
max_slices_per_scroll dn 1;\
max_terms_count dn 1;\
merge.intra_merge_parallelism_enabled db;\
merge.policy.deletes_pct_allowed dn 5 f;\
merge.policy.expunge_deletes_allowed dn 0 f;\
merge.policy.floor_segment dz;\
merge.policy.max_merge_at_once dn;\
merge.policy.max_merge_at_once_explicit dn;\
merge.policy.max_merged_segment dz;\
merge.policy.merge_factor dn;\
merge.policy.segments_per_tier dn 2 f;\
merge.policy.type dw;\
merge.scheduler.auto_throttle db;\
merge.scheduler.max_merge_count dn 1;\
merge.scheduler.max_thread_count dn 1;\
mode fw;\
number_of_replicas dn 0;\
number_of_routing_shards sn 1;\
number_of_shards fn 1;\
override_write_load_forecast dn 0 f;\
percolator.map_unmapped_fields_as_text sb;\
priority dn 0;\
queries.cache.enabled sb;\
query.default_field dw;\
query.parse.allow_unmapped_fields sb;\
query_string.lenient sb;\
recovery.type sw;\
recovery.use_synthetic_source fb;\
refresh_interval dt -1;\
requests.cache.enable db;\
rollup.source.name p;\
rollup.source.uuid p;\
routing.allocation.disk.watermark.ignore p;\
routing.allocation.enable de all,primaries,new_primaries,none;\
routing.allocation.include._tier_preference dw;\
routing.allocation.total_shards_per_node dn -1;\
routing.rebalance.enable de all,primaries,replicas,none;\
routing_partition_size fn 1;\
routing_path fw;\
search.idle.after dt 0;\
search.slowlog.include.user db;\
search.slowlog.threshold.fetch.debug dt -1;\
search.slowlog.threshold.fetch.info dt -1;\
search.slowlog.threshold.fetch.trace dt -1;\
search.slowlog.threshold.fetch.warn dt -1;\
search.slowlog.threshold.query.debug dt -1;\
search.slowlog.threshold.query.info dt -1;\
search.slowlog.threshold.query.trace dt -1;\
search.slowlog.threshold.query.warn dt -1;\
semantic_text.default_inference_id fw;\
seq_no.index_options fw;\
shard.check_on_startup se true,false,checksum;\
shard_limit.group p;\
slice.enabled fb;\
soft_deletes.enabled fb;\
soft_deletes.retention.operations dn 0;\
soft_deletes.retention_lease.period dt 0;\
sort.field fw;\
sort.missing fx _first,_last;\
sort.mode fe min,max;\
sort.order fe asc,desc;\
source_only p;\
store.fs.directio_async_prefetch_limit sn 0;\
store.fs.fs_lock sw;\
store.preload sw;\
store.snapshot.blob_cache.metadata_files.max_length sz;\
store.snapshot.cache.enabled sb;\
store.snapshot.cache.excluded_file_types sw;\
store.snapshot.cache.prewarm.enabled sb;\
store.snapshot.delete_searchable_snapshot p;\
store.snapshot.index_name p;\
store.snapshot.index_uuid p;\
store.snapshot.partial p;\
store.snapshot.repository_name p;\
store.snapshot.repository_uuid p;\
store.snapshot.snapshot_name p;\
store.snapshot.snapshot_uuid p;\
store.snapshot.uncached_chunk_size sz;\
store.stats_refresh_interval st -1;\
store.type se fs,niofs,mmapfs,hybridfs,simplefs;\
synthetic_id.bloom_filter.high_bits_per_doc fn;\
synthetic_id.bloom_filter.large_segment_min_docs fn;\
synthetic_id.bloom_filter.low_bits_per_doc fn;\
synthetic_id.bloom_filter.max_size fz;\
synthetic_id.bloom_filter.num_hash_functions fn;\
synthetic_id.bloom_filter.optimized_merge fb;\
synthetic_id.bloom_filter.small_segment_max_docs fn;\
time_series.end_time dw;\
time_series.es87tsdb_codec.enabled fb;\
time_series.es95_codec.enabled fb;\
time_series.start_time fw;\
time_series.temporality_field fw;\
top_metrics_max_size dn 1;\
translog.durability de request,async;\
translog.flush_threshold_age dt;\
translog.flush_threshold_size dz;\
translog.generation_threshold_size dz;\
translog.retention.age dt;\
translog.retention.size dz;\
translog.sync_interval dt;\
unassigned.node_left.delayed_timeout dt 0;\
use_legacy_postings_format fb;\
use_time_series_doc_values_format fb;\
use_time_series_doc_values_format_large_binary_block_size fb;\
use_time_series_doc_values_format_large_block_size fb;\
verified_before_close p;\
verified_read_only p;\
version.compatibility p;\
version.created p;\
warmer.enabled db;\
write.wait_for_active_shards dn 0;\
xpack.ccr.following_index p;\
xpack.version sw;\
xpack.watcher.template.version sw";

/// Groups with names of the user in them.
const GROUPS: [(&str, u8); 5] = [
    ("analysis.", b's'),
    ("similarity.", b's'),
    ("routing.allocation.include.", b'd'),
    ("routing.allocation.exclude.", b'd'),
    ("routing.allocation.require.", b'd'),
];

struct Known {
    change: u8,
    takes: u8,
    more: Vec<&'static str>,
}

fn known(name: &str) -> Option<Known> {
    let name = name.strip_prefix("index.")?;
    for line in KNOWN.split(';') {
        let mut words = line.split(' ');
        if words.next() != Some(name) {
            continue;
        }
        let kind = words.next().unwrap_or("").as_bytes();
        return Some(Known {
            change: *kind.first()?,
            takes: kind.get(1).copied().unwrap_or(b'w'),
            more: words.collect(),
        });
    }
    let (_, change) = GROUPS
        .iter()
        .find(|(g, _)| name.strip_prefix(g).is_some_and(|n| !n.is_empty()))?;
    Some(Known {
        change: *change,
        takes: b'w',
        more: Vec::new(),
    })
}

/// Whether there are settings of an index whose name, after `index.`, begins with this part.
pub(crate) fn is_group(part: &str) -> bool {
    let first = |name: &'static str| name.split(['.', ' ']).next();
    let all = KNOWN.split(';').chain(GROUPS.iter().map(|(g, _)| *g));
    all.filter_map(first).any(|g| g == part)
}

/// Whether the setting of an index that is open can be changed; one that is not known can be removed.
pub(crate) fn may_change(name: &str) -> bool {
    !name.starts_with("index.analysis") && known(name).is_none_or(|k| k.change == b'd')
}

fn unknown(name: &str) -> EsError {
    let all: Vec<String> = KNOWN
        .split(';')
        .filter_map(|l| l.split(' ').next().map(|n| format!("index.{n}")))
        .collect();
    let all: Vec<&str> = all.iter().map(String::as_str).collect();
    let hint = match crate::query::did_you_mean_above(name, &all, 0.7) {
        h if h.is_empty() => " please check that any required plugins are installed, or check the breaking changes documentation for removed settings".into(),
        h => h,
    };
    EsError::illegal(format!("unknown setting [{name}]{hint}"))
}

/// A time as the settings take it: `None` is `-1`.
pub fn time(name: &str, text: &str) -> EsResult<Option<Duration>> {
    let bad = |why: &str| {
        EsError::illegal(format!(
            "failed to parse setting [{name}] with value [{text}] as a time value: {why}"
        ))
    };
    let t = text.trim().to_ascii_lowercase();
    if t.strip_prefix('-')
        .and_then(|n| n.strip_suffix('1'))
        .is_some_and(|z| z.bytes().all(|c| c == b'0'))
    {
        return Ok(None);
    }
    if !t.is_empty() && t.bytes().all(|c| c == b'0') {
        return Ok(Some(Duration::ZERO));
    }
    // (in nanoseconds; the longer names first)
    let units: [(&str, u64); 7] = [
        ("nanos", 1),
        ("micros", 1_000),
        ("ms", 1_000_000),
        ("s", 1_000_000_000),
        ("m", 60_000_000_000),
        ("h", 3_600_000_000_000),
        ("d", 86_400_000_000_000),
    ];
    let of = units.iter().find_map(|(u, n)| Some((t.strip_suffix(u)?.trim(), *n)));
    let (number, unit) = of.ok_or_else(|| bad("unit is missing or unrecognized"))?;
    match number.parse::<i64>() {
        Ok(n) if n < 0 => Err(bad("negative durations are not supported")),
        Ok(n) => {
            let n = n as u128 * unit as u128;
            Ok(Some(Duration::new(
                u64::try_from(n / 1_000_000_000).unwrap_or(u64::MAX),
                (n % 1_000_000_000) as u32,
            )))
        }
        Err(_) if number.parse::<f64>().is_ok() => Err(EsError::illegal(format!(
            "failed to parse [{text}], fractional time values are not supported"
        ))),
        // (`soon` ends with no unit, `x5s` with one)
        Err(_) => Err(bad("unit is missing or unrecognized")),
    }
}

fn is_size(text: &str) -> bool {
    let t = text.trim().to_ascii_lowercase();
    if matches!(t.as_str(), "-1" | "0") {
        return true;
    }
    let units = ["kb", "mb", "gb", "tb", "pb", "k", "m", "g", "t", "p", "b"];
    let number = units.iter().find_map(|u| t.strip_suffix(u));
    number.is_some_and(|n| n.trim().parse::<f64>().is_ok_and(|n| n >= 0.0))
}

/// Whether `value` is one the setting takes.
fn check_value(name: &str, value: &J, known: &Known) -> EsResult<()> {
    let word = |v: &J| v.as_str().map_or_else(|| v.to_string(), String::from);
    // (the settings of the order of the rows are lists. To the others a list is a text, which is none of their values)
    let lists = name.starts_with("index.sort.") || !matches!(known.takes, b'b' | b't' | b'z' | b'n' | b'e' | b'r');
    let (one, text);
    let list = match value {
        J::Null => return Ok(()),
        J::Array(a) if lists => a.as_slice(),
        J::Array(a) => {
            text = J::String(format!("[{}]", a.iter().map(word).collect::<Vec<_>>().join(", ")));
            std::slice::from_ref(&text)
        }
        // (or one text with commas)
        J::String(s) if lists && known.takes == b'e' => {
            one = s.split(',').map(|s| J::from(s.trim())).collect::<Vec<_>>();
            one.as_slice()
        }
        one => std::slice::from_ref(one),
    };
    for v in list {
        let text = word(v);
        let bad = |why: &str| {
            Err(EsError::illegal(format!(
                "Failed to parse value [{text}] for setting [{name}]{why}"
            )))
        };
        match known.takes {
            b'b' if !matches!(text.as_str(), "true" | "false") => {
                return Err(EsError::illegal(format!(
                    "Failed to parse value [{text}] as only [true] or [false] are allowed."
                )))
            }
            b't' => {
                let t = time(name, &text)?;
                if t.is_none() && known.more.first() == Some(&"0") {
                    return bad(", must be >= [0ms]");
                }
                if name.ends_with("translog.sync_interval") && t.is_none_or(|t| t < Duration::from_millis(100)) {
                    return bad(", must be >= [100ms]");
                }
            }
            b'z' if !is_size(&text) => {
                return Err(EsError::illegal(format!(
                    "failed to parse setting [{name}] with value [{text}] as a size in bytes: unit is missing or unrecognized"
                )))
            }
            b'n' => {
                let least = known.more.iter().find_map(|m| m.parse::<f64>().ok());
                let whole = !known.more.contains(&"f");
                let n = match text.parse::<f64>() {
                    Ok(n) if n.is_finite() && !(whole && text.parse::<i64>().is_err()) => n,
                    _ => return bad(""),
                };
                if let Some(least) = least.filter(|l| n < *l) {
                    return bad(&format!(" must be >= {least}"));
                }
            }
            // (as it is written)
            b'x' if !known.more.iter().any(|m| m.split(',').any(|a| a == text)) => {
                return Err(EsError::illegal(format!(
                    "Illegal missing value:[{text}], must be one of [_last, _first]"
                )))
            }
            b'r' => {
                crate::expandrep::range(&text)?;
            }
            b'e' => {
                let all = known.more.first().copied().unwrap_or("");
                if !all.split(',').any(|a| a.eq_ignore_ascii_case(text.trim())) {
                    return Err(EsError::illegal(format!(
                        "unknown value for [{name}] must be one of [{}] but was: {text}",
                        all.replace(',', ", ")
                    )));
                }
            }
            _ => {}
        }
    }
    Ok(())
}

/// The settings by their whole names, those of the analysis as one object under `index.analysis`.
fn by_name(settings: &J) -> BTreeMap<String, J> {
    let mut flat = BTreeMap::new();
    crate::mapping::flatten_settings("", settings, &mut flat);
    flat
}

/// The settings of a definition (an index, a template) as a request gives them, checked; analysis settings with dotted
/// names (`index.analysis.analyzer.a.type`) are put into one object, as they are kept.
pub fn new(settings: &mut J) -> EsResult<()> {
    // (the order of the rows is read in small letters)
    for (name, value) in settings.as_object_mut().into_iter().flatten() {
        small_orders(name, value);
    }
    let mut flat = by_name(settings);
    // (the analysis settings have names of their own, which the analysis checks)
    for (name, value) in flat.iter().filter(|(n, _)| *n != "index.analysis") {
        let k = known(name).ok_or_else(|| unknown(name))?;
        if k.change == b'p' {
            return Err(EsError::new(
                400,
                "validation_exception",
                format!("Validation Failed: 1: private index setting [{name}] can not be set explicitly;"),
            ));
        }
        check_value(name, value, &k)?;
        check_similarity(name, value)?;
    }
    if !flat.keys().any(|k| k.starts_with("index.analysis")) {
        return Ok(());
    }
    gather_analysis(&mut flat)?;
    let analysis = flat.get_mut("index.analysis");
    let normalizers = analysis
        .and_then(|a| a.get_mut("normalizer"))
        .and_then(|n| n.as_object_mut());
    for (name, def) in normalizers.into_iter().flatten() {
        normalizer(name, def)?;
    }
    // (`snowball` has two names for its language. It is written down here: indices of before this keep their words)
    let filters = flat.get_mut("index.analysis").and_then(|a| a.get_mut("filter"));
    for (_, def) in filters.and_then(J::as_object_mut).into_iter().flatten() {
        let named = def
            .get("name")
            .and_then(J::as_str)
            .filter(|_| def.get("type").and_then(J::as_str) == Some("snowball"));
        if let Some(language) = named.filter(|_| def.get("language").is_none()) {
            let mut c = language.chars();
            let language: String = c.next().into_iter().flat_map(char::to_uppercase).chain(c).collect();
            def["language"] = J::String(language);
        }
    }
    *settings = J::Object(flat.into_iter().collect());
    Ok(())
}

/// Writes the values of `index.sort.order` in small letters, however the names above it are written.
fn small_orders(name: &str, value: &mut J) {
    if name == "order" || name.ends_with("sort.order") {
        let small = |v: &mut J| {
            if let J::String(s) = v {
                s.make_ascii_lowercase();
            }
        };
        match value {
            J::Array(l) => l.iter_mut().for_each(small),
            one => small(one),
        }
    } else if matches!(name, "index" | "sort" | "index.sort") {
        for (k, v) in value.as_object_mut().into_iter().flatten() {
            small_orders(k, v);
        }
    }
}

/// Puts the analysis settings with dotted names (`index.analysis.analyzer.a.type`) into the object of the others.
pub fn gather_analysis(flat: &mut BTreeMap<String, J>) -> EsResult<()> {
    let dotted: Vec<String> = flat
        .keys()
        .filter(|k| k.starts_with("index.analysis."))
        .cloned()
        .collect();
    if dotted.is_empty() {
        return Ok(());
    }
    let mut analysis = match flat.remove("index.analysis") {
        Some(a @ J::Object(_)) => a,
        _ => J::Object(Map::new()),
    };
    for name in dotted {
        let value = flat.remove(&name).unwrap_or(J::Null);
        if !value.is_null() {
            put_analysis(&mut analysis, &name["index.analysis.".len()..], value)?;
        }
    }
    flat.insert("index.analysis".into(), analysis);
    Ok(())
}

/// Checks a normalizer, and writes it down as a list of filters.
fn normalizer(name: &str, def: &mut J) -> EsResult<()> {
    let Some(o) = def.as_object_mut() else { return Ok(()) };
    match o.get("type").and_then(|t| t.as_str()) {
        Some("lowercase") => {
            o.insert("filter".into(), serde_json::json!(["lowercase"]));
        }
        None | Some("custom") => {}
        Some(t) => return Err(EsError::illegal(format!("Unknown normalizer type [{t}] for [{name}]"))),
    }
    if o.contains_key("tokenizer") {
        return Err(EsError::illegal(format!(
            "Custom normalizer [{name}] cannot configure a tokenizer"
        )));
    }
    let none = |v: &J| v.is_null() || v.as_array().is_some_and(|a| a.is_empty()) || v.as_str() == Some("");
    if o.get("char_filter").is_some_and(|c| !none(c)) {
        return Err(EsError::unsupported(format!(
            "[char_filter] of the normalizer [{name}]"
        )));
    }
    if let Some(J::String(names)) = o.get("filter") {
        let list: Vec<J> = names.split(',').map(|n| n.trim().into()).collect();
        o.insert("filter".into(), J::Array(list));
    }
    Ok(())
}

/// Puts the option `path` (`analyzer.NAME.type`) into the analysis settings.
fn put_analysis(analysis: &mut J, path: &str, value: J) -> EsResult<()> {
    let mut at = analysis;
    let mut parts = path.splitn(20, '.').peekable();
    while let Some(p) = parts.next() {
        let J::Object(o) = at else {
            return Err(EsError::illegal(format!(
                "setting [index.analysis.{path}] is inside of one that has a value"
            )));
        };
        let slot = o.entry(p.to_string()).or_insert_with(|| J::Object(Map::new()));
        if parts.peek().is_none() {
            *slot = value;
            return Ok(());
        }
        at = slot;
    }
    Ok(())
}

/// Scores are those of BM25 with its default parameters: another similarity would be taken and not applied.
fn check_similarity(name: &str, value: &J) -> EsResult<()> {
    let Some(rest) = name.strip_prefix("index.similarity.") else {
        return Ok(());
    };
    let text = value.as_str().map_or_else(|| value.to_string(), String::from);
    let fine = match rest.rsplit('.').next() {
        Some("type") => text == "BM25",
        Some("k1") => text.parse() == Ok(1.2),
        Some("b") => text.parse() == Ok(0.75),
        Some("discount_overlaps") => text == "true",
        _ => false,
    };
    if fine || value.is_null() {
        return Ok(());
    }
    Err(EsError::unsupported(format!(
        "the setting [{name}] with the value [{text}]"
    )))
}

/// What a settings request changes in which of the indices: all of it in all of them, or with `preserve_existing` only
/// what an index has no value of.
pub(crate) fn to_change(
    req: &crate::http::Request,
    settings: &J,
    indices: &[rdb_common::sync::Arc<crate::index::Index>],
) -> EsResult<Vec<(J, Vec<rdb_common::sync::Arc<crate::index::Index>>)>> {
    if !req.flag("preserve_existing") {
        return Ok(vec![(settings.clone(), indices.to_vec())]);
    }
    let flat = by_name(settings);
    let mut out: Vec<(J, Vec<_>)> = Vec::new();
    for i in indices {
        let now = i.settings.read().map_err(|_| EsError::illegal("settings"))?.clone();
        // (every index has a number of replicas; a removal has nothing to remove or must not)
        let missing = |(k, v): &(&String, &J)| {
            !v.is_null() && k.as_str() != "index.number_of_replicas" && now.raw.get(k.as_str()).is_none()
        };
        let new: serde_json::Map<String, J> = flat
            .iter()
            .filter(missing)
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        let new = J::Object(new);
        match out.iter_mut().find(|(of, _)| *of == new) {
            Some((_, l)) => l.push(i.clone()),
            None => out.push((new, vec![i.clone()])),
        }
    }
    out.retain(|(new, _)| new.as_object().is_some_and(|o| !o.is_empty()));
    Ok(out)
}

/// Checks a change of the settings of these indices. `reopen`: as if they were closed for it.
pub fn change(settings: &J, reopen: bool, indices: &[rdb_common::sync::Arc<crate::index::Index>]) -> EsResult<()> {
    let flat = by_name(settings);
    let all_closed = !indices.is_empty() && indices.iter().all(|i| i.is_closed());
    let reopen = reopen || all_closed;
    let removes = |name: &str, value: &J| value.is_null() && (name.contains('*') || name.starts_with("archived."));
    let (mut fixed, mut closed, mut all) = (Vec::new(), Vec::new(), Vec::new());
    for (name, value) in flat.iter().filter(|(n, v)| !removes(n, v)) {
        let k = match known(name) {
            Some(k) => k,
            None if name == "index.analysis" => known("index.analysis.x").ok_or_else(|| unknown(name))?,
            None => return Err(unknown(name)),
        };
        match k.change {
            b'p' => {
                return Err(EsError::illegal(format!(
                    "can not update private setting [{name}]; this setting is managed by Elasticsearch"
                )))
            }
            b'f' => {
                fixed.push(name.as_str());
                all.push(name.as_str())
            }
            b's' if !reopen => {
                closed.push(name.as_str());
                all.push(name.as_str())
            }
            b's' if name.starts_with("index.analysis") || name.starts_with("index.similarity") => {
                return Err(EsError::unsupported(format!(
                    "a change of [{name}] of an index that is there"
                )))
            }
            _ => check_value(name, value, &k)?,
        }
    }
    if fixed.is_empty() && closed.is_empty() {
        return Ok(());
    }
    if let (true, Some(name), Some(i)) = (all_closed, fixed.first(), indices.first()) {
        return Err(EsError::illegal(format!(
            "final {} setting [{name}], not updateable",
            i.name
        )));
    }
    let named = |l: &[&str]| format!("[{}]", l.join(", "));
    let of: Vec<String> = indices
        .iter()
        .filter(|i| !i.is_closed())
        .map(|i| format!("[{}/{}]", i.name, i.uuid))
        .collect();

    let advice = if fixed.is_empty() {
        "You can either resubmit the update with `?reopen=true`, or create a new index with the desired setting(s) and reindex your data. See https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-reindex".to_string()
    } else {
        format!("The setting(s) [{}] cannot be modified on an index once it is created. You will need to create a new index with the desired setting(s) and reindex your data. See https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-reindex", named(&fixed))
    };
    Err(EsError::illegal(format!(
        "Can't update non dynamic setting(s) [{}] for open indices [{}]. {advice}",
        named(&all),
        of.join(", ")
    )))
}

/// The body of a request that makes an index, its settings checked and as they are kept.
pub fn of_index(mut body: J) -> EsResult<J> {
    if let Some(s) = body.get_mut("settings") {
        new(s)?;
    }
    Ok(body)
}

/// The same for a template.
pub fn of_template(kind: crate::templates::Kind, name: &str, mut body: J) -> EsResult<J> {
    use crate::templates::Kind;
    let made = match kind {
        Kind::Legacy => Some(&mut body),
        _ => body.get_mut("template"),
    };
    if let Some(s) = made.and_then(|m| m.get_mut("settings")) {
        new(s).map_err(|e| match kind {
            Kind::Index if e.typ == "illegal_argument_exception" => EsError::new(
                400,
                "invalid_index_template_exception",
                format!(
                    "index_template [{name}] invalid, cause [Validation Failed: 1: {};]",
                    e.reason
                ),
            ),
            _ => e,
        })?;
    }
    Ok(body)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn times_are_read_as_elasticsearch_reads_them() {
        let t = |s: &str| time("index.refresh_interval", s).map_err(|e| e.reason);
        assert_eq!(t("30 s"), Ok(Some(Duration::from_secs(30))));
        assert_eq!(t(" 1S "), Ok(Some(Duration::from_secs(1))));
        assert_eq!(t("5ms"), Ok(Some(Duration::from_millis(5))));
        assert_eq!(t("10000000000d").map(|d| d.is_some()), Ok(true));
        assert_eq!(t("0"), Ok(Some(Duration::ZERO)));
        assert_eq!(t("-1"), Ok(None));
        for bad in ["30", "", "soon", "1w", "-2", "-5s", "1.5s", "true"] {
            assert!(t(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn settings_of_a_request() {
        let check = |v: J| {
            let mut v = v;
            new(&mut v).map(|_| v).map_err(|e| e.reason)
        };
        for good in [
            json!({"number_of_shards": 2, "index": {"refresh_interval": -1, "sort.field": ["a", "b"], "sort.order": ["asc", "desc"]}}),
            json!({"index.routing.allocation.require.box": "a", "index.merge.policy.segments_per_tier": 2.5}),
            json!({"index.translog.flush_threshold_size": "512mb", "index.codec": "best_compression", "index.hidden": "true"}),
            json!({"index.refresh_interval": null, "index.lifecycle.name": "p"}),
        ] {
            assert_eq!(check(good.clone()), Ok(good));
        }
        let why = |v: J| check(v).unwrap_err();
        assert!(why(json!({"refresh_intervall": "1s"})).ends_with("did you mean [index.refresh_interval]?"));
        assert!(why(json!({"foo": 1})).starts_with("unknown setting [index.foo] please check"));
        assert!(why(json!({"index.version.created": "1"})).contains("private index setting"));
        assert!(why(json!({"index.blocks.write": "yes"})).contains("as only [true] or [false]"));
        assert!(why(json!({"index.max_terms_count": 0})).ends_with("must be >= 1"));
        assert!(why(json!({"index.priority": "x"})).contains("Failed to parse value [x]"));
        assert!(why(json!({"index.sort.order": "up"})).contains("must be one of"));
        assert!(why(json!({"index.similarity.default.type": "boolean"})).contains("similarity"));
        // analysis settings, dotted or not
        let got = check(json!({
            "index.analysis.analyzer.my.type": "custom", "index.analysis.analyzer.my.tokenizer": "keyword",
            "analysis": {"filter": {"f.x": {"type": "lowercase"}}},
            "number_of_shards": 1
        }));
        assert_eq!(
            got.unwrap(),
            json!({"index.number_of_shards": 1, "index.analysis": {
                "analyzer": {"my": {"type": "custom", "tokenizer": "keyword"}}, "filter": {"f.x": {"type": "lowercase"}}}})
        );
        assert_eq!(
            check(json!({"analysis.analyzer": {"my": {"type": "simple"}}})).unwrap(),
            json!({"index.analysis": {"analyzer": {"my": {"type": "simple"}}}})
        );
    }
}
