//! Index mapping in the Elasticsearch style: field types, multi-fields, nested objects (dotted paths),
//! dynamic mapping and dynamic_templates. Every indexable field gets a core column number.
use crate::error::{EsError, EsResult};
use serde_json::{json, Map, Value as J};
use std::collections::BTreeMap;

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq)]
pub enum FType {
    Keyword {
        ignore_above: Option<usize>,
    },
    Text {
        analyzer: String,
        search_analyzer: Option<String>,
    },
    /// search_as_you_type: main field + subfields ._2gram, ._3gram, ._index_prefix (created as separate fields).
    SearchAsYouType {
        analyzer: String,
    },
    Long,
    Integer,
    Short,
    Byte,
    Double,
    Float,
    HalfFloat,
    Date {
        format: String,
    },
    Boolean,
    GeoPoint,
    GeoShape,
}

impl FType {
    pub fn name(&self) -> &'static str {
        match self {
            FType::Keyword { .. } => "keyword",
            FType::Text { .. } => "text",
            FType::SearchAsYouType { .. } => "search_as_you_type",
            FType::Long => "long",
            FType::Integer => "integer",
            FType::Short => "short",
            FType::Byte => "byte",
            FType::Double => "double",
            FType::Float => "float",
            FType::HalfFloat => "half_float",
            FType::Date { .. } => "date",
            FType::Boolean => "boolean",
            FType::GeoPoint => "geo_point",
            FType::GeoShape => "geo_shape",
        }
    }
    pub fn is_integer(&self) -> bool {
        matches!(
            self,
            FType::Long | FType::Integer | FType::Short | FType::Byte | FType::Date { .. } | FType::Boolean
        )
    }
    pub fn is_float(&self) -> bool {
        matches!(self, FType::Double | FType::Float | FType::HalfFloat)
    }
    pub fn is_numeric(&self) -> bool {
        self.is_integer() || self.is_float()
    }
    pub fn is_text(&self) -> bool {
        matches!(self, FType::Text { .. } | FType::SearchAsYouType { .. })
    }
}

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug)]
pub struct FieldDef {
    pub path: String,
    pub ty: FType,
    /// Core column (doc values). geo_point has two columns: `col` (lat) and `col + 1` (lon);
    /// geo_shape has four (min_lat, max_lat, min_lon, max_lon).
    pub col: u32,
    /// For a multi-field: path of the parent field (values are taken from it).
    pub source_path: String,
    /// For search_as_you_type subfields: shingle size (2, 3) or 0; 255 — the prefix field.
    pub shingle: u8,
    /// `index: false` from the mapping (kept for output; search over such fields is not restricted)
    #[allow(dead_code)]
    pub index: bool,
}

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, Default)]
pub struct Mapping {
    /// Flat list of fields by path.
    pub fields: BTreeMap<String, FieldDef>,
    /// Object paths (for `_mapping` and field lookup by pattern).
    pub objects: std::collections::BTreeSet<String>,
    pub dynamic: Dynamic,
    pub dynamic_templates: Vec<(String, J)>,
    next_col: u32,
}

#[derive(serde::Serialize, serde::Deserialize, Clone, Copy, Debug, Default, PartialEq)]
pub enum Dynamic {
    #[default]
    True,
    False,
    Strict,
}

fn date_format(v: &J) -> String {
    v.get("format")
        .and_then(|f| f.as_str())
        .unwrap_or("strict_date_optional_time||epoch_millis")
        .to_string()
}

impl Mapping {
    pub fn new() -> Self {
        Mapping {
            next_col: 1,
            ..Default::default()
        } // column 0 — _id
    }

    /// Add fields that are missing (order — by columns of `other`), allocating columns here. Deterministic:
    /// this is how the master merges dynamic fields from different primary copies into a single cluster mapping.
    pub fn merge_new_fields(&mut self, other: &Mapping) -> bool {
        let mut add: Vec<&FieldDef> = other
            .fields
            .values()
            .filter(|f| !self.fields.contains_key(&f.path))
            .collect();
        add.sort_by_key(|f| f.col);
        let changed = !add.is_empty() || other.objects.iter().any(|o| !self.objects.contains(o));
        for f in add {
            let mut d = f.clone();
            d.col = self.alloc(Self::cols_for(&d.ty));
            self.fields.insert(d.path.clone(), d);
        }
        for o in &other.objects {
            self.objects.insert(o.clone());
        }
        changed
    }

    fn alloc(&mut self, n: u32) -> u32 {
        let c = self.next_col;
        self.next_col += n;
        c
    }

    fn parse_type(path: &str, v: &J) -> EsResult<Option<FType>> {
        let t = v.get("type").and_then(|t| t.as_str()).unwrap_or("object");
        let analyzer = v
            .get("analyzer")
            .and_then(|a| a.as_str())
            .unwrap_or("standard")
            .to_string();
        Ok(Some(match t {
            "keyword" | "constant_keyword" | "wildcard" => FType::Keyword {
                ignore_above: v.get("ignore_above").and_then(|x| x.as_u64()).map(|x| x as usize),
            },
            "text" | "match_only_text" => FType::Text {
                analyzer,
                search_analyzer: v.get("search_analyzer").and_then(|a| a.as_str()).map(String::from),
            },
            "search_as_you_type" => FType::SearchAsYouType { analyzer },
            "long" | "unsigned_long" => FType::Long,
            "integer" => FType::Integer,
            "short" => FType::Short,
            "byte" => FType::Byte,
            "double" | "scaled_float" => FType::Double,
            "float" => FType::Float,
            "half_float" => FType::HalfFloat,
            "date" | "date_nanos" => FType::Date { format: date_format(v) },
            "boolean" => FType::Boolean,
            "geo_point" => FType::GeoPoint,
            "geo_shape" | "shape" => FType::GeoShape,
            "object" | "nested" | "flattened" => return Ok(None),
            other => {
                return Err(EsError::mapper_parsing(format!(
                    "No handler for type [{other}] declared on field [{path}]"
                )))
            }
        }))
    }

    fn cols_for(ty: &FType) -> u32 {
        match ty {
            FType::GeoPoint => 2,
            FType::GeoShape => 4,
            _ => 1,
        }
    }

    /// Add a field (or check an existing one). Redeclaring with a different type is an error, as in ES.
    fn add_field(&mut self, path: &str, ty: FType, source_path: &str, shingle: u8) -> EsResult<()> {
        if let Some(old) = self.fields.get(path) {
            if old.ty.name() != ty.name() {
                return Err(EsError::illegal(format!(
                    "mapper [{path}] cannot be changed from type [{}] to [{}]",
                    old.ty.name(),
                    ty.name()
                )));
            }
            return Ok(());
        }
        let col = self.alloc(Self::cols_for(&ty));
        self.fields.insert(
            path.to_string(),
            FieldDef {
                path: path.to_string(),
                ty,
                col,
                source_path: source_path.to_string(),
                shingle,
                index: true,
            },
        );
        Ok(())
    }

    /// Parse `properties` (recursively, with a prefix).
    pub fn merge_properties(&mut self, prefix: &str, props: &Map<String, J>) -> EsResult<()> {
        for (name, v) in props {
            let path = if prefix.is_empty() {
                name.clone()
            } else {
                format!("{prefix}.{name}")
            };
            if !v.is_object() {
                return Err(EsError::mapper_parsing(format!(
                    "Expected map for property [fields] on field [{name}] but got a class java.lang.String"
                )));
            }
            match Self::parse_type(&path, v)? {
                None => {
                    self.objects.insert(path.clone());
                    if let Some(p) = v.get("properties").and_then(|p| p.as_object()) {
                        self.merge_properties(&path, p)?;
                    }
                }
                Some(ty) => {
                    let sayt = matches!(ty, FType::SearchAsYouType { .. });
                    let analyzer = match &ty {
                        FType::SearchAsYouType { analyzer } => analyzer.clone(),
                        _ => String::new(),
                    };
                    self.add_field(&path, ty, &path, 0)?;
                    if sayt {
                        for (suffix, sh) in [("._2gram", 2u8), ("._3gram", 3), ("._index_prefix", 255)] {
                            self.add_field(
                                &format!("{path}{suffix}"),
                                FType::Text {
                                    analyzer: analyzer.clone(),
                                    search_analyzer: None,
                                },
                                &path,
                                sh,
                            )?;
                        }
                    }
                    if let Some(fs) = v.get("fields").and_then(|f| f.as_object()) {
                        for (sub, sv) in fs {
                            let sp = format!("{path}.{sub}");
                            if let Some(st) = Self::parse_type(&sp, sv)? {
                                self.add_field(&sp, st, &path, 0)?;
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    }

    pub fn from_json(m: &J) -> EsResult<Mapping> {
        let mut mp = Mapping::new();
        mp.update(m)?;
        Ok(mp)
    }

    pub fn update(&mut self, m: &J) -> EsResult<()> {
        if let Some(d) = m.get("dynamic") {
            self.dynamic = match d {
                J::Bool(false) => Dynamic::False,
                J::String(s) if s == "false" => Dynamic::False,
                J::String(s) if s == "strict" => Dynamic::Strict,
                _ => Dynamic::True,
            };
        }
        if let Some(t) = m.get("dynamic_templates").and_then(|t| t.as_array()) {
            for e in t {
                if let Some(o) = e.as_object() {
                    for (k, v) in o {
                        self.dynamic_templates.push((k.clone(), v.clone()));
                    }
                }
            }
        }
        if let Some(p) = m.get("properties").and_then(|p| p.as_object()) {
            self.merge_properties("", p)?;
        }
        Ok(())
    }

    /// Type for a new field from a document value (dynamic: true), taking dynamic_templates into account.
    pub fn dynamic_field(&mut self, path: &str, v: &J) -> EsResult<Option<()>> {
        match self.dynamic {
            Dynamic::False => return Ok(None),
            Dynamic::Strict => {
                let name = path.rsplit('.').next().unwrap_or(path);
                return Err(EsError::new(
                    400,
                    "strict_dynamic_mapping_exception",
                    format!("[{path}] dynamic introduction of [{name}] within [_doc] is not allowed"),
                ));
            }
            Dynamic::True => {}
        }
        let mtype = match v {
            J::String(_) => "string",
            J::Bool(_) => "boolean",
            J::Number(n) if n.is_f64() => "double",
            J::Number(_) => "long",
            J::Object(_) => "object",
            _ => return Ok(None),
        };
        let name = path.rsplit('.').next().unwrap_or(path);
        for (_, t) in self.dynamic_templates.clone() {
            let ok_type = t
                .get("match_mapping_type")
                .and_then(|x| x.as_str())
                .is_none_or(|x| x == "*" || x == mtype);
            let ok_name = t
                .get("match")
                .and_then(|x| x.as_str())
                .is_none_or(|p| crate::util::wildcard(p, name));
            let ok_path = t
                .get("path_match")
                .and_then(|x| x.as_str())
                .is_none_or(|p| crate::util::wildcard(p, path));
            let ok_un = t
                .get("unmatch")
                .and_then(|x| x.as_str())
                .is_none_or(|p| !crate::util::wildcard(p, name));
            if ok_type && ok_name && ok_path && ok_un {
                if let Some(m) = t.get("mapping") {
                    let mut m = m.clone();
                    if let Some(o) = m.as_object_mut() {
                        if o.get("type").and_then(|x| x.as_str()) == Some("{dynamic_type}") {
                            o.insert(
                                "type".into(),
                                J::String(if mtype == "string" {
                                    "keyword".into()
                                } else if mtype == "double" {
                                    "float".into()
                                } else {
                                    mtype.into()
                                }),
                            );
                        }
                    }
                    let mut props = Map::new();
                    props.insert(path.to_string(), m);
                    // the whole path as a single name: ancestor objects are already registered by the caller
                    self.merge_flat(path, props.get(path).cloned().unwrap_or(J::Null))?;
                    return Ok(Some(()));
                }
            }
        }
        match mtype {
            "string" => {
                // ES: text + a keyword subfield with ignore_above 256
                self.merge_flat(
                    path,
                    json!({"type": "text", "fields": {"keyword": {"type": "keyword", "ignore_above": 256}}}),
                )?;
            }
            "boolean" => self.merge_flat(path, json!({"type": "boolean"}))?,
            "double" => self.merge_flat(path, json!({"type": "float"}))?,
            "long" => self.merge_flat(path, json!({"type": "long"}))?,
            _ => {
                self.objects.insert(path.to_string());
            }
        }
        Ok(Some(()))
    }

    fn merge_flat(&mut self, path: &str, def: J) -> EsResult<()> {
        let (prefix, name) = match path.rsplit_once('.') {
            Some((p, n)) => (p, n),
            None => ("", path),
        };
        let mut props = Map::new();
        props.insert(name.to_string(), def);
        self.merge_properties(prefix, &props)
    }

    pub fn get(&self, path: &str) -> Option<&FieldDef> {
        self.fields.get(path)
    }

    /// Fields matching a pattern (`desc_*`, `metric_name._2gram`).
    pub fn matching(&self, pattern: &str) -> Vec<&FieldDef> {
        if !pattern.contains('*') {
            return self.fields.get(pattern).into_iter().collect();
        }
        self.fields
            .values()
            .filter(|f| crate::util::wildcard(pattern, &f.path))
            .collect()
    }

    /// Representation for GET _mapping (close to what ES stores).
    pub fn to_json(&self) -> J {
        let mut root = Map::new();
        let top: Vec<&FieldDef> = self.fields.values().filter(|f| f.source_path == f.path).collect();
        for f in top {
            let mut def = Map::new();
            def.insert("type".into(), J::String(f.ty.name().into()));
            match &f.ty {
                FType::Keyword { ignore_above: Some(n) } => {
                    def.insert("ignore_above".into(), json!(n));
                }
                FType::Text {
                    analyzer,
                    search_analyzer,
                } => {
                    if analyzer != "standard" {
                        def.insert("analyzer".into(), json!(analyzer));
                    }
                    if let Some(s) = search_analyzer {
                        def.insert("search_analyzer".into(), json!(s));
                    }
                }
                FType::SearchAsYouType { analyzer } if analyzer != "standard" => {
                    def.insert("analyzer".into(), json!(analyzer));
                }
                FType::Date { format } if format != "strict_date_optional_time||epoch_millis" => {
                    def.insert("format".into(), json!(format));
                }
                _ => {}
            }
            let subs: Vec<&FieldDef> = self
                .fields
                .values()
                .filter(|s| s.source_path == f.path && s.path != f.path && s.shingle == 0)
                .collect();
            if !subs.is_empty() {
                let mut fs = Map::new();
                for s in subs {
                    let mut sd = Map::new();
                    sd.insert("type".into(), J::String(s.ty.name().into()));
                    match &s.ty {
                        FType::Keyword { ignore_above: Some(n) } => {
                            sd.insert("ignore_above".into(), json!(n));
                        }
                        FType::Text { analyzer, .. } if analyzer != "standard" => {
                            sd.insert("analyzer".into(), json!(analyzer));
                        }
                        _ => {}
                    }
                    fs.insert(s.path[f.path.len() + 1..].to_string(), J::Object(sd));
                }
                def.insert("fields".into(), J::Object(fs));
            }
            insert_path(&mut root, &f.path, J::Object(def));
        }
        let mut m = Map::new();
        if self.dynamic != Dynamic::True {
            m.insert(
                "dynamic".into(),
                J::String(if self.dynamic == Dynamic::Strict {
                    "strict".into()
                } else {
                    "false".into()
                }),
            );
        }
        if !self.dynamic_templates.is_empty() {
            m.insert(
                "dynamic_templates".into(),
                J::Array(self.dynamic_templates.iter().map(|(k, v)| json!({ k: v })).collect()),
            );
        }
        if !root.is_empty() {
            m.insert("properties".into(), J::Object(root));
        }
        J::Object(m)
    }
}

fn insert_path(root: &mut Map<String, J>, path: &str, def: J) {
    match path.split_once('.') {
        None => {
            root.insert(path.to_string(), def);
        }
        Some((head, rest)) => {
            let e = root
                .entry(head.to_string())
                .or_insert_with(|| json!({"properties": {}}));
            if let Some(p) = e.as_object_mut().and_then(|o| {
                o.entry("properties").or_insert_with(|| J::Object(Map::new()));
                o.get_mut("properties")
            }) {
                if let Some(pm) = p.as_object_mut() {
                    insert_path(pm, rest, def);
                }
            }
        }
    }
}

/// Index settings that affect behavior.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug)]
pub struct Settings {
    pub shards: u32,
    pub replicas: u32,
    pub refresh_interval: Option<String>,
    pub max_result_window: usize,
    pub total_fields_limit: usize,
    /// index.sort.field / order
    pub sort: Vec<(String, bool)>,
    pub analysis: J,
    pub creation: String,
    pub uuid: String,
    pub raw: J,
    /// index.requests.cache.enable (true by default)
    #[serde(default = "default_true")]
    pub request_cache: bool,
}

fn default_true() -> bool {
    true
}

pub fn flatten_settings(prefix: &str, v: &J, out: &mut BTreeMap<String, J>) {
    match v {
        J::Object(o) => {
            for (k, x) in o {
                let p = if prefix.is_empty() {
                    k.clone()
                } else {
                    format!("{prefix}.{k}")
                };
                if p == "index.analysis" || p == "analysis" {
                    out.insert("index.analysis".into(), x.clone());
                    continue;
                }
                flatten_settings(&p, x, out);
            }
        }
        // no settings at all (an absent or null body)
        _ if prefix.is_empty() => {}
        _ => {
            let key = if prefix.starts_with("index.") {
                prefix.to_string()
            } else {
                format!("index.{prefix}")
            };
            out.insert(key, v.clone());
        }
    }
}

/// Flat dotted settings (`{"a.b": 1}`) as the nested object Elasticsearch prints (`{"a": {"b": 1}}`).
pub fn nest_settings<'a>(flat: impl IntoIterator<Item = (&'a String, &'a J)>) -> J {
    let mut root = Map::new();
    for (k, v) in flat {
        let mut cur = &mut root;
        let mut parts = k.split('.').peekable();
        while let Some(p) = parts.next() {
            if parts.peek().is_none() {
                cur.insert(p.to_string(), v.clone());
                break;
            }
            let next = cur.entry(p.to_string()).or_insert_with(|| json!({}));
            if !next.is_object() {
                *next = json!({});
            }
            let J::Object(m) = next else { break };
            cur = m;
        }
    }
    J::Object(root)
}

fn as_list(v: Option<&J>) -> Vec<String> {
    match v {
        Some(J::Array(a)) => a.iter().filter_map(|x| x.as_str().map(String::from)).collect(),
        Some(J::String(s)) => s.split(',').map(|x| x.trim().to_string()).collect(),
        _ => vec![],
    }
}

fn num(v: Option<&J>) -> Option<u64> {
    match v {
        Some(J::Number(n)) => n.as_u64(),
        Some(J::String(s)) => s.parse().ok(),
        _ => None,
    }
}

impl Settings {
    pub fn parse(v: &J, uuid: String, now_ms: u128) -> EsResult<Settings> {
        let mut flat = BTreeMap::new();
        flatten_settings("", v, &mut flat);
        let shards = num(flat.get("index.number_of_shards")).unwrap_or(1) as u32;
        if shards == 0 || shards > 1024 {
            return Err(EsError::illegal(format!(
                "Failed to parse value [{shards}] for setting [index.number_of_shards] must be >= 1"
            )));
        }
        let fields = as_list(flat.get("index.sort.field"));
        let orders = as_list(flat.get("index.sort.order"));
        let sort = fields
            .iter()
            .enumerate()
            .map(|(i, f)| (f.clone(), orders.get(i).map(|o| o == "desc").unwrap_or(false)))
            .collect();
        Ok(Settings {
            shards,
            replicas: num(flat.get("index.number_of_replicas")).unwrap_or(1) as u32,
            refresh_interval: flat
                .get("index.refresh_interval")
                .and_then(|x| x.as_str())
                .map(String::from),
            max_result_window: num(flat.get("index.max_result_window")).unwrap_or(10_000) as usize,
            total_fields_limit: num(flat.get("index.mapping.total_fields.limit")).unwrap_or(1000) as usize,
            sort,
            analysis: flat.get("index.analysis").cloned().unwrap_or(J::Null),
            creation: now_ms.to_string(),
            uuid,
            request_cache: !matches!(flat.get("index.requests.cache.enable"), Some(J::Bool(false)))
                && flat.get("index.requests.cache.enable").and_then(|x| x.as_str()) != Some("false"),
            raw: J::Object(flat.into_iter().collect()),
        })
    }

    /// Change dynamic settings (PUT _settings).
    pub fn update(&mut self, v: &J) -> EsResult<()> {
        let mut flat = BTreeMap::new();
        flatten_settings("", v, &mut flat);
        for (k, x) in &flat {
            match k.as_str() {
                "index.number_of_shards" => {
                    return Err(EsError::illegal(
                        "final index setting [index.number_of_shards], not updateable",
                    ))
                }
                "index.refresh_interval" => self.refresh_interval = x.as_str().map(String::from),
                "index.requests.cache.enable" => {
                    self.request_cache = !(x == &J::Bool(false) || x.as_str() == Some("false"))
                }
                "index.number_of_replicas" => self.replicas = num(Some(x)).unwrap_or(self.replicas as u64) as u32,
                "index.max_result_window" => self.max_result_window = num(Some(x)).unwrap_or(10_000) as usize,
                "index.mapping.total_fields.limit" => self.total_fields_limit = num(Some(x)).unwrap_or(1000) as usize,
                _ => {}
            }
            if let J::Object(raw) = &mut self.raw {
                if x.is_null() {
                    raw.remove(k);
                } else {
                    raw.insert(k.clone(), x.clone());
                }
            }
        }
        Ok(())
    }

    pub fn to_json(&self, name: &str) -> J {
        let mut idx: BTreeMap<String, J> = BTreeMap::new();
        if let J::Object(raw) = &self.raw {
            for (k, v) in raw {
                let key = k.strip_prefix("index.").unwrap_or(k);
                if key.is_empty() || key == "analysis" || key.starts_with("analysis.") {
                    continue;
                }
                idx.insert(
                    key.to_string(),
                    match v {
                        J::Number(n) => J::String(n.to_string()),
                        J::Bool(b) => J::String(b.to_string()),
                        J::Array(a) => J::Array(a.clone()),
                        other => other.clone(),
                    },
                );
            }
        }
        idx.insert("number_of_shards".into(), J::String(self.shards.to_string()));
        idx.insert("number_of_replicas".into(), J::String(self.replicas.to_string()));
        idx.insert("provided_name".into(), J::String(name.into()));
        idx.insert("creation_date".into(), J::String(self.creation.clone()));
        idx.insert("uuid".into(), J::String(self.uuid.clone()));
        idx.insert("version".into(), json!({"created": crate::VERSION_ID}));
        if !self.analysis.is_null() {
            idx.insert("analysis".into(), self.analysis.clone());
        }
        json!({ "index": nest_settings(&idx) })
    }
}
