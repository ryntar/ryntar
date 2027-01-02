//! Index mapping in the Elasticsearch style: field types, multi-fields, nested objects (dotted paths),
//! dynamic mapping and dynamic_templates. Every indexable field gets a core column number.
use crate::btree::BTreeMap;
use crate::error::{EsError, EsResult};
use serde_json::{json, Map, Value as J};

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
    /// IPv4/IPv6 address: a keyword column of fixed-width keys in address order (see `ip`)
    Ip,
    /// A software version: a keyword column of keys in version order (see `version`)
    Version,
    /// A range of numbers, dates or addresses: two columns, the inclusive bounds (see `ranges`)
    Range(crate::ranges::RangeKind),
    /// A vector: a column marking the documents that have one, the vectors in the segment's vector file
    /// (see `vectors`)
    DenseVector(crate::vectors::VecSpec),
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
            FType::Ip => "ip",
            FType::Version => "version",
            FType::Range(kind) => kind.name(),
            FType::DenseVector(_) => "dense_vector",
        }
    }
    /// Stored in a keyword (dictionary) column: keywords proper and `ip` keys.
    pub fn is_keyword_column(&self) -> bool {
        matches!(self, FType::Keyword { .. } | FType::Ip | FType::Version)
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

fn is_false(b: &bool) -> bool {
    !b
}

/// (What has its default is not written: there may be a hundred thousand of them, with little beside a path.)
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug)]
pub struct FieldDef {
    pub path: String,
    pub ty: FType,
    /// Core column (doc values). geo_point has two columns: `col` (lat) and `col + 1` (lon);
    /// geo_shape has four (min_lat, max_lat, min_lon, max_lon); a range field has two (lower and upper bound).
    pub col: u32,
    /// For a multi-field: path of the parent field (values are taken from it).
    pub source_path: String,
    /// For search_as_you_type subfields: shingle size (2, 3) or 0; 255 — the prefix field.
    pub shingle: u8,
    /// `index: false` from the mapping (kept for output; search over such fields is not restricted)
    pub index: bool,
    /// The type as declared when it is stored as another one (`scaled_float` as a double, `wildcard` as a
    /// keyword, ...): `_mapping` prints the declared name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub declared: Option<String>,
    /// Parameters that are printed back in `_mapping` as given.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub extra: BTreeMap<String, J>,
    /// `null_value`: what an explicit `null` is indexed as
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub null_value: Option<J>,
    /// `copy_to`: fields that also receive the values of this one
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub copy_to: Vec<String>,
    /// Source paths whose values are copied into this field (the other side of `copy_to`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub copy_from: Vec<String>,
    /// `ignore_malformed`: a value that does not parse is skipped (and the field listed in `_ignored`)
    #[serde(default, skip_serializing_if = "is_false")]
    pub ignore_malformed: bool,
    /// `normalizer` of a keyword field, by name, and the operations it stands for
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub normalizer: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub norm_ops: Vec<NormOp>,
    /// `norm_ops` as Lucene does them (indices of analysis version 2)
    #[serde(default, skip_serializing_if = "is_false")]
    pub norm_lucene: bool,
    /// `scaling_factor` of a `scaled_float`: values are rounded to a multiple of its reciprocal
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scaling: Option<f64>,
    /// `constant_keyword`: the value every document has
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub constant: Option<String>,
    /// `token_count`: the analyzer whose tokens are counted
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_count: Option<String>,
    /// A field alias: the path it stands for. The definition is a copy of the target's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alias_of: Option<String>,
    /// An internal field (a key of a `flattened` object): not printed, not matched by patterns.
    #[serde(default, skip_serializing_if = "is_false")]
    pub hidden: bool,
    /// The innermost `nested` object the field is in: its values are stored per nested object, in the table
    /// of that path (see `nested`), and not with the document.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nested: Option<String>,
    /// The enclosing levels that hold the values too (`include_in_parent`, `include_in_root`): paths of
    /// nested objects, the empty string for the document itself.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub also: Vec<String>,
    /// `coerce: false`, of the field or of the index: a number is neither written as a string nor rounded
    #[serde(default, skip_serializing_if = "is_false")]
    pub strict: bool,
    /// `index.mapping.ignore_above`, for a field without one of its own
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub above: Option<usize>,
    /// For a multi-field: what its parent gives it
    #[serde(default, skip_serializing_if = "Given::is_value")]
    pub given: Given,
}

/// What a field gives the fields within it.
#[derive(serde::Serialize, serde::Deserialize, Clone, Copy, Debug, Default, PartialEq)]
pub enum Given {
    /// its value
    #[default]
    Value,
    /// the geohash of the point; the point (lat, lon) that stands for a null
    Geohash { null: Option<(f64, f64)> },
    /// nothing: shapes, vectors and histograms (Elasticsearch takes the fields and leaves them empty)
    Nothing,
}

impl Given {
    fn is_value(&self) -> bool {
        *self == Given::Value
    }

    /// What a field of the type `declared` gives; `null`: its `null_value`.
    fn by(declared: &str, null: Option<&J>) -> Given {
        match declared {
            "geo_point" => Given::Geohash {
                null: null.and_then(crate::geo::parse_point),
            },
            "geo_shape" | "shape" | "dense_vector" | "histogram" | crate::sparse::TYPE | crate::aggmetric::TYPE => {
                Given::Nothing
            }
            _ => Given::Value,
        }
    }
}

/// What the settings of an index say of the fields that say nothing themselves.
#[derive(serde::Serialize, serde::Deserialize, Clone, Copy, Debug, Default, PartialEq)]
pub struct FieldDefaults {
    #[serde(default, skip_serializing_if = "is_false")]
    pub strict: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub ignore_malformed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub above: Option<usize>,
}

impl FieldDefaults {
    fn of(settings: &Settings) -> FieldDefaults {
        let word = |k: &str| settings.raw.get(format!("index.mapping.{k}")).map(json_word);
        FieldDefaults {
            strict: word("coerce").as_deref() == Some("false"),
            ignore_malformed: word("ignore_malformed").as_deref() == Some("true"),
            above: word("ignore_above").and_then(|n| n.parse().ok()),
        }
    }

    fn settle(&self, f: &mut FieldDef) {
        let number = (f.ty.is_integer() || f.ty.is_float()) && !matches!(f.ty, FType::Boolean | FType::Date { .. });
        let own = |k: &str| f.extra.get(k).map(json_word);
        f.strict = (number || matches!(f.ty, FType::Range(_))) && own("coerce").map_or(self.strict, |c| c == "false");
        let plain = f
            .declared
            .as_deref()
            .is_none_or(|d| matches!(d, "scaled_float" | "unsigned_long" | "date_nanos"));
        let may = plain
            && (number
                || matches!(
                    f.ty,
                    FType::Boolean | FType::Date { .. } | FType::Ip | FType::GeoPoint | FType::GeoShape
                ));
        f.ignore_malformed = own("ignore_malformed").map_or(self.ignore_malformed && may, |i| i == "true");
        // (the hidden columns of a join and of a histogram have a `#` after its name: nothing of them is left out)
        let keyword = matches!(f.ty, FType::Keyword { .. })
            && !f.path.starts_with(&format!("{}#", f.source_path))
            && f.declared
                .as_deref()
                .is_none_or(|d| matches!(d, "wildcard" | "flattened"));
        // (that of a keyword is in its type)
        let own_above = own("ignore_above").and_then(|n| n.trim().parse().ok());
        f.above = own_above.or(self.above.filter(|_| keyword));
    }
}

/// One step of a keyword normalizer.
#[derive(serde::Serialize, serde::Deserialize, Clone, Copy, Debug, PartialEq)]
pub enum NormOp {
    Lowercase,
    Uppercase,
    AsciiFolding,
    Trim,
}

impl FieldDef {
    /// A field that only one search has.
    pub fn computed(path: String, ty: FType, col: u32) -> FieldDef {
        FieldDef {
            source_path: path.clone(),
            path,
            ty,
            col,
            shingle: 0,
            index: false,
            declared: None,
            extra: BTreeMap::new(),
            null_value: None,
            copy_to: Vec::new(),
            copy_from: Vec::new(),
            ignore_malformed: false,
            normalizer: None,
            norm_ops: Vec::new(),
            norm_lucene: false,
            scaling: None,
            constant: None,
            token_count: None,
            alias_of: None,
            strict: false,
            above: None,
            given: Given::Value,
            hidden: true,
            nested: None,
            also: Vec::new(),
        }
    }

    /// A keyword value as the field's normalizer stores and searches it.
    pub fn normalize<'a>(&self, s: &'a str) -> std::borrow::Cow<'a, str> {
        if self.norm_ops.is_empty() {
            return std::borrow::Cow::Borrowed(s);
        }
        let mut out = s.to_string();
        for op in &self.norm_ops {
            out = match op {
                NormOp::Lowercase if self.norm_lucene => crate::analysis::lower(&out),
                NormOp::Uppercase if self.norm_lucene => out.chars().map(crate::folding::upper).collect(),
                NormOp::Trim if self.norm_lucene => out.trim_matches(crate::folding::is_space).to_string(),
                NormOp::AsciiFolding if self.norm_lucene => crate::folding::ascii(&out),
                NormOp::Lowercase => out.to_lowercase(),
                NormOp::Uppercase => out.to_uppercase(),
                NormOp::Trim => out.trim().to_string(),
                NormOp::AsciiFolding => {
                    use unicode_normalization::UnicodeNormalization;
                    out.nfd()
                        .filter(|c| !unicode_normalization::char::is_combining_mark(*c))
                        .collect()
                }
            };
        }
        std::borrow::Cow::Owned(out)
    }

    /// A field whose column only marks the documents with a value: its queries read something else.
    pub fn is_opaque(&self) -> bool {
        matches!(
            self.declared.as_deref(),
            Some("histogram" | crate::sparse::TYPE | crate::semantic::TYPE)
        ) || crate::aggmetric::is(self) && !crate::aggmetric::has_value(self)
    }

    /// The analyzer a text of the field goes through when it is indexed; `None`: the field has none.
    pub fn index_analyzer(&self) -> Option<&str> {
        match &self.ty {
            FType::Text { analyzer, .. } | FType::SearchAsYouType { analyzer } => Some(analyzer),
            _ => None,
        }
    }

    /// The analyzer a text searched in the field goes through; `None`: the field has none.
    pub fn search_analyzer(&self) -> Option<&str> {
        match &self.ty {
            FType::Text {
                analyzer,
                search_analyzer,
            } => Some(search_analyzer.as_deref().unwrap_or(analyzer)),
            // (kept as an option as it was given: the type is written down in a form that versions before can read)
            FType::SearchAsYouType { analyzer } => {
                let own = self.extra.get("search_analyzer").and_then(|a| a.as_str());
                Some(own.unwrap_or(analyzer))
            }
            _ => None,
        }
    }

    /// The definition as `_mapping` prints it, without its multi-fields.
    fn shown(&self) -> Map<String, J> {
        let mut def = Map::new();
        def.insert("type".into(), J::String(self.type_name().into()));
        for (k, x) in &self.extra {
            def.insert(k.clone(), x.clone());
        }
        match &self.ty {
            FType::Keyword { ignore_above: Some(n) } => {
                def.insert("ignore_above".into(), json!(n));
            }
            FType::Text {
                analyzer,
                search_analyzer,
            } => {
                let quoted = def.contains_key("search_quote_analyzer");
                if analyzer != "standard" {
                    def.insert("analyzer".into(), json!(analyzer));
                } else if search_analyzer.is_some() || quoted {
                    // (whether it was named is told by the option)
                    def.entry("analyzer").or_insert_with(|| json!("default"));
                }
                let searched = search_analyzer.clone();
                let searched = searched.or_else(|| {
                    quoted
                        .then(|| def.get("analyzer")?.as_str().map(String::from))
                        .flatten()
                });
                if let Some(s) = searched {
                    def.insert("search_analyzer".into(), json!(s));
                }
            }
            FType::SearchAsYouType { analyzer } => {
                def.insert("doc_values".into(), J::Bool(false));
                def.entry("max_shingle_size").or_insert_with(|| json!(3));
                if analyzer != "standard" {
                    def.insert("analyzer".into(), json!(analyzer));
                } else if def.contains_key("search_analyzer") {
                    def.entry("analyzer").or_insert_with(|| json!("default"));
                }
            }
            FType::Date { format } | FType::Range(crate::ranges::RangeKind::Date { format })
                if format != "strict_date_optional_time||epoch_millis" =>
            {
                def.insert("format".into(), json!(format));
            }
            _ => {}
        }
        def
    }

    /// `store: true`: its values are kept beside the source.
    pub fn is_stored(&self) -> bool {
        self.extra
            .get("store")
            .is_some_and(|v| v == &J::Bool(true) || v.as_str() == Some("true"))
    }

    /// Type name as `_mapping` prints it.
    /// `ignore_above` of a keyword field, its own or that of the index.
    pub fn longest(&self) -> usize {
        match &self.ty {
            FType::Keyword { ignore_above: Some(n) } => *n,
            _ => self.above.unwrap_or(usize::MAX),
        }
    }

    pub fn type_name(&self) -> &str {
        self.declared.as_deref().unwrap_or(self.ty.name())
    }

    /// Whether the values of the field are stored at a level: `None` — with the document, `Some(path)` — in
    /// the table of that nested path.
    pub fn in_scope(&self, scope: Option<&str>) -> bool {
        match (&self.nested, scope) {
            (None, None) => true,
            (None, Some(_)) => false,
            (Some(own), Some(s)) if own == s => true,
            (Some(_), s) => self.also.iter().any(|a| a == s.unwrap_or("")),
        }
    }
}

fn vector_dims(f: &FieldDef) -> Option<u32> {
    match &f.ty {
        FType::DenseVector(s) => Some(s.dims),
        _ => None,
    }
}

thread_local! {
    static FIXED: std::cell::Cell<Fix> = const { std::cell::Cell::new(Fix::Nothing) };
}

/// While it lives, documents parsed on this thread do not extend a mapping (see [`fix`]).
pub struct Fixed(Fix);

impl Drop for Fixed {
    fn drop(&mut self) {
        FIXED.with(|f| f.set(self.0));
    }
}

/// In a cluster the masters give new fields their columns. A write that would add one to the mapping of this node
/// alone fails with [`not_agreed`] from here on; the caller agrees the field and tries again.
pub fn fix() -> Fixed {
    Fixed(FIXED.with(|f| f.replace(Fix::All)))
}

/// [`fix`], but fields without a column (see [`Mapping::adds_quiet`]) need no agreement: for a replica, whose documents
/// the primary has taken, and while there are masters that do not know how to take such fields.
pub fn fix_columns() -> Fixed {
    Fixed(FIXED.with(|f| f.replace(Fix::Columns)))
}

/// Within [`fix`]: what a document would add is looked at, with the limits of new fields.
pub fn unfixed() -> Fixed {
    Fixed(FIXED.with(|f| f.replace(Fix::Nothing)))
}

pub fn is_fixed() -> bool {
    FIXED.with(|f| f.get()) != Fix::Nothing
}

pub fn is_fixed_but_quiet() -> bool {
    FIXED.with(|f| f.get()) == Fix::Columns
}

/// [`fix`] while there are masters that do not know that a `constant_keyword` gets its value from a document: until
/// then it has none.
pub fn fix_but_constants() -> Fixed {
    Fixed(FIXED.with(|f| f.replace(Fix::Fields)))
}

/// Whether the first value of a `constant_keyword` is that of all documents. (A replica hears it from the masters.)
pub fn learns_constants() -> bool {
    matches!(FIXED.with(|f| f.get()), Fix::Nothing | Fix::All)
}

#[derive(Clone, Copy, PartialEq)]
enum Fix {
    Nothing,
    Columns,
    Fields,
    All,
}

const NOT_AGREED: &str = "mapping_not_agreed_exception";

pub fn not_agreed(path: &str) -> EsError {
    EsError::new(
        503,
        NOT_AGREED,
        format!("the masters have not taken the mapping of [{path}] yet"),
    )
}

pub fn is_not_agreed(e: &EsError) -> bool {
    e.typ == NOT_AGREED
}

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, Default)]
pub struct Mapping {
    /// Flat list of fields by path.
    pub fields: BTreeMap<String, FieldDef>,
    /// Object paths (for `_mapping` and field lookup by pattern).
    pub objects: crate::btree::BTreeSet<String>,
    pub dynamic: Dynamic,
    pub dynamic_templates: Vec<(String, J)>,
    next_col: u32,
    #[serde(default)]
    defaults: FieldDefaults,
    /// Declarations that are not indexable fields, printed back in `_mapping`: objects with options
    /// (`nested`, `flattened`, `enabled`, `dynamic`), `binary` fields. Path → definition without `properties`.
    #[serde(default)]
    pub declared: BTreeMap<String, J>,
    /// Objects whose content is not indexed (`enabled: false`) and `binary` fields.
    #[serde(default)]
    pub disabled: crate::btree::BTreeSet<String>,
    /// `flattened` fields: every leaf below is a keyword
    #[serde(default)]
    pub flattened: crate::btree::BTreeSet<String>,
    /// `semantic_text` fields (see `semantic`)
    #[serde(default, skip_serializing_if = "no_names")]
    pub semantic: crate::btree::BTreeSet<String>,
    /// `_meta` of the mapping
    #[serde(default)]
    pub meta: Option<J>,
    /// `_source`: what is seen of the documents
    #[serde(default)]
    pub source: crate::keptsource::KeptSource,
    /// `_routing.required`
    #[serde(default)]
    pub routing_required: bool,
    /// `constant_keyword` fields with a value: (path, column, value) — every document has them
    #[serde(default)]
    pub constants: Vec<(String, u32, String)>,
    /// The fields whose values a script gives (see `fieldscript`)
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub scripted: Vec<String>,
    /// `index.mapping.exclude_source_vectors: false`: vectors stay in `_source` as they were written
    /// (set from the index settings when the index is opened)
    #[serde(default)]
    pub vectors_in_source: bool,
    /// `nested` objects by path (empty for most mappings)
    #[serde(default)]
    pub nested: BTreeMap<String, NestedDef>,
    /// root `dynamic` was given, and is shown even where it is what holds anyway
    #[serde(default)]
    pub dynamic_given: bool,
    /// root `date_detection` (ES default: true)
    #[serde(default)]
    pub date_detection: Option<bool>,
    /// root `numeric_detection` (ES default: false)
    #[serde(default)]
    pub numeric_detection: Option<bool>,
    /// root `dynamic_date_formats`
    #[serde(default)]
    pub dynamic_date_formats: Option<Vec<String>>,
    /// the scripts of a search whose fields were added ([`crate::aggs::scripts::Computed::over`])
    #[serde(skip)]
    pub computed: Option<std::sync::Arc<crate::aggs::scripts::Computed>>,
    /// about how many bytes all this takes (see [`Mapping::weigh`])
    #[serde(skip)]
    weight: usize,
    /// bytes of the paths of the hidden fields
    #[serde(skip)]
    hidden_bytes: usize,
    /// Those of [`Self::flattened`] that have no fields within them but hidden ones, which may be many. (One that is not
    /// here yet is looked through.)
    #[serde(skip)]
    alone: crate::btree::BTreeSet<String>,
}

fn no_names(names: &crate::btree::BTreeSet<String>) -> bool {
    names.is_empty()
}

/// Checks the `meta` of a field as Elasticsearch does.
fn check_meta(path: &str, v: &J) -> EsResult<()> {
    let bad = |what: String| Err(crate::mapcheck::failed(EsError::mapper_parsing(what)));
    let kind = |v: &J| match v {
        J::Bool(_) => "Boolean",
        J::Number(n) if n.is_f64() => "Double",
        J::Number(n) if n.as_i64().is_some_and(|n| i32::try_from(n).is_ok()) => "Integer",
        J::Number(_) => "Long",
        J::Array(_) => "ArrayList",
        J::Object(_) => "LinkedHashMap",
        _ => "String",
    };
    let J::Object(o) = v else {
        return bad(format!(
            "[meta] must be an object, got {}[{v}] for field [{path}]",
            kind(v)
        ));
    };
    if o.len() > 5 {
        return bad(format!(
            "[meta] can't have more than 5 entries, but got {} on field [{path}]",
            o.len()
        ));
    }
    for (k, x) in o {
        if k.encode_utf16().count() > 20 {
            return bad(format!(
                "[meta] keys can't be longer than 20 chars, but got [{k}] for field [{path}]"
            ));
        }
        match x {
            J::String(s) if s.encode_utf16().count() <= 50 => {}
            J::String(s) => {
                return bad(format!(
                    "[meta] values can't be longer than 50 chars, but got [{s}] for field [{path}]"
                ))
            }
            J::Null => return bad(format!("[meta] values can't be null (field [{path}])")),
            x => {
                return bad(format!(
                    "[meta] values can only be strings, but got {}[{x}] for field [{path}]",
                    kind(x)
                ))
            }
        }
    }
    Ok(())
}

/// What the definition of a field takes, its names in the maps included.
fn def_bytes(f: &FieldDef) -> usize {
    let list = |l: &[String]| l.iter().map(|s| 24 + s.len()).sum::<usize>();
    let extra = f.extra.iter().map(|(k, v)| 128 + k.len() + crate::util::json_heap(v));
    2 * f.path.len()
        + std::mem::size_of::<FieldDef>()
        + f.source_path.len()
        + extra.sum::<usize>()
        + f.null_value.as_ref().map_or(0, crate::util::json_heap)
        + list(&f.copy_to)
        + list(&f.copy_from)
        + list(&f.also)
        + f.norm_ops.len()
        + f.nested.as_ref().map_or(0, |n| n.len())
}

/// ES's default `dynamic_date_formats`.
const DEFAULT_DATE_FORMATS: [&str; 2] = [
    "strict_date_optional_time",
    "yyyy/MM/dd HH:mm:ss||yyyy/MM/dd||epoch_millis",
];

/// A dynamic template condition that is a pattern or a list of patterns (ES 8+).
fn template_patterns(v: Option<&J>) -> Option<Vec<String>> {
    match v? {
        J::String(s) => Some(vec![s.clone()]),
        J::Array(a) => Some(a.iter().filter_map(|x| x.as_str().map(str::to_string)).collect()),
        _ => Some(Vec::new()),
    }
}

/// Gives a field the steps of the normalizer it names.
fn normalize_with(f: &mut FieldDef, analysis: &J, version: u32) -> EsResult<()> {
    let Some(name) = &f.normalizer else { return Ok(()) };
    let def = analysis.get("normalizer").and_then(|n| n.get(name));
    f.norm_lucene = version > 1;
    f.norm_ops = match (name.as_str(), def) {
        ("lowercase", None) => vec![NormOp::Lowercase],
        (_, Some(d)) => {
            let mut ops = Vec::new();
            for filter in d.get("filter").and_then(|x| x.as_array()).into_iter().flatten() {
                ops.push(match filter.as_str() {
                    Some("lowercase") => NormOp::Lowercase,
                    Some("uppercase") => NormOp::Uppercase,
                    Some("asciifolding") => NormOp::AsciiFolding,
                    Some("trim") => NormOp::Trim,
                    other => {
                        return Err(EsError::illegal(format!(
                            "Custom normalizer [{name}] may not use filter [{}]",
                            other.unwrap_or("?")
                        )))
                    }
                });
            }
            // (once more changes nothing)
            ops.dedup();
            const MOST: usize = 64;
            if ops.len() > MOST && !crate::memgov::is_acknowledged() {
                return Err(EsError::illegal(format!(
                    "Custom normalizer [{name}] has [{}] filters, more than the limit of [{MOST}]",
                    ops.len()
                )));
            }
            ops
        }
        (_, None) => {
            return Err(EsError::mapper_parsing(format!(
                "normalizer [{name}] not found for field [{}]",
                f.path.rsplit('.').next().unwrap_or(&f.path)
            )))
        }
    };
    Ok(())
}

/// Tells that a field of an index that is there goes without what an older version let it have.
pub(crate) fn mended(field: &str, what: &str, name: &str) {
    rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Warn, "a field names what is not there or not allowed: it goes without"; field = field, parameter = what, value = name);
}

/// Checks a dynamic template the way ES does when the mapping is put.
fn check_dynamic_template(name: &str, t: &J) -> EsResult<()> {
    let bad = |msg: String| EsError::new(400, "mapper_parsing_exception", msg);
    let o = t
        .as_object()
        .ok_or_else(|| bad(format!("Dynamic template [{name}] must be an object")))?;
    for (k, v) in o {
        match k.as_str() {
            "match" | "unmatch" | "path_match" | "path_unmatch" | "match_mapping_type" | "unmatch_mapping_type" => {
                let ok = v.is_string() || v.as_array().is_some_and(|a| a.iter().all(J::is_string));
                if !ok {
                    return Err(bad(format!(
                        "Illegal dynamic template parameter: [{k}]: must be a string or a list of strings"
                    )));
                }
            }
            "match_pattern" => match v.as_str() {
                Some("simple") => {}
                Some("regex") => {
                    for key in ["match", "unmatch", "path_match", "path_unmatch"] {
                        for p in template_patterns(o.get(key)).unwrap_or_default() {
                            crate::ingest::cached_regex(&p).map_err(|e| {
                                bad(format!("Pattern [{p}] of type [regex] is invalid. Cannot create dynamic template [{name}]: {e}"))
                            })?;
                        }
                    }
                }
                _ => return Err(bad(format!("No matching pattern type found for [{v}]"))),
            },
            "mapping" => {}
            "runtime" => {
                return Err(EsError::illegal(format!(
                    "dynamic template [{name}]: [runtime] dynamic templates are not supported by this server"
                )))
            }
            _ => return Err(bad(format!("Illegal dynamic template parameter: [{k}]"))),
        }
    }
    if !o.contains_key("mapping") {
        return Err(bad(format!(
            "template [{name}] must have either mapping or runtime set"
        )));
    }
    Ok(())
}

fn too_heavy(most: usize) -> EsError {
    EsError::illegal(format!(
        "Limit of [{most}] bytes of field definitions has been exceeded"
    ))
}

/// Bytes the names of the fields of an index may take, and those of its flattened keys: a mapping stays in memory, a
/// path of it some twenty times, so what it may take does not depend on what is free just now.
pub fn most_path_bytes() -> usize {
    const MOST: usize = 32 << 20;
    match crate::memgov::GOV.ceiling() {
        0 => MOST,
        c => (c / 64).clamp(4 << 20, MOST),
    }
}

/// The definition of a dynamic template for the field `name`, whose value is of the type `own`: both have a place in it.
fn placed(v: &J, name: &str, own: &str) -> J {
    let put = |s: &String| match s.contains('{') {
        true => s
            .replace("{name}", name)
            .replace("{dynamic_type}", own)
            .replace("{dynamicType}", own),
        false => s.clone(),
    };
    match v {
        J::String(s) => J::String(put(s)),
        J::Array(a) => J::Array(a.iter().map(|x| placed(x, name, own)).collect()),
        J::Object(o) => J::Object(o.iter().map(|(k, x)| (put(k), placed(x, name, own))).collect()),
        other => other.clone(),
    }
}

/// Whether a dynamic template matches a new field.
fn template_matches(t: &J, name: &str, path: &str, mtype: &str) -> bool {
    let regex = t.get("match_pattern").and_then(|x| x.as_str()) == Some("regex");
    // (an expression has to match all of it)
    let like = |p: &str, text: &str| match regex {
        true => crate::ingest::cached_regex(&format!("^(?:{p})$")).is_ok_and(|r| r.get().is_match(text)),
        false => crate::util::stars(p, text),
    };
    let name_like = |p: &str| like(p, name);
    let path_like = |p: &str| like(p, path);
    let any = |key: &str, f: &dyn Fn(&str) -> bool| template_patterns(t.get(key)).map(|ps| ps.iter().any(|p| f(p)));
    let type_ok = |p: &str| p == "*" || p == mtype;
    let has = |key: &str| t.get(key).is_some();
    (has("match_mapping_type") || has("match") || has("path_match"))
        && any("match_mapping_type", &type_ok).unwrap_or(true)
        && !any("unmatch_mapping_type", &type_ok).unwrap_or(false)
        && any("match", &name_like).unwrap_or(true)
        && !any("unmatch", &name_like).unwrap_or(false)
        && any("path_match", &path_like).unwrap_or(true)
        && !any("path_unmatch", &path_like).unwrap_or(false)
}

/// A `nested` object: every element of its array is matched on its own.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, Default, PartialEq)]
pub struct NestedDef {
    /// the fields are also indexed with the enclosing nested object (or the document)
    pub include_in_parent: bool,
    /// the fields are also indexed with the document
    pub include_in_root: bool,
    /// `dynamic` of the object, when it sets one
    pub dynamic: Option<Dynamic>,
}

#[derive(serde::Serialize, serde::Deserialize, Clone, Copy, Debug, Default, PartialEq)]
pub enum Dynamic {
    #[default]
    True,
    False,
    Strict,
}

fn date_format(path: &str, v: &J) -> EsResult<String> {
    let format = match v.get("format") {
        None | Some(J::Null) => return Ok("strict_date_optional_time||epoch_millis".into()),
        Some(J::String(f)) => f.clone(),
        Some(f) => f.to_string(),
    };
    match crate::datemath::check_format(&format) {
        Err(e) if !crate::memgov::is_acknowledged() => Err(EsError::mapper_parsing(format!(
            "Failed to parse mapping: Error parsing [format] on field [{path}]: {e}"
        ))),
        _ => Ok(format),
    }
}

/// Checks the parameters of an `ip` field and drops from the printed definition those left at their default,
/// as `_mapping` of Elasticsearch does.
fn ip_options(path: &str, given: &Map<String, J>, extra: &mut BTreeMap<String, J>) -> EsResult<()> {
    for (k, x) in given {
        let default = match k.as_str() {
            "type" | "fields" | "copy_to" | "null_value" | "meta" | "synthetic_source_keep" => continue,
            "index" | "doc_values" => J::Bool(true),
            "store" | "ignore_malformed" | "time_series_dimension" => J::Bool(false),
            // (they are in it already)
            "script" | "on_script_error" => continue,
            _ => {
                return Err(EsError::mapper_parsing(format!(
                    "unknown parameter [{k}] on mapper [{path}] of type [ip]"
                )))
            }
        };
        // booleans may be given as strings
        let value = match x.as_str() {
            Some("true") => J::Bool(true),
            Some("false") => J::Bool(false),
            _ => x.clone(),
        };
        if value == default {
            extra.remove(k);
        } else {
            extra.insert(k.clone(), value);
        }
    }
    Ok(())
}

impl Mapping {
    pub fn new() -> Self {
        Mapping {
            next_col: 1,
            ..Default::default()
        } // column 0 — _id
    }

    /// The fields that `index.mapping.total_fields.limit` counts: objects, multi-fields and those that are only kept are
    /// fields too, the hidden ones for the keys of a `flattened` field are not.
    pub fn total_fields(&self) -> usize {
        let given = |p: &&String| !self.fields.contains_key(*p) && !self.objects.contains(*p);
        let kept = self.disabled.iter().filter(given);
        let nested = self.nested.keys().filter(|p| !self.objects.contains(*p));
        let shown = self.fields.values().filter(|f| !f.hidden);
        shown.count() + self.objects.len() + kept.count() + nested.count()
    }

    /// Whether there are more fields than `limit` ([`Mapping::total_fields`]).
    pub fn is_over(&self, limit: usize) -> bool {
        // (they are counted only when there may be)
        self.fields.len() + self.objects.len() + self.disabled.len() + self.nested.len() > limit
            && self.total_fields() > limit
    }

    /// Add fields that are missing (order — by columns of `other`), allocating columns here. Deterministic:
    /// this is how the master merges dynamic fields from different primary copies into a single cluster mapping.
    /// `all`: every master runs a version that does what those before 1.4 did not: a field that is only kept stays so
    /// whatever another copy made of its path, and the dimensions of vectors are taken.
    pub fn merge_new_fields(&mut self, other: &Mapping, all: bool) -> bool {
        let mut add: Vec<&FieldDef> = other
            .fields
            .values()
            .filter(|f| !self.fields.contains_key(&f.path) && !(all && self.disabled.contains(&f.path)))
            .collect();
        add.sort_by_key(|f| f.col);
        let changed = !add.is_empty()
            || other.objects.iter().any(|o| !self.objects.contains(o))
            || other.nested.keys().any(|n| !self.nested.contains_key(n));
        for f in add {
            let mut d = f.clone();
            d.col = self.alloc(Self::cols_for(&d.ty));
            self.fields.insert(d.path.clone(), d);
        }
        if all {
            self.take_dims(other);
        }
        for o in &other.objects {
            self.objects.insert(o.clone());
        }
        for (path, def) in &other.nested {
            if !self.nested.contains_key(path) {
                self.nested.insert(path.clone(), def.clone());
                if let Some(d) = other.declared.get(path) {
                    self.declared.insert(path.clone(), d.clone());
                }
            }
        }
        // an alias shares the column of its target, whatever column the other side had for it
        let aliases: Vec<(String, String)> = self
            .fields
            .values()
            .filter_map(|f| f.alias_of.clone().map(|t| (f.path.clone(), t)))
            .collect();
        for (alias, target) in aliases {
            if let Some(col) = self.fields.get(&target).map(|t| t.col) {
                if let Some(a) = self.fields.get_mut(&alias) {
                    a.col = col;
                }
            }
        }
        changed
    }

    /// Leaves out what `there` has as something else: a field where it has an object, or the other way round.
    pub fn leave_fitting(&mut self, there: &Mapping) {
        let is_field = |m: &Mapping, p: &str| m.fields.contains_key(p);
        let within_field = |mine: &Mapping, p: &str| {
            let above = p.char_indices().filter(|(_, c)| *c == '.').map(|(i, _)| &p[..i]);
            above.into_iter().any(|a| is_field(there, a) && !is_field(mine, a))
        };
        let is_object = |p: &str| there.objects.contains(p) || there.nested.contains_key(p);
        let new = |p: &String| !is_field(there, p);
        let fields = self.fields.keys().filter(|p| new(p));
        let bad: Vec<String> = fields
            .filter(|p| is_object(p) || within_field(self, p))
            .cloned()
            .collect();
        let objects = self.objects.iter().chain(self.nested.keys()).filter(|p| !is_object(p));
        let wrong = |p: &&String| is_field(there, p) && !is_field(self, p) || within_field(self, p);
        let bad_objects: Vec<String> = objects.filter(wrong).cloned().collect();
        for p in bad {
            self.fields.remove(&p);
        }
        for p in bad_objects {
            self.objects.remove(&p);
            self.nested.remove(&p);
        }
    }

    /// Brings the definitions of the aliases to those of the fields they stand for.
    pub fn sync_aliases(&mut self) {
        let of = |f: &FieldDef| Some((f.path.clone(), f.alias_of.clone()?));
        let aliases: Vec<(String, String)> = self.fields.values().filter_map(of).collect();
        for (alias, target) in aliases {
            let Some(mut def) = self.fields.get(&target).cloned() else {
                continue;
            };
            def.path = alias.clone();
            def.alias_of = Some(target);
            def.copy_to.clear();
            self.fields.insert(alias, def);
        }
    }

    /// Whether `path` is an object (of a mapping or made by the fields in it), not a field.
    fn is_object(&self, path: &str) -> bool {
        if self.fields.contains_key(path) || self.is_binary(path) {
            return false;
        }
        let below = format!("{path}.");
        self.objects.contains(path)
            || self.nested.contains_key(path)
            || self
                .fields
                .range(below.clone()..)
                .next()
                .is_some_and(|(k, _)| k.starts_with(&below))
    }

    /// Whether nothing is known of an object at `path`. A field there is none, whatever is within it: looked at in one
    /// read, for a document that comes at the same time may just have brought a text with its `keyword`.
    pub(crate) fn new_object(&self, path: &str) -> bool {
        let below = format!("{path}.");
        let known = |f: (&String, &FieldDef)| f.0.starts_with(&below);
        self.fields.contains_key(path)
            || !self.objects.contains(path) && !self.fields.range(below.clone()..).next().is_some_and(known)
    }

    /// A `binary` field has no column: it is only in the definitions.
    pub(crate) fn is_binary(&self, path: &str) -> bool {
        self.declared
            .get(path)
            .is_some_and(|d| d.get("type").and_then(|t| t.as_str()) == Some("binary"))
    }

    /// Whether the values of a `binary` field are doc values as well.
    pub(crate) fn binary_doc_values(&self, path: &str) -> bool {
        let of = self.declared.get(path).and_then(|d| d.get("doc_values"));
        of.is_some_and(|v| json_word(v) == "true")
    }

    /// Refuses a definition that makes a field of an object, or an object of a field. `declared`: the type of it.
    fn check_kind(&self, name: &str, path: &str, declared: &str, v: &J) -> EsResult<()> {
        let object = matches!(declared, "object" | "nested");
        let mixed = |path: &str| {
            Err(EsError::illegal(format!(
                "can't merge a non object mapping [{path}] with an object mapping"
            )))
        };
        // (a name with dots goes through the objects it names)
        let start = path.len() - name.len();
        for (i, _) in name.match_indices('.') {
            let parent = &path[..start + i];
            if self.fields.contains_key(parent) || self.is_binary(parent) {
                return mixed(parent);
            }
        }
        let old = self.fields.get(path);
        if old.is_some_and(|f| f.alias_of.is_some()) {
            if declared == "alias" {
                return Ok(());
            }
            return Err(EsError::illegal(format!(
                "Cannot merge a field alias mapping [{path}] with a mapping that is not for a field alias."
            )));
        }
        let was = old.map(|f| f.type_name()).or(self.is_binary(path).then_some("binary"));
        match was {
            Some(_) if declared == "nested" => Err(EsError::illegal(format!(
                "can't merge a non-nested mapping [{path}] with a nested mapping"
            ))),
            Some(_) if object => mixed(path),
            Some(was) if was != declared => Err(EsError::illegal(format!(
                "mapper [{path}] cannot be changed from type [{was}] to [{declared}]"
            ))),
            None if !object && self.is_object(path) => mixed(path),
            None if declared == "object"
                && self.is_object(path)
                && !self.nested.contains_key(path)
                && v.get("enabled")
                    .and_then(crate::sparse::boolean)
                    .is_some_and(|on| on == self.disabled.contains(path)) =>
            {
                Err(EsError::new(
                    500,
                    "mapper_exception",
                    format!("the [enabled] parameter can't be updated for the object mapping [{path}]"),
                ))
            }
            _ => Ok(()),
        }
    }

    fn alloc(&mut self, n: u32) -> u32 {
        let c = self.next_col;
        self.next_col += n;
        c
    }

    /// The names [`Mapping::parse_type`] takes, but those of objects.
    #[cfg(test)]
    pub(crate) fn type_names() -> Vec<&'static str> {
        let source = include_str!("mapping.rs");
        let from = source.find("\n    pub(crate) fn parse_type(").unwrap() + 1;
        let body = &source[from..from + source[from..].find("\n    }\n").unwrap()];
        let arms = body
            .lines()
            .map(str::trim)
            .filter(|l| l.starts_with('"') && l.contains("=>"));
        let names = arms.flat_map(|l| l[..l.find("=>").unwrap()].split('"').skip(1).step_by(2));
        names.filter(|n| !matches!(*n, "object" | "nested" | "alias")).collect()
    }

    pub(crate) fn parse_type(path: &str, v: &J) -> EsResult<Option<FType>> {
        let given = v.get("type").filter(|t| !t.is_null()).map(json_word);
        let t = given.as_deref().unwrap_or("object");
        let analyzer = v
            .get("analyzer")
            .and_then(|a| a.as_str())
            .filter(|a| *a != "default")
            .unwrap_or("standard")
            .to_string();
        Ok(Some(match t {
            "keyword" | "constant_keyword" | "wildcard" | "completion" | "join" | "percolator" => FType::Keyword {
                ignore_above: v.get("ignore_above").and_then(|x| json_word(x).trim().parse().ok()),
            },
            "text" | "match_only_text" => FType::Text {
                analyzer,
                search_analyzer: v
                    .get("search_analyzer")
                    .and_then(|a| a.as_str())
                    .filter(|a| *a != "default")
                    .map(String::from),
            },
            "search_as_you_type" => FType::SearchAsYouType { analyzer },
            "long" | "unsigned_long" => FType::Long,
            "integer" => FType::Integer,
            "short" => FType::Short,
            "byte" => FType::Byte,
            "double" | "scaled_float" | "histogram" | crate::aggmetric::TYPE => FType::Double,
            "float" | "rank_feature" | "rank_features" => FType::Float,
            "half_float" => FType::HalfFloat,
            "date" | "date_nanos" => FType::Date {
                format: date_format(path, v)?,
            },
            "boolean" => FType::Boolean,
            "geo_point" => FType::GeoPoint,
            "geo_shape" | "shape" => FType::GeoShape,
            "ip" => FType::Ip,
            "version" => FType::Version,
            "flattened" | crate::sparse::TYPE | crate::semantic::TYPE => FType::Keyword { ignore_above: None },
            "token_count" => FType::Integer,
            "dense_vector" => FType::DenseVector(crate::vectors::parse_spec(path, v)?),
            "object" | "nested" | "binary" | "alias" => return Ok(None),
            "date_range" => FType::Range(crate::ranges::RangeKind::Date {
                format: date_format(path, v)?,
            }),
            other => match crate::ranges::RangeKind::of_type(other, String::new) {
                Some(kind) => FType::Range(kind),
                None => {
                    if let "point" | "counted_keyword" | "passthrough" = other {
                        return Err(EsError::mapper_parsing(format!(
                            "not supported by this server: the type [{other}] of the field [{path}]"
                        )));
                    }
                    let name = path.rsplit('.').next().unwrap_or(path);
                    return Err(crate::mapcheck::failed(EsError::mapper_parsing(format!(
                        "The mapper type [{other}] declared on field [{name}] does not exist. It might have been created within a future version or requires a plugin to be installed. Check the documentation."
                    ))));
                }
            },
        }))
    }

    /// How many columns a field of the type has, one after another.
    pub(crate) fn cols_for(ty: &FType) -> u32 {
        match ty {
            FType::GeoPoint | FType::Range(_) => 2,
            FType::GeoShape => 4,
            _ => 1,
        }
    }

    /// Takes the dimensions `other` has for vector fields that have none here: a field without `dims` gets them from
    /// its first vector.
    pub fn take_dims(&mut self, other: &Mapping) {
        for (path, f) in &mut self.fields {
            let Some(o) = other.fields.get(path) else { continue };
            // (the vectors of a semantic field may turn out to be sparse ones)
            let sparse = f.hidden && crate::sparse::is_sparse(o);
            if vector_dims(f) == Some(0) && (sparse || vector_dims(o).is_some_and(|d| d > 0)) {
                f.ty = o.ty.clone();
                f.declared = o.declared.clone();
                f.extra = o.extra.clone();
                f.index = o.index;
            }
        }
    }

    /// What has no column of a mapping made from this one, after [`Mapping::merge_new_fields`]: fields that are only
    /// kept (`binary`, `enabled: false`), and which fields are `flattened`.
    pub fn merge_quiet(&mut self, other: &Mapping) {
        // (two copies may have made different things of one path: the first one that came has it)
        let ours = |path: &String| match (self.fields.get(path), other.fields.get(path)) {
            (None, _) => true,
            (Some(a), Some(b)) => a.declared == b.declared && a.ty.name() == b.ty.name(),
            (Some(_), None) => false,
        };
        let new = |theirs: &crate::btree::BTreeSet<String>, own: &crate::btree::BTreeSet<String>| {
            let new = theirs.iter().filter(|p| !own.contains(*p) && ours(p));
            new.cloned().collect::<Vec<_>>()
        };
        let disabled = new(&other.disabled, &self.disabled);
        let flattened = new(&other.flattened, &self.flattened);
        let declared = other
            .declared
            .iter()
            .filter(|(p, _)| !self.declared.contains_key(*p) && ours(p));
        let declared: Vec<_> = declared.map(|(p, d)| (p.clone(), d.clone())).collect();
        for path in disabled {
            self.disabled.insert(path);
        }
        for path in flattened {
            self.flattened.insert(path);
        }
        self.declared.extend(declared);
        let semantic: Vec<_> = other
            .semantic
            .iter()
            .filter(|p| self.fields.contains_key(*p))
            .cloned()
            .collect();
        self.semantic.extend(semantic);
    }

    /// Whether the field that a value at `path` would get is one that is only kept ([`Mapping::merge_quiet`]).
    pub fn adds_quiet(&self, path: &str, v: &J) -> bool {
        let mut alone = Mapping {
            dynamic_templates: self.dynamic_templates.clone(),
            dynamic_date_formats: self.dynamic_date_formats.clone(),
            date_detection: self.date_detection,
            numeric_detection: self.numeric_detection,
            ..Mapping::default()
        };
        matches!(self.dynamic_at(path).0, Dynamic::True)
            && matches!(alone.dynamic_field(path, v), Ok(Some(())))
            && alone.fields.is_empty()
            && alone.objects.is_empty()
            && !alone.disabled.is_empty()
    }

    /// Whether this mapping knows something from documents that `base` does not.
    pub fn learned_over(&self, base: &Mapping) -> bool {
        self.columns_over(base) || self.quiet_over(base) || self.constants_over(base)
    }

    /// [`Mapping::learned_over`] of what [`Mapping::merge_new_fields`] takes over.
    pub fn columns_over(&self, base: &Mapping) -> bool {
        self.fields.iter().any(|(path, f)| match base.fields.get(path) {
            None => true,
            Some(b) => vector_dims(b) == Some(0) && vector_dims(f) != Some(0),
        }) || self.objects.iter().any(|o| !base.objects.contains(o))
            || self.nested.keys().any(|n| !base.nested.contains_key(n))
    }

    /// [`Mapping::learned_over`] of what [`Mapping::take_constants`] takes over.
    fn constants_over(&self, base: &Mapping) -> bool {
        self.constants.len() > base.constants.len()
    }

    /// The value of the `constant_keyword` field `path`, which has none.
    pub fn set_constant(&mut self, path: &str, value: &str) {
        let Some(def) = self.fields.get_mut(path).filter(|f| f.constant.is_none()) else {
            return;
        };
        def.constant = Some(value.to_string());
        def.extra.insert("value".into(), J::String(value.to_string()));
        let of = (def.path.clone(), def.col, value.to_string());
        self.constants.push(of);
        self.sync_aliases();
    }

    /// Takes the values `other` has for the fields `constant_keyword` that have none here: they get them from the first
    /// document with one.
    pub fn take_constants(&mut self, other: &Mapping) {
        for (path, _, value) in &other.constants {
            let here = self.fields.get(path);
            if here.is_some_and(|f| f.declared.as_deref() == Some("constant_keyword")) {
                self.set_constant(path, value);
            }
        }
    }

    /// [`Mapping::learned_over`] of what [`Mapping::merge_quiet`] takes over.
    pub fn quiet_over(&self, base: &Mapping) -> bool {
        self.disabled.iter().any(|n| !base.disabled.contains(n))
            || self.flattened.iter().any(|n| !base.flattened.contains(n))
            || self.declared.keys().any(|n| !base.declared.contains_key(n))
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
            if let (Some(FieldDef { ty: old, .. }), FType::Keyword { .. }) = (self.fields.get_mut(path), &ty) {
                // (what is too long for the index from now on)
                *old = ty;
                return Ok(());
            }
            // (how a text is searched may change, unlike how it was indexed)
            if let (
                Some(FieldDef {
                    ty: FType::Text { search_analyzer, .. },
                    ..
                }),
                FType::Text {
                    search_analyzer: now, ..
                },
            ) = (self.fields.get_mut(path), ty)
            {
                *search_analyzer = now;
            }
            return Ok(());
        }
        let col = self.alloc(Self::cols_for(&ty));
        let (nested, also) = if self.nested.is_empty() {
            (None, Vec::new())
        } else {
            self.nested_scope(path)
        };
        self.fields.insert(
            path.to_string(),
            FieldDef {
                path: path.to_string(),
                ty,
                col,
                source_path: source_path.to_string(),
                shingle,
                index: true,
                declared: None,
                extra: BTreeMap::new(),
                null_value: None,
                copy_to: Vec::new(),
                copy_from: Vec::new(),
                ignore_malformed: false,
                normalizer: None,
                norm_ops: Vec::new(),
                norm_lucene: false,
                scaling: None,
                constant: None,
                token_count: None,
                alias_of: None,
                hidden: false,
                nested,
                also,
                strict: false,
                above: None,
                given: Given::Value,
            },
        );
        if let Some(f) = self.fields.get_mut(path) {
            self.defaults.settle(f);
        }
        Ok(())
    }

    /// The fields a text keeps for its own use score by the options of the text.
    fn inner_options(&mut self, path: &str) {
        let Some(of) = self.fields.get(path).map(|f| f.extra.clone()) else {
            return;
        };
        for suffix in ["._2gram", "._3gram", "._4gram", "._index_prefix", PAIRS] {
            let Some(f) = self
                .fields
                .get_mut(&format!("{path}{suffix}"))
                .filter(|f| f.shingle != 0)
            else {
                continue;
            };
            for name in ["norms", "similarity", "index_options"] {
                // (the pairs of words are scored as usual)
                match of.get(name).filter(|_| name != "similarity" || suffix != PAIRS) {
                    Some(v) => f.extra.insert(name.into(), v.clone()),
                    None => f.extra.remove(name),
                };
            }
            if f.shingle == 255 {
                f.extra.insert("norms".into(), J::Bool(false));
            }
        }
    }

    /// The nested paths a field or object path lies in, outermost first.
    pub fn nested_chain<'a>(&'a self, path: &str) -> Vec<&'a str> {
        let mut out = Vec::new();
        for (i, _) in path.match_indices('.') {
            if let Some((k, _)) = self.nested.get_key_value(&path[..i]) {
                out.push(k.as_str());
            }
        }
        out
    }

    /// For a field path: the innermost nested path it lies in, and the enclosing levels that receive its
    /// values as well. A level receives what the level below it holds when that one is `include_in_parent`;
    /// the document receives what an `include_in_root` level holds.
    fn nested_scope(&self, path: &str) -> (Option<String>, Vec<String>) {
        let chain = self.nested_chain(path);
        if chain.is_empty() {
            return (None, Vec::new());
        }
        let k = chain.len();
        // held[i]: level i holds the values (0 — the document, i — chain[i - 1])
        let mut held = vec![false; k + 1];
        held[k] = true;
        for i in (1..=k).rev() {
            if !held[i] {
                continue;
            }
            let def = &self.nested[chain[i - 1]];
            if def.include_in_parent {
                held[i - 1] = true;
            }
            if def.include_in_root {
                held[0] = true;
            }
        }
        let also = (0..k)
            .filter(|i| held[*i])
            .map(|i| {
                if i == 0 {
                    String::new()
                } else {
                    chain[i - 1].to_string()
                }
            })
            .collect();
        (Some(chain[k - 1].to_string()), also)
    }

    /// `dynamic` in force for a new field at `path`: that of the innermost nested object that sets one,
    /// otherwise that of the mapping.
    fn dynamic_at<'a>(&'a self, path: &str) -> (Dynamic, Option<&'a str>) {
        // the innermost enclosing object (nested or not) that sets one
        let mut end = path.len();
        while let Some(i) = path[..end].rfind('.') {
            end = i;
            let parent = &path[..end];
            if let Some((k, n)) = self.nested.get_key_value(parent) {
                if let Some(d) = n.dynamic {
                    return (d, Some(k.as_str()));
                }
            }
            if let Some((k, o)) = self.declared.get_key_value(parent) {
                let d = match o.get("dynamic") {
                    Some(J::Bool(true)) => Some(Dynamic::True),
                    Some(J::Bool(false)) => Some(Dynamic::False),
                    Some(J::String(s)) if s == "true" => Some(Dynamic::True),
                    Some(J::String(s)) if s == "false" => Some(Dynamic::False),
                    Some(J::String(s)) if s.eq_ignore_ascii_case("strict") => Some(Dynamic::Strict),
                    _ => None,
                };
                if let Some(d) = d {
                    return (d, Some(k.as_str()));
                }
            }
        }
        (self.dynamic, None)
    }

    /// Declares (or declares again) a `nested` object and checks its parameters.
    fn declare_nested(&mut self, path: &str, o: &Map<String, J>) -> EsResult<()> {
        let flag = |k: &str| -> EsResult<Option<bool>> {
            match o.get(k) {
                None => Ok(None),
                Some(J::Bool(b)) => Ok(Some(*b)),
                Some(J::String(s)) if s == "true" => Ok(Some(true)),
                Some(J::String(s)) if s == "false" => Ok(Some(false)),
                Some(_) => Err(EsError::mapper_parsing(format!(
                    "Failed to parse mapping: Could not convert [{path}.{k}] to boolean"
                ))),
            }
        };
        for (k, x) in o {
            if !matches!(
                k.as_str(),
                "type" | "properties" | "include_in_parent" | "include_in_root" | "dynamic" | "enabled"
            ) {
                let name = path.rsplit('.').next().unwrap_or(path);
                return Err(EsError::mapper_parsing(format!(
                    "Failed to parse mapping: Mapping definition for [{name}] has unsupported parameters:  [{k} : {}]",
                    match x {
                        J::String(s) => s.clone(),
                        other => other.to_string(),
                    }
                )));
            }
        }
        let dynamic = match o.get("dynamic") {
            None => None,
            Some(J::Bool(true)) => Some(Dynamic::True),
            Some(J::Bool(false)) => Some(Dynamic::False),
            Some(J::String(s)) if s == "true" => Some(Dynamic::True),
            Some(J::String(s)) if s == "false" => Some(Dynamic::False),
            Some(J::String(s)) if s.eq_ignore_ascii_case("strict") => Some(Dynamic::Strict),
            Some(other) => {
                return Err(EsError::mapper_parsing(format!(
                    "not supported by this server: [dynamic] value [{other}] of the nested object [{path}]"
                )))
            }
        };
        let (in_parent, in_root) = (flag("include_in_parent")?, flag("include_in_root")?);
        match self.nested.get_mut(path) {
            Some(old) => {
                for (k, given, current) in [
                    ("include_in_parent", in_parent, old.include_in_parent),
                    ("include_in_root", in_root, old.include_in_root),
                ] {
                    if given.is_some_and(|g| g != current) {
                        return Err(EsError::new(
                            500,
                            "mapper_exception",
                            format!("the [{k}] parameter can't be updated on a nested object mapping"),
                        ));
                    }
                }
                if dynamic.is_some() {
                    old.dynamic = dynamic;
                }
            }
            None => {
                // an object or a field that exists cannot become nested
                let prefix = format!("{path}.");
                if self.fields.contains_key(path)
                    || self.objects.contains(path)
                    || self
                        .fields
                        .range(prefix.clone()..)
                        .next()
                        .is_some_and(|(k, _)| k.starts_with(&prefix))
                {
                    return Err(EsError::illegal(format!(
                        "can't merge a non-nested mapping [{path}] with a nested mapping"
                    )));
                }
                self.nested.insert(
                    path.to_string(),
                    NestedDef {
                        include_in_parent: in_parent.unwrap_or(false),
                        include_in_root: in_root.unwrap_or(false),
                        dynamic,
                    },
                );
            }
        }
        // printed back: the type, and the parameters that are not at their default
        let def = &self.nested[path];
        let mut printed = Map::new();
        printed.insert("type".into(), json!("nested"));
        if def.include_in_parent {
            printed.insert("include_in_parent".into(), json!(true));
        }
        if def.include_in_root {
            printed.insert("include_in_root".into(), json!(true));
        }
        if let Some(d) = def.dynamic {
            let name = match d {
                Dynamic::True => "true",
                Dynamic::False => "false",
                Dynamic::Strict => "strict",
            };
            printed.insert("dynamic".into(), json!(name));
        }
        let enabled = o
            .get("enabled")
            .or_else(|| self.declared.get(path).and_then(|d| d.get("enabled")));
        if enabled.is_some_and(|e| json_word(e) == "false") {
            printed.insert("enabled".into(), json!(false));
            self.disabled.insert(path.to_string());
        }
        self.declared.insert(path.to_string(), J::Object(printed));
        self.objects.insert(path.to_string());
        Ok(())
    }

    /// Parse `properties` (recursively, with a prefix).
    pub fn merge_properties(&mut self, prefix: &str, props: &Map<String, J>) -> EsResult<()> {
        // aliases are resolved once the whole mapping is in, so that they may point to fields declared after them
        let mut aliases = Vec::new();
        self.merge_props(prefix, props, &mut aliases)?;
        for (path, name, target) in aliases {
            self.same_level(&path, &target)?;
            let mut def = self.fields.get(&target).cloned().ok_or_else(|| {
                EsError::mapper_parsing(format!(
                    "Invalid [path] value [{target}] for field alias [{name}]: an alias must refer to an existing field in the mappings."
                ))
            })?;
            if def.alias_of.is_some() {
                return Err(EsError::mapper_parsing(format!(
                    "Invalid [path] value [{target}] for field alias [{name}]: an alias cannot refer to another alias."
                )));
            }
            if let Some(f) = self.fields.get(&path).filter(|f| f.alias_of.is_none()) {
                return Err(EsError::illegal(format!(
                    "mapper [{path}] cannot be changed from type [{}] to [alias]",
                    f.type_name()
                )));
            }
            if self.objects.contains(&path) || self.nested.contains_key(&path) {
                return Err(EsError::illegal(format!(
                    "can't merge a non object mapping [{path}] with an object mapping"
                )));
            }
            def.path = path.clone();
            def.alias_of = Some(target);
            def.copy_to.clear();
            self.fields.insert(path, def);
        }
        Ok(())
    }

    /// An alias has to be at the level of nested objects of its field.
    fn same_level(&self, alias: &str, target: &str) -> EsResult<()> {
        let (own, of) = (self.nested_chain(alias), self.nested_chain(target));
        if own == of || crate::memgov::is_acknowledged() || !self.fields.contains_key(target) {
            return Ok(());
        }
        let says = match (own.last(), of.last()) {
            (None, Some(t)) => format!("The alias is not nested, but the target's nested scope is [{t}]."),
            (Some(a), None) => format!("The alias's nested scope is [{a}], but the target is not nested."),
            (a, t) => format!(
                "The alias's nested scope is [{}], but the target's nested scope is [{}].",
                a.unwrap_or(&""),
                t.unwrap_or(&"")
            ),
        };
        Err(EsError::mapper_parsing(format!(
            "Invalid [path] value [{target}] for field alias [{alias}]: an alias must have the same nested scope as its target. {says}"
        )))
    }

    fn merge_props(
        &mut self,
        prefix: &str,
        props: &Map<String, J>,
        aliases: &mut Vec<(String, String, String)>,
    ) -> EsResult<()> {
        for (name, v) in props {
            let path = if prefix.is_empty() {
                name.clone()
            } else {
                format!("{prefix}.{name}")
            };
            check_levels(&path, MAX_LEVELS)?;
            // (a long name of an object is copied for each field in it)
            crate::memgov::try_made(6 * path.len() + 1024, "mapping")?;
            // (an empty list stands for an empty map, for clients that cannot write one, as in Elasticsearch)
            if v.as_array().is_some_and(|a| a.is_empty()) {
                continue;
            }
            if !v.is_object() {
                return Err(EsError::mapper_parsing(format!(
                    "Expected map for property [fields] on field [{name}] but got a class java.lang.String"
                )));
            }
            let declared_type = v.get("type").and_then(|t| t.as_str()).unwrap_or("object");
            let ty = Self::parse_type(&path, v)?;
            self.check_kind(name, &path, declared_type, v)?;
            match ty {
                None if declared_type == "alias" => {
                    let target = v.get("path").and_then(|x| x.as_str()).ok_or_else(|| {
                        EsError::mapper_parsing(format!("Field [path] is required on field alias [{path}]"))
                    })?;
                    aliases.push((path.clone(), name.clone(), target.to_string()));
                }
                None if declared_type == "nested" || self.nested.contains_key(&path) => {
                    if declared_type != "nested" {
                        return Err(EsError::illegal(format!(
                            "can't merge a non-nested mapping [{path}] with a nested mapping"
                        )));
                    }
                    self.declare_nested(&path, v.as_object().unwrap_or(&Map::new()))?;
                    if let Some(p) = v.get("properties").and_then(|p| p.as_object()) {
                        self.merge_props(&path, p, aliases)?;
                    }
                }
                None => {
                    // an object; its options (or the whole definition of a binary field) are kept for output
                    let mut opts = v.as_object().cloned().unwrap_or_default();
                    opts.remove("properties");
                    if let Some(d) = opts.get("dynamic").filter(|_| declared_type == "object") {
                        object_dynamic(name, d)?;
                        let word = J::String(json_word(d));
                        opts.insert("dynamic".into(), word);
                    }
                    match opts.get("enabled").map(json_word).as_deref() {
                        Some("true") if declared_type != "binary" => {
                            opts.remove("enabled");
                        }
                        Some("false") => {
                            opts.insert("enabled".into(), J::Bool(false));
                        }
                        _ => {}
                    }
                    if declared_type == "binary" || opts.get("enabled") == Some(&J::Bool(false)) {
                        self.disabled.insert(path.clone());
                    }
                    if declared_type == "binary" {
                        let subs = opts.remove("fields");
                        if opts.get("store").is_some_and(|s| json_word(s) == "false") {
                            opts.remove("store");
                        }
                        self.declared.insert(path.clone(), J::Object(opts));
                        self.merge_subs(&path, subs.as_ref(), Given::Value)?;
                    } else {
                        if opts.keys().any(|k| k != "type") || declared_type != "object" {
                            self.declared.insert(path.clone(), J::Object(opts));
                        }
                        self.objects.insert(path.clone());
                    }
                    if let Some(p) = v.get("properties").and_then(|p| p.as_object()) {
                        self.merge_props(&path, p, aliases)?;
                    }
                }
                Some(_) if self.nested.contains_key(&path) => {
                    return Err(EsError::illegal(format!(
                        "can't merge a non-nested mapping [{path}] with a nested mapping"
                    )));
                }
                Some(ty) => {
                    let sayt = matches!(ty, FType::SearchAsYouType { .. });
                    let analyzer = match &ty {
                        FType::SearchAsYouType { analyzer } => analyzer.clone(),
                        _ => String::new(),
                    };
                    let search_analyzer = v.get("search_analyzer").and_then(|a| a.as_str());
                    if let Some(old) = self.fields.get(&path) {
                        unchanged(&path, old, declared_type, &ty, v)?;
                        self.forget_options(&path, v);
                    }
                    self.add_field(&path, ty, &path, 0)?;
                    self.apply_options(&path, v)?;
                    if matches!(
                        declared_type,
                        "flattened"
                            | "rank_features"
                            | "histogram"
                            | "join"
                            | "percolator"
                            | crate::sparse::TYPE
                            | crate::aggmetric::TYPE
                    ) {
                        self.flattened.insert(path.clone());
                    }
                    if declared_type == "histogram" {
                        // the (value, count) pairs, for aggregations (see `aggs::hist_pairs`)
                        self.flattened_key(&format!("{path}#hist"), &path)?;
                    }
                    if declared_type == crate::aggmetric::TYPE {
                        for m in crate::aggmetric::metrics_of(v.get("metrics")) {
                            let ty = crate::aggmetric::part_type(m);
                            self.hidden_part(&crate::aggmetric::part(&path, m), ty, &path)?;
                        }
                        if let Some(m) = self.fields.get_mut(&path).and_then(|f| f.extra.get_mut("metrics")) {
                            *m = serde_json::json!(crate::aggmetric::metrics_of(Some(m)));
                        }
                    }
                    if declared_type == "join" {
                        crate::join::check_mapping(&path, v)?;
                        if let Some(f) = self.fields.get_mut(&path) {
                            f.extra.entry("eager_global_ordinals".to_string()).or_insert(J::Bool(
                                v.get("eager_global_ordinals").map(json_word).as_deref() != Some("false"),
                            ));
                        }
                        // the parent ids of children, per parent relation
                        let parents: Vec<String> = self
                            .fields
                            .get(&path)
                            .map(|f| crate::join::relations(f).into_iter().map(|(p, _)| p).collect())
                            .unwrap_or_default();
                        for p in parents {
                            self.flattened_key(&format!("{path}#{p}"), &path)?;
                        }
                    }
                    let pairs = v.get("index_phrases").is_some_and(|x| json_word(x) == "true");
                    if let (true, Some(FType::Text { analyzer, .. })) =
                        (pairs, self.fields.get(&path).map(|f| f.ty.clone()))
                    {
                        let ty = FType::Text {
                            analyzer,
                            search_analyzer: None,
                        };
                        self.add_field(&format!("{path}{PAIRS}"), ty, &path, 2)?;
                    }
                    if sayt {
                        let most = v.get("max_shingle_size").and_then(|n| json_word(n).parse().ok());
                        let most = most.unwrap_or(3u8);
                        let kept = [
                            ("._2gram", 2u8),
                            ("._3gram", 3),
                            ("._4gram", 4),
                            ("._index_prefix", 255),
                        ];
                        for (suffix, sh) in kept.into_iter().filter(|k| k.1 <= most || k.1 == 255) {
                            self.add_field(
                                &format!("{path}{suffix}"),
                                FType::Text {
                                    analyzer: analyzer.clone(),
                                    search_analyzer: search_analyzer.map(String::from),
                                },
                                &path,
                                sh,
                            )?;
                        }
                    }
                    self.inner_options(&path);
                    let null = self.fields.get(&path).and_then(|f| f.null_value.as_ref());
                    let given = Given::by(declared_type, null);
                    self.merge_subs(&path, v.get("fields"), given)?;
                    if let (crate::semantic::TYPE, Some(o)) = (declared_type, v.as_object()) {
                        crate::semantic::hidden_parts(self, &path, o)?;
                    }
                }
            }
        }
        Ok(())
    }

    /// Takes up the `fields` of the field `path`, which gives them `given`.
    fn merge_subs(&mut self, path: &str, fields: Option<&J>, given: Given) -> EsResult<()> {
        for (sub, sv) in fields.and_then(|f| f.as_object()).into_iter().flatten() {
            let sp = format!("{path}.{sub}");
            // (what older versions took stays readable)
            if !crate::memgov::is_acknowledged() {
                within_multifield(&sp, sub, sv)?;
            }
            let Some(st) = Self::parse_type(&sp, sv)? else { continue };
            if let Some(old) = self.fields.get(&sp) {
                let of = sv.get("type").and_then(|t| t.as_str()).unwrap_or("object");
                unchanged(&sp, old, of, &st, sv)?;
                self.forget_options(&sp, sv);
            }
            self.add_field(&sp, st, path, 0)?;
            self.apply_options(&sp, sv)?;
            if let Some(f) = self.fields.get_mut(&sp) {
                f.given = given;
            }
            if let (Some(crate::semantic::TYPE), Some(o)) = (sv["type"].as_str(), sv.as_object()) {
                crate::semantic::hidden_parts(self, &sp, o)?;
            }
        }
        Ok(())
    }

    /// Whether `path` is within nested objects.
    pub(crate) fn is_nested_at(&self, path: &str) -> bool {
        !self.nested_chain(path).is_empty()
    }

    /// A field that is not shown, with values of its own.
    pub(crate) fn hidden_field(&mut self, path: &str, ty: FType) -> EsResult<()> {
        self.add_field(path, ty, path, 0)?;
        if let Some(f) = self.fields.get_mut(path).filter(|f| !f.hidden) {
            f.hidden = true;
            self.hidden_bytes += path.len();
        }
        Ok(())
    }

    /// A field that is not shown, with a part of the value of `root`.
    pub(crate) fn hidden_part(&mut self, path: &str, ty: FType, root: &str) -> EsResult<()> {
        if self.fields.contains_key(path) {
            return Ok(());
        }
        self.add_field(path, ty, root, 0)?;
        if let Some(f) = self.fields.get_mut(path) {
            f.hidden = true;
            self.weight += def_bytes(f);
            self.hidden_bytes += path.len();
        }
        Ok(())
    }

    /// The fields within the field `path`. (The keys of a flattened object are fields of their own, not of it.)
    pub(crate) fn subs<'a>(&'a self, path: &'a str) -> impl Iterator<Item = &'a FieldDef> {
        let some = !self.alone.contains(path);
        some.then(|| self.subs_of(path)).into_iter().flatten()
    }

    fn subs_of<'a>(&'a self, path: &'a str) -> impl Iterator<Item = &'a FieldDef> {
        // (they are right after "path.")
        let below = format!("{path}.");
        self.fields
            .range(below.clone()..)
            .take_while(move |(k, _)| k.starts_with(&below))
            .map(|(_, s)| s)
            .filter(move |s| s.source_path == path && !s.hidden && s.alias_of.is_none())
    }

    /// A definition stands for the whole field: of what it had and may lose, only what `v` names stays.
    fn forget_options(&mut self, path: &str, v: &J) {
        let Some(def) = self.fields.get_mut(path) else { return };
        for name in [
            "copy_to",
            "coerce",
            "ignore_malformed",
            "ignore_z_value",
            "meta",
            "eager_global_ordinals",
            "split_queries_on_whitespace",
            "fielddata",
            "search_analyzer",
            "search_quote_analyzer",
            "ignore_above",
            "depth_limit",
        ] {
            if v.get(name).is_none() {
                def.extra.remove(name);
            }
        }
        def.ignore_malformed = false;
        let source = def.source_path.clone();
        for target in std::mem::take(&mut def.copy_to) {
            if let Some(t) = self.fields.get_mut(&target) {
                t.copy_from.retain(|s| *s != source);
            }
        }
    }

    /// Records the options of a field definition that change how values are indexed or printed.
    fn apply_options(&mut self, path: &str, v: &J) -> EsResult<()> {
        let Some(o) = v.as_object() else { return Ok(()) };
        let declared = o.get("type").and_then(|t| t.as_str()).unwrap_or("object");
        if let Some(meta) = o.get("meta") {
            check_meta(path, meta)?;
        }
        let mut copy_to: Vec<String> = Vec::new();
        {
            let Some(def) = self.fields.get_mut(path) else {
                return Ok(());
            };
            if matches!(def.ty, FType::DenseVector(_)) {
                // a vector field has its own parameters, and none of them may change
                return crate::vectors::mapping_options(path, o, def);
            }
            if def.ty.name() != declared {
                def.declared = Some(declared.to_string());
            }
            for (k, x) in o {
                match k.as_str() {
                    // printed from the typed definition, or handled by the caller
                    "search_analyzer" if matches!(def.ty, FType::SearchAsYouType { .. }) => {
                        def.extra.insert(k.clone(), x.clone());
                    }
                    "analyzer"
                        if matches!(def.ty, FType::Text { .. } | FType::SearchAsYouType { .. })
                            && x.as_str() == Some("standard") =>
                    {
                        def.extra.insert(k.clone(), x.clone());
                    }
                    "type" | "fields" | "properties" | "analyzer" | "search_analyzer" | "ignore_above" | "format"
                        if declared != "flattened" => {}
                    "null_value" if declared == "ip" => {
                        if !x.is_null() {
                            crate::ip::value_addr(x).map_err(|e| {
                                EsError::mapper_parsing(format!("Error parsing [null_value] on field [{path}]: {e}"))
                            })?;
                            def.null_value = Some(x.clone());
                            def.extra.insert(k.clone(), x.clone());
                        }
                    }
                    "null_value" => {
                        def.null_value = crate::mapvalues::kept(declared, k, x);
                        match &def.null_value {
                            Some(x) => def.extra.insert(k.clone(), x.clone()),
                            None => def.extra.remove(k),
                        };
                    }
                    "copy_to" => {
                        copy_to = match x {
                            J::String(s) => vec![s.clone()],
                            J::Array(a) => a.iter().filter_map(|s| s.as_str().map(String::from)).collect(),
                            _ => {
                                return Err(EsError::mapper_parsing(format!(
                                    "[copy_to] of field [{path}] must be a field name or a list of names"
                                )))
                            }
                        };
                        // (a target named twice still gets a value once)
                        let mut seen = std::collections::HashSet::new();
                        copy_to.retain(|t| seen.insert(t.clone()));
                        def.extra.insert(k.clone(), json!(copy_to));
                    }
                    "ignore_malformed" => {
                        def.ignore_malformed = json_word(x) == "true";
                        def.extra.insert(k.clone(), J::Bool(def.ignore_malformed));
                    }
                    "normalizer" => {
                        if !matches!(def.ty, FType::Keyword { .. }) {
                            return Err(EsError::mapper_parsing(format!(
                                "unknown parameter [normalizer] on mapper [{path}] of type [{declared}]"
                            )));
                        }
                        def.normalizer = x.as_str().map(String::from);
                        def.extra.insert(k.clone(), x.clone());
                    }
                    "scaling_factor" if declared == "scaled_float" => {
                        let f = json_word(x).parse::<f64>().ok().filter(|f| f.is_finite());
                        let f = f.filter(|f| *f > 0.0).ok_or_else(|| {
                            EsError::mapper_parsing(format!("[scaling_factor] must be a positive number, got [{x}]"))
                        })?;
                        def.scaling = Some(f);
                        def.extra.insert(k.clone(), J::from(f));
                    }
                    "value" if declared == "constant_keyword" => {
                        def.constant = Some(json_word(x));
                        def.extra.insert(k.clone(), json!(def.constant));
                    }
                    // (without a value they are not there, and one is the default)
                    "script" | "on_script_error" if x.is_null() => {}
                    "on_script_error" if x == "fail" => {}
                    "script" => {
                        if def.nested.is_some() || def.source_path != path {
                            let of = if def.nested.is_some() {
                                "a nested object"
                            } else {
                                "a multi-field"
                            };
                            return Err(EsError::unsupported(format!("[script] of the field [{path}] in {of}")));
                        }
                        def.extra.insert(k.clone(), crate::fieldscript::normal(x));
                    }
                    "index" => {
                        def.index = json_word(x) != "false";
                        match def.index {
                            true => def.extra.remove(k),
                            false => def.extra.insert(k.clone(), J::Bool(false)),
                        };
                    }
                    _ => {
                        match crate::mapvalues::kept(declared, k, x) {
                            Some(x) => def.extra.insert(k.clone(), x),
                            None => def.extra.remove(k),
                        };
                    }
                }
            }
            if declared == "ip" {
                ip_options(path, o, &mut def.extra)?;
            }
            if declared == crate::semantic::TYPE {
                crate::semantic::mapping_options(path, o, &mut def.extra)?;
            }
            if declared == crate::sparse::TYPE {
                crate::sparse::mapping_options(path, o, &mut def.extra)?;
            }
            if declared == "completion" {
                // printed with their defaults; other analysis than the default is not implemented
                for (k, d) in [
                    ("analyzer", J::from("simple")),
                    ("max_input_length", J::from(50)),
                    ("preserve_position_increments", J::Bool(true)),
                    ("preserve_separators", J::Bool(true)),
                ] {
                    match o.get(k).and_then(|x| crate::mapvalues::kept(declared, k, x)) {
                        Some(x) if k != "max_input_length" && x != d => {
                            return Err(EsError::mapper_parsing(format!(
                                "not supported by this server: [{k}] [{x}] of the completion field [{path}]"
                            )))
                        }
                        Some(x) => {
                            def.extra.insert(k.into(), x);
                        }
                        None => {
                            def.extra.insert(k.into(), d);
                        }
                    }
                }
                if let Some(k) = o.keys().find(|k| matches!(k.as_str(), "contexts" | "search_analyzer")) {
                    return Err(EsError::mapper_parsing(format!(
                        "not supported by this server: [{k}] of the completion field [{path}]"
                    )));
                }
            }
            if let FType::Range(kind) = &def.ty {
                crate::ranges::mapping_options(path, kind, o, &mut def.extra)?;
            }
            if declared == "scaled_float" && def.scaling.is_none() {
                return Err(EsError::mapper_parsing(
                    "Failed to parse mapping: Field [scaling_factor] is required",
                ));
            }
            if declared == "token_count" {
                def.token_count = Some(
                    o.get("analyzer")
                        .and_then(|a| a.as_str())
                        .ok_or_else(|| {
                            EsError::mapper_parsing(format!("Analyzer must be set for field [{path}] but wasn't."))
                        })?
                        .to_string(),
                );
                def.extra.insert("analyzer".into(), json!(def.token_count));
            }
            def.copy_to = copy_to.clone();
            self.defaults.settle(def);
        }
        // the targets learn where their values come from (text targets read them from `_source`)
        let source = self.fields.get(path).map(|d| d.source_path.clone()).unwrap_or_default();
        for target in copy_to {
            // (one that was there already is taken out by `resolve`)
            if let Some(t) = self.fields.get_mut(&target) {
                t.copy_from.push(source.clone());
            }
        }
        Ok(())
    }

    /// Links `copy_to` targets declared after their sources, and resolves normalizers against the analysis
    /// settings of the index. Called whenever the mapping or the settings change.
    pub fn resolve(&mut self, settings: &Settings) -> EsResult<()> {
        let (analysis, version) = (&settings.analysis, settings.analysis_version);
        self.defaults = FieldDefaults::of(settings);
        for f in self.fields.values_mut() {
            self.defaults.settle(f);
        }
        use std::collections::{HashMap, HashSet};
        let sources: Vec<(String, Vec<String>)> = self
            .fields
            .values()
            .filter(|f| !f.copy_to.is_empty())
            .map(|f| (f.source_path.clone(), f.copy_to.clone()))
            .collect();
        // (a source is written down at each of its targets: long names by many targets are more than the request)
        let mut known: HashMap<&str, HashSet<String>> = HashMap::new();
        let mut bytes = 0;
        let mut illegal: Vec<(String, String)> = Vec::new();
        for (source, target) in sources.iter().flat_map(|(s, ts)| ts.iter().map(move |t| (s, t))) {
            // a value may be copied to the nested object it is in or to an enclosing level, nowhere else
            if !self.nested.is_empty() {
                let to = self.fields.get(target).and_then(|t| t.nested.as_deref());
                let from = self.fields.get(source).and_then(|s| s.nested.as_deref());
                let inside = |inner: &str, outer: &str| {
                    inner == outer || inner.strip_prefix(outer).is_some_and(|r| r.starts_with('.'))
                };
                if let Some(to) = to {
                    if !from.is_some_and(|f| inside(f, to)) && crate::memgov::is_acknowledged() {
                        mended(source, "copy_to", target);
                        illegal.push((source.clone(), target.clone()));
                        continue;
                    }
                    if !from.is_some_and(|f| inside(f, to)) {
                        return Err(EsError::illegal(format!(
                            "Illegal combination of [copy_to] and [nested] mappings: [copy_to] may only copy data to the current nested document or any of its parents, however one [copy_to] directive is trying to copy data from nested object [{}] to [{to}]",
                            from.unwrap_or("null")
                        )));
                    }
                }
            }
            // (a target that is not mapped yet is mapped by the first value it receives)
            if let Some(t) = self.fields.get_mut(target) {
                let seen = known.entry(target).or_insert_with(|| {
                    let mut seen = HashSet::new();
                    t.copy_from.retain(|s| seen.insert(s.clone()));
                    bytes += t.copy_from.iter().map(|s| s.len()).sum::<usize>();
                    seen
                });
                if seen.insert(source.clone()) {
                    bytes += source.len();
                    let most = most_path_bytes();
                    if bytes > most && !crate::memgov::is_acknowledged() {
                        return Err(EsError::illegal(format!(
                            "Limit of [{most}] bytes of field names in [copy_to] has been exceeded"
                        )));
                    }
                    t.copy_from.push(source.clone());
                }
            }
        }
        for (source, target) in illegal {
            if let Some(f) = self.fields.get_mut(&source) {
                f.copy_to.retain(|t| *t != target);
            }
        }
        self.sync_aliases();
        self.set_weight();
        let scripted = |f: &&FieldDef| f.alias_of.is_none() && crate::fieldscript::of(f).is_some();
        self.scripted = self.fields.values().filter(scripted).map(|f| f.path.clone()).collect();
        self.constants = self
            .fields
            .values()
            .filter(|f| f.alias_of.is_none())
            .filter_map(|f| f.constant.clone().map(|c| (f.path.clone(), f.col, c)))
            .collect();
        for f in self.fields.values_mut() {
            match normalize_with(f, analysis, version) {
                // (an index that is there has to open: documents were written to it, as they are where the name of the
                // normalizer came from a dynamic template and nobody looked for it)
                Err(_) if crate::memgov::is_acknowledged() => {
                    mended(&f.path, "normalizer", f.normalizer.as_deref().unwrap_or_default());
                    f.normalizer = None;
                }
                r => r?,
            }
        }
        Ok(())
    }

    /// Resolves the field that a document has just added at `path`, with its sub-fields, as [`Mapping::resolve`] does
    /// with those of a request: what a dynamic template names has to be there.
    pub fn resolve_added(
        &mut self,
        path: &str,
        settings: &Settings,
        analyzers: &crate::analysis::Registry,
    ) -> EsResult<()> {
        let below = format!("{path}.");
        let added = self.fields.range_mut(path.to_string()..);
        for (_, f) in added.take_while(|(p, _)| *p == path || p.starts_with(path)) {
            if f.path != path && !f.path.starts_with(&below) {
                continue;
            }
            normalize_with(f, &settings.analysis, settings.analysis_version)?;
            if let FType::Text { analyzer, .. } | FType::SearchAsYouType { analyzer } = &f.ty {
                analyzers.get(analyzer)?;
                analyzers.get(f.search_analyzer().unwrap_or(analyzer))?;
            }
        }
        Ok(())
    }

    /// A hidden keyword field for a key of a `flattened` object (created when the key is first seen).
    pub fn flattened_key(&mut self, path: &str, root: &str) -> EsResult<()> {
        if self.fields.contains_key(path) {
            return Ok(());
        }
        // (a feature of a `rank_features` field is a `rank_feature` field of its own)
        let features = self
            .fields
            .get(root)
            .filter(|r| r.declared.as_deref() == Some("rank_features"))
            .map(|r| {
                // (the only option a feature is indexed and searched by)
                let impact = r.extra.get_key_value("positive_score_impact");
                impact.map(|(k, v)| (k.clone(), v.clone())).into_iter().collect()
            });
        let ty = match features {
            Some(_) => FType::Float,
            None => FType::Keyword { ignore_above: None },
        };
        self.add_field(path, ty, root, 0)?;
        if let Some(f) = self.fields.get_mut(path) {
            f.hidden = true;
            if let Some(extra) = features {
                f.declared = Some("rank_feature".into());
                f.extra = extra;
            }
            self.weight += def_bytes(f);
            self.hidden_bytes += path.len();
        }
        Ok(())
    }

    pub fn from_json(m: &J) -> EsResult<Mapping> {
        let mut mp = Mapping::new();
        // (what cannot change later is what the index is made with)
        if let Some(v) = m.get("_source") {
            mp.source = crate::keptsource::KeptSource::read(v)?;
        }
        mp.routing_required = crate::keptsource::routing_required(m).unwrap_or(false);
        mp.update(m)?;
        Ok(mp)
    }

    pub fn update(&mut self, m: &J) -> EsResult<()> {
        // (an empty one says nothing)
        if let Some(v) = m
            .get("_source")
            .filter(|v| v.as_object().is_some_and(|o| !o.is_empty()))
        {
            self.source = self.source.changed(crate::keptsource::KeptSource::read(v)?)?;
        }
        if let Some(now) = crate::keptsource::routing_required(m) {
            if self.routing_required && !now {
                return Err(EsError::illegal(
                    "Mapper for [_routing] conflicts with existing mapper:\n\tCannot update parameter [required] from [true] to [false]",
                ));
            }
            self.routing_required = now;
        }
        if let Some(d) = m.get("dynamic") {
            self.dynamic_given = true;
            self.dynamic = match json_word(d).as_str() {
                "false" => Dynamic::False,
                "true" => Dynamic::True,
                s if s.eq_ignore_ascii_case("strict") => Dynamic::Strict,
                s if s.eq_ignore_ascii_case("runtime") => {
                    return Err(EsError::mapper_parsing(
                        "Failed to parse mapping: [dynamic] value [runtime] is not supported by this server",
                    ))
                }
                s => {
                    let mut e =
                        EsError::mapper_parsing("Failed to parse mapping: Could not convert [_doc.dynamic] to boolean");
                    let why = format!("Failed to parse value [{s}] as only [true] or [false] are allowed.");
                    e.extra
                        .push(("caused_by".into(), J::Object(EsError::illegal(why).cause())));
                    return Err(e);
                }
            };
        }
        if let Some(t) = m.get("dynamic_templates").and_then(|t| t.as_array()) {
            // (ES takes the new list for the old one; only the layers of index templates are joined by name)
            let mut list: Vec<(String, J)> = Vec::new();
            let mut at: std::collections::HashMap<String, usize> =
                list.iter().enumerate().map(|(i, (n, _))| (n.clone(), i)).collect();
            for e in t {
                if let Some(o) = e.as_object() {
                    for (k, v) in o {
                        check_dynamic_template(k, v)?;
                        match at.get(k) {
                            Some(i) => list[*i].1 = v.clone(),
                            None => {
                                at.insert(k.clone(), list.len());
                                list.push((k.clone(), v.clone()));
                            }
                        }
                    }
                }
            }
            // (each new field of a document is compared with the names of all)
            let names = |t: &J| -> usize {
                let of = ["match", "unmatch", "path_match", "path_unmatch", "match_mapping_type"];
                of.iter().map(|k| t[*k].as_array().map_or(1, |a| a.len())).sum()
            };
            let all: usize = list.iter().map(|(_, t)| names(t)).sum();
            if all > MAX_TEMPLATE_NAMES && !crate::memgov::is_acknowledged() {
                return Err(EsError::illegal(format!(
                    "[dynamic_templates] have {all} patterns, more than the limit of {MAX_TEMPLATE_NAMES}"
                )));
            }
            self.dynamic_templates = list;
        }
        for (key, slot) in [
            ("date_detection", &mut self.date_detection),
            ("numeric_detection", &mut self.numeric_detection),
        ] {
            if let Some(v) = m.get(key) {
                *slot = match v {
                    J::Bool(b) => Some(*b),
                    J::String(s) if s == "true" || s == "false" => Some(s == "true"),
                    _ => {
                        return Err(EsError::new(
                            400,
                            "mapper_parsing_exception",
                            format!("Failed to parse value [{v}] as only [true] or [false] are allowed."),
                        ))
                    }
                };
            }
        }
        if let Some(v) = m.get("dynamic_date_formats") {
            // (none at all: no string is a date)
            let list: Vec<&J> = match v {
                J::String(s) if s == "none" => Vec::new(),
                J::Array(a) => a.iter().collect(),
                one => vec![one],
            };
            // (a mapping of a version that left the others out is read as it did)
            let firm = !crate::memgov::is_acknowledged();
            if let Some(x) = list.iter().find(|x| firm && !x.is_string()) {
                let why = format!("Invalid format: [{x}]: expected string value");
                return Err(EsError::mapper_parsing(why));
            }
            let list: Vec<String> = list.iter().filter_map(|x| x.as_str().map(str::to_string)).collect();
            for f in &list {
                if firm && matches!(f.as_str(), "epoch_millis" | "epoch_second") {
                    let why = format!("Epoch [{f}] is not supported as dynamic date format");
                    return Err(EsError::mapper_parsing(why));
                }
                for p in f.split("||") {
                    crate::datemath::check_format(p.trim())
                        .map_err(|e| EsError::new(400, "mapper_parsing_exception", e))?;
                }
            }
            self.dynamic_date_formats = Some(list);
        }
        if let Some(meta) = m.get("_meta") {
            self.meta = Some(meta.clone()).filter(|x| !x.is_null());
        }
        if let Some(p) = m.get("properties").and_then(|p| p.as_object()) {
            let before = (self.path_bytes(), self.hidden_bytes());
            self.merge_properties("", p)?;
            // (the relations of a join field are hidden fields)
            let hidden = self.hidden_bytes();
            let more = (self.path_bytes() + hidden).saturating_sub(before.0 + before.1);
            self.check_paths(0, more)?;
            if hidden > before.1 && hidden > most_path_bytes() {
                return Err(too_heavy(most_path_bytes()));
            }
        }
        // (what these fields answer with is read from the source)
        if !self.source.is_whole() {
            for f in self.fields.values() {
                let kind = f
                    .declared
                    .as_deref()
                    .filter(|d| matches!(*d, "completion" | "percolator"));
                if let Some(kind) = kind.filter(|_| self.source.hides(&f.source_path)) {
                    return Err(EsError::unsupported(format!(
                        "a [{kind}] field [{}] that [_source] of the mapping leaves out",
                        f.path
                    )));
                }
            }
        }
        let weight = self.weigh();
        self.check_weight(weight, self.weight)?;
        self.weight = weight;
        self.look_at_hidden();
        Ok(())
    }

    /// About how many bytes the mapping takes.
    fn weigh(&self) -> usize {
        use crate::util::json_heap;
        let named = |k: &String, v: &J| 128 + 2 * k.len() + json_heap(v);
        let texts = |l: &[String]| l.iter().map(|s| 24 + s.len()).sum::<usize>();
        self.fields.values().map(def_bytes).sum::<usize>()
            + self.objects.iter().map(|o| 48 + o.len()).sum::<usize>()
            + self.dynamic_templates.iter().map(|(k, v)| named(k, v)).sum::<usize>()
            + self.declared.iter().map(|(k, v)| named(k, v)).sum::<usize>()
            + self.meta.as_ref().map_or(0, json_heap)
            + self.dynamic_date_formats.as_deref().map_or(0, texts)
            + texts(&self.source.includes)
            + texts(&self.source.excludes)
            + self.constants.iter().map(|c| 56 + c.0.len() + c.2.len()).sum::<usize>()
    }

    /// Whether the definitions may take `weight` bytes, `before` until now. A mapping is copied while it is changed, for
    /// every node of a cluster and for the catalog, and most of that cannot be refused.
    fn check_weight(&self, weight: usize, before: usize) -> EsResult<()> {
        const SMALL: usize = 4 << 10;
        let most = 4 * most_path_bytes();
        if weight <= most.max(before)
            // (many plain fields are limited by their number, which the user has raised)
            || weight <= self.fields.len() * SMALL
            || crate::memgov::is_acknowledged()
            || is_fixed()
        {
            return Ok(());
        }
        Err(too_heavy(most))
    }

    pub(crate) fn set_weight(&mut self) {
        self.weight = self.weigh();
        self.look_at_hidden();
    }

    fn look_at_hidden(&mut self) {
        let hidden = self.fields.values().filter(|f| f.hidden);
        self.hidden_bytes = hidden.map(|f| f.path.len()).sum();
        let alone = self.flattened.iter().filter(|p| self.subs_of(p).next().is_none());
        self.alone = alone.cloned().collect();
    }

    /// Before the mapping is copied where the work cannot be ended. (A copy takes twice the weight: what is not asked for
    /// has to be little also then.)
    pub fn check_copy(&self) -> EsResult<()> {
        if self.weight < 1 << 18 {
            return Ok(());
        }
        crate::memgov::check_room(2 * self.weight, "mapping")?;
        crate::memgov::granted(2 * self.weight);
        Ok(())
    }

    /// Type for a new field from a document value (dynamic: true), taking dynamic_templates into account.
    /// Whether new fields at `path` are left out (`dynamic: false`).
    pub fn adds_nothing(&self, path: &str, v: &J) -> bool {
        match self.dynamic_at(path).0 {
            Dynamic::False => true,
            Dynamic::True => matches!(v, J::Array(_) | J::Null),
            Dynamic::Strict => false,
        }
    }

    /// Whether a document (`path`: an object of it) can be told at a glance to bring nothing the mapping has not: names of
    /// known fields and of objects with such.
    pub fn knows_all_of(&self, path: &str, o: &serde_json::Map<String, J>) -> bool {
        let known_field = |f: &FieldDef| {
            // (dimensions and constants are learned from values, and values are copied to other fields)
            let learns = matches!(f.ty, FType::DenseVector(_))
                || f.constant.is_none() && f.declared.as_deref() == Some("constant_keyword");
            !learns && f.copy_to.is_empty() && !self.flattened.contains(&f.path)
        };
        o.iter().all(|(k, v)| {
            if k.contains('.') {
                return false;
            }
            let p = match path {
                "" => std::borrow::Cow::Borrowed(k.as_str()),
                path => format!("{path}.{k}").into(),
            };
            if let Some(f) = self.fields.get(&*p) {
                return known_field(f);
            }
            let object = |v: &J| match v {
                J::Object(o) => self.objects.contains(&*p) && self.knows_all_of(&p, o),
                J::Null => true,
                _ => false,
            };
            match v {
                _ if self.disabled.contains(&*p) => true,
                J::Array(a) => a.iter().all(object),
                v => object(v),
            }
        })
    }

    /// Whether an index may have what documents added to `before`.
    pub fn check_learned(&self, before: &Mapping) -> EsResult<()> {
        self.check_paths(0, self.path_bytes().saturating_sub(before.path_bytes()))?;
        self.check_weight(self.weigh(), before.weight)
    }

    /// Whether an index may have `new` bytes of paths more, and whether there is memory for them and the `more` that are
    /// there just now. An index keeps a path some
    /// twenty times: in the definition of its field, by name in the maps of the index and of the cluster state, in the
    /// file of the catalog while that is written.
    pub fn check_paths(&self, new: usize, more: usize) -> EsResult<()> {
        const COPIES: usize = 24;
        /// Fields with paths this short are limited by their number.
        const SHORT: usize = 256;
        if (new < SHORT && more == 0) || crate::memgov::is_acknowledged() || is_fixed() {
            return Ok(());
        }
        let (all, most) = (self.path_bytes() + new, most_path_bytes());
        if all > most && all > self.fields.len() * SHORT {
            return Err(EsError::illegal(format!(
                "Limit of [{most}] bytes of field names has been exceeded: [{all}]"
            )));
        }
        if (new + more) * COPIES < 1 << 20 {
            return Ok(());
        }
        crate::memgov::check_room((new + more) * COPIES, "mapping")
    }

    /// Bytes of the paths of all fields (keys of flattened fields have a limit of their own).
    fn path_bytes(&self) -> usize {
        let fields = self.fields.values().filter(|f| !f.hidden).map(|f| f.path.len());
        fields.sum::<usize>() + self.objects.iter().map(|p| p.len()).sum::<usize>()
    }

    pub(crate) fn hidden_bytes(&self) -> usize {
        self.hidden_bytes
    }

    pub fn dynamic_field(&mut self, path: &str, v: &J) -> EsResult<Option<()>> {
        let (dynamic, within) = self.dynamic_at(path);
        match dynamic {
            Dynamic::False => return Ok(None),
            Dynamic::Strict if within.is_some() => {
                let name = path.rsplit('.').next().unwrap_or(path);
                return Err(EsError::new(
                    400,
                    "strict_dynamic_mapping_exception",
                    format!(
                        "[1:1] mapping set to strict, dynamic introduction of [{name}] within [{}] is not allowed",
                        within.unwrap_or_default()
                    ),
                ));
            }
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
        let formats: Vec<String> = match &self.dynamic_date_formats {
            Some(f) => f.clone(),
            None => DEFAULT_DATE_FORMATS.iter().map(|f| f.to_string()).collect(),
        };
        let mut date_format: Option<String> = None;
        let mtype = match v {
            J::String(s) if self.date_detection != Some(false) => {
                match crate::datemath::detect_date_format(&formats, s) {
                    Some(f) => {
                        date_format = Some(f.to_string());
                        "date"
                    }
                    None if self.numeric_detection == Some(true) && s.trim().parse::<i64>().is_ok() => "long",
                    None if self.numeric_detection == Some(true)
                        && s.trim().parse::<f64>().is_ok_and(f64::is_finite) =>
                    {
                        "double"
                    }
                    None => "string",
                }
            }
            J::String(s) if self.numeric_detection == Some(true) && s.trim().parse::<i64>().is_ok() => "long",
            J::String(s)
                if self.numeric_detection == Some(true) && s.trim().parse::<f64>().is_ok_and(f64::is_finite) =>
            {
                "double"
            }
            J::String(_) => "string",
            J::Bool(_) => "boolean",
            J::Number(n) if n.is_f64() => "double",
            J::Number(_) => "long",
            J::Object(_) => "object",
            _ => return Ok(None),
        };
        let name = path.rsplit('.').next().unwrap_or(path);
        let found = self.dynamic_templates.iter().find_map(|(_, t)| {
            let m = t.get("mapping")?;
            template_matches(t, name, path, mtype).then_some(m)
        });
        if let Some(m) = found {
            // (the type the value has: without one it would be an object)
            let own = match mtype {
                "string" => "text",
                "double" => "float",
                t => t,
            };
            let mut m = placed(m, name, own);
            if let Some(o) = m.as_object_mut() {
                if o.get("type").is_none_or(|t| t.is_null()) {
                    o.insert("type".into(), own.into());
                }
                // (a date that was seen by a format of its own is read by it)
                let date = matches!(o.get("type").and_then(|t| t.as_str()), Some("date" | "date_nanos"));
                if let Some(f) = date_format.as_deref().filter(|f| date && *f != DEFAULT_DATE_FORMATS[0]) {
                    o.entry("format").or_insert_with(|| f.into());
                }
            }
            // the whole path as a single name: ancestor objects are already registered by the caller
            self.merge_flat(path, m)?;
            return Ok(Some(()));
        }
        match mtype {
            "string" => {
                // ES: text + a keyword subfield with ignore_above 256
                self.merge_flat(
                    path,
                    json!({"type": "text", "fields": {"keyword": {"type": "keyword", "ignore_above": 256}}}),
                )?;
            }
            "date" => {
                // (the first default format is the date field's own default)
                let def = match date_format.as_deref() {
                    Some(f) if f != DEFAULT_DATE_FORMATS[0] => json!({"type": "date", "format": f}),
                    _ => json!({"type": "date"}),
                };
                self.merge_flat(path, def)?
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

    /// Checks the settings `index.sort.*` of a new index against the mapping: range and vector fields have no order,
    /// and a field without doc values gives none.
    pub fn check_index_sort(&self, settings: &Settings) -> EsResult<()> {
        let fields: Vec<&str> = settings.sort.iter().map(|(f, _)| f.as_str()).collect();
        for part in ["order", "mode", "missing"] {
            let values = as_list(settings.raw.get(format!("index.sort.{part}")));
            if values.is_empty() {
                continue;
            }
            if fields.is_empty() {
                return Err(EsError::illegal(format!(
                    "setting [index.sort.{part}] requires [index.sort.field] to be configured"
                )));
            }
            if values.len() != fields.len() {
                return Err(EsError::illegal(format!(
                    "index.sort.field:[{}] index.sort.{part}:[{}], size mismatch",
                    fields.join(", "),
                    values.join(", ")
                )));
            }
        }
        for field in fields {
            if let Some(nested) = self.get(field).and_then(|f| f.nested.as_deref()) {
                return Err(EsError::illegal(format!(
                    "cannot apply index sort to field [{field}] under nested object [{nested}]"
                )));
            }
            if let Some(why) = self.get(field).and_then(|f| no_index_sort(field, f)) {
                return Err(EsError::illegal(why));
            }
            match self.get(field).map(|f| &f.ty) {
                Some(FType::Range(_)) => return Err(crate::ranges::no_sort(field)),
                Some(FType::DenseVector(_)) => return Err(crate::vectors::no_sort(field)),
                // (the numbers of the documents are their order as it is)
                None if field == "_seq_no" => {}
                None if field != "_id" => return Err(EsError::illegal(format!("unknown index sort field:[{field}]"))),
                None => return Err(no_doc_values(field)),
                Some(t) if t.is_text() => return Err(no_doc_values(field)),
                _ if self
                    .get(field)
                    .and_then(|f| f.extra.get("doc_values"))
                    .is_some_and(|d| json_word(d) == "false") =>
                {
                    return Err(no_doc_values(field))
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// Fields matching a pattern (`desc_*`, `metric_name._2gram`).
    pub fn matching(&self, pattern: &str) -> Vec<&FieldDef> {
        if !pattern.contains('*') {
            return self.fields.get(pattern).into_iter().collect();
        }
        self.fields
            .values()
            .filter(|f| !f.hidden && crate::util::named(pattern, &f.path))
            .collect()
    }

    /// Representation for GET _mapping (close to what ES stores).
    pub fn to_json(&self) -> J {
        let mut root = Map::new();
        let top: Vec<&FieldDef> = self
            .fields
            .values()
            .filter(|f| (f.source_path == f.path || f.alias_of.is_some()) && !f.hidden)
            .collect();
        for f in top {
            if let Some(target) = &f.alias_of {
                insert_path(&mut root, &f.path, json!({"type": "alias", "path": target}));
                continue;
            }
            let mut def = f.shown();
            crate::semantic::shown(self, f, &mut def);
            let subs: Vec<&FieldDef> = self.subs(&f.path).filter(|s| s.shingle == 0).collect();
            if !subs.is_empty() {
                let mut fs = Map::new();
                for s in subs {
                    let mut sub = s.shown();
                    crate::semantic::shown(self, s, &mut sub);
                    fs.insert(s.path[f.path.len() + 1..].to_string(), J::Object(sub));
                }
                def.insert("fields".into(), J::Object(fs));
            }
            insert_path(&mut root, &f.path, J::Object(def));
        }
        // objects with options and the declarations that hold no indexed field
        for (path, opts) in &self.declared {
            let mut subs = self.subs(path).filter(|_| self.is_binary(path)).peekable();
            if subs.peek().is_none() {
                merge_declared(&mut root, path, opts);
                continue;
            }
            let shown = subs.map(|s| (s.path[path.len() + 1..].to_string(), J::Object(s.shown())));
            let mut opts = opts.clone();
            opts["fields"] = J::Object(shown.collect());
            merge_declared(&mut root, path, &opts);
        }
        // objects without fields
        for path in &self.objects {
            merge_declared(&mut root, path, &json!({}));
        }
        fn name_empty(props: &mut Map<String, J>) {
            for o in props.values_mut().filter_map(J::as_object_mut) {
                match o.get_mut("properties").and_then(J::as_object_mut) {
                    Some(p) => name_empty(p),
                    None => {
                        o.entry("type").or_insert_with(|| json!("object"));
                    }
                }
            }
        }
        name_empty(&mut root);
        let mut m = Map::new();
        if let Some(meta) = &self.meta {
            m.insert("_meta".into(), meta.clone());
        }
        if self.routing_required {
            m.insert("_routing".into(), json!({"required": true}));
        }
        if let Some(s) = self.source.shown() {
            m.insert("_source".into(), s);
        }
        if self.dynamic_given || self.dynamic != Dynamic::True {
            m.insert(
                "dynamic".into(),
                J::String(match self.dynamic {
                    Dynamic::Strict => "strict".into(),
                    Dynamic::True => "true".into(),
                    _ => "false".into(),
                }),
            );
        }
        if let Some(b) = self.date_detection {
            m.insert("date_detection".into(), J::Bool(b));
        }
        if let Some(b) = self.numeric_detection {
            m.insert("numeric_detection".into(), J::Bool(b));
        }
        if let Some(f) = &self.dynamic_date_formats {
            m.insert("dynamic_date_formats".into(), json!(f));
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

/// Puts the options of an object (or a whole non-indexed field) at its place in the `properties` tree,
/// keeping the `properties` the fields below it have put there.
fn merge_declared(root: &mut Map<String, J>, path: &str, opts: &J) {
    let (head, rest) = match path.split_once('.') {
        Some((h, r)) => (h, Some(r)),
        None => (path, None),
    };
    let e = root.entry(head.to_string()).or_insert_with(|| json!({}));
    let Some(o) = e.as_object_mut() else { return };
    match rest {
        Some(r) => {
            let props = o.entry("properties").or_insert_with(|| json!({}));
            if let Some(p) = props.as_object_mut() {
                merge_declared(p, r, opts);
            }
        }
        None => {
            // options first, then the properties already collected
            let mut merged = opts.as_object().cloned().unwrap_or_default();
            merged.extend(std::mem::take(o));
            *o = merged;
        }
    }
}

/// The name, after that of a text with `index_phrases`, of the field with its pairs of words.
pub(crate) const PAIRS: &str = "._index_phrase";

/// The levels a mapping may have, whatever `index.mapping.depth.limit` says.
pub const MAX_LEVELS: usize = 100;
/// The patterns of all dynamic templates of an index.
const MAX_TEMPLATE_NAMES: usize = 10_000;

/// Refuses objects nested deeper than `index.mapping.depth.limit`; `path`: a field.
pub fn check_levels(path: &str, limit: usize) -> EsResult<()> {
    // (the object the field is in: its levels, and the root)
    let dots = path.bytes().filter(|&b| b == b'.').count();
    if dots + 1 > limit.min(MAX_LEVELS) {
        let object = path.rsplit_once('.').map_or(path, |(o, _)| o);
        let shown: String = object.chars().take(1_000).collect();
        return Err(EsError::illegal(format!(
            "Limit of mapping depth [{limit}] has been exceeded due to object field [{shown}]"
        )));
    }
    Ok(())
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
    /// index.sort.field / order (`missing` and `mode`: see [`Settings::sort_keys`])
    pub sort: Vec<(String, bool)>,
    pub analysis: J,
    pub creation: String,
    pub uuid: String,
    pub raw: J,
    /// index.requests.cache.enable (true by default)
    #[serde(default = "default_true")]
    pub request_cache: bool,
    /// a document with a `_routing` lives on the shard of its routing, as in Elasticsearch (indices made
    /// before this existed place every document by its `_id`)
    #[serde(default)]
    pub routed: bool,
    /// how the analysis settings are read (`analysis::VERSION`; 0 — an index made before versions existed)
    #[serde(default)]
    pub analysis_version: u32,
    /// the files the analysis settings name, as they were when the index was made
    #[serde(default, skip_serializing_if = "crate::analysis_files::Files::is_empty")]
    pub analysis_files: crate::analysis_files::Files,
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
            let key = if prefix.starts_with("index.") || prefix.starts_with("archived.") {
                prefix.to_string()
            } else {
                format!("index.{prefix}")
            };
            out.insert(key, v.clone());
        }
    }
}

/// Flat dotted settings (`{"a.b": 1}`) as the nested object Elasticsearch prints (`{"a": {"b": 1}}`).
const MAX_SETTING_PARTS: usize = 50;

pub fn nest_settings<'a>(flat: impl IntoIterator<Item = (&'a String, &'a J)>) -> J {
    let mut root = Map::new();
    for (k, v) in flat {
        let mut cur = &mut root;
        // (a name of a hundred thousand dots is no path)
        let mut parts = k.splitn(MAX_SETTING_PARTS, '.').peekable();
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
    crate::jmap::settings(&J::Object(root))
}

fn as_list(v: Option<&J>) -> Vec<String> {
    match v {
        Some(J::Array(a)) => a.iter().filter_map(|x| x.as_str().map(String::from)).collect(),
        Some(J::String(s)) => s.split(',').map(|x| x.trim().to_string()).collect(),
        _ => vec![],
    }
}

/// A plain value as text: `true` for both `true` and `"true"`.
pub(crate) fn json_word(v: &J) -> String {
    v.as_str().map(String::from).unwrap_or_else(|| v.to_string())
}

/// Refuses a [dynamic] of an object that would be taken for the one of its parent.
fn object_dynamic(name: &str, d: &J) -> EsResult<()> {
    let word = json_word(d);
    if matches!(word.as_str(), "true" | "false") || word.eq_ignore_ascii_case("strict") {
        return Ok(());
    }
    if word.eq_ignore_ascii_case("runtime") {
        return Err(EsError::mapper_parsing(
            "Failed to parse mapping: [dynamic] value [runtime] is not supported by this server",
        ));
    }
    let mut e = EsError::mapper_parsing(format!(
        "Failed to parse mapping: Could not convert [{name}.dynamic] to boolean"
    ));
    let why = format!("Failed to parse value [{word}] as only [true] or [false] are allowed.");
    e.extra
        .push(("caused_by".into(), J::Object(EsError::illegal(why).cause())));
    Err(e)
}

/// The parameters that cannot change, for what is indexed was made by them, with their defaults.
fn check_fixed(path: &str, old: &FieldDef, ty: &FType, v: &J) -> EsResult<()> {
    if matches!(ty, FType::DenseVector(_)) {
        return Ok(());
    }
    let mut why = String::new();
    let mut differs = |name: &str, was: &str, now: &str| {
        if was != now {
            why.push_str(&format!("\n\tCannot update parameter [{name}] from [{was}] to [{now}]"));
        }
    };
    for (name, default) in [
        ("index", "true"),
        ("store", "false"),
        ("doc_values", "true"),
        ("null_value", "null"),
        ("normalizer", "null"),
        ("similarity", "null"),
        ("term_vector", "no"),
        ("position_increment_gap", "100"),
        ("index_phrases", "false"),
        ("index_prefixes", "null"),
        ("time_series_metric", "null"),
        ("on_script_error", "fail"),
        ("max_shingle_size", "3"),
        ("enable_position_increments", "true"),
        ("positive_score_impact", "true"),
        ("time_series_dimension", "false"),
        ("index_options", "positions"),
    ] {
        if name == "index_options" && !ty.is_text() {
            continue;
        }
        let word = |v: Option<&J>| v.map_or_else(|| default.to_string(), json_word);
        let kept = |v: Option<&J>| v.and_then(|v| crate::mapvalues::kept(old.type_name(), name, v));
        differs(
            name,
            &word(kept(old.extra.get(name)).as_ref()),
            &word(kept(v.get(name)).as_ref()),
        );
    }
    if let (Some(was), Some(now)) = (&old.constant, v.get("value").filter(|v| !v.is_null())) {
        differs("value", was, &json_word(now));
    }
    let script = crate::fieldscript::printed;
    differs("script", &script(old.extra.get("script")), &script(v.get("script")));
    if crate::aggmetric::is(old) {
        let list = |v: Option<&J>| format!("[{}]", crate::aggmetric::metrics_of(v).join(", "));
        differs("metrics", &list(old.extra.get("metrics")), &list(v.get("metrics")));
        let one = |v: Option<&J>| v.map_or_else(|| "null".to_string(), json_word);
        let (was, now) = (old.extra.get("default_metric"), v.get("default_metric"));
        differs("default_metric", &one(was), &one(now));
    }
    use crate::ranges::RangeKind::Date as Dates;
    if let (FType::Date { format: was }, FType::Date { format: now })
    | (FType::Range(Dates { format: was }), FType::Range(Dates { format: now })) = (&old.ty, ty)
    {
        differs("format", was, now);
    }
    // (documents have been linked by them: there may be more, not fewer)
    if old.type_name() == "join" && v.get("relations").is_some() {
        let now = crate::join::pairs(v);
        for (p, c) in crate::join::relations(old).iter().filter(|r| !now.contains(r)) {
            why.push_str(&format!(
                "\n\tCannot remove child [{c}] of parent [{p}] in join field [{path}]"
            ));
        }
    }
    if why.is_empty() {
        return Ok(());
    }
    Err(EsError::illegal(format!(
        "Mapper for [{path}] conflicts with existing mapper:{why}"
    )))
}

/// The types that no field within `fields` has.
fn within_multifield(path: &str, name: &str, v: &J) -> EsResult<()> {
    let why = match v.get("type").and_then(|t| t.as_str()) {
        None => {
            return Err(EsError::mapper_parsing(format!(
                "no type specified for property [{name}]"
            )))
        }
        Some(t @ ("object" | "nested" | "alias" | "passthrough" | "geo_shape" | "percolator")) => {
            format!("Type [{t}] cannot be used in multi field")
        }
        Some(
            t @ ("dense_vector"
            | "sparse_vector"
            | "rank_features"
            | "histogram"
            | "exponential_histogram"
            | "tdigest"
            | "aggregate_metric_double"),
        ) => format!("Field [{name}] of type [{t}] can't be used in multifields"),
        // (an exception of Java: the root of the answer is the one around it)
        Some("join") => {
            let why = format!("join field [{path}] cannot be added inside an object or in a multi-field");
            return Err(crate::mapcheck::failed(EsError::illegal(why)));
        }
        Some(_) => return Ok(()),
    };
    Err(crate::mapcheck::failed(EsError::mapper_parsing(why)))
}

/// Declared again, a field keeps its type and its analyzer: what is indexed was made by them.
fn unchanged(path: &str, old: &FieldDef, declared: &str, ty: &FType, v: &J) -> EsResult<()> {
    let was = old.type_name();
    if was != declared {
        return Err(EsError::illegal(format!(
            "mapper [{path}] cannot be changed from type [{was}] to [{declared}]"
        )));
    }
    check_fixed(path, old, ty, v)?;
    if let (Some(was), Some(now)) = (
        old.scaling,
        v.get("scaling_factor").and_then(|f| json_word(f).parse::<f64>().ok()),
    ) {
        if was != now {
            return Err(EsError::illegal(format!(
                "Mapper for [{path}] conflicts with existing mapper:\n\tCannot update parameter [scaling_factor] from [{was:?}] to [{now:?}]"
            )));
        }
    }
    if let (FType::Text { analyzer: a, .. }, FType::Text { analyzer: b, .. })
    | (FType::SearchAsYouType { analyzer: a }, FType::SearchAsYouType { analyzer: b }) = (&old.ty, ty)
    {
        if a != b {
            let shown = |n: &str| {
                if n == "standard" {
                    "default".to_string()
                } else {
                    n.to_string()
                }
            };
            return Err(EsError::illegal(format!(
                "Mapper for [{path}] conflicts with existing mapper:\n\tCannot update parameter [analyzer] from [{}] to [{}]",
                shown(a),
                shown(b)
            )));
        }
    }
    Ok(())
}

/// The replicas of an index that names no number.
const DEFAULT_REPLICAS: u32 = 1;

/// A change of settings with the default in the place of a `number_of_replicas` of null. (A cluster state gets the
/// number: masters of 1.3.2 take null for no change.)
pub(crate) fn with_default_replicas(update: &J) -> std::borrow::Cow<'_, J> {
    const KEY: &str = "index.number_of_replicas";
    let mut flat = BTreeMap::new();
    flatten_settings("", update.get("settings").unwrap_or(update), &mut flat);
    if flat.get(KEY).is_none_or(|n| !n.is_null()) {
        return std::borrow::Cow::Borrowed(update);
    }
    flat.insert(KEY.into(), json!(DEFAULT_REPLICAS));
    std::borrow::Cow::Owned(J::Object(flat.into_iter().collect()))
}

/// A number of the settings that must fit an `int`, as Elasticsearch reads it; absent or null: `None`.
fn int_setting(flat: &BTreeMap<String, J>, key: &str) -> EsResult<Option<u32>> {
    Ok(whole_setting(flat, key, i32::MAX as i64)?.map(|n| n as u32))
}

/// A whole number from 0 to `max`.
fn whole_setting(flat: &BTreeMap<String, J>, key: &str, max: i64) -> EsResult<Option<u64>> {
    let Some(v) = flat.get(key).filter(|v| !v.is_null()) else {
        return Ok(None);
    };
    let text = json_word(v);
    let bad = |why: &str| {
        Err(EsError::illegal(format!(
            "Failed to parse value [{text}] for setting [{key}]{why}"
        )))
    };
    match text.parse::<i64>() {
        Ok(n) if n < 0 => bad(" must be >= 0"),
        Ok(n) if n <= max => Ok(Some(n as u64)),
        _ => bad(""),
    }
}

pub(crate) fn num(v: Option<&J>) -> Option<u64> {
    match v {
        Some(J::Number(n)) => n.as_u64(),
        Some(J::String(s)) => s.parse().ok(),
        _ => None,
    }
}

/// Settings that a version before 1.3 took and this one refuses, as that version read them: a number that is none is
/// left out (the default), one that is too large is the largest. For what is stored: an index must open.
pub(crate) fn as_read_before(v: &J) -> J {
    let mut flat = BTreeMap::new();
    flatten_settings("", v, &mut flat);
    for key in [
        "index.number_of_shards",
        "index.number_of_replicas",
        "index.max_result_window",
        "index.mapping.total_fields.limit",
    ] {
        if int_setting(&flat, key).is_err() {
            match num(flat.get(key)) {
                Some(n) => flat.insert(key.into(), J::from(n.min(i32::MAX as u64))),
                None => flat.remove(key),
            };
        }
    }
    J::Object(flat.into_iter().collect())
}

/// The setting that says that an index is closed.
pub const CLOSED: &str = "index.verified_before_close";

/// Why the rows of an index cannot be in the order of a field, where its type does not tell already.
fn no_index_sort(field: &str, f: &FieldDef) -> Option<String> {
    if f.alias_of.is_some() {
        return Some(format!("Cannot use alias [{field}] as an index sort field"));
    }
    let geo = |t: &str| format!("can't sort on {t} field without using specific sorting feature, like geo_distance");
    Some(match f.type_name() {
        "geo_point" => geo("geo_point or point"),
        "geo_shape" => geo("geo_shape"),
        "wildcard" | "constant_keyword" | "scaled_float" => format!("invalid index sort field:[{field}]"),
        "rank_feature" | "rank_features" => {
            format!(
                "[{}] fields do not support sorting, scripting or aggregating",
                f.type_name()
            )
        }
        "histogram" => "can't sort on the [histogram] field".into(),
        "binary" => format!(
            "Can't load fielddata on [{field}] because fielddata is unsupported on fields of type [binary]. Use doc values instead."
        ),
        "completion" => format!("Fielddata is not supported on field [{field}] of type [completion]"),
        _ => return None,
    })
}

fn no_doc_values(field: &str) -> EsError {
    EsError::illegal(format!("docvalues not found for index sort field:[{field}]"))
}

/// A field of `index.sort.field` and how the rows of a segment follow its values.
#[derive(Clone, Debug)]
pub struct IndexSort {
    pub field: String,
    pub desc: bool,
    /// rows without a value lead
    pub missing_first: bool,
    /// of several values the largest one counts, not the smallest
    pub largest: bool,
}

impl IndexSort {
    /// How a row without a value stands to one with a value.
    pub fn of_missing(&self) -> std::cmp::Ordering {
        match self.missing_first {
            true => std::cmp::Ordering::Less,
            false => std::cmp::Ordering::Greater,
        }
    }

    /// Whether that is how a search sorts by the field that names nothing but the order: the rows of a segment of an
    /// index made before 1.4.0 follow that whatever the settings say.
    pub fn is_usual(&self) -> bool {
        !self.missing_first && self.largest == self.desc
    }
}

impl Settings {
    /// The order of the rows of a segment (`index.sort.*`).
    pub fn sort_keys(&self) -> Vec<IndexSort> {
        if self.sort.is_empty() {
            return Vec::new();
        }
        let missing = as_list(self.raw.get("index.sort.missing"));
        let modes = as_list(self.raw.get("index.sort.mode"));
        let keys = self.sort.iter().enumerate().map(|(i, (field, desc))| IndexSort {
            field: field.clone(),
            desc: *desc,
            missing_first: missing.get(i).is_some_and(|m| m == "_first"),
            largest: modes.get(i).map_or(*desc, |m| m.eq_ignore_ascii_case("max")),
        });
        keys.collect()
    }

    pub fn parse(v: &J, uuid: String, now_ms: u128) -> EsResult<Settings> {
        let mut flat = BTreeMap::new();
        flatten_settings("", v, &mut flat);
        lifecycle_check(&flat)?;
        let shards = int_setting(&flat, "index.number_of_shards")?.unwrap_or(1);
        if shards == 0 || shards > 1024 {
            let bound = if shards == 0 { ">= 1" } else { "<= 1024" };
            return Err(EsError::illegal(format!(
                "Failed to parse value [{shards}] for setting [index.number_of_shards] must be {bound}"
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
            replicas: int_setting(&flat, "index.number_of_replicas")?.unwrap_or(1),
            refresh_interval: flat
                .get("index.refresh_interval")
                .filter(|x| !x.is_null())
                .map(json_word),
            max_result_window: int_setting(&flat, "index.max_result_window")?.unwrap_or(10_000) as usize,
            total_fields_limit: whole_setting(&flat, "index.mapping.total_fields.limit", i64::MAX)?.unwrap_or(1000)
                as usize,
            sort,
            analysis: flat.get("index.analysis").cloned().unwrap_or(J::Null),
            creation: now_ms.to_string(),
            uuid,
            request_cache: !matches!(flat.get("index.requests.cache.enable"), Some(J::Bool(false)))
                && flat.get("index.requests.cache.enable").and_then(|x| x.as_str()) != Some("false"),
            routed: true,
            analysis_version: crate::analysis::VERSION,
            analysis_files: Default::default(),
            raw: J::Object(flat.into_iter().collect()),
        })
    }

    /// Change dynamic settings (PUT _settings).
    pub fn update(&mut self, v: &J) -> EsResult<()> {
        let mut flat = BTreeMap::new();
        flatten_settings("", v, &mut flat);
        // (a name with `*` stands for those that are set, to remove them)
        let many = |(k, v): &(&String, &J)| k.contains('*') && v.is_null();
        for pattern in flat.iter().filter(many).map(|(k, _)| k.clone()).collect::<Vec<_>>() {
            flat.remove(&pattern);
            let set = self.raw.as_object().into_iter().flatten();
            // (what cannot be changed stays)
            let free = |k: &str| k != CLOSED && crate::ixsettings::may_change(k);
            let these = set.filter(|(k, _)| crate::util::named(&pattern, k) && free(k));
            let these: Vec<String> = these.map(|(k, _)| k.clone()).collect();
            flat.extend(these.into_iter().map(|k| (k, J::Null)));
        }
        lifecycle_check(&flat)?;
        // (all of them before the first change)
        let replicas = int_setting(&flat, "index.number_of_replicas")?;
        let window = int_setting(&flat, "index.max_result_window")?;
        let fields = whole_setting(&flat, "index.mapping.total_fields.limit", i64::MAX)?;
        for (k, x) in &flat {
            match k.as_str() {
                "index.number_of_shards" => {
                    return Err(EsError::illegal(
                        "final index setting [index.number_of_shards], not updateable",
                    ))
                }
                "index.refresh_interval" => self.refresh_interval = Some(x).filter(|x| !x.is_null()).map(json_word),
                "index.requests.cache.enable" => {
                    self.request_cache = !(x == &J::Bool(false) || x.as_str() == Some("false"))
                }
                "index.number_of_replicas" => self.replicas = replicas.unwrap_or(DEFAULT_REPLICAS),
                "index.max_result_window" => self.max_result_window = window.unwrap_or(10_000) as usize,
                "index.mapping.total_fields.limit" => self.total_fields_limit = fields.unwrap_or(1000) as usize,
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

    /// How often what was written becomes visible to searches; `None`: only when it is asked for.
    pub fn refresh_every(&self) -> Option<std::time::Duration> {
        const DEFAULT: std::time::Duration = std::time::Duration::from_secs(1);
        match &self.refresh_interval {
            None => Some(DEFAULT),
            // (one that no version should have taken is none)
            Some(text) => crate::ixsettings::time("index.refresh_interval", text)
                .unwrap_or(Some(DEFAULT))
                .filter(|every| !every.is_zero()),
        }
    }

    fn journal_setting(&self, name: &str) -> Option<&str> {
        self.raw.get(format!("index.translog.{name}")).and_then(J::as_str)
    }

    /// `index.translog.durability`: a write is on the disk before it is acknowledged.
    pub fn synced_writes(&self) -> bool {
        self.journal_setting("durability")
            .is_none_or(|d| !d.eq_ignore_ascii_case("async"))
    }

    /// `index.translog.sync_interval`: how long an asynchronous write may not be on the disk.
    pub fn sync_interval(&self) -> std::time::Duration {
        const DEFAULT: std::time::Duration = std::time::Duration::from_secs(5);
        let text = self.journal_setting("sync_interval");
        text.and_then(|t| {
            crate::ixsettings::time("index.translog.sync_interval", t)
                .ok()
                .flatten()
        })
        .unwrap_or(DEFAULT)
    }

    /// `index.translog.flush_threshold_size`: the size of the journal at which the buffers are written out.
    pub fn journal_most(&self) -> u64 {
        const DEFAULT: u64 = 512 << 20;
        let text = self.journal_setting("flush_threshold_size");
        text.and_then(crate::datastream::byte_size).unwrap_or(DEFAULT)
    }

    /// Whether the index is closed. (Elasticsearch has the same setting, which only closing and opening change.)
    pub fn is_closed(&self) -> bool {
        self.raw.get(CLOSED) == Some(&J::Bool(true))
    }

    /// The settings as `GET _settings` shows them; `flat`: with dotted names (`flat_settings=true`).
    pub fn shown(&self, name: &str, flat: bool) -> J {
        let mut all: BTreeMap<String, J> = BTreeMap::new();
        if let J::Object(raw) = &self.raw {
            for (k, v) in raw {
                if k == "index." || k == "index.analysis" || k.starts_with("index.analysis.") {
                    continue;
                }
                let v = match v {
                    J::Number(n) => J::String(n.to_string()),
                    J::Bool(b) => J::String(b.to_string()),
                    other => other.clone(),
                };
                all.insert(k.clone(), v);
            }
        }
        let mut put = |k: &str, v: &str| all.insert(format!("index.{k}"), J::String(v.into()));
        put("number_of_shards", &self.shards.to_string());
        put("number_of_replicas", &self.replicas.to_string());
        put("creation_date", &self.creation);
        put("uuid", &self.uuid);
        put("version.created", crate::VERSION_ID);
        // (a restored index keeps the name it was created with)
        all.entry("index.provided_name".into())
            .or_insert_with(|| J::String(name.into()));
        // (what Elasticsearch gives every new index; here there is one tier only)
        let tier = if name.starts_with(".ds-") {
            "data_hot"
        } else {
            "data_content"
        };
        all.entry("index.routing.allocation.include._tier_preference".into())
            .or_insert_with(|| tier.into());
        if !self.analysis.is_null() {
            all.insert("index.analysis".into(), self.analysis.clone());
        }
        if flat {
            let mut out = BTreeMap::new();
            all.iter().for_each(|(k, v)| dotted(k, v, &mut out));
            J::Object(out.into_iter().collect())
        } else {
            nest_settings(&all)
        }
    }
}

/// A setting with its nested values as dotted names, every value a string (or a list of them).
pub fn dotted(name: &str, v: &J, out: &mut BTreeMap<String, J>) {
    let text = |v: &J| match v {
        J::Number(_) | J::Bool(_) => J::String(v.to_string()),
        _ => v.clone(),
    };
    match v {
        J::Object(o) => o.iter().for_each(|(k, x)| dotted(&format!("{name}.{k}"), x, out)),
        J::Array(a) => {
            out.insert(name.into(), J::Array(a.iter().map(text).collect()));
        }
        _ => {
            out.insert(name.into(), text(v));
        }
    }
}

/// The `index.lifecycle.*` settings (see `ilmrun`).
fn lifecycle_check(flat: &BTreeMap<String, J>) -> EsResult<()> {
    crate::ilmrun::check_settings(flat)
}

#[cfg(test)]
mod dynamic_tests {
    use super::*;

    #[test]
    fn replicas_of_null_are_sent_as_the_default() {
        let sent = |u: J| with_default_replicas(&u).into_owned();
        let one = json!({"index.number_of_replicas": 1});
        for u in [
            json!({"index.number_of_replicas": null}),
            json!({"index": {"number_of_replicas": null}}),
            json!({"settings": {"number_of_replicas": null}}),
        ] {
            assert_eq!(sent(u), one);
        }
        let same = json!({"settings": {"index": {"number_of_replicas": 2, "refresh_interval": null}}});
        assert_eq!(sent(same.clone()), same);
    }

    /// A text is no object because of the `keyword` within it.
    #[test]
    fn a_field_with_fields_is_no_object() {
        let mut m = Mapping::default();
        m.dynamic_field("e", &json!("some words")).unwrap();
        m.dynamic_field("o.k", &json!("some words")).unwrap();
        assert!(m.get("e.keyword").is_some());
        assert!(m.new_object("e") && !m.new_object("o") && m.new_object("other"));
    }

    #[test]
    fn date_detection_and_template_merge() {
        let mut m = Mapping::from_json(&json!({
            "dynamic_templates": [{"a": {"match": ["x*", "y*"], "mapping": {"type": "keyword"}}}]
        }))
        .unwrap();
        m.dynamic_field("d", &json!("2015-01-01")).unwrap();
        assert!(matches!(m.get("d").unwrap().ty, FType::Date { .. }));
        m.dynamic_field("s", &json!("hello")).unwrap();
        assert!(!matches!(
            m.get("s").unwrap().ty,
            FType::Keyword { .. } | FType::Date { .. }
        ));
        m.dynamic_field("y1", &json!("hello")).unwrap();
        m.update(&json!({"dynamic_templates": [{"a": {"match": "z*", "mapping": {"type": "keyword"}}}]}))
            .unwrap();
        assert_eq!(m.dynamic_templates.len(), 1);
        assert!(m
            .update(&json!({"dynamic_templates": [{"b": {"match_pattern": "bogus", "mapping": {}}}]}))
            .is_err());
    }
}
