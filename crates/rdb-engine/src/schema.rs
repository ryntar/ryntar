//! Table schema and scalar values.
use rdb_common::{Error, Result};
use rdb_format::ColType;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug)]
pub enum Value {
    Null,
    F64(f64),
    I64(i64),
    Str(Vec<u8>),
}
/// Value equality is bitwise for double: NaN equals NaN, and −0.0 differs from +0.0.
/// This is how query results are compared (the engine returns exactly the bits that were loaded).
impl PartialEq for Value {
    fn eq(&self, o: &Value) -> bool {
        match (self, o) {
            (Value::Null, Value::Null) => true,
            (Value::F64(a), Value::F64(b)) => a.to_bits() == b.to_bits(),
            (Value::I64(a), Value::I64(b)) => a == b,
            (Value::Str(a), Value::Str(b)) => a == b,
            _ => false,
        }
    }
}

impl Value {
    pub fn str(s: &str) -> Value {
        Value::Str(s.as_bytes().to_vec())
    }
    pub fn is_null(&self) -> bool {
        matches!(self, Value::Null)
    }
    /// Numeric value as f64 (long is converted).
    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Value::F64(v) => Some(*v),
            Value::I64(v) => Some(*v as f64),
            _ => None,
        }
    }
    pub fn as_bytes(&self) -> Option<&[u8]> {
        match self {
            Value::Str(s) => Some(s),
            _ => None,
        }
    }
}

/// The double as a long, if it is one exactly.
pub fn exact_i64(x: f64) -> Option<i64> {
    // (-2^63 is a double, 2^63 is the first that no long equals)
    let long = x.fract() == 0.0 && x >= i64::MIN as f64 && x < -(i64::MIN as f64);
    long.then_some(x as i64)
}

/// A long against a double, by value: `None` against NaN.
pub fn cmp_i64_f64(a: i64, b: f64) -> Option<std::cmp::Ordering> {
    use std::cmp::Ordering;
    if b.is_nan() {
        None
    } else if b >= -(i64::MIN as f64) {
        Some(Ordering::Less)
    } else if b < i64::MIN as f64 {
        Some(Ordering::Greater)
    } else {
        let whole = b.trunc();
        Some(a.cmp(&(whole as i64)).then(whole.total_cmp(&b)))
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ColumnDef {
    pub id: u32,
    pub name: String,
    pub ty: ColType,
    /// Normalize strings to NFC on load.
    #[serde(default)]
    pub nfc: bool,
    /// Bloom filter over values (for keyword).
    #[serde(default)]
    pub bloom: bool,
    /// Inverted index: None — automatic by cardinality.
    #[serde(default)]
    pub inverted: Option<bool>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TableSchema {
    pub columns: Vec<ColumnDef>,
    /// Document key keyword column: load idempotency, routing, stable order.
    pub doc_key: u32,
    /// Sort key of rows within a segment.
    #[serde(default)]
    pub sort_key: Vec<u32>,
}

impl TableSchema {
    pub fn new(columns: Vec<ColumnDef>, doc_key: u32, sort_key: Vec<u32>) -> Result<Self> {
        let s = TableSchema {
            columns,
            doc_key,
            sort_key,
        };
        s.validate()?;
        Ok(s)
    }
    pub fn validate(&self) -> Result<()> {
        let mut ids: Vec<u32> = self.columns.iter().map(|c| c.id).collect();
        ids.sort_unstable();
        if ids.windows(2).any(|w| w[0] == w[1]) {
            return Err(Error::invalid("schema: duplicate column id"));
        }
        let mut names: Vec<&str> = self.columns.iter().map(|c| c.name.as_str()).collect();
        names.sort_unstable();
        if names.windows(2).any(|w| w[0] == w[1]) {
            return Err(Error::invalid("schema: duplicate column name"));
        }
        match self.col(self.doc_key) {
            Some(c) if c.ty == ColType::Keyword => {}
            _ => return Err(Error::invalid("schema: doc_key must be an existing keyword column")),
        }
        for k in &self.sort_key {
            if self.col(*k).is_none() {
                return Err(Error::invalid(format!("schema: sort key column {k} does not exist")));
            }
        }
        Ok(())
    }
    pub fn col(&self, id: u32) -> Option<&ColumnDef> {
        // dense ids — direct hit
        self.columns
            .get(id as usize)
            .filter(|c| c.id == id)
            .or_else(|| self.columns.iter().find(|c| c.id == id))
    }
    pub fn by_name(&self, name: &str) -> Option<&ColumnDef> {
        self.columns.iter().find(|c| c.name == name)
    }
    pub fn ty(&self, id: u32) -> Result<ColType> {
        self.col(id)
            .map(|c| c.ty)
            .ok_or_else(|| Error::invalid(format!("unknown column id {id}")))
    }
}

/// Convenient column constructor for tests and the generator.
pub fn col(id: u32, name: &str, ty: ColType) -> ColumnDef {
    ColumnDef {
        id,
        name: name.to_string(),
        ty,
        nfc: false,
        bloom: false,
        inverted: None,
    }
}
