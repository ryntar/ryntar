//! Схема таблицы и скалярные значения.
use cdb_common::{Error, Result};
use cdb_format::ColType;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug)]
pub enum Value {
    Null,
    F64(f64),
    I64(i64),
    Str(Vec<u8>),
}
/// Равенство значений побитовое для double: NaN равен NaN, а −0.0 отличается от +0.0.
/// Так сравниваются результаты запросов (движок возвращает ровно те биты, что были загружены).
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
    /// Числовое значение как f64 (long приводится).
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

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ColumnDef {
    pub id: u32,
    pub name: String,
    pub ty: ColType,
    /// Нормализовать строки в NFC при загрузке.
    #[serde(default)]
    pub nfc: bool,
    /// Bloom-фильтр по значениям (для keyword).
    #[serde(default)]
    pub bloom: bool,
    /// Обратный индекс: None — автоматически по кардинальности.
    #[serde(default)]
    pub inverted: Option<bool>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TableSchema {
    pub columns: Vec<ColumnDef>,
    /// Keyword-колонка ключа документа: идемпотентность загрузки, маршрутизация, стабильный порядок.
    pub doc_key: u32,
    /// Ключ сортировки строк внутри сегмента.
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
        // плотные id — прямое попадание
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

/// Удобный конструктор колонок для тестов и генератора.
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
