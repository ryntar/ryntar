//! Колоночные батчи в раскладке Apache Arrow.
//!
//! * числовой массив: непрерывный буфер значений (`Vec<f64>`/`Vec<i64>`, выравнивание 8 байт) +
//!   необязательная битовая карта validity (младший бит первым);
//! * строки: `offsets` + `data` (Arrow Utf8) либо словарный массив: коды `u32` + общий словарь.
//!
//! Этого достаточно, чтобы позже отдавать буферы в Arrow C Data Interface без копирования.
use crate::schema::Value;
use cdb_codec::Bitmap;
use cdb_format::StrVec;
use std::sync::Arc;

#[derive(Clone, Debug)]
pub enum Array {
    F64 {
        values: Vec<f64>,
        validity: Option<Bitmap>,
    },
    I64 {
        values: Vec<i64>,
        validity: Option<Bitmap>,
    },
    Str {
        values: StrVec,
        validity: Option<Bitmap>,
    },
    /// Словарно закодированные строки: фильтры и группировка работают по кодам.
    Dict {
        codes: Vec<u32>,
        validity: Option<Bitmap>,
        dict: Arc<StrVec>,
    },
}

impl Array {
    pub fn len(&self) -> usize {
        match self {
            Array::F64 { values, .. } => values.len(),
            Array::I64 { values, .. } => values.len(),
            Array::Str { values, .. } => values.len(),
            Array::Dict { codes, .. } => codes.len(),
        }
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    pub fn validity(&self) -> Option<&Bitmap> {
        match self {
            Array::F64 { validity, .. }
            | Array::I64 { validity, .. }
            | Array::Str { validity, .. }
            | Array::Dict { validity, .. } => validity.as_ref(),
        }
    }
    pub fn is_valid(&self, i: usize) -> bool {
        i < self.len() && self.validity().is_none_or(|v| v.get(i))
    }
    pub fn null_count(&self) -> usize {
        self.validity().map_or(0, |v| self.len() - v.count_ones())
    }
    pub fn value(&self, i: usize) -> Value {
        if !self.is_valid(i) {
            return Value::Null;
        }
        match self {
            Array::F64 { values, .. } => Value::F64(values[i]),
            Array::I64 { values, .. } => Value::I64(values[i]),
            Array::Str { values, .. } => Value::Str(values.get(i).to_vec()),
            Array::Dict { codes, dict, .. } => Value::Str(dict.get(codes[i] as usize).to_vec()),
        }
    }
    pub fn heap_bytes(&self) -> usize {
        self.validity().map_or(0, |v| v.heap_bytes())
            + match self {
                Array::F64 { values, .. } => values.capacity() * 8,
                Array::I64 { values, .. } => values.capacity() * 8,
                Array::Str { values, .. } => values.heap_bytes(),
                Array::Dict { codes, .. } => codes.capacity() * 4,
            }
    }
    /// Выбрать строки по индексам (gather).
    pub fn take(&self, idx: &[u32]) -> Array {
        let validity = self
            .validity()
            .map(|v| Bitmap::from_fn(idx.len(), |i| v.get(idx[i] as usize)));
        match self {
            Array::F64 { values, .. } => Array::F64 {
                values: idx.iter().map(|i| values[*i as usize]).collect(),
                validity,
            },
            Array::I64 { values, .. } => Array::I64 {
                values: idx.iter().map(|i| values[*i as usize]).collect(),
                validity,
            },
            Array::Str { values, .. } => {
                let mut s = StrVec::with_capacity(idx.len(), 0);
                for i in idx {
                    s.push(values.get(*i as usize));
                }
                Array::Str { values: s, validity }
            }
            Array::Dict { codes, dict, .. } => Array::Dict {
                codes: idx.iter().map(|i| codes[*i as usize]).collect(),
                validity,
                dict: dict.clone(),
            },
        }
    }
    /// Байты строки `i` (для строковых массивов).
    pub fn str_at(&self, i: usize) -> Option<&[u8]> {
        if !self.is_valid(i) {
            return None;
        }
        match self {
            Array::Str { values, .. } => Some(values.get(i)),
            Array::Dict { codes, dict, .. } => Some(dict.get(codes[i] as usize)),
            _ => None,
        }
    }

    /// Собрать массив из значений (тип — по первому не-null; пустой/целиком null → F64).
    pub fn from_values(vals: &[Value]) -> Array {
        let n = vals.len();
        let validity = Bitmap::from_fn(n, |i| !vals[i].is_null());
        let validity = (!validity.all()).then_some(validity);
        match vals.iter().find(|v| !v.is_null()) {
            Some(Value::Str(_)) => {
                let mut s = StrVec::with_capacity(n, 0);
                for v in vals {
                    s.push(v.as_bytes().unwrap_or(&[]));
                }
                Array::Str { values: s, validity }
            }
            Some(Value::I64(_)) => Array::I64 {
                values: vals
                    .iter()
                    .map(|v| if let Value::I64(x) = v { *x } else { 0 })
                    .collect(),
                validity,
            },
            _ => Array::F64 {
                values: vals.iter().map(|v| v.as_f64().unwrap_or(0.0)).collect(),
                validity,
            },
        }
    }
}

/// Батч: набор колонок одинаковой длины, адресуемых по id колонки схемы.
#[derive(Clone, Debug, Default)]
pub struct Batch {
    pub rows: usize,
    pub columns: Vec<(u32, Array)>,
}

impl Batch {
    pub fn new(rows: usize) -> Self {
        Batch {
            rows,
            columns: Vec::new(),
        }
    }
    pub fn with(mut self, id: u32, a: Array) -> Self {
        debug_assert_eq!(a.len(), self.rows);
        self.columns.push((id, a));
        self
    }
    pub fn column(&self, id: u32) -> Option<&Array> {
        self.columns.iter().find(|(c, _)| *c == id).map(|(_, a)| a)
    }
    pub fn value(&self, id: u32, row: usize) -> Value {
        self.column(id).map_or(Value::Null, |a| a.value(row))
    }
    pub fn heap_bytes(&self) -> usize {
        self.columns.iter().map(|(_, a)| a.heap_bytes()).sum()
    }
    pub fn take(&self, idx: &[u32]) -> Batch {
        Batch {
            rows: idx.len(),
            columns: self.columns.iter().map(|(c, a)| (*c, a.take(idx))).collect(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Раскладка буферов соответствует спецификации Arrow (columnar format).
    #[test]
    fn arrow_layout() {
        let a = Array::from_values(&[Value::F64(1.5), Value::Null, Value::F64(-2.0)]);
        let Array::F64 { values, validity } = &a else { panic!() };
        // validity: LSB-first, 1 = значение задано → 0b101
        let mut bytes = Vec::new();
        validity.as_ref().unwrap().to_bytes(&mut bytes);
        assert_eq!(bytes, vec![0b0000_0101]);
        // буфер значений: непрерывные f64 native-endian, выровнен на 8
        assert_eq!(values.as_ptr() as usize % 8, 0);
        assert_eq!(values.len(), 3);
        assert_eq!(a.null_count(), 1);

        let s = Array::from_values(&[Value::str("ab"), Value::Null, Value::str("привет")]);
        let Array::Str { values, .. } = &s else { panic!() };
        let (offsets, data) = values.arrow_buffers();
        assert_eq!(offsets, &[0, 2, 2, 14]); // n+1 смещений, null — пустой диапазон
        assert_eq!(data, "abпривет".as_bytes());
        assert_eq!(s.value(2), Value::str("привет"));
        assert_eq!(s.value(1), Value::Null);
        assert_eq!(s.value(99), Value::Null);

        let dict = Arc::new(StrVec::from_iter([b"x".as_slice(), b"yy".as_slice()]));
        let d = Array::Dict {
            codes: vec![1, 0, 1],
            validity: None,
            dict,
        };
        assert_eq!(d.value(0), Value::str("yy"));
        let b = Batch::new(3).with(7, a).with(9, d);
        assert_eq!(b.value(7, 2), Value::F64(-2.0));
        assert_eq!(b.value(8, 0), Value::Null);
        assert!(b.heap_bytes() > 0);
    }
}
