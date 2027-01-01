//! Columnar batches in the Apache Arrow layout.
//!
//! * numeric array: a contiguous value buffer (`Vec<f64>`/`Vec<i64>`, 8-byte alignment) +
//!   an optional validity bitmap (least significant bit first);
//! * strings: `offsets` + `data` (Arrow Utf8) or a dictionary array: `u32` codes + a shared dictionary.
//!
//! This is enough to later hand buffers to the Arrow C Data Interface without copying.
use crate::schema::{exact_i64, Value};
use rdb_codec::Bitmap;
use rdb_common::{Error, Result};
use rdb_format::StrVec;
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
    /// Dictionary-encoded strings: filters and grouping work on codes.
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
                Array::Dict { codes, dict, .. } => codes.capacity() * 4 + dict.heap_bytes(),
            }
    }
    /// The entries of the dictionary that rows use (`None` — not a dictionary array). A row whose code is outside the
    /// dictionary is an error: there is no value to store for it.
    pub fn used_entries(&self) -> Result<Option<Bitmap>> {
        let Array::Dict { codes, dict, validity } = self else {
            return Ok(None);
        };
        let mut used = Bitmap::new(dict.len(), false);
        for (i, c) in codes.iter().enumerate() {
            if validity.as_ref().is_some_and(|v| !v.get(i)) {
                continue;
            }
            if *c as usize >= dict.len() {
                return Err(Error::invalid(format!(
                    "row {i}: code {c} is outside the dictionary of {} entries",
                    dict.len()
                )));
            }
            used.set(*c as usize);
        }
        Ok(Some(used))
    }
    /// What the strings of a dictionary array take written out row by row, 0 for other arrays.
    pub fn written_out(&self) -> usize {
        let Array::Dict { codes, dict, .. } = self else {
            return 0;
        };
        let strings = (0..codes.len()).filter(|i| self.is_valid(*i));
        strings.map(|i| dict.get(codes[i] as usize).len()).sum::<usize>() + codes.len() * 4
    }
    /// Select rows by indexes (gather).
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
    /// Bytes of string `i` (for string arrays).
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

    /// Build an array from values (type — from the first non-null; empty / all null → F64). Values of different types
    /// are an error, but for whole numbers beside doubles, which go together as doubles where that is exact.
    pub fn from_values(vals: &[Value]) -> Result<Array> {
        let n = vals.len();
        let validity = Bitmap::from_fn(n, |i| !vals[i].is_null());
        let validity = (!validity.all()).then_some(validity);
        let mixed = |i: usize| Error::invalid(format!("value {i} is of another type than those before it"));
        let some = || vals.iter().filter(|v| !v.is_null());
        if matches!(some().next(), Some(Value::Str(_))) {
            let mut s = StrVec::with_capacity(n, 0);
            for (i, v) in vals.iter().enumerate() {
                match v {
                    Value::Null => s.try_push(&[])?,
                    _ => s.try_push(v.as_bytes().ok_or_else(|| mixed(i))?)?,
                }
            }
            return Ok(Array::Str { values: s, validity });
        }
        if some().next().is_some() && some().all(|v| matches!(v, Value::I64(_))) {
            let whole = |v: &Value| if let Value::I64(x) = v { *x } else { 0 };
            return Ok(Array::I64 {
                values: vals.iter().map(whole).collect(),
                validity,
            });
        }
        let double = |(i, v): (usize, &Value)| match v {
            Value::Null => Ok(0.0),
            Value::F64(x) => Ok(*x),
            Value::I64(x) if exact_i64(*x as f64) == Some(*x) => Ok(*x as f64),
            _ => Err(mixed(i)),
        };
        Ok(Array::F64 {
            values: vals.iter().enumerate().map(double).collect::<Result<_>>()?,
            validity,
        })
    }
}

/// Batch: a set of equal-length columns addressed by schema column id.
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

    /// The buffer layout follows the Arrow specification (columnar format).
    #[test]
    fn arrow_layout() {
        let a = Array::from_values(&[Value::F64(1.5), Value::Null, Value::F64(-2.0)]).unwrap();
        let Array::F64 { values, validity } = &a else { panic!() };
        // validity: LSB-first, 1 = value is set → 0b101
        let mut bytes = Vec::new();
        validity.as_ref().unwrap().to_bytes(&mut bytes);
        assert_eq!(bytes, vec![0b0000_0101]);
        // value buffer: contiguous native-endian f64, aligned to 8
        assert_eq!(values.as_ptr() as usize % 8, 0);
        assert_eq!(values.len(), 3);
        assert_eq!(a.null_count(), 1);

        let s = Array::from_values(&[Value::str("ab"), Value::Null, Value::str("αβγδεζ")]).unwrap();
        let Array::Str { values, .. } = &s else { panic!() };
        let (offsets, data) = values.arrow_buffers();
        assert_eq!(offsets, &[0, 2, 2, 14]); // n+1 offsets, null — an empty range
        assert_eq!(data, "abαβγδεζ".as_bytes());
        assert_eq!(s.value(2), Value::str("αβγδεζ"));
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

    #[test]
    fn values_of_two_types_are_not_lost() {
        let (one, big) = (Value::I64(1), Value::I64((1 << 53) + 1));
        let a = Array::from_values(&[one.clone(), Value::Null, Value::F64(2.5)]).unwrap();
        assert_eq!((a.value(0), a.value(2)), (Value::F64(1.0), Value::F64(2.5)));
        assert_eq!(a.value(1), Value::Null);
        for bad in [
            [one, Value::str("x")],
            [Value::str("x"), big.clone()],
            [Value::F64(0.5), big],
        ] {
            assert!(Array::from_values(&bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn a_dictionary_names_its_rows() {
        let dict = |codes: Vec<u32>, validity| Array::Dict {
            codes,
            validity,
            dict: Arc::new(StrVec::from_iter([b"x".as_slice(), b"yyyy".as_slice()])),
        };
        let used = dict(vec![1, 1], None).used_entries().unwrap().unwrap();
        assert!(!used.get(0) && used.get(1));
        assert_eq!(dict(vec![1, 1, 0], None).written_out(), 9 + 12);
        assert!(dict(vec![0, 7], None).used_entries().is_err());
        // (the code of a row without a value says nothing)
        let one = Some(Bitmap::from_fn(2, |i| i == 0));
        assert!(dict(vec![0, 7], one).used_entries().is_ok());
    }
}
