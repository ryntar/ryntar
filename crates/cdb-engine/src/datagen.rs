//! Детерминированный генератор тестовых данных: широкие таблицы double (до 2000+ колонок), пропуски,
//! многоязычные строки. Значение ячейки зависит только от (seed, номер строки, колонка), поэтому данные
//! одинаковы при любом разбиении на батчи и любом числе потоков.
use crate::batch::{Array, Batch};
use crate::schema::{col, TableSchema};
use cdb_codec::Bitmap;
use cdb_common::hash::hash_u64;
use cdb_common::Result;
use cdb_format::{ColType, StrVec};

#[derive(Clone, Debug)]
pub struct GenSpec {
    pub seed: u64,
    /// Число колонок double.
    pub doubles: u32,
    /// Число колонок long.
    pub longs: u32,
}

impl Default for GenSpec {
    fn default() -> Self {
        GenSpec {
            seed: 20_251_201,
            doubles: 2000,
            longs: 2,
        }
    }
}

pub const NAMES: [&str; 14] = [
    "Riverside Clinic",
    "Северная клиника",
    "第一医院",
    "東京病院",
    "서울 병원",
    "عيادة النور",
    "מרפאת השלום",
    "आशा क्लिनिक",
    "คลินิกสุขภาพ",
    "Größe Klinik",
    "Clínica Niño",
    "İstanbul Kliniği",
    "Mixed клиника 医院 🏥",
    "",
];
const DIMS: [(&str, u64); 11] = [
    ("group_id", 300),
    ("data_owner_id", 200),
    ("line_of_business_id", 4),
    ("row_type", 5),
    ("payer_id", 40),
    ("pcp_id", 5000),
    ("year_month", 24),
    ("name", 14),
    ("group_row", 1500),
    ("payer_name", 40),
    ("region", 12),
];

pub const COL_DOC_KEY: u32 = 0;
pub const COL_GROUP: u32 = 1;
pub const COL_OWNER: u32 = 2;
pub const FIRST_DIM: u32 = 1;

impl GenSpec {
    pub fn first_long(&self) -> u32 {
        FIRST_DIM + DIMS.len() as u32
    }
    pub fn first_double(&self) -> u32 {
        self.first_long() + self.longs
    }
    pub fn double_col(&self, i: u32) -> u32 {
        self.first_double() + i
    }

    /// Схема: ключ документа, 11 keyword-измерений, long-колонки, double-колонки `m0000…`.
    /// Ключ сортировки — (group_id, data_owner_id).
    pub fn schema(&self) -> Result<TableSchema> {
        let mut cols = vec![col(COL_DOC_KEY, "doc_key", ColType::Keyword)];
        for (i, (name, _)) in DIMS.iter().enumerate() {
            cols.push(col(FIRST_DIM + i as u32, name, ColType::Keyword));
        }
        for i in 0..self.longs {
            cols.push(col(self.first_long() + i, &format!("n{i:02}"), ColType::I64));
        }
        for i in 0..self.doubles {
            cols.push(col(self.double_col(i), &format!("m{i:04}"), ColType::F64));
        }
        TableSchema::new(cols, COL_DOC_KEY, vec![COL_GROUP, COL_OWNER])
    }

    #[inline]
    fn h(&self, row: u64, col: u32, salt: u64) -> u64 {
        hash_u64(self.seed ^ row.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ ((col as u64) << 40) ^ (salt << 56))
    }

    pub fn doc_key(row: u64) -> String {
        format!("doc-{row:010}")
    }

    /// Значение измерения; `None` — null (≈2% для name/region).
    pub fn dim_value(&self, row: u64, dim: usize) -> Option<String> {
        let (name, card) = DIMS[dim];
        let h = self.h(row, dim as u32, 1);
        // перекошенное распределение: меньшие номера встречаются чаще
        let v = (h % card).min((h >> 20) % card);
        Some(match name {
            "name" => {
                if h.is_multiple_of(50) {
                    return None;
                }
                NAMES[(h % 14) as usize].to_string()
            }
            "region" => {
                if h.is_multiple_of(40) {
                    return None;
                }
                format!("region-{v:02}")
            }
            "year_month" => format!("{}-{:02}", 2024 + v / 12, v % 12 + 1),
            "group_id" => format!("G{v:04}"),
            "data_owner_id" => format!("DO_{v:04}"),
            "pcp_id" => format!("PCP{v:05}"),
            _ => format!("{name}-{v}"),
        })
    }

    /// Доля пропусков колонки double: 60% колонок почти плотные, 30% наполовину пустые,
    /// 9% разреженные, 1% полностью пустые.
    fn null_per_mille(i: u32) -> u64 {
        match i % 100 {
            0..=59 => 20,
            60..=89 => 500,
            90..=98 => 990,
            _ => 1000,
        }
    }

    /// Значение double-колонки `i` в строке `row`.
    pub fn double_value(&self, row: u64, i: u32) -> Option<f64> {
        let h = self.h(row, 100 + i, 2);
        if h % 1000 < Self::null_per_mille(i) {
            return None;
        }
        let x = h >> 10;
        Some(match i % 10 {
            0..=3 => (x % 1_000_000) as f64 / 100.0,               // суммы, 2 знака
            4..=5 => (x % 10_001) as f64 / 10_000.0,               // доли, 4 знака
            6..=7 => (x % 5000) as f64,                            // счётчики
            8 => (x % 200_001) as f64 / 100.0 - 1000.0,            // со знаком
            _ => (x % 1000) as f64 / ((x >> 20) % 997 + 1) as f64, // «настоящие» double
        })
    }

    pub fn long_value(&self, row: u64, i: u32) -> Option<i64> {
        let h = self.h(row, 50 + i, 3);
        (h % 100 >= 3).then_some((h >> 8) as i64 % 100_000)
    }

    /// Батч строк `[start, start + n)`.
    pub fn batch(&self, start: u64, n: usize) -> Batch {
        let mut b = Batch::new(n);
        let mut keys = StrVec::with_capacity(n, n * 14);
        for r in 0..n as u64 {
            keys.push(Self::doc_key(start + r).as_bytes());
        }
        b = b.with(
            COL_DOC_KEY,
            Array::Str {
                values: keys,
                validity: None,
            },
        );
        for d in 0..DIMS.len() {
            let mut s = StrVec::with_capacity(n, n * 10);
            let mut valid = Bitmap::new(n, true);
            for r in 0..n {
                match self.dim_value(start + r as u64, d) {
                    Some(v) => s.push(v.as_bytes()),
                    None => {
                        s.push(b"");
                        valid.clear(r);
                    }
                }
            }
            b = b.with(
                FIRST_DIM + d as u32,
                Array::Str {
                    values: s,
                    validity: (!valid.all()).then_some(valid),
                },
            );
        }
        for i in 0..self.longs {
            let mut valid = Bitmap::new(n, true);
            let values: Vec<i64> = (0..n)
                .map(|r| {
                    self.long_value(start + r as u64, i).unwrap_or_else(|| {
                        valid.clear(r);
                        0
                    })
                })
                .collect();
            b = b.with(
                self.first_long() + i,
                Array::I64 {
                    values,
                    validity: (!valid.all()).then_some(valid),
                },
            );
        }
        for i in 0..self.doubles {
            if Self::null_per_mille(i) == 1000 {
                continue; // полностью пустая колонка — в батче её нет
            }
            let mut valid = Bitmap::new(n, true);
            let values: Vec<f64> = (0..n)
                .map(|r| {
                    self.double_value(start + r as u64, i).unwrap_or_else(|| {
                        valid.clear(r);
                        0.0
                    })
                })
                .collect();
            b = b.with(
                self.double_col(i),
                Array::F64 {
                    values,
                    validity: (!valid.all()).then_some(valid),
                },
            );
        }
        b
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::Value;

    #[test]
    fn deterministic_and_batch_independent() {
        let g = GenSpec {
            seed: 1,
            doubles: 120,
            longs: 2,
        };
        let schema = g.schema().unwrap();
        assert_eq!(schema.columns.len(), 1 + 11 + 2 + 120);
        let whole = g.batch(0, 300);
        let (a, b) = (g.batch(0, 100), g.batch(100, 200));
        for def in &schema.columns {
            for r in 0..300 {
                let part = if r < 100 {
                    a.value(def.id, r)
                } else {
                    b.value(def.id, r - 100)
                };
                assert_eq!(whole.value(def.id, r), part, "col {} row {r}", def.name);
            }
        }
        assert_eq!(whole.value(COL_DOC_KEY, 7), Value::str("doc-0000000007"));
        // пропуски: плотные, полупустые, разреженные и полностью пустые колонки
        let nulls = |i: u32| (0..300).filter(|r| whole.value(g.double_col(i), *r).is_null()).count();
        assert!(nulls(0) < 30 && nulls(60) > 100 && nulls(60) < 200 && nulls(90) > 280);
        assert!(whole.column(g.double_col(99)).is_none());
        // многоязычные строки присутствуют
        let names: std::collections::HashSet<Value> = std::collections::HashSet::new();
        drop(names);
        let name_col = FIRST_DIM + 7;
        let mut seen = std::collections::BTreeSet::new();
        for r in 0..300 {
            if let Value::Str(s) = whole.value(name_col, r) {
                seen.insert(String::from_utf8(s).unwrap());
            }
        }
        assert!(seen.contains("Северная клиника") && seen.contains("第一医院") && seen.contains("عيادة النور"));
        assert_ne!(
            GenSpec { seed: 2, ..g.clone() }.batch(0, 10).value(g.double_col(0), 3),
            whole.value(g.double_col(0), 3)
        );
    }
}
