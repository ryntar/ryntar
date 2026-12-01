//! Блок колонки: пропуски + вектор значений + общее сжатие.
//!
//! Раскладка (после снятия сжатия): `[presence u8] ...`
//! * `0 ALL`    — все строки заданы: вектор из `rows` значений;
//! * `1 NONE`   — все null: больше ничего (пустой блок занимает 2 байта);
//! * `2 BITMAP` — битовая карта (`ceil(rows/8)` байт) + плотный вектор из `rows` значений
//!   (на месте null — предыдущее значение, оно почти бесплатно для FOR/ALP/RLE и сохраняет точечный доступ);
//! * `3 SPARSE` — `count u32`, позиции (вектор целых, delta), вектор из `count` значений.
use crate::bitmap::Bitmap;
use crate::compress::{self, Compression};
use crate::double::{self, F64Scheme, F64View};
use crate::int::{self, IntView};
use crate::{bitpack, Rd};
use cdb_common::{Error, Result};
use std::sync::OnceLock;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    I64,
    F64,
}

/// Статистика блока для индекса min/max. Для F64 min/max хранятся как биты f64 (NaN не учитываются).
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct BlockStats {
    pub null_count: u32,
    pub has_minmax: bool,
    /// В блоке есть NaN (в min/max они не входят, но при сортировке NaN — наибольшее значение).
    pub has_nan: bool,
    /// Сумма заданных значений блока: для F64 — биты f64 в `sum[0]`, для I64 — i128 (младшая и старшая половины).
    /// Позволяет считать sum/avg по целиком выбранным блокам без чтения данных.
    pub sum: [u64; 2],
    pub min: u64,
    pub max: u64,
}

const P_ALL: u8 = 0;
const P_NONE: u8 = 1;
const P_BITMAP: u8 = 2;
const P_SPARSE: u8 = 3;
/// Битовая карта + только заданные значения (подряд). Применяется, когда пропусков ≥ 1/8: вектор значений
/// короче, серий-заполнителей нет; номер значения строки — ранг бита (индекс рангов строится при разборе).
const P_COMPACT: u8 = 4;

fn presence_header(rows: usize, validity: Option<&Bitmap>, raw: &mut Vec<u8>) -> (u8, Vec<u32>) {
    let valid = validity.map_or(rows, |b| b.count_ones());
    if valid == rows {
        raw.push(P_ALL);
        (P_ALL, vec![])
    } else if valid == 0 {
        raw.push(P_NONE);
        (P_NONE, vec![])
    } else if valid * 32 <= rows {
        raw.push(P_SPARSE);
        let pos: Vec<u32> = validity
            .map(|b| b.iter_ones().map(|i| i as u32).collect())
            .unwrap_or_default();
        raw.extend_from_slice(&(pos.len() as u32).to_le_bytes());
        let p64: Vec<i64> = pos.iter().map(|p| *p as i64).collect();
        int::encode(&p64, raw);
        (P_SPARSE, pos)
    } else if (rows - valid) * 8 >= rows {
        raw.push(P_COMPACT);
        let pos: Vec<u32> = validity
            .map(|b| b.iter_ones().map(|i| i as u32).collect())
            .unwrap_or_default();
        if let Some(b) = validity {
            b.to_bytes(raw);
        }
        (P_COMPACT, pos)
    } else {
        raw.push(P_BITMAP);
        if let Some(b) = validity {
            b.to_bytes(raw);
        }
        (P_BITMAP, vec![])
    }
}

macro_rules! encode_block {
    ($name:ident, $t:ty, $zero:expr, $enc:expr, $stats:expr, $sum:expr) => {
        /// Закодировать блок; `validity = None` — все значения заданы. Результат дописывается в `out`.
        pub fn $name(values: &[$t], validity: Option<&Bitmap>, comp: Compression, out: &mut Vec<u8>) -> BlockStats {
            let rows = values.len();
            let mut raw = Vec::with_capacity(rows * 2 + 16);
            let (p, pos) = presence_header(rows, validity, &mut raw);
            let mut stats = BlockStats {
                null_count: (rows - validity.map_or(rows, |b| b.count_ones())) as u32,
                ..Default::default()
            };
            stats.sum = $sum(values, validity);
            let vals: std::borrow::Cow<'_, [$t]> = match p {
                P_ALL => std::borrow::Cow::Borrowed(values),
                P_NONE => std::borrow::Cow::Owned(vec![]),
                P_SPARSE | P_COMPACT => std::borrow::Cow::Owned(pos.iter().map(|i| values[*i as usize]).collect()),
                _ => {
                    // плотный вектор: null заменяем предыдущим заданным значением
                    let b = validity.unwrap_or_else(|| unreachable_bitmap());
                    let mut last = b.iter_ones().next().map(|i| values[i]).unwrap_or($zero);
                    let mut v = Vec::with_capacity(rows);
                    for (i, x) in values.iter().enumerate() {
                        if b.get(i) {
                            last = *x;
                        }
                        v.push(last);
                    }
                    std::borrow::Cow::Owned(v)
                }
            };
            if p != P_NONE {
                $stats(&vals, &mut stats);
                $enc(&vals, comp, &mut raw);
            }
            compress::wrap(comp, &raw, out);
            stats
        }
    };
}

fn unreachable_bitmap() -> &'static Bitmap {
    static EMPTY: OnceLock<Bitmap> = OnceLock::new();
    EMPTY.get_or_init(Bitmap::default)
}

fn stats_i64(vals: &[i64], s: &mut BlockStats) {
    if let (Some(mn), Some(mx)) = (vals.iter().min(), vals.iter().max()) {
        s.has_minmax = true;
        s.min = *mn as u64;
        s.max = *mx as u64;
    }
}
fn sum_i64(values: &[i64], validity: Option<&Bitmap>) -> [u64; 2] {
    let s: i128 = values
        .iter()
        .enumerate()
        .filter(|(i, _)| validity.is_none_or(|v| v.get(*i)))
        .map(|(_, v)| *v as i128)
        .sum();
    [s as u64, (s >> 64) as u64]
}
fn sum_f64(values: &[f64], validity: Option<&Bitmap>) -> [u64; 2] {
    [crate::simd::sum_f64(values, validity).0.to_bits(), 0]
}
fn stats_f64(vals: &[f64], s: &mut BlockStats) {
    let (mut mn, mut mx) = (f64::INFINITY, f64::NEG_INFINITY);
    let mut any = false;
    for v in vals {
        if !v.is_nan() {
            any = true;
            mn = mn.min(*v);
            mx = mx.max(*v);
        } else {
            s.has_nan = true;
        }
    }
    if any {
        s.has_minmax = true;
        s.min = mn.to_bits();
        s.max = mx.to_bits();
    }
}

encode_block!(
    encode_block_i64,
    i64,
    0i64,
    |v: &[i64], _c, raw: &mut Vec<u8>| int::encode(v, raw),
    stats_i64,
    sum_i64
);
encode_block!(
    encode_block_f64,
    f64,
    0f64,
    |v: &[f64], c, raw: &mut Vec<u8>| double::encode(v, F64Scheme::Auto, c, raw),
    stats_f64,
    sum_f64
);

thread_local! {
    /// Буфер плотных значений при распаковке компактного блока (переиспользуется между блоками).
    static COMPACT_F64: std::cell::RefCell<Vec<f64>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// Разложить подряд идущие заданные значения по строкам согласно карте (на месте null — ноль).
fn expand<T: Copy + Default>(bm: &Bitmap, vals: &[T], out: &mut Vec<T>) {
    out.clear();
    out.resize(bm.len(), T::default());
    let mut k = 0usize;
    for (wi, &word) in bm.words().iter().enumerate() {
        let base = wi * 64;
        if word == !0 {
            // слово без пропусков — копирование куском
            if let (Some(dst), Some(src)) = (out.get_mut(base..base + 64), vals.get(k..k + 64)) {
                dst.copy_from_slice(src);
            }
            k += 64;
            continue;
        }
        let mut w = word;
        while w != 0 {
            let i = w.trailing_zeros() as usize;
            w &= w - 1;
            if let (Some(o), Some(v)) = (out.get_mut(base + i), vals.get(k)) {
                *o = *v;
            }
            k += 1;
        }
    }
}

#[derive(Debug)]
enum Presence {
    All,
    None,
    Bitmap(Bitmap),
    Sparse(Vec<u32>),
    /// Карта заданности + префиксные суммы единиц по словам (ранг за O(1)).
    Compact {
        bm: Bitmap,
        ranks: Vec<u32>,
    },
}

/// Описание быстрого точечного доступа (без разбора заголовков на каждое обращение).
#[derive(Debug)]
enum Fast {
    ConstI(i64),
    ForI {
        min: i64,
        width: u32,
        off: usize,
    },
    Alp {
        pow: f64,
        inner: Box<Fast>,
        exc_pos: Vec<u32>,
        exc_bits: Vec<u64>,
    },
    RawF(usize),
    BitsI(Box<Fast>),
    Slow,
}

#[derive(Debug)]
enum Decoded {
    I(Vec<i64>),
    F(Vec<f64>),
}

/// Блок в закодированном виде (общее сжатие снято). Именно такие блоки лежат в кэше:
/// точечный доступ и вычисления по возможности идут без распаковки.
#[derive(Debug)]
pub struct EncodedBlock {
    kind: Kind,
    rows: usize,
    raw: Vec<u8>,
    presence: Presence,
    values_off: usize,
    nvals: usize,
    fast: Fast,
    decoded: OnceLock<Decoded>,
}

fn fast_int(v: &IntView<'_>, raw: &[u8]) -> Fast {
    match v {
        IntView::Const(c) => Fast::ConstI(*c),
        IntView::For { min, width, data } => Fast::ForI {
            min: *min,
            width: *width,
            off: data.as_ptr() as usize - raw.as_ptr() as usize,
        },
        _ => Fast::Slow,
    }
}

impl EncodedBlock {
    /// Разобрать блок, прочитанный из хранилища. Вся проверка структуры происходит здесь.
    pub fn parse(kind: Kind, rows: usize, stored: &[u8]) -> Result<Self> {
        if rows > 1 << 24 {
            return Err(Error::corrupt(format!("block row count {rows} too large")));
        }
        // верхняя оценка размера блока: карта присутствия + худший случай кодека (8 байт значение + 12 байт исключение)
        let raw = compress::unwrap_bounded(stored, rows.saturating_mul(24) + 4096)?.into_owned();
        let mut r = Rd::new(&raw);
        let (presence, nvals) = match r.u8()? {
            P_ALL => (Presence::All, rows),
            P_NONE => (Presence::None, 0),
            P_BITMAP => (
                Presence::Bitmap(Bitmap::from_bytes(r.take(rows.div_ceil(8))?, rows)),
                rows,
            ),
            P_COMPACT => {
                let bm = Bitmap::from_bytes(r.take(rows.div_ceil(8))?, rows);
                let mut ranks = Vec::with_capacity(bm.words().len());
                let mut acc = 0u32;
                for w in bm.words() {
                    ranks.push(acc);
                    acc += w.count_ones();
                }
                if acc == 0 {
                    return Err(Error::corrupt("compact block without values"));
                }
                (Presence::Compact { bm, ranks }, acc as usize)
            }
            P_SPARSE => {
                let cnt = r.u32()? as usize;
                if cnt == 0 || cnt > rows {
                    return Err(Error::corrupt("sparse block count invalid"));
                }
                let mut pos = Vec::new();
                let used = int::decode(r.rest(), cnt, &mut pos)?;
                r.take(used)?;
                let mut out = Vec::with_capacity(cnt);
                let mut prev = -1i64;
                for p in pos {
                    if p <= prev || p >= rows as i64 {
                        return Err(Error::corrupt("sparse block positions invalid"));
                    }
                    prev = p;
                    out.push(p as u32);
                }
                (Presence::Sparse(out), cnt)
            }
            t => return Err(Error::corrupt(format!("unknown presence tag {t}"))),
        };
        let values_off = r.pos;
        let fast = if matches!(presence, Presence::None) {
            Fast::Slow
        } else {
            match kind {
                Kind::I64 => fast_int(&IntView::parse(r.rest(), nvals)?.0, &raw),
                Kind::F64 => match F64View::parse(r.rest(), nvals)?.0 {
                    F64View::Alp {
                        pow,
                        ints,
                        exc_pos,
                        exc_bits,
                    } => Fast::Alp {
                        pow,
                        inner: Box::new(fast_int(&ints, &raw)),
                        exc_pos,
                        exc_bits,
                    },
                    F64View::Raw(d) => Fast::RawF(d.as_ptr() as usize - raw.as_ptr() as usize),
                    F64View::Bits(v) => Fast::BitsI(Box::new(fast_int(&v, &raw))),
                    _ => Fast::Slow,
                },
            }
        };
        Ok(EncodedBlock {
            kind,
            rows,
            raw,
            presence,
            values_off,
            nvals,
            fast,
            decoded: OnceLock::new(),
        })
    }

    pub fn kind(&self) -> Kind {
        self.kind
    }
    pub fn rows(&self) -> usize {
        self.rows
    }
    /// Память блока для учёта в кэше. Оценка сверху: для кодировок без точечного доступа сюда заранее
    /// входит распакованный вектор, который появится при первом точечном чтении (раньше он не учитывался,
    /// и реальная память кэша превышала учтённую в разы на широких таблицах).
    pub fn heap_bytes(&self) -> usize {
        let presence = match &self.presence {
            Presence::Bitmap(b) => b.heap_bytes(),
            Presence::Sparse(p) => p.capacity() * 4,
            Presence::Compact { bm, ranks } => bm.heap_bytes() + ranks.capacity() * 4,
            _ => 0,
        };
        let (exceptions, slow) = match &self.fast {
            Fast::Alp { inner, exc_pos, .. } => (exc_pos.capacity() * 12, matches!(**inner, Fast::Slow)),
            Fast::BitsI(inner) => (0, matches!(**inner, Fast::Slow)),
            Fast::Slow => (0, !matches!(self.presence, Presence::None)),
            _ => (0, false),
        };
        self.raw.capacity() + 160 + presence + exceptions + if slow { self.nvals * 8 } else { 0 }
    }
    pub fn all_null(&self) -> bool {
        matches!(self.presence, Presence::None)
    }
    /// Блок-константа без пропусков (вычисления без распаковки).
    pub fn const_i64(&self) -> Option<i64> {
        match (&self.presence, &self.fast) {
            (Presence::All, Fast::ConstI(v)) => Some(*v),
            _ => None,
        }
    }

    /// Битовая карта заданных значений; `None` — все заданы.
    pub fn validity(&self) -> Option<Bitmap> {
        match &self.presence {
            Presence::All => None,
            Presence::None => Some(Bitmap::new(self.rows, false)),
            Presence::Bitmap(b) => Some(b.clone()),
            Presence::Compact { bm, .. } => Some(bm.clone()),
            Presence::Sparse(pos) => {
                let mut b = Bitmap::new(self.rows, false);
                for p in pos {
                    b.set(*p as usize);
                }
                Some(b)
            }
        }
    }

    #[inline]
    fn value_index(&self, row: usize) -> Option<usize> {
        if row >= self.rows {
            return None;
        }
        match &self.presence {
            Presence::All => Some(row),
            Presence::None => None,
            Presence::Bitmap(b) => b.get(row).then_some(row),
            Presence::Compact { bm, ranks } => {
                let w = bm.words()[row >> 6];
                let bit = 1u64 << (row & 63);
                (w & bit != 0).then(|| ranks[row >> 6] as usize + (w & (bit - 1)).count_ones() as usize)
            }
            Presence::Sparse(pos) => pos.binary_search(&(row as u32)).ok(),
        }
    }

    fn vals(&self) -> &[u8] {
        &self.raw[self.values_off..]
    }

    fn decoded(&self) -> Result<&Decoded> {
        if let Some(d) = self.decoded.get() {
            return Ok(d);
        }
        let d = match self.kind {
            Kind::I64 => {
                let mut v = Vec::new();
                int::decode(self.vals(), self.nvals, &mut v)?;
                Decoded::I(v)
            }
            Kind::F64 => {
                let mut v = Vec::new();
                double::decode(self.vals(), self.nvals, &mut v)?;
                Decoded::F(v)
            }
        };
        Ok(self.decoded.get_or_init(|| d))
    }

    #[inline]
    fn fast_i(&self, f: &Fast, idx: usize) -> Option<i64> {
        match f {
            Fast::ConstI(v) => Some(*v),
            Fast::ForI { min, width, off } => {
                Some((bitpack::get(&self.raw[*off..], *width, idx) as i64).wrapping_add(*min))
            }
            _ => None,
        }
    }

    /// Задано ли значение строки.
    #[inline]
    pub fn is_valid(&self, row: usize) -> bool {
        self.value_index(row).is_some()
    }

    /// Пакетное точечное чтение double по номерам строк блока: плотный цикл без ветвлений на строку
    /// (несколько инструкций на значение), поэтому процессор держит в полёте много независимых обращений
    /// к памяти одновременно. Работает для ALP поверх FOR/CONST без исключений; на месте null возвращается
    /// значение-заполнитель — вызывающий проверяет `is_valid` только для интересующих его строк.
    /// Возвращает `false`, если кодировка блока не подходит (тогда `out` не заполнен).
    pub fn gather_f64_dense(&self, idx: &[u32], out: &mut Vec<f64>) -> bool {
        if self.kind != Kind::F64 || !matches!(self.presence, Presence::All | Presence::Bitmap(_)) {
            return false;
        }
        let Fast::Alp {
            pow, inner, exc_pos, ..
        } = &self.fast
        else {
            return false;
        };
        if !exc_pos.is_empty() || idx.iter().any(|i| *i as usize >= self.rows) {
            return false;
        }
        out.clear();
        let pow = *pow;
        match &**inner {
            Fast::ConstI(v) => out.resize(idx.len(), *v as f64 / pow),
            Fast::ForI { min, width, off } => {
                let (data, width, min) = (&self.raw[*off..], *width, *min);
                out.extend(
                    idx.iter()
                        .map(|i| (bitpack::get(data, width, *i as usize) as i64).wrapping_add(min) as f64 / pow),
                );
            }
            _ => return false,
        }
        true
    }

    /// Значение строки без распаковки блока (если кодировка позволяет; иначе блок распаковывается один раз).
    pub fn get_i64(&self, row: usize) -> Result<Option<i64>> {
        let Some(idx) = self.value_index(row) else {
            return Ok(None);
        };
        if self.kind != Kind::I64 {
            return Err(Error::InvalidArgument("get_i64 on a double block".into()));
        }
        if let Some(v) = self.fast_i(&self.fast, idx) {
            return Ok(Some(v));
        }
        match self.decoded()? {
            Decoded::I(v) => Ok(v.get(idx).copied()),
            Decoded::F(_) => Ok(None),
        }
    }

    pub fn get_f64(&self, row: usize) -> Result<Option<f64>> {
        let Some(idx) = self.value_index(row) else {
            return Ok(None);
        };
        let fast = match &self.fast {
            Fast::Alp {
                pow,
                inner,
                exc_pos,
                exc_bits,
            } => {
                match (!exc_pos.is_empty())
                    .then(|| exc_pos.binary_search(&(idx as u32)).ok())
                    .flatten()
                {
                    Some(k) => Some(f64::from_bits(exc_bits[k])),
                    None => self.fast_i(inner, idx).map(|x| x as f64 / pow),
                }
            }
            Fast::RawF(off) => self
                .raw
                .get(off + idx * 8..off + idx * 8 + 8)
                .map(|s| f64::from_bits(u64::from_le_bytes([s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7]]))),
            Fast::BitsI(inner) => self.fast_i(inner, idx).map(|x| f64::from_bits(x as u64)),
            f @ (Fast::ConstI(_) | Fast::ForI { .. }) => self.fast_i(f, idx).map(|x| x as f64),
            Fast::Slow => None,
        };
        if let Some(v) = fast {
            return Ok(Some(v));
        }
        match self.decoded()? {
            Decoded::I(v) => Ok(v.get(idx).map(|x| *x as f64)),
            Decoded::F(v) => Ok(v.get(idx).copied()),
        }
    }

    /// Распаковать в плотный вектор из `rows` значений (на месте null — произвольное значение).
    pub fn decode_i64(&self, out: &mut Vec<i64>) -> Result<()> {
        if self.kind != Kind::I64 {
            return Err(Error::InvalidArgument("decode_i64 on a double block".into()));
        }
        match &self.presence {
            Presence::None => {
                out.clear();
                out.resize(self.rows, 0);
            }
            Presence::Sparse(pos) => {
                let mut vals = Vec::new();
                int::decode(self.vals(), self.nvals, &mut vals)?;
                out.clear();
                out.resize(self.rows, 0);
                for (p, v) in pos.iter().zip(vals) {
                    out[*p as usize] = v;
                }
            }
            Presence::Compact { bm, .. } => {
                let mut vals = Vec::new();
                int::decode(self.vals(), self.nvals, &mut vals)?;
                expand(bm, &vals, out);
            }
            _ => {
                int::decode(self.vals(), self.nvals, out)?;
            }
        }
        Ok(())
    }

    /// Распаковать целый блок как `u32` (коды словаря) — вдвое меньше памяти и пропускной способности
    /// шины, чем `i64`. Значения вне диапазона u32 усекаются: вызывающий использует это только для кодов.
    pub fn decode_u32(&self, out: &mut Vec<u32>) -> Result<()> {
        if self.kind != Kind::I64 {
            return Err(Error::InvalidArgument("decode_u32 on a double block".into()));
        }
        if matches!(self.presence, Presence::All | Presence::Bitmap(_)) {
            return IntView::parse(self.vals(), self.nvals)?
                .0
                .decode_map(self.nvals, out, |v| v as u32);
        }
        let mut tmp = Vec::new();
        self.decode_i64(&mut tmp)?;
        out.clear();
        out.extend(tmp.iter().map(|v| *v as u32));
        Ok(())
    }

    /// Распаковать как double (целые блоки приводятся к f64).
    pub fn decode_f64(&self, out: &mut Vec<f64>) -> Result<()> {
        if self.kind == Kind::I64 {
            if matches!(self.presence, Presence::All | Presence::Bitmap(_)) {
                return IntView::parse(self.vals(), self.nvals)?
                    .0
                    .decode_map(self.nvals, out, |v| v as f64);
            }
            let mut tmp = Vec::new();
            self.decode_i64(&mut tmp)?;
            out.clear();
            out.extend(tmp.iter().map(|v| *v as f64));
            return Ok(());
        }
        match &self.presence {
            Presence::None => {
                out.clear();
                out.resize(self.rows, 0.0);
            }
            Presence::Sparse(pos) => {
                let mut vals = Vec::new();
                double::decode(self.vals(), self.nvals, &mut vals)?;
                out.clear();
                out.resize(self.rows, 0.0);
                for (p, v) in pos.iter().zip(vals) {
                    out[*p as usize] = v;
                }
            }
            Presence::Compact { bm, .. } => {
                COMPACT_F64.with(|c| -> Result<()> {
                    let mut vals = c.try_borrow_mut().map_err(|_| Error::corrupt("scratch busy"))?;
                    double::decode(self.vals(), self.nvals, &mut vals)?;
                    expand(bm, &vals, out);
                    Ok(())
                })?;
            }
            _ => {
                double::decode(self.vals(), self.nvals, out)?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn check_f64(values: &[f64], valid: &[bool], comp: Compression) -> usize {
        let bm = Bitmap::from_fn(values.len(), |i| valid[i]);
        let validity = (!bm.all()).then_some(&bm);
        let mut stored = Vec::new();
        let stats = encode_block_f64(values, validity, comp, &mut stored);
        assert_eq!(stats.null_count as usize, valid.iter().filter(|v| !**v).count());
        let blk = EncodedBlock::parse(Kind::F64, values.len(), &stored).unwrap();
        let mut out = Vec::new();
        blk.decode_f64(&mut out).unwrap();
        let v = blk.validity();
        let (mut mn, mut mx) = (f64::INFINITY, f64::NEG_INFINITY);
        for i in 0..values.len() {
            let is_valid = v.as_ref().is_none_or(|b| b.get(i));
            assert_eq!(is_valid, valid[i]);
            let g = blk.get_f64(i).unwrap();
            if valid[i] {
                assert_eq!(out[i].to_bits(), values[i].to_bits());
                assert_eq!(g.map(f64::to_bits), Some(values[i].to_bits()));
                if !values[i].is_nan() {
                    mn = mn.min(values[i]);
                    mx = mx.max(values[i]);
                }
            } else {
                assert!(g.is_none());
            }
        }
        assert!(blk.get_f64(values.len()).unwrap().is_none());
        if stats.has_minmax {
            assert_eq!((f64::from_bits(stats.min), f64::from_bits(stats.max)), (mn, mx));
        }
        stored.len()
    }

    fn check_i64(values: &[i64], valid: &[bool], comp: Compression) -> usize {
        let bm = Bitmap::from_fn(values.len(), |i| valid[i]);
        let validity = (!bm.all()).then_some(&bm);
        let mut stored = Vec::new();
        let stats = encode_block_i64(values, validity, comp, &mut stored);
        let blk = EncodedBlock::parse(Kind::I64, values.len(), &stored).unwrap();
        let (mut out, mut outf) = (Vec::new(), Vec::new());
        blk.decode_i64(&mut out).unwrap();
        blk.decode_f64(&mut outf).unwrap();
        let v = blk.validity();
        for i in 0..values.len() {
            assert_eq!(v.as_ref().is_none_or(|b| b.get(i)), valid[i]);
            if valid[i] {
                assert_eq!(out[i], values[i]);
                assert_eq!(outf[i], values[i] as f64);
                assert_eq!(blk.get_i64(i).unwrap(), Some(values[i]));
            } else {
                assert_eq!(blk.get_i64(i).unwrap(), None);
            }
        }
        let vv: Vec<i64> = values
            .iter()
            .zip(valid)
            .filter(|(_, ok)| **ok)
            .map(|(v, _)| *v)
            .collect();
        assert_eq!(stats.has_minmax, !vv.is_empty());
        if stats.has_minmax {
            assert_eq!(
                (stats.min as i64, stats.max as i64),
                (*vv.iter().min().unwrap(), *vv.iter().max().unwrap())
            );
        }
        stored.len()
    }

    #[test]
    fn presence_modes_and_sizes() {
        let n = 65536;
        let vals: Vec<f64> = (0..n as u64)
            .map(|i| (cdb_common::hash::hash_u64(i) % 10000) as f64 / 100.0)
            .collect();
        let all = vec![true; n];
        let none = vec![false; n];
        assert_eq!(check_f64(&vals, &none, Compression::Lz4), 2, "пустой блок = 2 байта");
        let sparse: Vec<bool> = (0..n).map(|i| i % 1000 == 3).collect();
        let s = check_f64(&vals, &sparse, Compression::Lz4);
        assert!(s < 400, "разреженный блок: {s} байт на 66 значений");
        let half: Vec<bool> = (0..n as u64)
            .map(|i| cdb_common::hash::hash_u64(i ^ 99).is_multiple_of(2))
            .collect();
        let h = check_f64(&vals, &half, Compression::Lz4);
        let a = check_f64(&vals, &all, Compression::Lz4);
        assert!(h < a + n / 8 + 64);
        for comp in [Compression::None, Compression::Zstd] {
            check_f64(&vals, &half, comp);
            check_i64(&vals.iter().map(|v| *v as i64).collect::<Vec<_>>(), &half, comp);
        }
        check_f64(&[], &[], Compression::Lz4);
        // константный блок целых — вычисления без распаковки
        let mut stored = Vec::new();
        encode_block_i64(&[42; 1000], None, Compression::Lz4, &mut stored);
        assert_eq!(
            EncodedBlock::parse(Kind::I64, 1000, &stored).unwrap().const_i64(),
            Some(42)
        );
    }

    #[test]
    fn wrong_kind_or_rows_is_error_not_panic() {
        let mut stored = Vec::new();
        encode_block_f64(&[1.5, 2.5, 3.5], None, Compression::None, &mut stored);
        let blk = EncodedBlock::parse(Kind::F64, 3, &stored).unwrap();
        assert!(blk.decode_i64(&mut Vec::new()).is_err());
        assert!(blk.get_i64(0).is_err());
        assert!(EncodedBlock::parse(Kind::F64, 4000, &stored).is_err());
        assert!(EncodedBlock::parse(Kind::I64, 3, &stored).is_err());
        assert!(EncodedBlock::parse(Kind::F64, usize::MAX, &stored).is_err());
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(200))]
        #[test]
        fn f64_roundtrip(rows in proptest::collection::vec((any::<u64>(), -5000i64..5000, 0u8..4), 0..700), density in 0u32..101, comp in 0u8..3) {
            // zstd — внешняя C-библиотека, miri её вызвать не может
            let comp = [Compression::None, Compression::Lz4, if cfg!(miri) { Compression::Lz4 } else { Compression::Zstd }][comp as usize];
            let values: Vec<f64> = rows.iter().map(|(b, d, k)| if *k == 0 { f64::from_bits(*b) } else { *d as f64 / 100.0 }).collect();
            let valid: Vec<bool> = rows.iter().map(|(b, _, _)| (cdb_common::hash::hash_u64(*b) % 100) < density as u64).collect();
            check_f64(&values, &valid, comp);
        }
        #[test]
        fn i64_roundtrip(rows in proptest::collection::vec((any::<i64>(), 0i64..100), 0..700), density in 0u32..101, narrow in any::<bool>()) {
            let values: Vec<i64> = rows.iter().map(|(a, b)| if narrow { *b } else { *a }).collect();
            let valid: Vec<bool> = rows.iter().map(|(a, _)| (cdb_common::hash::hash_u64(*a as u64) % 100) < density as u64).collect();
            check_i64(&values, &valid, Compression::Lz4);
        }
        #[test]
        fn garbage_never_panics(bytes in proptest::collection::vec(any::<u8>(), 0..300), rows in 0usize..3000, f in any::<bool>()) {
            if let Ok(b) = EncodedBlock::parse(if f { Kind::F64 } else { Kind::I64 }, rows, &bytes) {
                let _ = b.decode_f64(&mut Vec::new());
                let _ = b.validity();
                for i in [0, rows / 2, rows.saturating_sub(1)] { let _ = b.get_f64(i); }
            }
        }
        #[test]
        fn bitflips_never_panic(vals in proptest::collection::vec(-1000i64..1000, 1..300), flip in any::<usize>(), bit in 0u8..8) {
            let values: Vec<f64> = vals.iter().map(|v| *v as f64 / 4.0).collect();
            let bm = Bitmap::from_fn(values.len(), |i| i % 3 != 0);
            let mut stored = Vec::new();
            encode_block_f64(&values, Some(&bm), Compression::Lz4, &mut stored);
            let i = flip % stored.len();
            stored[i] ^= 1 << bit;
            if let Ok(b) = EncodedBlock::parse(Kind::F64, values.len(), &stored) {
                let _ = b.decode_f64(&mut Vec::new());
                for r in 0..values.len() { let _ = b.get_f64(r); }
            }
        }
    }
}
