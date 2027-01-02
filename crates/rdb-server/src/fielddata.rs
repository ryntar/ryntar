//! `fielddata: true` of a `text` field: the terms of every document as a keyword column, made by turning the
//! text index of a segment around (Elasticsearch's `PagedBytesIndexFieldData`). Kept in the structure cache.
use crate::error::{EsError, EsResult};
use crate::index::{Dv, MultiCol, MvData, SegState, STRUCTS};
use crate::mapping::FieldDef;
use crate::query::ShardCtx;
use rdb_common::sync::Arc;

pub type Column = (Arc<Dv>, Arc<MultiCol>);

/// Whether `f` is a text field whose terms can be read per document.
pub fn enabled(f: &FieldDef) -> bool {
    f.ty.is_text()
        && f.extra
            .get("fielddata")
            .is_some_and(|x| x.as_bool() == Some(true) || x.as_str() == Some("true"))
}

/// The error of a text field without it.
pub fn disabled(f: &FieldDef, ctx: &ShardCtx<'_>) -> EsError {
    disabled_in(&f.path, &ctx.index.name)
}

/// Whether no query can find a value of the field by itself: only `exists`, and that finds nothing.
pub fn unsearchable(f: &FieldDef) -> bool {
    let off = |k: &str| crate::ip::disabled(f, k);
    off("index") && (f.ty.is_text() || off("doc_values"))
}

/// Sorting, aggregations and scripts read doc values: a field mapped with `doc_values: false` has none.
pub fn check_doc_values(mapping: &crate::mapping::Mapping, f: &FieldDef) -> EsResult<()> {
    if f.path == crate::doccount::FIELD {
        return Err(crate::doccount::no_values());
    }
    // (a key of a flattened object is as the object)
    if let Some(root) = f.hidden.then(|| mapping.get(&f.source_path)).flatten() {
        if crate::ip::disabled(root, "doc_values") {
            return Err(EsError::illegal(format!(
                "Can't load fielddata on [{}._keyed] because fielddata is unsupported on fields of type [flattened]. Use doc values instead.",
                root.path
            )));
        }
        return Ok(());
    }
    if crate::semantic::is_semantic(f) {
        return Err(crate::search::rank_feature_no_values(crate::semantic::TYPE));
    }
    crate::ip::check_doc_values(f)
}

pub fn disabled_in(field: &str, index: &str) -> EsError {
    EsError::illegal(format!(
        "Fielddata is disabled on [{}] in [{}]. Text fields are not optimised for operations that require per-document field data like aggregations and sorting, so these operations are disabled by default. Please use a keyword field instead. Alternatively, set fielddata=true on [{}] in order to load field data by uninverting the inverted index. Note that this can use significant memory.",
        field, index, field
    ))
}

/// The terms of the rows of a segment: the first one of each row (they ascend) and the further ones.
pub fn column(ctx: &ShardCtx<'_>, st: &SegState, f: &FieldDef) -> EsResult<Column> {
    let built = STRUCTS.get_or_build((st.seg.reader.file_id(), 16, f.col), || {
        let tf = st.seg.text_field(f, &ctx.index.analyzers)?;
        let terms = tf.terms()?;
        let rows = st.seg.rows as usize;
        crate::memgov::check_room(
            rows * 20 + terms.iter().map(|t| t.len() + 48).sum::<usize>(),
            "<fielddata>",
        )?;
        // the terms in their order, so the numbers of a row ascend: counted first, then written
        let each = |take: &mut dyn FnMut(usize, u32)| -> EsResult<()> {
            for (i, t) in terms.iter().enumerate() {
                let Some(ti) = tf.term_info(t)? else { continue };
                crate::util::paced(1 + ti.df as usize);
                let mut c = tf.postings(&ti)?;
                while c.doc() != crate::textfmt::NO_MORE {
                    take(c.doc() as usize, i as u32);
                    c.next();
                }
                c.status()?;
            }
            Ok(())
        };
        let mut count = vec![0u32; rows];
        each(&mut |row, _| count[row] += 1)?;
        let (mut mrows, mut offs, mut next) = (Vec::new(), Vec::new(), vec![0u32; rows]);
        let mut total = 0u32;
        for (row, &n) in count.iter().enumerate() {
            if n > 1 {
                mrows.push(row as u32);
                offs.push(total);
                next[row] = total;
                total += n - 1;
            }
        }
        offs.push(total);
        crate::memgov::check_room(total as usize * 4, "<fielddata>")?;
        let mut codes = vec![0u32; rows];
        let mut vals = vec![0u32; total as usize];
        let mut seen = rdb_codec::Bitmap::from_fn(rows, |_| false);
        each(&mut |row, t| {
            if seen.get(row) {
                vals[next[row] as usize] = t;
                next[row] += 1;
            } else {
                seen.set(row);
                codes[row] = t;
            }
        })?;
        let dict: Vec<Arc<str>> = terms.iter().map(Arc::from).collect();
        let weight = rows * 4 + vals.len() * 4 + dict.iter().map(|t| t.len() + 32).sum::<usize>();
        let data = MvData::K(vals);
        let dv = Dv::K {
            codes,
            valid: Some(seen),
            dict: Arc::new(dict),
        };
        let mv = MultiCol::from_parts(&mrows, &offs, &data);
        Ok(((Arc::new(dv), Arc::new(mv)), weight))
    })?;
    Ok((*built).clone())
}
