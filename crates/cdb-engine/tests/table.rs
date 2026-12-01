//! Таблица: атомарная публикация, идемпотентная загрузка, удаления, слияния, восстановление после сбоя, шардинг.
mod common;
use cdb_common::hash::hash_u64;
use cdb_common::mem::MemoryBudget;
use cdb_common::Error;
use cdb_engine::agg::{AggArg, AggFunc, AggSpec};
use cdb_engine::naive::NaiveTable;
use cdb_engine::query::{AggQuery, ExecCtx, TopNQuery};
use cdb_engine::schema::{col, TableSchema, Value};
use cdb_engine::table::{route, Table, TableOptions};
use cdb_engine::text::Utf8Policy;
use cdb_engine::topn::{SortBy, SortSpec};
use cdb_engine::{Array, Batch, Expr, Pred};
use cdb_format::storage::{FaultyStorage, LocalFs, MemStorage, Storage};
use cdb_format::{BlockCache, ColType, StrVec};
use common::*;
use std::collections::HashMap;
use std::sync::Arc;

fn opts(shards: u32) -> TableOptions {
    TableOptions {
        shards,
        block_rows: 256,
        max_segments_per_shard: 4,
        ..Default::default()
    }
}

fn new_table(st: Arc<dyn Storage>, shards: u32) -> Arc<Table> {
    Table::create(
        st,
        "t",
        schema(),
        opts(shards),
        BlockCache::unbounded(64 << 20),
        ExecCtx::for_tests(4),
    )
    .unwrap()
}

fn reopen(st: Arc<dyn Storage>) -> Arc<Table> {
    Table::open(st, "t", BlockCache::unbounded(64 << 20), ExecCtx::for_tests(4)).unwrap()
}

/// Модель таблицы: ключ документа → строка (повторная загрузка заменяет строку).
#[derive(Default, Clone)]
struct Model {
    rows: HashMap<Vec<u8>, Vec<Value>>,
}
impl Model {
    fn upsert(&mut self, rows: &[Vec<Value>]) {
        for r in rows {
            self.rows.insert(r[0].as_bytes().unwrap().to_vec(), r.clone());
        }
    }
    fn naive(&self) -> NaiveTable {
        NaiveTable {
            schema: schema(),
            rows: self.rows.values().cloned().collect(),
        }
    }
}

fn queries() -> (Vec<TopNQuery>, Vec<AggQuery>) {
    let mut t = Vec::new();
    for (i, p) in preds(2).into_iter().enumerate() {
        let s = sorts();
        t.push(TopNQuery {
            filter: p,
            sort: s[i % s.len()].clone(),
            offset: i % 7,
            limit: 40,
            columns: vec![1, 2, 3, 4, 5, 7, 9],
        });
    }
    let aggs = vec![
        AggSpec {
            func: AggFunc::Count,
            arg: AggArg::Star,
        },
        AggSpec {
            func: AggFunc::Stats,
            arg: AggArg::Col(3),
        },
        AggSpec {
            func: AggFunc::Sum,
            arg: AggArg::Col(5),
        },
        AggSpec {
            func: AggFunc::Max,
            arg: AggArg::Col(4),
        },
        AggSpec {
            func: AggFunc::CountDistinct,
            arg: AggArg::Col(2),
        },
        AggSpec {
            func: AggFunc::Sum,
            arg: AggArg::Expr(Expr::col(3).div(Expr::col(6))),
        },
    ];
    let a = vec![
        AggQuery {
            filter: Pred::All,
            group_by: vec![],
            aggs: aggs.clone(),
        },
        AggQuery {
            filter: Pred::All,
            group_by: vec![1],
            aggs: aggs.clone(),
        },
        AggQuery {
            filter: Pred::Exists(3),
            group_by: vec![1, 2],
            aggs,
        },
    ];
    (t, a)
}

/// Таблица отвечает так же, как наивная модель.
fn check(table: &Table, model: &Model, ctx: &str) {
    let naive = model.naive();
    let snap = table.snapshot();
    assert_eq!(snap.live_rows(), model.rows.len() as u64, "{ctx}: число живых строк");
    let (topn, aggs) = queries();
    for (i, q) in topn.iter().enumerate() {
        assert_eq!(table.topn(q).unwrap(), naive.topn(q), "{ctx}: topn #{i} {:?}", q.filter);
    }
    for (i, q) in aggs.iter().enumerate() {
        assert_agg_eq(&table.agg(q).unwrap(), &naive.agg(q), &format!("{ctx}: agg #{i}"));
    }
}

fn batch(rows: &[Vec<Value>]) -> Batch {
    to_batch(&schema(), rows)
}

#[test]
fn atomic_publish_idempotent_load_and_updates() {
    let st: Arc<dyn Storage> = Arc::new(MemStorage::new());
    let table = new_table(st.clone(), 3);
    let mut model = Model::default();
    assert_eq!(table.version(), 1);
    check(&table, &model, "пустая таблица");

    let rows = gen_rows(3000, 1, "doc-");
    let v = table.write(&batch(&rows)).unwrap();
    assert_eq!(v, 2);
    model.upsert(&rows);
    check(&table, &model, "первая загрузка");

    // читатель со старым снимком видит прежнюю версию целиком
    let old = table.snapshot();
    // повторная загрузка того же батча ничего не дублирует
    table.write(&batch(&rows)).unwrap();
    check(&table, &model, "повторная загрузка (идемпотентность)");
    assert_eq!(old.version(), 2);
    assert_eq!(old.live_rows(), model.rows.len() as u64);

    // обновление: те же ключи, другие значения + новые строки, несколькими батчами в одной транзакции
    let mut upd = gen_rows(1500, 2, "doc-");
    for (i, r) in upd.iter_mut().enumerate().take(700) {
        r[0] = rows[i * 3][0].clone(); // существующий ключ
    }
    let more = gen_rows(800, 3, "new-");
    let before = table.version();
    let txn = table.begin();
    txn.stage(&batch(&upd[..900])).unwrap();
    txn.stage(&batch(&upd[900..])).unwrap();
    // до commit читатели ничего не видят
    assert_eq!(table.version(), before);
    assert_eq!(table.snapshot().live_rows(), model.rows.len() as u64);
    txn.stage(&batch(&more)).unwrap();
    let v = txn.commit().unwrap();
    assert_eq!(v, before + 1, "три батча — одна версия");
    model.upsert(&upd);
    model.upsert(&more);
    check(&table, &model, "обновление + новые строки одной транзакцией");

    // дубликаты ключа внутри одного батча: побеждает последняя строка
    let mut dup = gen_rows(50, 4, "dup-");
    let key = dup[0][0].clone();
    for r in dup.iter_mut().take(10) {
        r[0] = key.clone();
    }
    table.write(&batch(&dup)).unwrap();
    model.upsert(&dup);
    check(&table, &model, "дубликаты внутри батча");

    // отменённая транзакция не оставляет следов
    let files = st.list("t").unwrap().len();
    let txn = table.begin();
    txn.stage(&batch(&gen_rows(500, 9, "abort-"))).unwrap();
    assert!(st.list("t").unwrap().len() > files);
    drop(txn);
    assert_eq!(st.list("t").unwrap().len(), files, "файлы отменённой загрузки удалены");
    check(&table, &model, "после отмены");

    // переоткрытие читает ту же версию
    let v = table.version();
    drop(table);
    let table = reopen(st);
    assert_eq!(table.version(), v);
    check(&table, &model, "после переоткрытия");
    assert!(table.get(key.as_bytes().unwrap()).unwrap().is_some());
    assert!(table.get(b"no-such-key").unwrap().is_none());
    let got = table.get(key.as_bytes().unwrap()).unwrap().unwrap();
    assert_eq!(got, model.rows[key.as_bytes().unwrap()], "документ целиком");
}

#[test]
fn parallel_loading_from_several_threads() {
    let st: Arc<dyn Storage> = Arc::new(MemStorage::new());
    let table = new_table(st, 4);
    let parts: Vec<Vec<Vec<Value>>> = (0..8).map(|i| gen_rows(700, 100 + i, &format!("p{i}-"))).collect();
    let txn = table.begin();
    std::thread::scope(|s| {
        for p in &parts {
            let txn = &txn;
            s.spawn(move || txn.stage(&batch(p)).unwrap());
        }
    });
    txn.commit().unwrap();
    let mut model = Model::default();
    parts.iter().for_each(|p| model.upsert(p));
    assert_eq!(table.version(), 2);
    check(&table, &model, "параллельная загрузка");
}

#[test]
fn deletes_and_compaction() {
    let st: Arc<dyn Storage> = Arc::new(MemStorage::new());
    let table = new_table(st.clone(), 2);
    let mut model = Model::default();
    for i in 0..7 {
        let rows = gen_rows(400, 20 + i, &format!("b{i}-"));
        table.write(&batch(&rows)).unwrap();
        model.upsert(&rows);
    }
    assert_eq!(table.snapshot().segment_count(), 14);

    // удаление по предикату
    let pred = Pred::Eq(1, Value::str("бета"));
    let n = table.delete(&pred).unwrap();
    let naive = model.naive();
    let expect = naive.rows.iter().filter(|r| naive.matches(r, &pred)).count() as u64;
    assert_eq!(n, expect);
    model.rows.retain(|_, r| r[1] != Value::str("бета"));
    check(&table, &model, "после удаления");
    assert_eq!(table.delete(&pred).unwrap(), 0, "повторное удаление ничего не меняет");

    // читатель держит снимок, пока идёт слияние
    let snap = table.snapshot();
    let before_files = st.list("t").unwrap().len();
    assert_eq!(table.maybe_compact().unwrap(), 2);
    assert!(table.snapshot().segment_count() < 14);
    check(&table, &model, "после частичного слияния");
    // старый снимок по-прежнему читается: его сегменты не удалены, пока он жив
    let q = TopNQuery {
        filter: Pred::All,
        sort: SortSpec {
            by: SortBy::Col(4),
            desc: true,
            nulls_first: false,
        },
        offset: 0,
        limit: 20,
        columns: vec![3],
    };
    let via_old = cdb_engine::query::exec_topn(table.ctx(), table.schema(), &snap.segments(None).unwrap(), &q).unwrap();
    assert_eq!(via_old, model.naive().topn(&q));
    drop(snap);
    assert!(table.gc() > 0, "после освобождения снимка старые сегменты удаляются");

    assert_eq!(table.compact_all().unwrap(), 2);
    assert_eq!(table.snapshot().segment_count(), 2, "по одному сегменту на шард");
    check(&table, &model, "после полного слияния");
    table.gc();
    // на диске только то, на что ссылается текущая версия: CURRENT + манифест таблицы + (манифест + сегмент) × 2
    let files = st.list("t").unwrap();
    assert_eq!(files.len(), 6, "{files:?} (до слияния было {before_files})");
    // удалённые строки физически отброшены
    assert_eq!(
        table
            .snapshot()
            .shards
            .iter()
            .flatten()
            .flat_map(|s| s.manifest.segments.iter())
            .map(|e| e.rows)
            .sum::<u64>(),
        model.rows.len() as u64
    );

    // удаление всех строк убирает сегменты из манифеста
    table.delete(&Pred::All).unwrap();
    model.rows.clear();
    assert_eq!(table.snapshot().segment_count(), 0);
    check(&table, &model, "после удаления всего");
    let rows = gen_rows(100, 77, "again-");
    table.write(&batch(&rows)).unwrap();
    model.upsert(&rows);
    check(&table, &model, "загрузка после удаления всего");
}

#[test]
fn merge_concurrent_with_deletes_and_writes() {
    let st: Arc<dyn Storage> = Arc::new(MemStorage::new());
    let mut o = opts(1);
    o.merge_max_bytes_per_sec = 400_000; // замедляем слияние, чтобы изменения попали в его середину
    let table = Table::create(
        st,
        "t",
        schema(),
        o,
        BlockCache::unbounded(64 << 20),
        ExecCtx::for_tests(4),
    )
    .unwrap();
    let mut model = Model::default();
    for i in 0..5 {
        let rows = gen_rows(600, 40 + i, &format!("m{i}-"));
        table.write(&batch(&rows)).unwrap();
        model.upsert(&rows);
    }
    let ids: Vec<u64> = table.snapshot().shards[0]
        .as_ref()
        .unwrap()
        .manifest
        .segments
        .iter()
        .map(|e| e.id)
        .collect();
    std::thread::scope(|s| {
        let t = &table;
        let h = s.spawn(move || t.compact(0, &ids).unwrap());
        std::thread::sleep(std::time::Duration::from_millis(60));
        // пока идёт слияние: удаление по предикату и обновление существующих ключей
        t.delete(&Pred::Eq(1, Value::str("alpha"))).unwrap();
        let mut upd = gen_rows(300, 555, "m1-");
        let existing: Vec<Value> = model
            .rows
            .values()
            .filter(|r| r[1] != Value::str("alpha"))
            .take(300)
            .map(|r| r[0].clone())
            .collect();
        for (r, k) in upd.iter_mut().zip(existing) {
            r[0] = k;
        }
        t.write(&batch(&upd)).unwrap();
        model.rows.retain(|_, r| r[1] != Value::str("alpha"));
        model.upsert(&upd);
        assert!(h.join().unwrap(), "слияние состоялось");
    });
    check(&table, &model, "слияние одновременно с удалениями и обновлениями");
}

#[test]
fn background_merger_reduces_segments() {
    let st: Arc<dyn Storage> = Arc::new(MemStorage::new());
    let table = new_table(st, 1);
    let mut model = Model::default();
    let merger = table.spawn_merger(std::time::Duration::from_millis(10));
    for i in 0..12 {
        let rows = gen_rows(200, 300 + i, &format!("bg{i}-"));
        table.write(&batch(&rows)).unwrap();
        model.upsert(&rows);
    }
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    while table.snapshot().segment_count() > 4 && std::time::Instant::now() < deadline {
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    drop(merger);
    assert!(
        table.snapshot().segment_count() <= 4,
        "осталось {} сегментов",
        table.snapshot().segment_count()
    );
    check(&table, &model, "после фонового слияния");
}

/// Обрыв записи в случайной точке: после переоткрытия видна либо старая версия целиком, либо новая
/// целиком, и на диске нет мусора.
#[test]
fn crash_at_random_point_leaves_no_trace() {
    let base_rows = gen_rows(1200, 5, "base-");
    let new_rows = {
        let mut r = gen_rows(900, 6, "new-");
        for (i, row) in r.iter_mut().enumerate().take(300) {
            row[0] = base_rows[i * 2][0].clone(); // часть строк — обновления
        }
        r
    };
    // сколько «единиц записи» (байты + операции) тратит успешная операция — точки обрыва покрывают её всю
    let measure = |op: &dyn Fn(&Table)| -> u64 {
        let mem = Arc::new(MemStorage::new());
        {
            let t = new_table(mem.clone(), 2);
            t.write(&batch(&base_rows[..600])).unwrap();
            t.write(&batch(&base_rows[600..])).unwrap();
        }
        let big = 1i64 << 40;
        let counting = Arc::new(FaultyStorage::new(mem, big));
        let t = Table::open(
            counting.clone(),
            "t",
            BlockCache::unbounded(16 << 20),
            ExecCtx::for_tests(2),
        )
        .unwrap();
        op(&t);
        (big - counting.remaining()) as u64
    };
    type Op = (
        &'static str,
        Box<dyn Fn(&Table) -> cdb_common::Result<()>>,
        Box<dyn Fn(&mut Model)>,
    );
    let nr = new_rows.clone();
    let nr2 = new_rows.clone();
    let ops: Vec<Op> = vec![
        (
            "загрузка",
            Box::new(move |t: &Table| t.write(&batch(&nr)).map(|_| ())),
            Box::new(move |m: &mut Model| m.upsert(&nr2)),
        ),
        (
            "удаление",
            Box::new(|t: &Table| t.delete(&Pred::Eq(1, Value::str("alpha"))).map(|_| ())),
            Box::new(|m: &mut Model| m.rows.retain(|_, r| r[1] != Value::str("alpha"))),
        ),
        (
            "слияние",
            Box::new(|t: &Table| t.compact_all().map(|_| ())),
            Box::new(|_m: &mut Model| {}),
        ),
    ];
    let (mut crashed, mut completed) = (0, 0);
    for (name, op, apply) in &ops {
        let total = measure(&|t| op(t).unwrap());
        for it in 0..40u64 {
            let mem = Arc::new(MemStorage::new());
            let mut model = Model::default();
            {
                let t = new_table(mem.clone(), 2);
                t.write(&batch(&base_rows[..600])).unwrap();
                t.write(&batch(&base_rows[600..])).unwrap();
                model.upsert(&base_rows);
            }
            let clean_files = {
                reopen(mem.clone());
                mem.list("t").unwrap()
            };
            // точка обрыва: случайное число байт записи, включая самые ранние и самые поздние
            let budget = match it {
                0 => 0,
                1 => 1,
                2 => total as i64 - 1,
                3 => total as i64,
                _ => (hash_u64(it * 7919 + total) % total) as i64,
            };
            let faulty = Arc::new(FaultyStorage::new(mem.clone(), budget));
            let result = {
                let t = Table::open(
                    faulty.clone(),
                    "t",
                    BlockCache::unbounded(16 << 20),
                    ExecCtx::for_tests(2),
                )
                .unwrap();
                op(&t)
            };
            // «перезапуск процесса»: открываем таблицу заново на исправном хранилище
            let t = reopen(mem.clone());
            match result {
                Ok(()) => {
                    // Ok означает, что версия опубликована; сбой мог случиться позже, при уборке старых файлов —
                    // тогда мусор убирает восстановление (проверяется ниже)
                    apply(&mut model);
                    completed += 1;
                }
                Err(e) => {
                    assert!(matches!(e, Error::Injected(_)), "{name}: неожиданная ошибка {e}");
                    crashed += 1;
                    if t.version() == 3 {
                        // точка фиксации не пройдена: видна прежняя версия, мусора нет
                        assert_eq!(
                            mem.list("t").unwrap(),
                            clean_files,
                            "{name}, обрыв на {budget} байт: остался мусор"
                        );
                    } else {
                        // сбой случился уже после атомарной публикации (во время уборки) — версия новая целиком
                        apply(&mut model);
                    }
                }
            }
            check(&t, &model, &format!("{name}, обрыв на {budget} из ~{total} байт"));
            // после восстановления на диске ровно те файлы, на которые ссылается текущая версия
            let files = mem.list("t").unwrap();
            let snap = t.snapshot();
            let expected = 2 + snap
                .shards
                .iter()
                .flatten()
                .map(|s| {
                    1 + s
                        .manifest
                        .segments
                        .iter()
                        .map(|e| 1 + e.deletes.is_some() as usize)
                        .sum::<usize>()
                })
                .sum::<usize>();
            assert_eq!(files.len(), expected, "{name}, обрыв на {budget}: {files:?}");
            assert!(!files.iter().any(|f| f.ends_with(".tmp")));
        }
    }
    assert!(
        crashed >= 100 && completed >= 3,
        "обрывов {crashed}, успешных {completed}"
    );
}

#[test]
fn crash_recovery_on_local_disk() {
    let dir = std::env::temp_dir().join(format!("cdb-crash-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let fs: Arc<dyn Storage> = Arc::new(LocalFs::with_options(&dir, false, false).unwrap());
    let rows = gen_rows(800, 8, "d-");
    let mut model = Model::default();
    {
        let t = new_table(fs.clone(), 2);
        t.write(&batch(&rows)).unwrap();
        model.upsert(&rows);
    }
    let files_before = fs.list("t").unwrap();
    for budget in [50_000i64, 5_000, 300] {
        let faulty: Arc<dyn Storage> = Arc::new(FaultyStorage::new(fs.clone(), budget));
        let t = Table::open(faulty, "t", BlockCache::unbounded(16 << 20), ExecCtx::for_tests(2)).unwrap();
        assert!(t.write(&batch(&gen_rows(2000, 9, "x-"))).is_err());
        drop(t);
        assert!(fs.list("t").unwrap().len() >= files_before.len());
        let t = reopen(fs.clone());
        assert_eq!(
            fs.list("t").unwrap(),
            files_before,
            "недописанные файлы удалены при открытии"
        );
        check(&t, &model, "локальный диск после сбоя");
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn text_policies_and_ingest_errors() {
    let schema = TableSchema::new(
        vec![
            col(0, "k", ColType::Keyword),
            cdb_engine::schema::ColumnDef {
                nfc: true,
                ..col(1, "name", ColType::Keyword)
            },
            col(2, "v", ColType::F64),
        ],
        0,
        vec![1],
    )
    .unwrap();
    let mk = |policy| {
        let st: Arc<dyn Storage> = Arc::new(MemStorage::new());
        Table::create(
            st,
            "t",
            schema.clone(),
            TableOptions {
                utf8: policy,
                ..Default::default()
            },
            BlockCache::unbounded(1 << 20),
            ExecCtx::for_tests(2),
        )
        .unwrap()
    };
    let b = Batch::new(3)
        .with(
            0,
            Array::Str {
                values: StrVec::from_iter([b"a".as_slice(), b"b", b"c"]),
                validity: None,
            },
        )
        .with(
            1,
            Array::Str {
                values: StrVec::from_iter(["cafe\u{301}".as_bytes(), &[0xff, b'x'], "Клиника".as_bytes()]),
                validity: None,
            },
        )
        .with(
            2,
            Array::F64 {
                values: vec![1.0, 2.0, 3.0],
                validity: None,
            },
        );
    let strict = mk(Utf8Policy::Reject);
    let err = strict.write(&b).unwrap_err().to_string();
    assert!(
        err.contains("column 'name', row 1") && err.contains("invalid UTF-8"),
        "{err}"
    );
    assert_eq!(strict.version(), 1, "неудачная загрузка не публикуется");
    let lenient = mk(Utf8Policy::Replace);
    lenient.write(&b).unwrap();
    assert_eq!(lenient.get(b"b").unwrap().unwrap()[1], Value::str("\u{fffd}x"));
    // NFC: «e + ́» хранится как «é», поиск по нормализованной форме находит строку
    assert_eq!(lenient.get(b"a").unwrap().unwrap()[1], Value::str("café"));
    let q = AggQuery {
        filter: Pred::Eq(1, Value::str("café")),
        group_by: vec![],
        aggs: vec![AggSpec {
            func: AggFunc::Count,
            arg: AggArg::Star,
        }],
    };
    assert_eq!(lenient.agg(&q).unwrap().total, 1);

    // ошибки загрузки: нет ключа, null в ключе, неизвестная колонка, неверный тип
    let t = mk(Utf8Policy::Reject);
    let no_key = Batch::new(1).with(
        2,
        Array::F64 {
            values: vec![1.0],
            validity: None,
        },
    );
    assert!(t.write(&no_key).unwrap_err().to_string().contains("document key"));
    let null_key = Batch::new(2).with(0, Array::from_values(&[Value::str("a"), Value::Null]));
    assert!(t
        .write(&null_key)
        .unwrap_err()
        .to_string()
        .contains("document key is null"));
    let unknown = Batch::new(1)
        .with(0, Array::from_values(&[Value::str("a")]))
        .with(9, Array::from_values(&[Value::F64(1.0)]));
    assert!(t.write(&unknown).is_err());
    let wrong = Batch::new(1)
        .with(0, Array::from_values(&[Value::str("a")]))
        .with(2, Array::from_values(&[Value::str("x")]));
    assert!(t.write(&wrong).is_err());
    assert_eq!(t.version(), 1);
    assert_eq!(t.snapshot().live_rows(), 0);

    // бюджет памяти загрузки: отказ с понятной ошибкой, таблица не меняется
    let st: Arc<dyn Storage> = Arc::new(MemStorage::new());
    let tight = ExecCtx::new(2, MemoryBudget::new(8 << 20, 4 << 20, 4 << 20, 1024), 1_000_000, false).unwrap();
    let t = Table::create(
        st,
        "t",
        common::schema(),
        opts(1),
        BlockCache::unbounded(1 << 20),
        tight,
    )
    .unwrap();
    let e = t.write(&batch(&gen_rows(500, 1, "m-"))).unwrap_err();
    assert!(matches!(e, Error::MemoryExceeded { pool: "ingest", .. }), "{e}");
    assert_eq!(t.version(), 1);
}

/// Этап 6: результат на 1 шарде и на N шардах совпадает (top-N, агрегации, точный общий счётчик).
#[test]
fn one_shard_and_many_shards_give_identical_results() {
    let rows = gen_rows(5000, 11, "doc-");
    let upd = {
        let mut r = gen_rows(1500, 12, "doc-");
        for (i, row) in r.iter_mut().enumerate().take(600) {
            row[0] = rows[i * 5][0].clone();
        }
        r
    };
    let mut model = Model::default();
    model.upsert(&rows);
    model.upsert(&upd);
    model.rows.retain(|_, r| r[2] != Value::str("owner-007"));
    let mut tables = Vec::new();
    for shards in [1u32, 2, 5, 16] {
        let st: Arc<dyn Storage> = Arc::new(MemStorage::new());
        let t = new_table(st, shards);
        // загрузка порциями разного размера: раскладка по сегментам у таблиц разная
        for chunk in rows.chunks(700 + shards as usize * 100) {
            t.write(&batch(chunk)).unwrap();
        }
        t.write(&batch(&upd)).unwrap();
        t.delete(&Pred::Eq(2, Value::str("owner-007"))).unwrap();
        check(&t, &model, &format!("{shards} шардов"));
        // строки действительно разложены по шардам по хешу ключа
        let snap = t.snapshot();
        let per: Vec<u64> = snap
            .shards
            .iter()
            .map(|s| {
                s.as_ref()
                    .unwrap()
                    .manifest
                    .segments
                    .iter()
                    .map(|e| e.live_rows())
                    .sum()
            })
            .collect();
        assert_eq!(per.iter().sum::<u64>(), model.rows.len() as u64);
        if shards > 1 {
            let avg = model.rows.len() as f64 / shards as f64;
            assert!(
                per.iter().all(|c| (*c as f64) > avg * 0.6 && (*c as f64) < avg * 1.4),
                "перекос по шардам: {per:?}"
            );
            let key = rows[17][0].as_bytes().unwrap();
            let sh = route(key, shards);
            let pred = Pred::Eq(0, Value::Str(key.to_vec()));
            for (s, state) in snap.shards.iter().enumerate() {
                let found: u64 = state
                    .as_ref()
                    .unwrap()
                    .segments
                    .iter()
                    .map(|v| v.filter(&pred).unwrap().len())
                    .sum();
                assert_eq!(found, (s as u32 == sh) as u64, "ключ лежит только в своём шарде");
            }
        }
        tables.push(t);
    }
    // прямое сравнение таблиц между собой: страницы совпадают бит-в-бит, включая порядок при равных значениях
    let (topn, aggs) = queries();
    for q in &topn {
        let first = tables[0].topn(q).unwrap();
        for t in &tables[1..] {
            assert_eq!(t.topn(q).unwrap(), first, "{:?}", q.filter);
        }
    }
    for q in &aggs {
        let first = tables[0].agg(q).unwrap();
        for t in &tables[1..] {
            assert_agg_eq(&t.agg(q).unwrap(), &first, "1 шард против N");
        }
    }
}

/// Кэш результатов: повторный запрос отдаётся из кэша, а после публикации новой версии (загрузка, удаление,
/// слияние) ответ всегда соответствует новым данным.
#[test]
fn result_cache_never_serves_stale_versions() {
    let st: Arc<dyn Storage> = Arc::new(MemStorage::new());
    let table = new_table(st, 2);
    table.set_result_cache(8); // маленькая вместимость: проверяем и вытеснение
    let mut model = Model::default();
    for round in 0..4u64 {
        let rows = gen_rows(600, 900 + round, &format!("rc{round}-"));
        table.write(&batch(&rows)).unwrap();
        model.upsert(&rows);
        check(
            &table,
            &model,
            &format!("кэш результатов, раунд {round}: первый проход"),
        );
        check(
            &table,
            &model,
            &format!("кэш результатов, раунд {round}: второй проход (из кэша)"),
        );
        if round == 1 {
            table.delete(&Pred::Eq(1, Value::str("alpha"))).unwrap();
            model.rows.retain(|_, r| r[1] != Value::str("alpha"));
            check(&table, &model, "кэш результатов: после удаления");
        }
        if round == 2 {
            table.compact_all().unwrap();
            check(&table, &model, "кэш результатов: после слияния");
        }
    }
    table.set_result_cache(0);
    check(&table, &model, "кэш результатов выключен");
}
