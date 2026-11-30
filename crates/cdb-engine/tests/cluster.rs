//! Репликация: доставка сегментов, проверка контрольных сумм, атомарное переключение, отказ узла.
mod common;
use cdb_common::{Error, Result};
use cdb_engine::agg::{AggArg, AggFunc, AggSpec};
use cdb_engine::cluster::{replicate_shards, InProcessCluster};
use cdb_engine::naive::NaiveTable;
use cdb_engine::query::{AggQuery, ExecCtx, TopNQuery};
use cdb_engine::schema::Value;
use cdb_engine::table::{Table, TableOptions};
use cdb_engine::topn::{SortBy, SortSpec};
use cdb_engine::Pred;
use cdb_format::manifest;
use cdb_format::storage::{MemStorage, Storage, StorageWrite};
use cdb_format::BlockCache;
use common::*;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

fn opts(shards: u32) -> TableOptions {
    TableOptions {
        shards,
        block_rows: 256,
        ..Default::default()
    }
}

fn check(c: &InProcessCluster, rows: &HashMap<Vec<u8>, Vec<Value>>, ctx: &str) {
    let naive = NaiveTable {
        schema: schema(),
        rows: rows.values().cloned().collect(),
    };
    for (i, p) in preds(4).into_iter().enumerate().filter(|(i, _)| i % 2 == 0) {
        let s = sorts();
        let q = TopNQuery {
            filter: p,
            sort: s[i % s.len()].clone(),
            offset: 0,
            limit: 30,
            columns: vec![1, 2, 3, 5],
        };
        assert_eq!(c.topn(&q).unwrap(), naive.topn(&q), "{ctx}: topn #{i}");
    }
    let q = AggQuery {
        filter: Pred::All,
        group_by: vec![1],
        aggs: vec![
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
                func: AggFunc::CountDistinct,
                arg: AggArg::Col(2),
            },
        ],
    };
    assert_agg_eq(&c.agg(&q).unwrap(), &naive.agg(&q), ctx);
}

fn upsert(m: &mut HashMap<Vec<u8>, Vec<Value>>, rows: &[Vec<Value>]) {
    for r in rows {
        m.insert(r[0].as_bytes().unwrap().to_vec(), r.clone());
    }
}

/// Несколько «узлов» в одном процессе; один выключается — чтение продолжается с реплики.
#[test]
fn reads_survive_node_failure() {
    let c = InProcessCluster::create(3, "t", schema(), opts(4), 1, ExecCtx::for_tests(4)).unwrap();
    let mut model = HashMap::new();
    let rows = gen_rows(4000, 1, "doc-");
    c.write(&to_batch(&schema(), &rows)).unwrap();
    upsert(&mut model, &rows);
    check(&c, &model, "все узлы живы");

    // каждый шард лежит на двух узлах, каждый узел хранит только свои шарды
    let placement = c.catalog.placement("t").unwrap();
    assert!(placement.shards.iter().all(|r| r.len() == 2));
    for n in &c.nodes {
        assert!(
            n.hosted().len() < 4,
            "узел {} хранит не все шарды: {:?}",
            n.id,
            n.hosted()
        );
        for s in 0..4u32 {
            let has = !n.storage.list(&manifest::shard_dir("t", s)).unwrap().is_empty();
            assert_eq!(has, n.hosted().contains(&s), "узел {} шард {s}", n.id);
        }
        assert_eq!(n.version(), Some(2));
    }
    let (_, served_before) = c.route().unwrap();

    for dead in 0..3u32 {
        c.kill(dead);
        let (_, served) = c.route().unwrap();
        assert!(
            !served.contains(&dead),
            "выключенный узел {dead} не обслуживает чтение: {served:?}"
        );
        check(&c, &model, &format!("узел {dead} выключен"));
        c.revive(dead).unwrap();
    }
    assert_eq!(
        c.route().unwrap().1,
        served_before,
        "после возврата узлов маршрутизация прежняя"
    );

    // два узла из трёх при RF=2: часть шардов недоступна — понятная ошибка, не паника
    c.kill(0);
    c.kill(1);
    let q = TopNQuery {
        filter: Pred::All,
        sort: SortSpec {
            by: SortBy::Col(3),
            desc: true,
            nulls_first: false,
        },
        offset: 0,
        limit: 5,
        columns: vec![],
    };
    let e = c.topn(&q).unwrap_err();
    assert!(matches!(e, Error::Unavailable(_)), "{e}");
    assert!(e.to_string().contains("no live replica"));
    c.revive(0).unwrap();
    c.revive(1).unwrap();
    check(&c, &model, "все узлы снова в строю");
}

/// Запись при выключенном узле: после возвращения он докачивает только недостающее и атомарно переключается.
#[test]
fn lagging_replica_catches_up_incrementally() {
    let c = InProcessCluster::create(3, "t", schema(), opts(3), 1, ExecCtx::for_tests(4)).unwrap();
    let mut model = HashMap::new();
    let a = gen_rows(2000, 10, "a-");
    c.write(&to_batch(&schema(), &a)).unwrap();
    upsert(&mut model, &a);

    c.kill(2);
    // пока узел 2 выключен: новая загрузка (с обновлениями) и удаление
    let mut b = gen_rows(1500, 11, "b-");
    for (i, r) in b.iter_mut().enumerate().take(400) {
        r[0] = a[i * 2][0].clone();
    }
    c.write(&to_batch(&schema(), &b)).unwrap();
    upsert(&mut model, &b);
    c.delete(&Pred::Eq(1, Value::str("alpha"))).unwrap();
    model.retain(|_, r| r[1] != Value::str("alpha"));
    check(&c, &model, "узел 2 выключен, записи продолжаются");
    let lagging = c.nodes[2].version().unwrap();
    assert_eq!(lagging, 2, "выключенный узел остался на старой версии");
    assert_eq!(c.catalog.table_version("t").unwrap(), 4);

    // вернувшийся, но ещё не догнавший узел не участвует в чтении
    c.detector.mark_up(2);
    assert!(!c.route().unwrap().1.contains(&2) || c.nodes[2].version() == Some(4));
    let files_before = c.nodes[2].storage.list("t").unwrap().len();
    let stats = c.revive(2).unwrap();
    assert_eq!(stats.version, 4);
    assert!(
        stats.files_copied > 0 && stats.files_present > 0,
        "докачано только недостающее: {stats:?}"
    );
    assert_eq!(c.nodes[2].version(), Some(4));
    assert!(c.nodes[2].storage.list("t").unwrap().len() >= files_before);
    // повторная синхронизация ничего не копирует
    assert_eq!(c.sync_node(&c.nodes[2]).unwrap().files_copied, 0);
    // теперь выключаем остальных по очереди — узел 2 отдаёт свои шарды с актуальными данными
    for dead in [0u32, 1] {
        c.kill(dead);
        check(&c, &model, &format!("узел {dead} выключен, узел 2 догнал"));
        c.revive(dead).unwrap();
    }
    // слияние на первичной копии тоже доезжает до реплик; старые файлы на узлах убираются при переоткрытии
    c.compact_all().unwrap();
    check(&c, &model, "после слияния");
    for n in &c.nodes {
        let segs: usize = n
            .storage
            .list("t")
            .unwrap()
            .iter()
            .filter(|f| f.ends_with(".seg"))
            .count();
        assert_eq!(
            segs,
            n.hosted().len(),
            "узел {}: по одному сегменту на размещённый шард",
            n.id
        );
    }
}

/// Источник, портящий данные при передаче.
struct Corrupting {
    inner: Arc<dyn Storage>,
    on: AtomicBool,
}
impl Storage for Corrupting {
    fn read_at(&self, p: &str, o: u64, l: usize) -> Result<Vec<u8>> {
        let mut b = self.inner.read_at(p, o, l)?;
        if self.on.load(Ordering::Relaxed) && p.ends_with(".seg") && o == 0 && b.len() > 100 {
            let mid = b.len() / 2;
            b[mid] ^= 0x40; // один перевёрнутый бит в середине сегмента
        }
        Ok(b)
    }
    fn size(&self, p: &str) -> Result<u64> {
        self.inner.size(p)
    }
    fn exists(&self, p: &str) -> Result<bool> {
        self.inner.exists(p)
    }
    fn create(&self, p: &str) -> Result<Box<dyn StorageWrite>> {
        self.inner.create(p)
    }
    fn rename(&self, a: &str, b: &str) -> Result<()> {
        self.inner.rename(a, b)
    }
    fn delete(&self, p: &str) -> Result<()> {
        self.inner.delete(p)
    }
    fn list(&self, d: &str) -> Result<Vec<String>> {
        self.inner.list(d)
    }
}

#[test]
fn corrupted_transfer_is_rejected_and_replica_keeps_old_version() {
    let src: Arc<dyn Storage> = Arc::new(MemStorage::new());
    let ctx = ExecCtx::for_tests(2);
    let primary = Table::create(
        src.clone(),
        "t",
        schema(),
        opts(2),
        BlockCache::unbounded(8 << 20),
        ctx.clone(),
    )
    .unwrap();
    let a = gen_rows(1000, 1, "a-");
    primary.write(&to_batch(&schema(), &a)).unwrap();
    let dst: Arc<dyn Storage> = Arc::new(MemStorage::new());
    let s = replicate_shards(&*src, &*dst, "t", &[0, 1]).unwrap();
    assert_eq!((s.version, s.files_present), (2, 0));
    assert!(s.files_copied >= 2);
    let replica = Table::open(dst.clone(), "t", BlockCache::unbounded(8 << 20), ctx.clone()).unwrap();
    assert_eq!(replica.snapshot().live_rows(), 1000);

    primary.write(&to_batch(&schema(), &gen_rows(800, 2, "b-"))).unwrap();
    let bad = Corrupting {
        inner: src.clone(),
        on: AtomicBool::new(true),
    };
    let files_before = dst.list("t").unwrap();
    let e = replicate_shards(&bad, &*dst, "t", &[0, 1]).unwrap_err();
    assert!(
        matches!(e, Error::Corrupt(_)) && e.to_string().contains("checksum"),
        "{e}"
    );
    // реплика осталась на прежней версии целиком; повреждённый файл не появился
    assert_eq!(manifest::read_current(&*dst, "t").unwrap(), Some(2));
    assert_eq!(dst.list("t").unwrap(), files_before);
    let replica = Table::open(dst.clone(), "t", BlockCache::unbounded(8 << 20), ctx.clone()).unwrap();
    assert_eq!((replica.version(), replica.snapshot().live_rows()), (2, 1000));

    // исправный канал: реплика переключается на новую версию
    bad.on.store(false, Ordering::Relaxed);
    let s = replicate_shards(&bad, &*dst, "t", &[0, 1]).unwrap();
    assert_eq!(s.version, 3);
    assert!(s.files_present >= 2 && s.files_copied >= 2, "{s:?}");
    let replica = Table::open(dst.clone(), "t", BlockCache::unbounded(8 << 20), ctx).unwrap();
    assert_eq!((replica.version(), replica.snapshot().live_rows()), (3, 1800));
    let q = TopNQuery {
        filter: Pred::All,
        sort: SortSpec {
            by: SortBy::Col(4),
            desc: true,
            nulls_first: false,
        },
        offset: 0,
        limit: 20,
        columns: vec![1, 3],
    };
    assert_eq!(replica.topn(&q).unwrap(), primary.topn(&q).unwrap());
    assert!(replicate_shards(&*src, &*dst, "nope", &[0]).is_err());
    assert!(replicate_shards(&*src, &*dst, "t", &[9]).is_err());
}

/// Обрыв доставки на середине: реплика остаётся на старой версии, после повторной синхронизации догоняет.
#[test]
fn interrupted_replication_is_invisible() {
    use cdb_format::storage::FaultyStorage;
    let src: Arc<dyn Storage> = Arc::new(MemStorage::new());
    let ctx = ExecCtx::for_tests(2);
    let primary = Table::create(
        src.clone(),
        "t",
        schema(),
        opts(2),
        BlockCache::unbounded(8 << 20),
        ctx.clone(),
    )
    .unwrap();
    primary.write(&to_batch(&schema(), &gen_rows(600, 1, "a-"))).unwrap();
    let dst = Arc::new(MemStorage::new());
    replicate_shards(&*src, &*dst, "t", &[0, 1]).unwrap();
    primary.write(&to_batch(&schema(), &gen_rows(900, 2, "b-"))).unwrap();
    for budget in [0i64, 500, 5_000, 20_000, 60_000] {
        let faulty = FaultyStorage::new(dst.clone(), budget);
        if replicate_shards(&*src, &faulty, "t", &[0, 1]).is_ok() {
            break;
        }
        // недокачанная версия не видна: CURRENT прежний, таблица открывается и отдаёт старые данные
        let t = Table::open(dst.clone(), "t", BlockCache::unbounded(8 << 20), ctx.clone()).unwrap();
        assert_eq!(
            (t.version(), t.snapshot().live_rows()),
            (2, 600),
            "обрыв на {budget} байт"
        );
        assert!(
            !dst.list("t").unwrap().iter().any(|f| f.ends_with(".tmp")),
            "восстановление убрало недокачанные файлы"
        );
    }
    replicate_shards(&*src, &*dst, "t", &[0, 1]).unwrap();
    let t = Table::open(dst, "t", BlockCache::unbounded(8 << 20), ctx).unwrap();
    assert_eq!((t.version(), t.snapshot().live_rows()), (3, 1500));
}
