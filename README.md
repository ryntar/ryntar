# coredb — ядро аналитической БД

Библиотека (внутренний Rust-API) и бинарник `coredb` для запуска и замеров. Без HTTP API и парсера запросов.

* [docs/hardening-report.md](docs/hardening-report.md) — отчёт этапа «ужесточение»: было → стало, пределы, сравнение с ClickHouse / DuckDB / Elasticsearch, ошибки, риски;
* [docs/report.md](docs/report.md) — отчёт первого этапа;
* [docs/bench.md](docs/bench.md) — все бенчмарки; [docs/adr/](docs/adr/) — решения; [docs/assumptions.md](docs/assumptions.md) — допущения;
* [docs/plan.md](docs/plan.md), [docs/progress.md](docs/progress.md) — план и ход работы.

```bash
cargo test --workspace
cargo build --release -p cdb-cli && target/release/coredb help
```

| crate | назначение |
|---|---|
| `cdb-common` | ошибки, конфигурация, логгер, метрики, бюджет памяти |
| `cdb-codec` | кодеки колонок, битовые карты, блоки с пропусками, SIMD-ядра |
| `cdb-format` | хранилище, сегменты, кэш блоков, манифесты |
| `cdb-engine` | выражения, сканирование, top-N, агрегации, таблицы, шардинг, репликация |
| `cdb-cli` | бинарник `coredb`: `config`, `serve`, `gen`, `compact`, `bench` |
