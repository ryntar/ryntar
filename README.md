# coredb — ядро аналитической БД и ES-совместимый сервер

Библиотека (внутренний Rust-API), бинарник `coredb` для запуска и замеров и **`coredb-server`** — HTTP-сервер,
совместимый с REST API Elasticsearch 9.5.7 (подмножество): Go-приложение на `go-elasticsearch` переключается на него
одной заменой адреса.

## coredb-server

```bash
cargo build --release -p cdb-server
target/release/coredb-server --http-addr 0.0.0.0:9200 --data-dir ./data --memory-limit 4GB
curl -s localhost:9200/            # {"version":{"number":"9.5.7",...},"tagline":"You Know, for Search"}
```

Переключение Go-приложения — только адрес:

```go
es, _ := elasticsearch.NewClient(elasticsearch.Config{Addresses: []string{"http://coredb-host:9200"}})
```

Пример: [examples/go-client](examples/go-client/main.go) (`ES_URL=http://localhost:9200 go run ./examples/go-client`).
Проверка на стенде: `ES_URL=http://localhost:9201 make seed compare` → 462/498 (92,8%), остальное — словарные
анализаторы CJK/тайского. Что поддерживается и чем отличается — [docs/compatibility.md](docs/compatibility.md);
отчёт и сравнение скорости с ES — [docs/server-report.md](docs/server-report.md).

## Ядро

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
| `cdb-server` | бинарник `coredb-server`: REST API Elasticsearch поверх ядра |
