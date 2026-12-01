# Совместимость coredb-server с Elasticsearch 9.5.7

Эталон — Elasticsearch 9.5.7 из стенда (`docker-compose.yml` в корне репозитория стенда). Цель: Go-приложение на
официальном клиенте `go-elasticsearch/v9` работает с `coredb-server`, меняя только адрес.

## Итог проверок (2026-12-01)

| проверка | результат |
|---|---|
| `make compare` стенда, `CLIENT=raw` | **462 / 498 (92,8%)** |
| `make compare` стенда, `CLIENT=official` (go-elasticsearch v9.5.3) | **462 / 498 (92,8%)**, те же запросы |
| ES против своих же эталонов (контроль детерминизма стенда) | 498 / 498 |
| `scripts/server/api_conformance.py` — 37 вызовов вне запросов стенда (индексы, ошибки, bulk, алиасы, `_cat`, gzip) | **37 / 37** |
| `examples/go-client` — тот же бинарник против ES и coredb-server | вывод побайтно одинаков |
| `_count` всех 10 индексов стенда после `make seed` | 10 / 10 |

Все 36 несовпадений — запросы `ml_*` к полям со словарными анализаторами (раздел «Известные отличия»).
Все запросы без полнотекстового поиска по CJK/тайскому совпадают полностью, включая последние биты сумм,
`doc_count_error_upper_bound`, cardinality, подсветку, PIT, scroll, `search_after`.

## HTTP

| возможность | состояние |
|---|---|
| HTTP/1.1, keep-alive, chunked и Content-Length | да |
| gzip тела запроса (`Content-Encoding: gzip`) и ответа (`Accept-Encoding: gzip`) | да |
| заголовки `X-elastic-product: Elasticsearch`, `content-type: application/json` | да |
| `Accept: application/vnd.elasticsearch+json;compatible-with=N` → тот же content-type в ответе | да |
| `GET /` и `HEAD /` с версией 9.5.7, `lucene_version`, `minimum_*_compatibility_version` | да |
| лимит тела (`--http-max-body`, по умолчанию 100 МБ) → 413 | да |
| лимит одновременных запросов и очередь (`--http-max-inflight`, `--http-queue`, `--http-queue-timeout-ms`) → 429 `es_rejected_execution_exception` | да |
| лимит соединений, таймаут простоя | да |
| `filter_path` (включения, `-исключения`, `*`, `**`) | да |
| `error_trace`, `pretty`, `human` | игнорируются (ответ тот же, без форматирования) |
| порядок ключей JSON | как в ES (вставка в порядке ES), кроме `_source` — он отдаётся байт-в-байт как загружен |
| `/_prometheus/metrics` (нет в ES) | метрики процесса |

## Ошибки

Формат ES: `{"error":{"root_cause":[...],"type","reason",...},"status"}`.

| ситуация | статус / тип |
|---|---|
| нет индекса | 404 `index_not_found_exception` (с `resource.type`, `resource.id`, `index`) |
| нет документа / алиаса / контекста PIT или scroll | 404 (`found:false`), `aliases_not_found_exception`, `search_context_missing_exception` |
| индекс уже есть, некорректное имя | 400 `resource_already_exists_exception`, `invalid_index_name_exception` |
| конфликт версий (`_create`, `op_type=create`) | 409 `version_conflict_engine_exception` |
| неверный JSON, неизвестный запрос | 400 `x_content_parse_exception`, `parsing_exception` |
| окно `from+size` > `max_result_window` | 400 `search_phase_execution_exception` |
| агрегация по text-полю, ошибки скрипта | 400 `search_phase_execution_exception` с причиной в `root_cause` |
| превышен бюджет памяти запроса | 429 `circuit_breaking_exception` |
| очередь переполнена | 429 `es_rejected_execution_exception` |
| неподдерживаемое (см. ниже) | 400 `illegal_argument_exception`, `reason` начинается с `not supported by this server` |

## API

| API | поддержка |
|---|---|
| `PUT /{index}` (settings, mappings, aliases), `DELETE`, `HEAD`, `GET /{index}` | да; автосоздание индекса при записи |
| `GET/PUT /{index}/_mapping`, `GET/PUT /{index}/_settings` | да (`refresh_interval`, `max_result_window`, `number_of_replicas` и др.) |
| `_bulk` (index / create / update / delete, ошибки по элементам, `refresh`), `/{index}/_bulk` | да |
| `_doc` (PUT/POST/GET/HEAD/DELETE), `_create`, `_update` (`doc`, `doc_as_upsert`, `upsert`, `detect_noop`), `_source` | да; `script` в update — нет |
| `_refresh`, `_forcemerge?max_num_segments` | да |
| `_aliases` (add / remove / remove_index, атомарно), `/{index}/_alias/{name}`, `GET _alias` | да; фильтрованные алиасы и routing — нет |
| `_cat/indices`, `_cat/aliases`, `_cat/health`, `_cat/count` (`format=json`, `h=`, `v`) | да |
| `_cluster/health` (`wait_for_status`, по индексу) | да (один узел) |
| `_search` GET/POST, `_count`, `_msearch` | да |
| PIT: `POST /{index}/_pit?keep_alive`, поиск с `pit`, `DELETE /_pit` | да |
| scroll: `?scroll=`, `POST /_search/scroll`, `DELETE /_search/scroll` (в т.ч. `_all`) | да |
| `_analyze` (analyzer, field, tokenizer + filter) | да |
| `preference=_shards:N` | да |
| `?q=` (query string), `_reindex`, `_update_by_query`, `_delete_by_query`, шаблоны индексов, ILM, снапшоты, `_sql`, `_eql` | нет |

## Индексы и маппинги

* типы: `keyword` (`ignore_above` → `_ignored`), `text` (analyzer / search_analyzer, multi-fields), `search_as_you_type`
  (`_2gram`, `_3gram`, `_index_prefix`), `long`, `integer`, `short`, `byte`, `double`, `float`, `half_float`,
  `date` (форматы ES по умолчанию и `epoch_millis`), `boolean`, `geo_point`, `geo_shape`; поля через точку и объекты;
* динамический маппинг как в ES (строка → text + keyword(256), целое → long, дробное → float), `dynamic: false/strict`,
  `dynamic_templates` (`match`, `path_match`, `match_mapping_type`);
* настройки: `number_of_shards`, `number_of_replicas`, `refresh_interval` (в т.ч. `-1` и `null`), `max_result_window`,
  `mapping.total_fields.limit`, `index.sort.*`, `analysis` (свои анализаторы, токенайзеры, фильтры);
* шардирование: `_id` → шард по murmur3 как в ES 9.5.7, результаты не зависят от числа шардов там, где не зависят
  и в ES (точные агрегации); где ES зависит (оценки terms с `shard_size`, BM25 по статистике шарда) —
  воспроизводится та же зависимость.

## Видимость и refresh

Запись попадает в буфер шарда; `refresh` (явный, `?refresh=true|wait_for`, фоновый по `refresh_interval`, по умолчанию
1 с) атомарно публикует новый снимок. GET по `_id` — realtime (видит буфер), поиск — только опубликованное.
Буфер больше 48 МБ сбрасывается в неопубликованный сегмент (видимость не меняется).

## Запросы

`match_all`, `match_none`, `bool` (must / filter / should / must_not / `minimum_should_match`), `term`, `terms`,
`range` (числа, даты, `gt/gte/lt/lte`), `exists`, `ids`, `prefix`, `constant_score`, `dis_max`, `match`
(operator, `minimum_should_match`, `fuzziness` AUTO/N, `prefix_length`, `max_expansions`, analyzer, синонимы),
`match_phrase` (slop), `match_bool_prefix`, `multi_match` (`best_fields`, `most_fields`, `phrase`, `bool_prefix`,
`tie_breaker`, `^boost`, маски полей), `geo_bounding_box`, `geo_shape` (`intersects`, envelope/polygon).

Поиск: `from`, `size`, `sort` (поле asc/desc, `missing`, `_doc`, `_shard_doc`, `_score`, несколько ключей),
`_source` (true/false/includes/excludes), `track_total_hits` (bool/число), `track_scores`, `search_after`,
`post_filter`, `highlight` (unified: `fields`, `pre_tags`/`post_tags`, `fragment_size`, `number_of_fragments`),
`timeout` (принимается), `terminate_after` — нет.

Нет: `wildcard`, `regexp`, `fuzzy` (как отдельный запрос), `query_string`, `simple_query_string`, `nested`,
`function_score`, `script_score`, `knn`, `match_phrase_prefix`, span-запросы — ошибка «not supported».

## Агрегации

`terms` (`size`, `shard_size`, `order` по `_count`/`_key`/подметрике, `min_doc_count`, `missing`, по `_index`),
`sum`, `min`, `max`, `avg`, `value_count`, `stats`, `cardinality` (`precision_threshold`, HLL++ как в ES),
`missing`, `histogram`, `date_histogram` (`fixed_interval`, `calendar_interval` minute…year, UTC), `range` (`keyed`),
`filter`, `filters`, `top_hits` (`size`, `from`, `sort`, `_source`), вложенные агрегации, `bucket_script`,
`bucket_sort` (`sort`, `from`, `size`, `gap_policy`).

Нет: `percentiles`, `extended_stats`, `composite`, `significant_terms`, `nested`, `geo_*`, `date_range`, `scripted_metric`,
`time_zone` кроме UTC.

## Painless (подмножество)

Одно выражение: числа, строки, `true/false/null`, арифметика `+ - * / %`, сравнения, `&& || !`, тернарный оператор,
`params.x` / `params['x']`, `doc['f'].value` (в агрегациях), переменные путей `bucket_script`, `Math.abs/min/max/round/
floor/ceil/sqrt/pow/log`. Иначе — ошибка «not supported».

## Анализ текста

`standard`, `simple`, `whitespace`, `keyword`, `english`, `russian`, `german`, `spanish`, `turkish`, `arabic`, `hindi`,
`icu_analyzer`; токенайзеры `standard`, `icu_tokenizer` (правила Unicode), `keyword`, `whitespace`, `edge_ngram`
(`token_chars` по общей категории Unicode, как `Character.isLetter`); фильтры `lowercase`, `icu_normalizer`,
`icu_folding` (сверен с ES на 13 письменностях), `asciifolding`, `stop`, `porter_stem`, снежные стеммеры,
`synonym_graph` (группы через запятую; многословные — фразами, как в ES), `edge_ngram`, `shingle`.
BM25 с арифметикой Lucene (float, нормы SmallFloat, k1 + 1 в весе) — `_score` совпадает с ES до 1e-5.

## Известные отличия

1. **Словарная сегментация** (36 запросов `ml_*`, 7,2%). ICU разбивает китайский/японский и тайский текст по
   словарям (`cjdict`, `thaidict`) и динамическому программированию; `smartcn`, `kuromoji`, `nori`, `thai` — свои
   словари и модели. У нас для этих письменностей токен = символ (иероглифы, кана) или слово по правилам Unicode
   (тайский), анализаторы помечены как приближённые. Следствия: иные `n`/`avgdl` в BM25 и иной набор совпадений —
   на полях с такими текстами и на смешанных полях (`desc_mixed`: у 352 из 543 документов другое разбиение).
   Запросы по этим полям работают, но порядок и `_score` отличаются. Как закрыть ICU-часть — в отчёте.
2. **Нет хранения между перезапусками**: каталог данных сервера очищается при старте, стенд загружает данные заново.
3. **Массивы с несколькими значениями** в doc-valued полях (keyword, числа, даты) и массивы объектов — ошибка
   `document_parsing_exception` / «not supported» (в данных стенда их нет).
4. **Тексты `reason`** в ошибках совпадают по смыслу и типу, но не всегда дословно (например, позиция `[1:17]`
   в ошибке разбора поля).
5. **Один узел**: реплики не размещаются (`number_of_replicas` > 0 даёт `yellow`, как у одноузлового ES).
6. **Результаты при нескольких сегментах в шарде**: порядок суммирования метрик тот же, что у ES для одного сегмента;
   после `_forcemerge?max_num_segments=1` (как в стенде) совпадение точное.
