# ADR-0022. Неподдерживаемое — ошибкой в формате ES, а не молча

**Решение.** Любая неподдерживаемая возможность (тип запроса, агрегация, параметр, конструкция painless,
`calendar_interval` с часовым поясом не UTC, фильтрованные алиасы, массивы в doc-valued полях) возвращает
HTTP 400 `{"error":{"root_cause":[...],"type":"illegal_argument_exception","reason":"not supported by this server: ..."},"status":400}`.
Неизвестные эндпоинты `_xxx` — 400 с тем же типом, неверный метод — 405. Ошибки исполнения на шардах
(fielddata на text, скрипты) оборачиваются в `search_phase_execution_exception` «all shards failed», как в ES.

**Почему.** Клиент на go-elasticsearch обрабатывает ошибки по `error.type` и статусу; тихое игнорирование
параметра дало бы неверные данные без сигнала. Префикс `not supported by this server` позволяет найти такие
места в логах приложения.
