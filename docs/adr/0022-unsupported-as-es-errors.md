# ADR-0022. Unsupported features fail with an ES-format error, not silently

**Status (2027-01-01): the decision is valid, its examples are not.** Aliases with filters, arrays (ADR-0033) and time
zones are supported since; what is not is in docs/compatibility.md.

**Decision.** Any unsupported feature (query type, aggregation, parameter, painless construct,
`calendar_interval` with a non-UTC time zone, filtered aliases, arrays in doc-valued fields) returns
HTTP 400 `{"error":{"root_cause":[...],"type":"illegal_argument_exception","reason":"not supported by this server: ..."},"status":400}`.
Unknown `_xxx` endpoints — 400 with the same type, a wrong method — 405. Execution errors on shards
(fielddata on text, scripts) are wrapped in `search_phase_execution_exception` "all shards failed", as in ES.

**Why.** A go-elasticsearch client handles errors by `error.type` and status; silently ignoring a
parameter would give wrong data with no signal. The `not supported by this server` prefix makes it possible to find such
places in the application's logs.
