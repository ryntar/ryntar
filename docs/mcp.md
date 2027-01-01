# MCP endpoint `/_mcp`

ryntar can serve the [Model Context Protocol](https://modelcontextprotocol.io) at `POST /_mcp` (streamable
HTTP transport, JSON responses, no event stream). The endpoint follows the "code mode" idea: instead of one tool
per operation, its tool `run` takes a short JavaScript program and runs it inside the database, in a QuickJS
sandbox. A program can make several operations in one call (searches, other requests of the Elasticsearch API,
Redis commands, document writes), work on their results, and return only what the agent needs.

## Turning it on

Off by default. A server without `--mcp` answers `/_mcp` with 400; other requests are not slowed down.

| flag | variable | default | |
|---|---|---|---|
| `--mcp` | `RYNTAR_MCP=true` | off | serve `/_mcp` |
| `--mcp-timeout-ms` | `RYNTAR_MCP_TIMEOUT_MS` | `5000` | wall time of one call |
| `--mcp-memory` | `RYNTAR_MCP_MEMORY` | `64mb` | memory of the interpreter of one call at most; with less free memory a call gets less, and with very little it is told to try again |
| `--mcp-max-ops` | `RYNTAR_MCP_MAX_OPS` | `100` | database operations of one call |

At most four programs run at once; a fifth call gets an error result and can be retried.

## Permissions

With users configured, `/_mcp` needs credentials (Basic or API key, as every request). Every operation of a
program runs with the caller's permissions: roles on some indices apply, a reader cannot write, Redis
commands need the roles they need on `/_kv/_command`. The program itself has no file, network or process
access: QuickJS without its OS library, only the functions below.

## The program

The program is the body of a function: `return` gives the result, which must be a JSON value, or a promise of one (an
`async` function works; its time is that of the call).

| function | |
|---|---|
| `es(method, path, body?)` | a request of the Elasticsearch API; returns the parsed response. A status of 400 or more throws an `Error` with `status` and `body` |
| `search(index, body)` | `es("POST", "/" + index + "/_search", body)` |
| `index(index, doc, id?)` | writes a document (`POST /index/_doc` or `PUT /index/_doc/id`) |
| `redis(cmd, ...args)` | a Redis command (needs `--kv-addr`); returns the reply as `/_kv/_command` gives it |
| `console.log(...)` | lines returned after the result (`--- log`), at most 100 |

A program is at most 64 KB long. Its numbers are those of JavaScript: a whole number beyond 2^53 loses its last digits when
it is read or written, so ids of that size should be strings.

```js
const r = search("logs-*", {size: 0, query: {range: {"@timestamp": {gte: "now-1h"}}},
                            aggs: {s: {terms: {field: "status"}}}});
redis("SET", "errors:last-hour", r.aggregations.s.buckets.filter(b => b.key >= 500).length);
return r.aggregations.s.buckets;
```

## Protocol

`initialize` (versions 2025-06-18, 2025-03-26, 2024-11-05), `ping`, `tools/list`, `tools/call`; notifications
are answered with 202. A batch (JSON array, at most 100 messages) is answered with an array; its programs share the
limits of one call. A request needs `content-type: application/json` (415 otherwise), and one from a web page of another
origin needs `--allowed-origins` ([security.md](security.md#calls-from-web-pages)). Errors of a program come back as a tool
result with `isError: true` and the message (and the stack) as text.

A client configuration, for example:

```json
{"mcpServers": {"ryntar": {"type": "http", "url": "http://localhost:9200/_mcp",
  "headers": {"Authorization": "ApiKey ..."}}}}
```
