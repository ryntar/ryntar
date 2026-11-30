#!/usr/bin/env python3
"""Сравнение на тех же данных: scripts/compare/run.py clickhouse|duckdb [--doubles 30] [--rows 10000000]
Печатает таблицу: холодный p50/p99, тёплый p50/p99/p99.9, QPS при 1 и 10 клиентах.
ClickHouse: сервер на порту 9010, таблица t. DuckDB: файл cmp/duck.db, таблица t.
Холодный: ClickHouse — перед каждым запросом сбрасываются кэши меток, несжатых блоков и запросов;
DuckDB — новый процесс на каждый запрос. Страничный кэш ОС тёплый (как и в нашем замере)."""
import subprocess, sys, re, time, os, tempfile, statistics, concurrent.futures as cf

eng = sys.argv[1]
arg = lambda n, d: int(sys.argv[sys.argv.index(n) + 1]) if n in sys.argv else d
DOUBLES, ROWS, CLIENTS = arg("--doubles", 30), arg("--rows", 10_000_000), arg("--clients", 10)
PORT, DB = "9010", "cmp/duck.db"
h = lambda i: (i * 2654435761 + 12345) % 4294967296
m = lambda i: f"m{h(i) % DOUBLES:04d}"
owner = lambda i: f"DO_{h(i) % 200:04d}"
group = lambda i: f"G{h(i ^ 77) % 300:04d}"
uniq = "uniq" if eng == "clickhouse" else "approx_count_distinct"
pairs = max(DOUBLES // 2, 1)
expr = " + ".join((f"m{2*p:04d}/nullIf(m{2*p+1:04d},0)" if p == 0 else f"coalesce(m{2*p:04d}/nullIf(m{(2*p+1) % DOUBLES:04d},0),0)") for p in range(pairs))
page = lambda i: f"doc_key, group_id, data_owner_id, {m(i+1)}, {m(i+2)}, {m(i+3)}, {m(i+4)}"
SC = [
    ("topn: owner = X → sort double → 50", lambda i: f"SELECT {page(i)} FROM t WHERE data_owner_id = '{owner(i)}' ORDER BY {m(i)} DESC NULLS LAST, doc_key LIMIT 50", 1),
    ("topn: group = X (ключ сортировки) → sort → 50", lambda i: f"SELECT {page(i)} FROM t WHERE group_id = '{group(i)}' ORDER BY {m(i)} DESC NULLS LAST, doc_key LIMIT 50", 1),
    ("topn: без фильтра → sort double → 50", lambda i: f"SELECT {page(i)} FROM t ORDER BY {m(i)} DESC NULLS LAST, doc_key LIMIT 50", 2),
    ("agg: stats(double), все строки", lambda i: f"SELECT count({m(i)}), sum({m(i)}), min({m(i)}), max({m(i)}), avg({m(i)}) FROM t", 2),
    ("agg: stats × 4, owner = X", lambda i: "SELECT " + ", ".join(f"count({m(i+k)}), sum({m(i+k)}), min({m(i+k)}), max({m(i+k)})" for k in range(4)) + f" FROM t WHERE data_owner_id = '{owner(i)}'", 1),
    ("agg: group by owner (200), sum × 2", lambda i: f"SELECT data_owner_id, sum({m(i)}), sum({m(i+1)}) FROM t GROUP BY data_owner_id", 4),
    ("agg: count_distinct(pcp_id), group = X", lambda i: f"SELECT {uniq}(pcp_id) FROM t WHERE group_id = '{group(i)}'", 2),
    (f"expr: sum по {pairs} отношениям a/b ({DOUBLES} колонок), все строки", lambda i: f"SELECT sum({expr}) FROM t", 20 if DOUBLES <= 100 else 100),
    ("row: get(key), вся строка", lambda i: f"SELECT * FROM t WHERE doc_key = 'doc-{h(i * 13) % ROWS:010d}'", 2),
]

def q(v, p):
    v = sorted(v)
    return v[min(int(len(v) * p), len(v) - 1)] if v else float("nan")

def ch_times(queries, clients):
    """clickhouse benchmark: возвращает (p50, p99, p99.9 в мс, QPS)."""
    with tempfile.NamedTemporaryFile("w", suffix=".sql", delete=False) as f:
        f.write("\n".join(queries) + "\n")
    out = subprocess.run(f"clickhouse benchmark --port {PORT} -c {clients} -i {len(queries)} --cumulative < {f.name}", shell=True, capture_output=True, text=True)
    txt = out.stdout + out.stderr
    os.unlink(f.name)
    pct = {k: float(v) * 1000 for k, v in re.findall(r"^(\d+(?:\.\d+)?)%\s+([\d.]+) sec", txt, re.M)}
    qps = [float(x) for x in re.findall(r"QPS: ([\d.]+)", txt)]
    return pct.get("50", float("nan")), pct.get("99", float("nan")), pct.get("99.9", float("nan")), (qps[-1] if qps else float("nan"))

def ch_cold(queries):
    t = []
    for s in queries:
        subprocess.run(["clickhouse", "client", "--port", PORT, "-q", "SYSTEM DROP MARK CACHE; SYSTEM DROP UNCOMPRESSED CACHE; SYSTEM DROP QUERY CACHE"], capture_output=True)
        r = subprocess.run(["clickhouse", "client", "--port", PORT, "--time", "--format", "Null", "-q", s], capture_output=True, text=True)
        t.append(float(r.stderr.strip().split()[-1]) * 1000)
    return t

def duck_session(queries, mem="4GB"):
    """Один процесс DuckDB: времена каждого запроса, мс."""
    # лимит памяти обязателен: без него каждый процесс DuckDB берёт до 80% RAM, и 10 параллельных клиентов
    # вешают машину (так и случилось: watchdog-паника macOS на 16 ГБ)
    script = f"SET memory_limit='{mem}';\n.timer on\n" + "\n".join(s + ";" for s in queries) + "\n"
    r = subprocess.run(["duckdb", "-no-agent", "-readonly", DB], input=script, capture_output=True, text=True)
    return [float(x) * 1000 for x in re.findall(r"Run Time \(s\): real ([\d.]+)", r.stdout + r.stderr)]

rows = []
ONLY = sys.argv[sys.argv.index("--only") + 1] if "--only" in sys.argv else None
for name, mk, weight in SC:
    if ONLY and ONLY not in name:
        continue
    n_warm, n_cold = max(2000 // weight, 30), max(30 // weight, 5)
    params = min(200, n_warm)
    warmq = [mk(i % params) for i in range(n_warm)]
    coldq = [mk(i + 5000) for i in range(n_cold)]
    if eng == "clickhouse":
        cold = ch_cold(coldq)
        ch_times(warmq[:params], 1)  # прогрев
        p50, p99, p999, qps1 = ch_times(warmq, 1)
        _, cp99, _, qpsn = ch_times(warmq * 2, CLIENTS)
    else:
        cold = [duck_session([s])[0] for s in coldq]
        t0 = time.time()
        t = duck_session(warmq[:params] + warmq)[params:]
        p50, p99, p999 = q(t, .5), q(t, .99), q(t, .999)
        qps1 = 1000.0 / statistics.mean(t)
        per = max(len(warmq) // 2, 20)
        t0 = time.time()
        with cf.ThreadPoolExecutor(CLIENTS) as ex:
            res = list(ex.map(lambda c: duck_session([warmq[(c * 31 + j) % len(warmq)] for j in range(per)], "800MB"), range(CLIENTS)))
        wall = time.time() - t0
        allt = [x for r in res for x in r]
        qpsn, cp99 = len(allt) / wall, q(allt, .99)
    rows.append((name, q(cold, .5), q(cold, .99), p50, p99, p999, qps1, qpsn, cp99))
    print(f"| {name} | {q(cold,.5):.2f} | {q(cold,.99):.2f} | {p50:.3f} | {p99:.3f} | {p999:.3f} | {qps1:.0f} | {qpsn:.0f} | {cp99:.2f} |", flush=True)
