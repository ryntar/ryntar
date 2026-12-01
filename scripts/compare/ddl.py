#!/usr/bin/env python3
"""DDL for comparison: scripts/compare/ddl.py clickhouse|duckdb <doubles>"""
import sys
eng, doubles = sys.argv[1], int(sys.argv[2])
dims = ["group_id", "data_owner_id", "line_of_business_id", "row_type", "payer_id", "pcp_id", "year_month", "name", "group_row", "payer_name", "region"]
nullable = {"name", "region"}
if eng == "clickhouse":
    cols = ["doc_key String"]
    for d in dims:
        t = "LowCardinality(Nullable(String))" if d in nullable else "LowCardinality(String)"
        cols.append(f"{d} {t}")
    cols += [f"n{i:02d} Nullable(Int64)" for i in range(2)]
    cols += [f"m{i:04d} Nullable(Float64)" for i in range(doubles)]
    cols.append("INDEX idx_doc_key doc_key TYPE bloom_filter(0.01) GRANULARITY 1")
    print("CREATE TABLE t (" + ", ".join(cols) + ") ENGINE = MergeTree ORDER BY (group_id, data_owner_id)")
else:
    cols = ["doc_key VARCHAR"] + [f"{d} VARCHAR" for d in dims] + [f"n{i:02d} BIGINT" for i in range(2)] + [f"m{i:04d} DOUBLE" for i in range(doubles)]
    print("CREATE TABLE raw (" + ", ".join(cols) + ");")
