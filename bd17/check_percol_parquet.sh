#!/usr/bin/env bash
# Advisor feasibility check on the benchmark PC: does Hive 3.1 read a Parquet file whose columns use
# different codecs (none / snappy / gzip) and different encodings (dictionary on one column only)?
# Run from the repo root in WSL:  bash bd17/check_percol_parquet.sh
set -euo pipefail
docker exec -i bd17-spark35 python3 - <<'EOF'
import os, pyarrow as pa, pyarrow.parquet as pq
os.makedirs("/data/percol", exist_ok=True); os.chmod("/data/percol", 0o777)
n = 100000
t = pa.table({"a": pa.array(range(n), pa.int64()), "b": pa.array([i % 7 for i in range(n)], pa.int32()),
              "c": pa.array([f"review text {i}" for i in range(n)])})
pq.write_table(t, "/data/percol/t.parquet", compression={"a": "NONE", "b": "SNAPPY", "c": "GZIP"},
               use_dictionary=["b"], row_group_size=50000)
m = pq.ParquetFile("/data/percol/t.parquet").metadata.row_group(0)
for i in range(m.num_columns):
    print("written:", m.column(i).path_in_schema, m.column(i).compression, m.column(i).encodings)
EOF
# expected: 100000, 4999950000, 299995, 100000
docker exec bd17-hive3 beeline -u jdbc:hive2://localhost:10000 --showHeader=false --outputformat=csv2 -e "
DROP TABLE IF EXISTS percol_check;
CREATE EXTERNAL TABLE percol_check (a bigint, b int, c string) STORED AS PARQUET LOCATION '/data/percol';
SELECT count(*), sum(a), sum(b), count(DISTINCT c) FROM percol_check;
DROP TABLE percol_check;" 2>/dev/null
