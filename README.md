# Mini Stream→ETL→Warehouse (Laptop-Only, $0)

**Goal:** Demonstrate an AWS-style data pipeline locally:
- **Ingest (Flink-ish):** `ingest_microbatch.py` simulates micro-batch streaming to `staging/flink_out.csv`.
- **ETL (Glue-ish):** `glue_like_etl.py` cleans CSV quirks and writes **partitioned Parquet** to `warehouse/shows_curated/`.
- **Analytics (Redshift-ish):** `warehouse.sql` (or inline DuckDB Python) queries Parquet.

## Quickstart
```bash
python3 -m venv .venv && source .venv/bin/activate
pip install --no-cache-dir duckdb
python3 ingest_microbatch.py
python3 glue_like_etl.py
python - <<'PY'
import duckdb
con = duckdb.connect()
print(con.execute("""
SELECT release_year, type, COUNT(*) AS n
FROM parquet_scan('warehouse/shows_curated/*/*.parquet')
GROUP BY release_year, type
ORDER BY release_year DESC, n DESC
""").fetchall())
PY

