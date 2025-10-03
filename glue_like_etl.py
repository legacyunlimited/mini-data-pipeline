import duckdb
from pathlib import Path

staging_file  = Path("staging/flink_out.csv")
clean_file    = Path("staging/flink_out.clean.csv")
warehouse_dir = Path("warehouse/shows_curated")

if not staging_file.exists():
    raise FileNotFoundError("Run ingest_microbatch.py first to create staging/flink_out.csv")

warehouse_dir.mkdir(parents=True, exist_ok=True)

# --- 1) CLEAN: remove ONLY the first/last quote per line ---
with staging_file.open("r", encoding="utf-8", errors="ignore") as src, \
     clean_file.open("w", encoding="utf-8") as dst:
    for line in src:
        line = line.rstrip("\r\n")
        if len(line) >= 2 and line[0] == '"' and line[-1] == '"':
            line = line[1:-1]  # drop the wrapping quotes
        # DO NOT replace inner commas; leave them as-is
        dst.write(line + "\n")

con = duckdb.connect()

# --- 2) LOAD with explicit 13-column schema (extra column handles the split) ---
cols_sql = """{
  'show_id': 'VARCHAR',
  'type': 'VARCHAR',
  'title': 'VARCHAR',
  'director': 'VARCHAR',
  'cast': 'VARCHAR',
  'country': 'VARCHAR',
  'date_added': 'VARCHAR',
  'release_year': 'VARCHAR',
  'rating': 'VARCHAR',
  'duration': 'VARCHAR',
  'listed_in': 'VARCHAR',
  'description': 'VARCHAR',
  'extra': 'VARCHAR'         -- catches the second half of "January 1, 2019"
}"""

con.execute(f"""
    CREATE OR REPLACE TABLE shows_raw AS
    SELECT *
    FROM read_csv(
        '{clean_file.as_posix()}',
        header = true,
        delim = ',',
        quote = '',
        columns = {cols_sql},
        ignore_errors = true,
        null_padding = true,
        sample_size = -1
    )
""")

# Optional: peek at columns
print("Columns in shows_raw:", [r[1] for r in con.execute("PRAGMA table_info('shows_raw')").fetchall()])

# --- 3) CURATE: fix date_added (merge 'extra'), cast release_year, derive is_modern ---
con.execute("""
    CREATE OR REPLACE TABLE shows_curated AS
    WITH fixed AS (
      SELECT
        title,
        type,
        CASE
          WHEN extra IS NOT NULL AND extra <> '' THEN date_added || ', ' || extra
          ELSE date_added
        END AS date_added_full,
        TRY_CAST(release_year AS INT) AS release_year,
        listed_in,
        description
      FROM shows_raw
    )
    SELECT
      title,
      type,
      release_year,
      (release_year > 2015) AS is_modern,
      date_added_full,
      listed_in,
      description
    FROM fixed
    WHERE title IS NOT NULL
      AND type  IS NOT NULL
      AND release_year IS NOT NULL
""")

# --- 4) WRITE partitioned Parquet by type ---
con.execute("""
    COPY (SELECT * FROM shows_curated)
    TO ?
    (FORMAT PARQUET, PARTITION_BY (type));
""", [str(warehouse_dir)])

print("Wrote curated parquet files under warehouse/shows_curated/")



