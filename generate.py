"""Generate only the benchmark inputs. Run in this repository."""

import argparse
from pathlib import Path
import duckdb

args = argparse.ArgumentParser()
args.add_argument("--scale", type=int, default=2)
scale = args.parse_args().scale
if scale < 1:
    raise ValueError("Use a positive integer scale")
Path("input").mkdir()
db = duckdb.connect()
db.execute("SET threads=4; SET memory_limit='4GB'; INSTALL tpcds; LOAD tpcds")
db.execute(f"CALL dsdgen(sf={scale})")
for name in (
    "store_sales catalog_sales web_sales web_returns catalog_returns "
    "customer customer_address web_site call_center date_dim item inventory warehouse promotion customer_demographics household_demographics"
).split():
    db.execute(
        f"COPY {name} TO 'input/{name}.parquet' (FORMAT PARQUET, COMPRESSION ZSTD)"
    )
    print(name, db.sql(f"SELECT count(*) FROM {name}").fetchall()[0][0], flush=True)
