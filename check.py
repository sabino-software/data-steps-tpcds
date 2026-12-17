"""Check every output row against materialized baseline tables."""

from pathlib import Path
import sys
import duckdb

models = {
    f"q{n}": f"dbt.tpcds_q{n}" for n in ("04", "11", "16", "72", "74", "94", "95")
}


def normalize(name):
    return {
        "order count": "order_count",
        "total shipping cost": "shipping",
        "total net profit": "net_profit",
    }.get(name, name)


reference, tx = sys.argv[1:]
db = duckdb.connect(reference, read_only=True)
failed = []
for name, relation in models.items():
    base = Path("warehouse", name, tx)
    if not base.exists():
        base = Path("_state", "ephemeral", name, tx)
    path = str(base / "**/*.parquet").replace("'", "''")
    src = f"read_parquet('{path}')"
    expected = db.execute(f"SELECT * FROM {relation} LIMIT 0").description
    actual = db.execute(f"SELECT * FROM {src} LIMIT 0").description
    assert [normalize(x[0]) for x in expected] == [x[0] for x in actual], (
        name,
        expected,
        actual,
    )
    delta = db.execute(f"""SELECT count(*) FROM (
        (SELECT * FROM {relation} EXCEPT ALL SELECT * FROM {src})
        UNION ALL
        (SELECT * FROM {src} EXCEPT ALL SELECT * FROM {relation}))""").fetchone()[0]
    rows = db.execute(f"SELECT count(*) FROM {relation}").fetchone()[0]
    print(name, rows, delta, flush=True)
    if delta:
        failed.append(name)
if failed:
    raise SystemExit(f"Mismatch in {failed}")
