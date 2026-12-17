# Cross-channel retail in Data Steps

This [59-frame pipeline](pipeline.steps) hand-implements seven queries from the [Data Minded dbt and DuckDB workload](https://github.com/datamindedbe/blog-tpcds-dbt-duckdb/tree/80ec4b0c2d41303e4e602a939d1cf82532b01db2). It is a selected workload from the 99 queries, with no dbt runtime dependency. These measurements are exploratory and do not constitute official TPC results.

* Q04, Q11 and Q74 compare customer growth across channels. Group by customer and year before attaching customer attributes.
* Q16, Q94 and Q95 find orders spanning warehouses and test return membership with semi and anti joins.
* Q72 combines catalog sales, inventory, warehouses, promotions, dates and demographics. Narrow the eligible sales before joining inventory.

## Why this example exists

A query that scans inventory for every warehouse can dominate a retail
pipeline. This workload shows where early filtering and shared results matter.
Follow Q72 from sale eligibility through the inventory join in pipeline.steps.

```mermaid
flowchart TD
    A["Store, web and catalog sales"] --> B["Yearly customer totals"]
    B --> C["Q04, Q11, Q74<br/>Cross-channel growth"]
    A --> D["Orders spanning warehouses"]
    E["Returns and delivery locations"] --> F["Q16, Q94, Q95<br/>Shipping and profit"]
    D --> F
    A --> G["Late sales and eligible weeks"]
    G --> H["Matching inventory"]
    I["Inventory by item and warehouse"] --> H
    G --> J["Q72<br/>Stock shortages by promotion"]
    H --> J
```

[Install Data Steps](https://github.com/sabino-software/data-steps#try-it) ·
[Engine results and limitations](https://github.com/sabino-software/data-steps/blob/main/docs/projects.md)

At SF2 all seven outputs matched on DataFusion, DuckDB, PostgreSQL, Spark,
Polars, ClickHouse and SQLite. At SF10 the measured engines were DataFusion
and DuckDB. Budget space for input files, retained transactions and any
database staging. Increasing the scale or repeating a fresh run increases disk use.

## Reproduce

Put Data Steps on PATH. Use Python 3.12 in a clean working directory with this repository's files. DuckDB downloads the tpcds extension on first use. Allow several GB of disk for larger scales.

```sh
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements.txt
python generate.py --scale 2
data-steps plan --topo
data-steps run -t reference --max-concurrency 2
data-steps lineage q72 -t reference
DATA_STEPS_PYTHON="$PWD/.venv/bin/python" data-steps run -t duck --engine duckdb --max-concurrency 2
```

Use a separate checkout for scale 10. Generate once with `--scale 10`, then run `data-steps run -t sf10 --max-concurrency 1 --json` twice. The second call reuses successful work. Give new measurements fresh transaction IDs.

## Independent baseline

Clone the reference linked above at 80ec4b0c2d41303e4e602a939d1cf82532b01db2 in a separate directory. Use dbt-core 1.12.8, dbt-duckdb 1.12.0 and DuckDB 2.0.1. In dbt/profiles.yml set the local target to a fresh DuckDB file with schema dbt and one thread. In dbt/dbt_duckdb_tpcds point models/sources.yml external_location at the absolute path ending in `input/{name}.parquet` from this run. Change external materialization to table in dbt_project.yml. From that project run

```sh
dbt run --profiles-dir .. --target local -s tpcds_q04 tpcds_q11 tpcds_q16 tpcds_q72 tpcds_q74 tpcds_q94 tpcds_q95
```

Back here run `python check.py /path/to/baseline.db reference`. Substitute duck or sf10 for the other runs with the corresponding baseline. The checker opens only the database and result files. It compares ordered column names after normalizing three labels, then counts differences via EXCEPT ALL in both directions. Duplicate multiplicity matters. Physical types and row order are outside this check.

| Query | SF2 rows | SF10 rows |
|---|---:|---:|
| Q04 | 31 | 100 |
| Q11 | 100 | 100 |
| Q16 | 1 | 1 |
| Q72 | 100 | 100 |
| Q74 | 100 | 100 |
| Q94 | 1 | 1 |
| Q95 | 1 | 1 |

Zero differing rows on native DataFusion at both scales and on the DuckDB adapter at SF2. SF10 included 133,110,000 inventory rows and 28,800,991 store sales. One local SF10 wall-clock measurement excluding input generation gave 3.42 s for dbt, 6.34 s for native Data Steps and 0.02 s on the completed transaction retry. Data Steps persisted all 59 frames including sources. dbt materialized only the seven outputs. These timings include startup and reflect different amounts of I/O.

## Optimized run

The revised Q72 plan narrows the date dimension by eligible sale weeks and
keeps inventory only for item/week pairs present in late sales. Both steps use
semi joins. This retains week boundaries and avoids multiplying inventory rows
when several sales share the same key. The final join still counts each sale.
The runner also preserves encoded single-file Parquet sources and reuses
DuckDB interpreter imports across frames.

Three local SF10 runs per configuration yielded these wall times in seconds.
Each Data Steps invocation used a fresh transaction, with no deferred results.
The reference used the same dbt command above, rebuilding all seven tables.
The OS file cache was warm. All comparisons returned zero differing rows.

| Configuration | Run 1 | Run 2 | Run 3 | Median |
|---|---:|---:|---:|---:|
| dbt Core + DuckDB, one thread | 2.63 | 2.61 | 2.61 | 2.61 |
| Data Steps + DuckDB, one active frame | 1.69 | 1.76 | 1.76 | 1.76 |
| Data Steps native, one active frame | 0.98 | 0.99 | 0.98 | 0.98 |
| Data Steps native, four active frames | 0.57 | 0.60 | 0.59 | 0.59 |

Set --max-concurrency to 1 or 4. This limits simultaneous frames, leaving each
engine free to parallelize within a query. The dbt model-only median was
1.68 s. CLI timings include startup. The comparison measures two implementations
of the same outputs, including the benefits of a shared and pruned plan.
Filesystem copy-on-write support can materially affect the result.
