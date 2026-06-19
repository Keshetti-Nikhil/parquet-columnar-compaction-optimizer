# parquet-columnar-compaction-optimizer

[![CI](https://github.com/Keshetti-Nikhil/parquet-columnar-compaction-optimizer/actions/workflows/ci.yml/badge.svg)](https://github.com/Keshetti-Nikhil/parquet-columnar-compaction-optimizer/actions/workflows/ci.yml)
[![Rust](https://img.shields.io/badge/rust-1.96-CE412B.svg)](https://www.rust-lang.org/)
[![Arrow/Parquet 53](https://img.shields.io/badge/arrow--parquet-53-blue.svg)](https://github.com/apache/arrow-rs)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

A **Rust** columnar-storage optimizer that takes **3,000,000 rows** of streaming-ingested
Parquet — 120 tiny files — and measures what compaction and sort-clustering actually buy:
total size, file/row-group count, and how much data a filtered scan must read once
Parquet's min/max statistics can prune row groups. Built on `arrow` / `parquet` 53; the
binary emits `results/summary.json` and a small Python helper draws the charts.

> **Headline finding — compaction fixes the small-file problem, but the real query win
> comes from sorting by the column you filter on, and it is not about file size.**
> Compacting 120 files (480 row groups, 65.7 MB) into one file (12 row groups, 60.3 MB)
> is a modest 1.09× size win — its value is collapsing **120 files → 1** and **480 row
> groups → 12** (metadata and open-file overhead). The dramatic result is predicate
> pushdown: sorting the compacted data by the low-cardinality **`category`** column lets
> min/max statistics prune **10 of 12 row groups**, so a `category = 'electronics'` scan
> reads **10.6 MB instead of 60.3 MB — 5.7× less I/O**. Sorting by the high-cardinality
> **`id`** column shrinks nothing *and* prunes nothing for that predicate (still 12/12
> row groups, 60.3 MB). Sort order only helps the queries that filter on the sort column.

## Results (3M rows · `category = 'electronics'` · seed 70414)

| Scenario | Files | Size (MB) | Row groups | Row groups scanned | Data read (MB) |
|---|---|---|---|---|---|
| ingested (small files) | 120 | 65.7 | 480 | 480 | 65.3 |
| compacted, unsorted | 1 | 60.3 | 12 | 12 | 60.3 |
| **compacted, sort: category** | 1 | 61.1 | 12 | **2** | **10.6** |
| compacted, sort: id | 1 | 60.3 | 12 | 12 | 60.3 |

*"Data read" is the compressed size of the row groups whose `category` min/max bracket the
predicate — the bytes the query engine cannot skip. Sorting by `category` clusters the
value into 2 row groups; the other 10 are pruned by statistics.*

## What each lever does

- **Compaction (small files → one).** Streaming ingest leaves hundreds of tiny files, each
  with its own footer, schema, and row-group metadata, and each forcing a separate open.
  Compacting them into one file with large row groups removes that per-file overhead and
  cuts the row-group count 40×. The on-disk size barely moves — the data was already
  compressed — so the win is operational (fewer files to list, open, and plan over), not
  bytes.
- **Sort-clustering for pushdown.** Parquet stores per-row-group min/max statistics. If the
  data is sorted by the filter column, each value lands in a contiguous band of row groups,
  so the reader's min/max check prunes the rest before reading a single page. Sorting by
  `category` takes the `electronics` scan from 12 row groups to 2. Sorting by `id` (unique
  per row) leaves every row group spanning all categories, so **nothing is pruned** — the
  classic mistake of clustering on the wrong column.

The two levers are independent: compaction makes the files manageable; the *sort key* makes
the queries cheap, and only for predicates on that key.

## Architecture

```mermaid
flowchart LR
    G[generate 3M rows] --> S[write 120 small files]
    S --> C[read_all + concat]
    C --> U[compact unsorted]
    C --> L[compact, sort by category]
    C --> H[compact, sort by id]
    S & U & L & H --> M[measure: size / row groups / pruning]
    M --> J[results/summary.json]
    J --> V[viz/render_charts.py] --> F[results/figures/*.png]
```

## Charts

| | |
|---|---|
| ![size](results/figures/chart_1.png) | ![file count](results/figures/chart_2.png) |
| ![row groups](results/figures/chart_3.png) | ![row groups scanned](results/figures/chart_4.png) |
| ![data read](results/figures/chart_5.png) | ![scan fraction](results/figures/chart_6.png) |

## Tests

`cargo test` — **7 integration tests**: generator row count/schema/determinism, `sort_by`
orders the column, read/write round-trips the row count, **sorting by the predicate column
prunes row groups while a high-cardinality sort does not**, compaction reduces files and
row groups, and unsorted data cannot be pruned. `cargo fmt --check` and
`cargo clippy -D warnings` clean.

## Quickstart

```bash
cargo test --release                       # 7 tests
cargo run --release -- 3000000 results     # the 3M-row benchmark -> results/summary.json
python3 viz/render_charts.py results       # 6 charts (pip install -r viz/requirements.txt)
make bench-fast                            # 400k-row smoke run
```

Pure local: writes Parquet to a temp dir, measures footers, no external services.
Deterministic generation (seeded ChaCha8).

## Report

A deep write-up — the small-file problem, row-group statistics and pushdown, why the sort
key (not the file size) drives query cost, and the high- vs low-cardinality contrast — is at
[`docs/research_report.pdf`](docs/research_report.pdf).

## License

MIT
