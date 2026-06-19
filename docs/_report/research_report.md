---
title: "Sort the Column You Filter On: A 3M-Row Parquet Compaction Bench"
subtitle: "Why compaction fixes files, sort-clustering fixes queries, and the two are different problems"
author: "Nikhil Keshetti"
date: "2025-06-25"
---

# 1. The premise

Streaming ingestion into a data lake produces hundreds of tiny Parquet files, and the
standard remedy is a compaction job that rewrites them into a few large ones. Compaction is
usually described as a size and performance win in one breath, which blurs two very
different effects. This Rust benchmark separates them on 3,000,000 rows: compaction collapses
the file and row-group count but barely changes the bytes, while a *sort key* chosen to match
the query predicate cuts the data a filtered scan must read by 5.7×. Built directly on the
`arrow`/`parquet` crates, the tool writes real Parquet, inspects the footers, and reports
both effects.

# 2. What the bench builds

The generator produces six columns — `id`, `category` (8 values), `region`, `ts`, `value`,
`status` — with `value` correlated to `category` so that clustering by category also clusters
value. It writes the rows as **120 small files** (the freshly-ingested state), then reads them
all back, concatenates, and writes three compacted variants: unsorted, sorted by `category`
(low cardinality, and the column we filter on), and sorted by `id` (high cardinality). Each
output is measured for total size, row-group count, and — for a `category = 'electronics'`
scan — how many row groups the reader must touch given Parquet's min/max statistics, and how
many compressed bytes those row groups hold.

# 3. Compaction: a file problem, not a byte problem

| Scenario | Files | Size (MB) | Row groups |
|---|---|---|---|
| ingested (small files) | 120 | 65.7 | 480 |
| compacted, unsorted | 1 | 60.3 | 12 |

Compaction takes 120 files to 1 and 480 row groups to 12, but the on-disk size only drops
from 65.7 MB to 60.3 MB — about 1.09×. That small gain is expected: the data was already
Snappy-compressed in the small files, so rewriting it does not recover much space. The real
saving is everything that scales with *file and row-group count* rather than bytes: the
metadata footer per file, the open/seek per file, and the planning cost of a query that must
consider 480 row groups instead of 12. On a query engine that lists and opens files over
object storage, that overhead dominates for small files, which is why compaction matters even
when it barely shrinks the data.

![Total size](../../results/figures/chart_1.png){width=49%}
![File count](../../results/figures/chart_2.png){width=49%}

![Row-group count](../../results/figures/chart_3.png){width=49%}
![Row groups scanned](../../results/figures/chart_4.png){width=49%}

# 4. Sort-clustering: where the query win lives

Parquet records the min and max of each column in every row group. A reader evaluating
`category = 'electronics'` can skip any row group whose `[min, max]` for `category` does not
bracket `'electronics'` — without reading a single data page. Whether that pruning does
anything depends entirely on how the data is laid out across row groups.

| Scenario | Row groups scanned | Data read (MB) |
|---|---|---|
| compacted, unsorted | 12 / 12 | 60.3 |
| compacted, sort: category | **2 / 12** | **10.6** |
| compacted, sort: id | 12 / 12 | 60.3 |

In the unsorted file, every row group contains a random mix of all eight categories, so each
one's `category` range is roughly `[apparel, toys]` — it brackets `electronics`, and nothing
is pruned. Sorting by `category` makes the category contiguous: `electronics` falls entirely
within two adjacent row groups, and the statistics prune the other ten. The scan reads 10.6 MB
instead of 60.3 MB, a **5.7× reduction in I/O**, purely from the physical ordering. No index,
no extra storage — just the sort.

![Data read](../../results/figures/chart_5.png){width=49%}
![Scan fraction](../../results/figures/chart_6.png){width=49%}

# 5. The cardinality trap

The third variant is the cautionary one. Sorting by `id` — unique per row — is a perfectly
valid sort, and it produces the same file size as unsorted. But for the `category` predicate it
prunes nothing: because `id` and `category` are independent, every row group still spans the
full category range. Sorting helps a predicate only when the sort key *is* (or strongly
correlates with) the filter column. Clustering on a high-cardinality key like a primary id —
a common default — buys ordering that no categorical filter can exploit. The practical rule is
to sort by the column your dashboards actually filter on (often a low-cardinality dimension
like category, region, or date), not by the natural key.

# 6. Why size and pushdown diverge

It is worth noting that sorting by `category` here even made the file *slightly larger* (61.1
vs 60.3 MB): clustering category scrambled the previously-sequential `id` column, costing more
than the categorical clustering saved. This underlines the separation of concerns — sort order
is a query-performance decision, not a compression decision. You do not sort to shrink the
file; you sort to let the reader skip row groups. Conflating the two leads people to expect a
size win from sorting and to abandon it when the size does not move, missing the 5.7× scan win
that was the actual prize.

# 7. Threats to validity

The data is synthetic and the categorical predicate is the friendly case for pushdown; a
high-selectivity range predicate on a continuous column would prune less cleanly. The absolute
ratios depend on the number of categories, the row-group size, and the correlation structure.
What is robust is the structure: compaction is a file-count/metadata win, pushdown is a
sort-key win, and a high-cardinality sort key cannot serve a low-cardinality filter. The
benchmark uses Snappy and Arrow's default encodings; ZSTD or explicit RLE would change the
absolute sizes but not the pruning behaviour, which is driven by statistics, not codec.

# 8. Takeaways

1. **Compact for file count, not for bytes.** The win is 120 files → 1 and 480 row groups →
   12; the size barely moves because the data is already compressed.
2. **Sort by the column you filter on.** Clustering `category` pruned 10 of 12 row groups and
   cut the scan 5.7×.
3. **A high-cardinality sort key prunes nothing for a categorical filter.** Sorting by `id`
   helped neither size nor the scan.
4. **Sort order is a query decision, not a compression decision.** Sorting can even grow the
   file slightly while making the query much cheaper.
