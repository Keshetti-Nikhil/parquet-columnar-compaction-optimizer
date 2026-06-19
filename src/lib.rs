//! A columnar Parquet compaction optimizer.
//!
//! Models the small-file problem (many tiny Parquet files from streaming ingest) and
//! measures what compaction buys: fewer, larger row groups shrink total size, and
//! *sorting by the predicate column before compaction* lets min/max statistics prune
//! row groups so a filtered scan reads a fraction of the data. Sorting by a
//! high-cardinality column does not help that predicate at all.

use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow::array::{ArrayRef, Float64Array, Int64Array, StringArray, UInt32Array};
use arrow::compute::{concat_batches, sort_to_indices, take};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::file::statistics::Statistics;
use rand::Rng;
use rand::SeedableRng;
use rand_chacha::ChaCha8Rng;
use serde::Serialize;

pub const CATEGORIES: [&str; 8] = [
    "apparel",
    "auto",
    "books",
    "electronics",
    "grocery",
    "home",
    "sports",
    "toys",
];
const REGIONS: [&str; 4] = ["NA", "EMEA", "APAC", "LATAM"];
const STATUSES: [&str; 3] = ["ok", "pending", "failed"];

/// Build the schema shared by every file we write.
pub fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("category", DataType::Utf8, false),
        Field::new("region", DataType::Utf8, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("value", DataType::Float64, false),
        Field::new("status", DataType::Utf8, false),
    ]))
}

/// Deterministically generate `n` rows. `value` is correlated with the category so that
/// clustering by category also clusters `value` (which compresses better when sorted).
pub fn generate(n: usize, seed: u64) -> RecordBatch {
    let mut rng = ChaCha8Rng::seed_from_u64(seed);
    let mut id = Vec::with_capacity(n);
    let mut category = Vec::with_capacity(n);
    let mut region = Vec::with_capacity(n);
    let mut ts = Vec::with_capacity(n);
    let mut value = Vec::with_capacity(n);
    let mut status = Vec::with_capacity(n);
    for i in 0..n {
        let c = rng.gen_range(0..CATEGORIES.len());
        id.push(i as i64);
        category.push(CATEGORIES[c]);
        region.push(REGIONS[rng.gen_range(0..REGIONS.len())]);
        ts.push(1_700_000_000_000 + (i as i64) * 17 + rng.gen_range(0..1000));
        value.push(c as f64 * 100.0 + rng.gen::<f64>() * 20.0);
        status.push(STATUSES[rng.gen_range(0..STATUSES.len())]);
    }
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(id)),
            Arc::new(StringArray::from(category)),
            Arc::new(StringArray::from(region)),
            Arc::new(Int64Array::from(ts)),
            Arc::new(Float64Array::from(value)),
            Arc::new(StringArray::from(status)),
        ],
    )
    .expect("record batch")
}

fn props(row_group_size: usize) -> WriterProperties {
    WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .set_max_row_group_size(row_group_size)
        .set_dictionary_enabled(true)
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .build()
}

/// Write one batch to one Parquet file with the given row-group size.
pub fn write_one(batch: &RecordBatch, path: &Path, row_group_size: usize) {
    let file = File::create(path).expect("create");
    let mut w =
        ArrowWriter::try_new(file, batch.schema(), Some(props(row_group_size))).expect("writer");
    w.write(batch).expect("write");
    w.close().expect("close");
}

/// Write the batch as many small files (the freshly-ingested, un-compacted state).
pub fn write_small_files(
    batch: &RecordBatch,
    dir: &Path,
    n_files: usize,
    rg: usize,
) -> Vec<PathBuf> {
    std::fs::create_dir_all(dir).expect("mkdir");
    let rows = batch.num_rows();
    let per = rows.div_ceil(n_files);
    let mut paths = Vec::new();
    let mut off = 0;
    let mut i = 0;
    while off < rows {
        let len = per.min(rows - off);
        let slice = batch.slice(off, len);
        let p = dir.join(format!("part-{i:04}.parquet"));
        write_one(&slice, &p, rg);
        paths.push(p);
        off += len;
        i += 1;
    }
    paths
}

/// Read every file and concatenate into one in-memory batch (the compaction read step).
pub fn read_all(paths: &[PathBuf]) -> RecordBatch {
    let mut batches = Vec::new();
    for p in paths {
        let file = File::open(p).expect("open");
        let reader = ParquetRecordBatchReaderBuilder::try_new(file)
            .expect("meta")
            .build()
            .expect("reader");
        for b in reader {
            batches.push(b.expect("batch"));
        }
    }
    concat_batches(&schema(), &batches).expect("concat")
}

/// Sort a batch by a single column (clustering for compression and pruning).
pub fn sort_by(batch: &RecordBatch, column: &str) -> RecordBatch {
    let idx = batch.schema().index_of(column).expect("column");
    let indices: UInt32Array = sort_to_indices(batch.column(idx), None, None).expect("sort");
    let cols: Vec<ArrayRef> = batch
        .columns()
        .iter()
        .map(|c| take(c, &indices, None).expect("take"))
        .collect();
    RecordBatch::try_new(batch.schema(), cols).expect("sorted batch")
}

#[derive(Serialize, Clone, Debug)]
pub struct ScenarioMetrics {
    pub scenario: String,
    pub files: usize,
    pub total_bytes: u64,
    pub row_groups: usize,
    pub rows: usize,
    /// Row groups whose category min/max bracket the predicate value (must be scanned).
    pub scanned_row_groups: usize,
    /// Compressed bytes in the scanned row groups (data the query must read).
    pub scanned_bytes: u64,
}

/// Inspect the Parquet footers of `paths` and compute size + pruning metrics for a
/// `category == predicate` scan.
pub fn measure(scenario: &str, paths: &[PathBuf], predicate: &str) -> ScenarioMetrics {
    let cat_col = schema().index_of("category").unwrap();
    let mut total_bytes = 0u64;
    let mut row_groups = 0usize;
    let mut rows = 0usize;
    let mut scanned_row_groups = 0usize;
    let mut scanned_bytes = 0u64;
    for p in paths {
        total_bytes += std::fs::metadata(p).map(|m| m.len()).unwrap_or(0);
        let file = File::open(p).expect("open");
        let builder = ParquetRecordBatchReaderBuilder::try_new(file).expect("meta");
        let meta = builder.metadata();
        for rg in meta.row_groups() {
            row_groups += 1;
            rows += rg.num_rows() as usize;
            let brackets = match rg.column(cat_col).statistics() {
                Some(Statistics::ByteArray(s)) => {
                    let lo = s
                        .min_opt()
                        .and_then(|b| b.as_utf8().ok().map(str::to_owned));
                    let hi = s
                        .max_opt()
                        .and_then(|b| b.as_utf8().ok().map(str::to_owned));
                    match (lo, hi) {
                        (Some(lo), Some(hi)) => {
                            lo.as_str() <= predicate && predicate <= hi.as_str()
                        }
                        _ => true, // no stats => cannot prune
                    }
                }
                _ => true,
            };
            if brackets {
                scanned_row_groups += 1;
                scanned_bytes += rg.compressed_size() as u64;
            }
        }
    }
    ScenarioMetrics {
        scenario: scenario.to_string(),
        files: paths.len(),
        total_bytes,
        row_groups,
        rows,
        scanned_row_groups,
        scanned_bytes,
    }
}

#[derive(Serialize)]
pub struct Summary {
    pub rows: usize,
    pub predicate: String,
    pub scenarios: Vec<ScenarioMetrics>,
}

/// Run the full compaction benchmark and return the summary.
pub fn run(work_dir: &Path, rows: usize, seed: u64) -> Summary {
    std::fs::create_dir_all(work_dir).expect("workdir");
    let predicate = "electronics";
    let batch = generate(rows, seed);

    let small_dir = work_dir.join("ingested");
    let small = write_small_files(&batch, &small_dir, 120, 8_192);
    let ingested = measure("ingested_small_files", &small, predicate);

    let big_rg = 262_144;
    let compacted = read_all(&small);

    let p_unsorted = work_dir.join("compacted_unsorted.parquet");
    write_one(&compacted, &p_unsorted, big_rg);
    let unsorted = measure("compacted_unsorted", &[p_unsorted], predicate);

    let p_cat = work_dir.join("compacted_sorted_category.parquet");
    write_one(&sort_by(&compacted, "category"), &p_cat, big_rg);
    let sorted_cat = measure("compacted_sorted_lowcard", &[p_cat], predicate);

    let p_id = work_dir.join("compacted_sorted_id.parquet");
    write_one(&sort_by(&compacted, "id"), &p_id, big_rg);
    let sorted_id = measure("compacted_sorted_highcard", &[p_id], predicate);

    Summary {
        rows,
        predicate: predicate.to_string(),
        scenarios: vec![ingested, unsorted, sorted_cat, sorted_id],
    }
}
