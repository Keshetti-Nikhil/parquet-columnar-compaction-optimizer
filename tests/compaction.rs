//! Integration tests for the compaction optimizer.

use std::path::PathBuf;

use parquet_compactor::{generate, measure, read_all, run, sort_by, write_small_files};

fn tmp(name: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!("pc_test_{}_{}", name, std::process::id()));
    let _ = std::fs::remove_dir_all(&p);
    std::fs::create_dir_all(&p).unwrap();
    p
}

#[test]
fn generate_has_requested_rows_and_schema() {
    let b = generate(10_000, 1);
    assert_eq!(b.num_rows(), 10_000);
    assert_eq!(b.num_columns(), 6);
    assert_eq!(b.schema().field(1).name(), "category");
}

#[test]
fn generate_is_deterministic() {
    let a = generate(5_000, 7);
    let b = generate(5_000, 7);
    assert_eq!(a.num_rows(), b.num_rows());
    // same seed => identical first id/value columns via parquet round-trip checked elsewhere.
    assert_eq!(format!("{:?}", a.column(4)), format!("{:?}", b.column(4)));
}

#[test]
fn sort_by_orders_the_column() {
    use arrow::array::{Array, StringArray};
    let b = sort_by(&generate(20_000, 3), "category");
    let cat = b.column(1).as_any().downcast_ref::<StringArray>().unwrap();
    let mut prev = "";
    for i in 0..cat.len() {
        let v = cat.value(i);
        assert!(v >= prev, "category not sorted");
        prev = v;
    }
}

#[test]
fn read_all_round_trips_row_count() {
    let dir = tmp("roundtrip");
    let b = generate(40_000, 9);
    let paths = write_small_files(&b, &dir, 16, 4_096);
    assert_eq!(paths.len(), 16);
    let back = read_all(&paths);
    assert_eq!(back.num_rows(), 40_000);
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn sorting_by_predicate_column_prunes_row_groups() {
    let dir = tmp("prune");
    let s = run(&dir, 1_200_000, 11); // enough rows for several large row groups to prune
    let by = |name: &str| s.scenarios.iter().find(|x| x.scenario == name).unwrap();
    let unsorted = by("compacted_unsorted");
    let low = by("compacted_sorted_lowcard");
    let high = by("compacted_sorted_highcard");
    // sorting by the low-cardinality predicate column prunes; high-cardinality does not.
    assert!(low.scanned_row_groups < unsorted.scanned_row_groups);
    assert!(low.scanned_bytes * 2 < unsorted.scanned_bytes);
    assert_eq!(high.scanned_row_groups, unsorted.scanned_row_groups);
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn compaction_reduces_files_and_row_groups() {
    let dir = tmp("compact");
    let s = run(&dir, 200_000, 13);
    let ingested = &s.scenarios[0];
    let compacted = &s.scenarios[1];
    assert!(ingested.files > compacted.files);
    assert!(ingested.row_groups > compacted.row_groups);
    assert_eq!(ingested.rows, compacted.rows);
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn unsorted_compaction_cannot_prune() {
    // every row group of unsorted data spans all categories, so nothing is pruned.
    let dir = tmp("nopruning");
    let b = generate(100_000, 5);
    let p = dir.join("one.parquet");
    parquet_compactor::write_one(&b, &p, 16_384);
    let m = measure("x", &[p], "electronics");
    assert_eq!(m.scanned_row_groups, m.row_groups);
    std::fs::remove_dir_all(&dir).ok();
}
