//! CLI: run the compaction benchmark, print a table, and write results/summary.json.
//! Usage: compactor [rows] [out_dir]

use std::path::PathBuf;

use parquet_compactor::run;

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let rows: usize = args
        .get(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(3_000_000);
    let out_dir = args
        .get(2)
        .cloned()
        .unwrap_or_else(|| "results".to_string());

    let work = std::env::temp_dir().join("parquet_compactor_work");
    let _ = std::fs::remove_dir_all(&work);
    let summary = run(&work, rows, 70_414);

    println!(
        "{:<26} {:>7} {:>12} {:>10} {:>14} {:>14}",
        "scenario", "files", "bytes", "row_grps", "scan_row_grps", "scan_bytes"
    );
    let base = summary.scenarios[0].total_bytes.max(1);
    for s in &summary.scenarios {
        println!(
            "{:<26} {:>7} {:>12} {:>10} {:>14} {:>14}  ({:.2}x size)",
            s.scenario,
            s.files,
            s.total_bytes,
            s.row_groups,
            s.scanned_row_groups,
            s.scanned_bytes,
            base as f64 / s.total_bytes as f64
        );
    }

    let out = PathBuf::from(&out_dir);
    std::fs::create_dir_all(&out).expect("out dir");
    std::fs::write(
        out.join("summary.json"),
        serde_json::to_string_pretty(&summary).expect("json"),
    )
    .expect("write summary");
    let _ = std::fs::remove_dir_all(&work);
    println!("\nwrote {}/summary.json", out_dir);
}
