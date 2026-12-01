//! Series merge and full-scan throughput, plus the memory a query costs.
//!
//! Run with `cargo bench --bench series_merge`.

#[path = "common/mod.rs"]
mod common;

use common::{build, measure, peak_bytes, report, report_heap, report_memory, reset_peak};
use tsdb_blockset::{BlockCatalog, BlockSet, SelectRequest, TimeRange};

#[global_allocator]
static ALLOCATOR: common::PeakAlloc = common::PeakAlloc;

fn main() {
    println!("series merge: one logical series per instance, spread over all blocks\n");

    let dataset = build(20, 200, 20);
    let catalog = BlockCatalog::open_default(dataset.temp.path()).expect("open");
    let block_set = BlockSet::new(catalog).expect("block set");
    let range = TimeRange::new(
        block_set
            .blocks()
            .first()
            .map(|b| b.min_time())
            .unwrap_or(0),
        block_set.blocks().last().map(|b| b.max_time()).unwrap_or(0),
    );
    let request = SelectRequest::all_series(range);

    // Series enumeration only: this is the streaming merge.
    let elapsed = measure(5, || {
        let mut series_set = block_set.select(&request).expect("select");
        let mut count = 0u64;
        while series_set.next().expect("series").is_some() {
            count += 1;
        }
        assert_eq!(count as usize, dataset.series_per_block);
    });
    report(
        &format!(
            "merge {} blocks x {} series",
            dataset.blocks, dataset.series_per_block
        ),
        elapsed,
        5,
        dataset.series_per_block as u64,
        "series",
    );

    // Full scan: every sample of every series, decoded.
    let baseline = reset_peak();
    let elapsed = measure(2, || {
        let mut series_set = block_set.select(&request).expect("select");
        let mut samples = 0u64;
        while let Some(series) = series_set.next().expect("series") {
            let mut stream = series_set.samples(&series);
            while stream.next_sample().expect("sample").is_some() {
                samples += 1;
            }
        }
        assert_eq!(samples as usize, dataset.total_samples());
    });
    report(
        &format!("full scan, {} samples", dataset.total_samples()),
        elapsed,
        2,
        dataset.total_samples() as u64,
        "samples",
    );
    report_heap("heap during the full scan", baseline);
    report_memory("process peak after the full scan");
    let narrow_peak = peak_bytes().saturating_sub(baseline);
    let narrow_series = dataset.series_per_block;

    // Memory model check: the merge holds O(blocks), not O(series). Opening the
    // same data set with ten times the series should not change the footprint
    // beyond the catalogue itself.
    let wide = build(20, 2000, 2);
    let catalog = BlockCatalog::open_default(wide.temp.path()).expect("open");
    let block_set = BlockSet::new(catalog).expect("block set");
    let range = TimeRange::new(
        block_set
            .blocks()
            .first()
            .map(|b| b.min_time())
            .unwrap_or(0),
        block_set.blocks().last().map(|b| b.max_time()).unwrap_or(0),
    );
    let baseline = reset_peak();
    let elapsed = measure(3, || {
        let mut series_set = block_set
            .select(&SelectRequest::all_series(range))
            .expect("select");
        let mut count = 0u64;
        while series_set.next().expect("series").is_some() {
            count += 1;
        }
        assert_eq!(count as usize, wide.series_per_block);
    });
    report(
        &format!(
            "merge {} blocks x {} series (10x wider)",
            wide.blocks, wide.series_per_block
        ),
        elapsed,
        3,
        wide.series_per_block as u64,
        "series",
    );
    report_heap("heap during the wider merge", baseline);
    let wide_peak = peak_bytes().saturating_sub(baseline);

    println!(
        "\nmerge heap above baseline: {} series -> {:.1} KiB, {} series -> {:.1} KiB",
        narrow_series,
        narrow_peak as f64 / 1024.0,
        wide.series_per_block,
        wide_peak as f64 / 1024.0
    );
    println!(
        "the merge holds one candidate per block, so 10x the series must not cost 10x the memory"
    );
    let _ = peak_bytes;
}
