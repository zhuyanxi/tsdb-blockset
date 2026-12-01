//! Catalog cost: opening a data directory and the memory that comes with it.
//!
//! Run with `cargo bench --bench catalog`.

#[path = "common/mod.rs"]
mod common;

use common::{build, measure, report, report_memory};
use tsdb_blockset::BlockCatalog;

#[global_allocator]
static ALLOCATOR: common::PeakAlloc = common::PeakAlloc;

fn main() {
    println!("catalog: discovery + open, one block per hour\n");
    for blocks in [1usize, 10, 50] {
        let dataset = build(blocks, 20, 12);
        let samples = 5;

        let elapsed = measure(samples, || {
            let catalog = BlockCatalog::open_default(dataset.temp.path()).expect("open");
            assert_eq!(catalog.len(), blocks);
            std::hint::black_box(catalog.blocks().len());
        });
        // Cost per block is what matters, so the item count is the block count.
        report(
            &format!("open {blocks:>3} block(s), 20 series each"),
            elapsed,
            samples * blocks as u64,
            1,
            "blocks",
        );
    }

    // A single larger data set, to report what the mappings cost.
    let dataset = build(100, 20, 12);
    let catalog = BlockCatalog::open_default(dataset.temp.path()).expect("open");
    println!(
        "\n100 blocks, {} series, {} samples, {} KiB of block files",
        dataset.total_series(),
        dataset.total_samples(),
        catalog.total_bytes() / 1024
    );
    report_memory("after opening");
    drop(catalog);
}
