//! Block selection cost: how the prefix-max index scales with catalog size.
//!
//! Run with `cargo bench --bench multi_block_select`.

#[path = "common/mod.rs"]
mod common;

use common::{build, measure, report};
use tsdb_blockset::{BlockCatalog, BlockSelector, TimeRange};

#[global_allocator]
static ALLOCATOR: common::PeakAlloc = common::PeakAlloc;

fn main() {
    println!("multi-block select: pointer lookup per query\n");
    for blocks in [10usize, 100, 500] {
        let dataset = build(blocks, 5, 6);
        let catalog = BlockCatalog::open_default(dataset.temp.path()).expect("open");
        let selector = BlockSelector::new(catalog.blocks().iter().cloned());
        assert_eq!(selector.len(), blocks);

        let hour = 60 * 60 * 1000;
        let queries = 10_000u64;

        // A one-minute window in the middle of the directory: two blocks at most.
        let middle = tsdb_blockset::TimeRange::new(
            dataset_center(&catalog) - 30_000,
            dataset_center(&catalog) + 30_000,
        );
        let elapsed = measure(1, || {
            for _ in 0..queries {
                let selected = selector.select(middle);
                assert!(selected.len() <= 2);
            }
        });
        report(
            &format!("{blocks:>3} blocks, 1-minute window"),
            elapsed,
            queries,
            1,
            "queries",
        );

        // The whole directory: every block matches.
        let all = TimeRange::new(
            catalog.blocks().first().map(|b| b.min_time()).unwrap_or(0),
            catalog
                .blocks()
                .last()
                .map(|b| b.max_time())
                .unwrap_or(hour),
        );
        let elapsed = measure(2_000, || {
            let selected = selector.select(all);
            assert_eq!(selected.len(), blocks);
        });
        report(
            &format!("{blocks:>3} blocks, full range"),
            elapsed,
            2_000,
            1,
            "queries",
        );
    }
}

fn dataset_center(catalog: &BlockCatalog) -> i64 {
    let min = catalog.blocks().first().map(|b| b.min_time()).unwrap_or(0);
    let max = catalog.blocks().last().map(|b| b.max_time()).unwrap_or(0);
    min + (max - min) / 2
}
