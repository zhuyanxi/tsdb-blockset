//! Time-range block selection against real blocks on disk.

mod support;

use support::{BlockSpec, SeriesSpec, TempDir, MINUTE, TS};
use tsdb_blockset::{BlockCatalog, BlockSelector, TimeRange};

/// Four adjacent one-hour blocks: `[TS, TS+1h)`, `[TS+1h, TS+2h)`, …
fn adjacent_blocks(temp: &TempDir) -> BlockSelector {
    let mut specs = Vec::new();
    for index in 0..4 {
        let start = TS + index as i64 * 60 * MINUTE;
        specs.push(
            BlockSpec::new(
                &format!("01ADJACENT{index:017}"),
                start,
                start + 60 * MINUTE,
            )
            .series(SeriesSpec::metric(
                "up",
                &[(start, 1.0), (start + 59 * MINUTE, 1.0)],
            )),
        );
    }
    let dirs = support::write_blocks(temp.path(), &specs);
    let catalog = BlockCatalog::open_default(temp.path()).expect("catalog");
    assert_eq!(catalog.len(), dirs.len());
    BlockSelector::new(catalog.blocks().iter().cloned())
}

#[test]
fn selects_the_blocks_that_intersect_the_range() {
    let temp = TempDir::new("select-span");
    let selector = adjacent_blocks(&temp);

    let selected = selector.select(TimeRange::new(TS, TS + 60 * MINUTE));
    assert_eq!(selected.len(), 1);

    // Spans the second and third block, and no other: block 0 ends exactly at
    // the range start, so the half-open rule excludes it.
    let selected = selector.select(TimeRange::new(TS + 60 * MINUTE, TS + 120 * MINUTE + 1));
    let ids: Vec<_> = selected.iter().map(|b| b.id()).collect();
    assert_eq!(
        ids,
        vec!["01ADJACENT00000000000000001", "01ADJACENT00000000000000002"]
    );

    // A millisecond earlier pulls block 0 in as well.
    let selected = selector.select(TimeRange::new(TS + 60 * MINUTE - 1, TS + 120 * MINUTE + 1));
    assert_eq!(selected.len(), 3);

    // Everything.
    assert_eq!(selector.select(TimeRange::all()).len(), 4);
}

#[test]
fn block_boundaries_are_half_open() {
    let temp = TempDir::new("select-boundary");
    let selector = adjacent_blocks(&temp);

    // Ends exactly where block 1 starts: only block 0.
    let selected = selector.select(TimeRange::new(TS, TS + 60 * MINUTE));
    assert_eq!(selected.len(), 1);
    assert_eq!(selected[0].id(), "01ADJACENT00000000000000000");

    // Starts exactly where block 1 starts: blocks 1.. only.
    let selected = selector.select(TimeRange::new(TS + 60 * MINUTE, TS + 61 * MINUTE));
    assert_eq!(selected.len(), 1);
    assert_eq!(selected[0].id(), "01ADJACENT00000000000000001");

    // One millisecond earlier pulls in the previous block as well.
    let selected = selector.select(TimeRange::new(TS + 60 * MINUTE - 1, TS + 61 * MINUTE));
    assert_eq!(selected.len(), 2);

    // A single-millisecond query inside one block selects exactly one.
    assert_eq!(
        selector
            .select(TimeRange::new(TS + 90 * MINUTE, TS + 90 * MINUTE + 1))
            .len(),
        1
    );
}

#[test]
fn empty_and_reversed_ranges_select_nothing() {
    let temp = TempDir::new("select-empty");
    let selector = adjacent_blocks(&temp);

    assert!(selector.select(TimeRange::new(TS + 10, TS + 10)).is_empty());
    assert!(selector.select(TimeRange::new(TS + 20, TS + 10)).is_empty());
    assert!(!selector.any_in(TimeRange::new(TS + 20, TS + 10)));
    assert!(selector.any_in(TimeRange::new(TS, TS + 1)));
}

#[test]
fn ranges_outside_the_catalog_select_nothing() {
    let temp = TempDir::new("select-outside");
    let selector = adjacent_blocks(&temp);

    assert!(selector.select(TimeRange::new(0, TS)).is_empty());
    assert!(selector
        .select(TimeRange::new(TS + 4 * 60 * MINUTE, TS + 5 * 60 * MINUTE))
        .is_empty());
    assert_eq!(selector.span(), Some((TS, TS + 4 * 60 * MINUTE)));
}

#[test]
fn selection_is_deterministic_for_equal_start_times() {
    let temp = TempDir::new("select-ties");
    // Two blocks with the same range and different ULIDs.
    let specs = [
        BlockSpec::new("01TIE0000000000000000000B", TS, TS + MINUTE)
            .series(SeriesSpec::metric("b", &[(TS, 1.0)])),
        BlockSpec::new("01TIE0000000000000000000A", TS, TS + MINUTE)
            .series(SeriesSpec::metric("a", &[(TS, 1.0)])),
    ];
    support::write_blocks(temp.path(), &specs);

    let catalog = BlockCatalog::open_default(temp.path()).expect("catalog");
    let selector = BlockSelector::new(catalog.blocks().iter().cloned());
    let ids: Vec<_> = selector
        .select(TimeRange::new(TS, TS + MINUTE))
        .iter()
        .map(|b| b.id())
        .collect();
    assert_eq!(
        ids,
        vec!["01TIE0000000000000000000A", "01TIE0000000000000000000B"],
        "ties are broken by ULID so the order does not depend on the filesystem"
    );
}

#[test]
fn a_long_block_is_not_missed_behind_short_ones() {
    let temp = TempDir::new("select-long");
    let long = BlockSpec::new("01LONGBLOCK000000000000001", TS, TS + 24 * 60 * MINUTE).series(
        SeriesSpec::metric("long_range", &[(TS, 1.0), (TS + 23 * 60 * MINUTE, 1.0)]),
    );
    support::write_block(temp.path(), &long);
    for index in 0..5 {
        let start = TS + 60 * MINUTE + index as i64 * 60 * MINUTE;
        support::write_block(
            temp.path(),
            &BlockSpec::new(&format!("01SHORT{index:020}"), start, start + 60 * MINUTE)
                .series(SeriesSpec::metric("short_range", &[(start, 1.0)])),
        );
    }

    let catalog = BlockCatalog::open_default(temp.path()).expect("catalog");
    let selector = BlockSelector::new(catalog.blocks().iter().cloned());

    // Near the end of the long block, only the long block plus the short block
    // that covers that hour.
    let selected = selector.select(TimeRange::new(
        TS + 22 * 60 * MINUTE,
        TS + 22 * 60 * MINUTE + 1,
    ));
    let ids: Vec<_> = selected.iter().map(|b| b.id()).collect();
    assert_eq!(ids, vec!["01LONGBLOCK000000000000001"]);
}

#[test]
fn selection_indices_match_selection() {
    let temp = TempDir::new("select-indices");
    let selector = adjacent_blocks(&temp);
    let range = TimeRange::new(TS + 30 * MINUTE, TS + 150 * MINUTE);

    let indices = selector.select_indices(range);
    let selected = selector.select(range);
    assert_eq!(indices.len(), selected.len());
    for (index, block) in indices.iter().zip(&selected) {
        assert_eq!(selector.blocks()[*index].id(), block.id());
    }
}
