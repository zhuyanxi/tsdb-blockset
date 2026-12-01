//! Overlap, compaction lineage and duplicate handling: the rules that decide
//! whether data is skipped, and how that is made observable.

mod support;

use support::{BlockSpec, SeriesSpec, TempDir, MINUTE, TS};
use tsdb_blockset::{
    BlockCatalog, BlockSet, BlockSetOptions, DuplicatePolicy, Error, LabelMatcher, OverlapPolicy,
    SelectRequest, TimeRange,
};

/// Number of samples a full-range query returns for one metric.
fn sample_count(block_set: &BlockSet, metric: &str) -> usize {
    let request = SelectRequest::new(
        vec![LabelMatcher::equal("__name__", metric)],
        TimeRange::all(),
    )
    .expect("request");
    let mut series_set = block_set.select(&request).expect("select");
    let mut total = 0;
    while let Some(series) = series_set.next().expect("series") {
        let mut stream = series_set.samples(&series);
        while stream.next_sample().expect("sample").is_some() {
            total += 1;
        }
    }
    total
}

#[test]
fn a_compacted_parent_and_child_do_not_double_count() {
    let temp = TempDir::new("overlap-compacted");
    let samples: Vec<(i64, f64)> = (0..4)
        .map(|index| (TS + index * MINUTE, index as f64))
        .collect();
    // Same data in a parent and in the child built from it.
    support::write_block(
        temp.path(),
        &BlockSpec::new("01PARENT000000000000000009", TS, TS + 4 * MINUTE)
            .chunk_size(4)
            .series(SeriesSpec::metric("up", &samples)),
    );
    support::write_block(
        temp.path(),
        &BlockSpec::new("01CHILD0000000000000000009", TS, TS + 4 * MINUTE)
            .level(1)
            .parent("01PARENT000000000000000009", TS, TS + 4 * MINUTE)
            .chunk_size(4)
            .series(SeriesSpec::metric("up", &samples)),
    );

    let catalog = BlockCatalog::open_default(temp.path()).expect("catalog");
    assert_eq!(catalog.len(), 1, "the parent is replaced");
    assert_eq!(catalog.superseded().len(), 1);
    assert!(
        catalog.conflicts().is_empty(),
        "a resolved compaction is not a conflict"
    );

    let block_set = BlockSet::new(catalog).expect("block set");
    assert_eq!(block_set.superseded().len(), 1);
    // Each sample appears exactly once, from the child.
    assert_eq!(sample_count(&block_set, "up"), 4);
}

#[test]
fn a_partial_overlap_reports_the_contested_interval() {
    let temp = TempDir::new("overlap-partial");
    support::write_block(
        temp.path(),
        &BlockSpec::new("01EARLY0000000000000000001", TS, TS + 100 * MINUTE)
            .series(SeriesSpec::metric("early", &[(TS, 1.0)])),
    );
    support::write_block(
        temp.path(),
        &BlockSpec::new(
            "01LATE00000000000000000001",
            TS + 50 * MINUTE,
            TS + 150 * MINUTE,
        )
        .series(SeriesSpec::metric("late", &[(TS + 50 * MINUTE, 1.0)])),
    );

    let catalog = BlockCatalog::open_default(temp.path()).expect("catalog");
    let conflicts = catalog.conflicts();
    assert_eq!(conflicts.len(), 1);
    assert_eq!(conflicts[0].first, "01EARLY0000000000000000001");
    assert_eq!(conflicts[0].second, "01LATE00000000000000000001");
    // Only the intersection, not the union of both ranges.
    assert_eq!(conflicts[0].min_time, TS + 50 * MINUTE);
    assert_eq!(conflicts[0].max_time, TS + 100 * MINUTE);
    assert!(conflicts[0].to_string().contains("overlap"));
    // And it is surfaced as a warning too.
    assert!(catalog
        .warnings()
        .iter()
        .any(|w| w.contains("unresolved overlap")));

    let error = BlockSet::new(catalog).expect_err("default policy refuses");
    match error {
        Error::UnresolvedOverlap {
            first,
            second,
            min_time,
            max_time,
        } => {
            assert_eq!(first, "01EARLY0000000000000000001");
            assert_eq!(second, "01LATE00000000000000000001");
            assert_eq!(min_time, TS + 50 * MINUTE);
            assert_eq!(max_time, TS + 100 * MINUTE);
        }
        other => panic!("expected an overlap error, got {other}"),
    }
}

#[test]
fn the_warn_policy_queries_both_blocks_and_reports_the_overlap() {
    let temp = TempDir::new("overlap-warn");
    for (ulid, metric) in [
        ("01WARNA00000000000000000001", "a"),
        ("01WARNB00000000000000000001", "b"),
    ] {
        support::write_block(
            temp.path(),
            &BlockSpec::new(ulid, TS, TS + MINUTE).series(SeriesSpec::metric(metric, &[(TS, 1.0)])),
        );
    }

    let catalog = BlockCatalog::open_default(temp.path()).expect("catalog");
    let options = BlockSetOptions {
        overlap: OverlapPolicy::Warn,
        ..BlockSetOptions::default()
    };
    let block_set = BlockSet::with_options(catalog, options).expect("block set");
    assert_eq!(block_set.conflicts().len(), 1);

    let request = SelectRequest::all_series(TimeRange::new(TS, TS + MINUTE));
    let mut series_set = block_set.select(&request).expect("select");
    let mut metrics = Vec::new();
    while let Some(series) = series_set.next().expect("series") {
        metrics.push(series.labels().metric_name().unwrap_or("").to_string());
    }
    metrics.sort();
    assert_eq!(metrics, vec!["a", "b"]);

    // The tolerated overlap is visible at query level, not only in the catalog.
    let stats = series_set.stats();
    assert_eq!(stats.overlapping_blocks, 2);
    assert!(stats.is_complete());
}

#[test]
fn three_overlapping_blocks_produce_one_conflict_each() {
    let temp = TempDir::new("overlap-three");
    for (index, ulid) in [
        "01AAA000000000000000000009",
        "01BBB000000000000000000009",
        "01CCC000000000000000000009",
    ]
    .iter()
    .enumerate()
    {
        support::write_block(
            temp.path(),
            &BlockSpec::new(
                ulid,
                TS + index as i64 * MINUTE,
                TS + (index as i64 + 10) * MINUTE,
            )
            .series(SeriesSpec::metric(
                &format!("m{index}"),
                &[(TS + index as i64 * MINUTE, 1.0)],
            )),
        );
    }
    let catalog = BlockCatalog::open_default(temp.path()).expect("catalog");
    assert_eq!(catalog.conflicts().len(), 2, "{:?}", catalog.conflicts());
}

#[test]
fn duplicate_histogram_timestamps_are_rejected_by_default() {
    let temp = TempDir::new("overlap-hist-dup");
    // Two byte-identical copies of a Prometheus block: same histograms, same
    // timestamps, no compaction lineage.
    let fixture = support::prom_fixture_block();
    support::copy_block_with_ulid(&fixture, temp.path(), "01COPYAAAAAAAAAAAAAAAAAAA1");
    support::copy_block_with_ulid(&fixture, temp.path(), "01COPYBBBBBBBBBBBBBBBBBBB1");

    let catalog = BlockCatalog::open_default(temp.path()).expect("catalog");
    assert_eq!(catalog.len(), 2);
    assert_eq!(catalog.conflicts().len(), 1);

    let options = BlockSetOptions {
        overlap: OverlapPolicy::Warn,
        ..BlockSetOptions::default()
    };
    let block_set = BlockSet::with_options(catalog, options).expect("block set");
    let request = SelectRequest::new(
        vec![LabelMatcher::equal("__name__", "diff_hist_int")],
        TimeRange::all(),
    )
    .expect("request");
    let mut series_set = block_set.select(&request).expect("select");
    let series = series_set.next().expect("series").expect("series");
    assert_eq!(series.block_count(), 2, "the same series in both copies");
    let mut stream = series_set.samples(&series);
    let error = stream.next_sample().expect_err("duplicate histogram");
    assert!(matches!(error, Error::DuplicateTimestamp { .. }), "{error}");
    let message = error.to_string();
    assert!(message.contains("01COPYAAAAAAAAAAAAAAAAAAA1"), "{message}");
    assert!(message.contains("01COPYBBBBBBBBBBBBBBBBBBB1"), "{message}");
}

#[test]
fn histogram_duplicates_can_be_resolved_by_policy() {
    let temp = TempDir::new("overlap-hist-keep");
    let fixture = support::prom_fixture_block();
    support::copy_block_with_ulid(&fixture, temp.path(), "01COPYAAAAAAAAAAAAAAAAAAA2");
    support::copy_block_with_ulid(&fixture, temp.path(), "01COPYBBBBBBBBBBBBBBBBBBB2");

    for policy in [DuplicatePolicy::KeepFirst, DuplicatePolicy::KeepLast] {
        let catalog = BlockCatalog::open_default(temp.path()).expect("catalog");
        let options = BlockSetOptions {
            overlap: OverlapPolicy::Warn,
            duplicates: policy,
            ..BlockSetOptions::default()
        };
        let block_set = BlockSet::with_options(catalog, options).expect("block set");
        // Every sample of every series appears exactly once.
        assert_eq!(sample_count(&block_set, "diff_float_a"), 56, "{policy:?}");
        assert_eq!(sample_count(&block_set, "diff_hist_int"), 20, "{policy:?}");
    }
}

#[test]
fn a_child_that_only_partly_covers_its_parent_stays_a_conflict() {
    let temp = TempDir::new("overlap-partial-child");
    support::write_block(
        temp.path(),
        &BlockSpec::new("01PARENT00000000000000000A", TS, TS + 100 * MINUTE)
            .series(SeriesSpec::metric("up", &[(TS, 1.0)])),
    );
    support::write_block(
        temp.path(),
        &BlockSpec::new(
            "01CHILD000000000000000000A",
            TS + 50 * MINUTE,
            TS + 100 * MINUTE,
        )
        .level(1)
        .parent(
            "01PARENT00000000000000000A",
            TS + 50 * MINUTE,
            TS + 100 * MINUTE,
        )
        .series(SeriesSpec::metric("up", &[(TS + 50 * MINUTE, 1.0)])),
    );

    let catalog = BlockCatalog::open_default(temp.path()).expect("catalog");
    assert_eq!(catalog.len(), 2, "the parent must stay readable");
    assert!(catalog.superseded().is_empty());
    assert_eq!(catalog.conflicts().len(), 1);
    assert_eq!(catalog.conflicts()[0].min_time, TS + 50 * MINUTE);
    assert_eq!(catalog.conflicts()[0].max_time, TS + 100 * MINUTE);
}

#[test]
fn disconnected_ranges_never_conflict() {
    let temp = TempDir::new("overlap-none");
    for (ulid, start) in [
        ("01NOCONFLICTA00000000000001", TS),
        ("01NOCONFLICTB00000000000001", TS + 60 * MINUTE),
        ("01NOCONFLICTC00000000000001", TS + 120 * MINUTE),
    ] {
        support::write_block(
            temp.path(),
            &BlockSpec::new(ulid, start, start + 60 * MINUTE)
                .series(SeriesSpec::metric("up", &[(start, 1.0)])),
        );
    }
    let catalog = BlockCatalog::open_default(temp.path()).expect("catalog");
    assert!(catalog.conflicts().is_empty());
    let block_set = BlockSet::new(catalog).expect("block set");
    // Adjacent blocks contribute one sample each, nothing is dropped.
    assert_eq!(sample_count(&block_set, "up"), 3);
}
