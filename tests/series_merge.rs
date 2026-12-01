//! Cross-block logical series: identity by full label set, streaming merge,
//! identity scope and the high-cardinality guard.

mod support;

use support::{BlockSpec, SeriesSpec, TempDir, MINUTE, TS};
use tsdb_blockset::{
    BlockCatalog, BlockSet, Error, LabelMatcher, Labels, SelectRequest, SeriesSet, TimeRange,
};

fn block_set(temp: &TempDir) -> BlockSet {
    let catalog = BlockCatalog::open_default(temp.path()).expect("catalog");
    BlockSet::new(catalog).expect("block set")
}

/// Two blocks, both holding `up{job="api"}` but with disjoint time ranges, plus
/// one series that only exists in the first block.
fn split_series(temp: &TempDir) {
    let first = BlockSpec::new("01MERGEFIRST000000000000001", TS, TS + 60 * MINUTE)
        .series(SeriesSpec::new(
            &[("__name__", "up"), ("job", "api"), ("instance", "a")],
            &[(TS, 1.0), (TS + 30 * MINUTE, 2.0)],
        ))
        .series(SeriesSpec::new(
            &[("__name__", "up"), ("job", "api"), ("instance", "b")],
            &[(TS, 3.0)],
        ))
        .series(SeriesSpec::new(
            &[("__name__", "old"), ("job", "api")],
            &[(TS, 9.0)],
        ));
    let second = BlockSpec::new(
        "01MERGESECOND00000000000001",
        TS + 60 * MINUTE,
        TS + 120 * MINUTE,
    )
    .series(SeriesSpec::new(
        &[("__name__", "up"), ("job", "api"), ("instance", "a")],
        &[(TS + 90 * MINUTE, 4.0)],
    ))
    .series(SeriesSpec::new(
        &[("__name__", "up"), ("job", "api"), ("instance", "c")],
        &[(TS + 100 * MINUTE, 5.0)],
    ));
    support::write_block(temp.path(), &first);
    support::write_block(temp.path(), &second);
}

#[test]
fn the_same_label_set_in_two_blocks_is_one_logical_series() {
    let temp = TempDir::new("merge-same");
    split_series(&temp);
    let block_set = block_set(&temp);

    let request = SelectRequest::metric("up", TimeRange::new(TS, TS + 120 * MINUTE)).expect("req");
    let mut series_set = block_set.select(&request).expect("select");
    let mut found = Vec::new();
    while let Some(series) = series_set.next().expect("series") {
        found.push(series);
    }

    // up{instance=a} exists in both blocks; b only in the first, c only in the second.
    assert_eq!(found.len(), 3, "{found:?}");
    let shared = found
        .iter()
        .find(|s| s.labels().get("instance") == Some("a"))
        .expect("instance=a");
    assert_eq!(
        shared.block_count(),
        2,
        "one logical series from two blocks"
    );
    assert_eq!(shared.chunk_count(), 2);

    let only_first = found
        .iter()
        .find(|s| s.labels().get("instance") == Some("b"))
        .expect("instance=b");
    assert_eq!(only_first.block_count(), 1);

    // Every emitted label set is complete: metric name, job and instance.
    for series in &found {
        let labels = series.labels();
        assert_eq!(labels.len(), 3, "{labels}");
        assert_eq!(labels.metric_name(), Some("up"));
        assert_eq!(labels.get("job"), Some("api"));
        assert!(labels.get("instance").is_some());
    }
}

#[test]
fn distinct_label_sets_are_never_merged() {
    let temp = TempDir::new("merge-distinct");
    let spec = BlockSpec::new("01DISTINCT0000000000000001", TS, TS + MINUTE)
        .series(SeriesSpec::new(
            &[("__name__", "up"), ("job", "api")],
            &[(TS, 1.0)],
        ))
        // Differs only in the last label value.
        .series(SeriesSpec::new(
            &[("__name__", "up"), ("job", "web")],
            &[(TS, 1.0)],
        ))
        // Differs only in the metric name.
        .series(SeriesSpec::new(
            &[("__name__", "down"), ("job", "api")],
            &[(TS, 1.0)],
        ));
    support::write_block(temp.path(), &spec);
    let block_set = block_set(&temp);

    let request = SelectRequest::all_series(TimeRange::new(TS, TS + MINUTE));
    let mut series_set = block_set.select(&request).expect("select");
    let mut labels = Vec::new();
    while let Some(series) = series_set.next().expect("series") {
        labels.push(series.labels().clone());
    }
    assert_eq!(labels.len(), 3);

    // A fingerprint that happens to collide must not merge anything: identity is
    // label equality. The fingerprints here are distinct, but the assertion that
    // matters is the one above — three label sets in, three series out.
    assert_ne!(labels[0].fingerprint(), labels[1].fingerprint());
    assert!(labels.contains(&Labels::from_strs([("__name__", "down"), ("job", "api")]).unwrap()));
}

#[test]
fn a_series_that_disappears_and_returns_stays_one_series() {
    let temp = TempDir::new("merge-gap");
    let labels = [("__name__", "up"), ("job", "api")];
    for (ulid, start) in [
        ("01GAPA00000000000000000001", TS),
        ("01GAPB00000000000000000001", TS + 120 * MINUTE),
    ] {
        support::write_block(
            temp.path(),
            &BlockSpec::new(ulid, start, start + 60 * MINUTE)
                .series(SeriesSpec::new(&labels, &[(start, 1.0)])),
        );
    }
    let block_set = block_set(&temp);

    // The query spans the gap, so both blocks contribute to the same series.
    let request =
        SelectRequest::metric("up", TimeRange::new(TS, TS + 180 * MINUTE)).expect("request");
    let mut series_set = block_set.select(&request).expect("select");
    let series = series_set.next().expect("series").expect("one series");
    assert_eq!(series.block_count(), 2);
    assert!(series_set.next().expect("end").is_none());
}

#[test]
fn choosing_a_narrow_range_drops_blocks_from_the_same_series() {
    let temp = TempDir::new("merge-narrow");
    split_series(&temp);
    let block_set = block_set(&temp);

    // Only the second block's half.
    let request = SelectRequest::new(
        vec![
            LabelMatcher::equal("__name__", "up"),
            LabelMatcher::equal("instance", "a"),
        ],
        TimeRange::new(TS + 60 * MINUTE, TS + 120 * MINUTE),
    )
    .expect("request");
    let mut series_set = block_set.select(&request).expect("select");
    let series = series_set.next().expect("series").expect("one series");
    assert_eq!(series.block_count(), 1);
    assert!(series_set.next().expect("end").is_none());
}

#[test]
fn ids_are_unique_and_assigned_in_emission_order() {
    let temp = TempDir::new("merge-ids");
    split_series(&temp);
    let block_set = block_set(&temp);
    let request = SelectRequest::metric("up", TimeRange::new(TS, TS + 120 * MINUTE)).expect("req");

    let collect = |set: &BlockSet| {
        let mut series_set = set.select(&request).expect("select");
        let mut ids = Vec::new();
        let mut labels = Vec::new();
        while let Some(series) = series_set.next().expect("series") {
            ids.push(series.id().get());
            labels.push(series.labels().clone());
        }
        (ids, labels)
    };

    let (ids, labels) = collect(&block_set);
    assert_eq!(ids, vec![0, 1, 2], "ids are a per-query counter");
    let mut sorted = labels.clone();
    sorted.sort();
    assert_eq!(labels, sorted, "series are emitted in label order");

    // A second query restarts the counter, so ids are not persistent handles.
    let (again, _) = collect(&block_set);
    assert_eq!(again, ids);
    assert_eq!(
        block_set
            .select(&request)
            .expect("select")
            .series_allocated(),
        0
    );
}

#[test]
fn the_series_limit_is_enforced_instead_of_truncating() {
    let temp = TempDir::new("merge-limit");
    let mut spec = BlockSpec::new("01LIMITED00000000000000001", TS, TS + MINUTE);
    for index in 0..3 {
        spec.push_series(SeriesSpec::new(
            &[("__name__", "up"), ("n", &format!("{index}"))],
            &[(TS, 1.0)],
        ));
    }
    support::write_block(temp.path(), &spec);

    let catalog = BlockCatalog::open_default(temp.path()).expect("catalog");
    let options = tsdb_blockset::BlockSetOptions {
        max_series: Some(2),
        ..tsdb_blockset::BlockSetOptions::default()
    };
    let block_set = BlockSet::with_options(catalog, options).expect("block set");

    let request = SelectRequest::metric("up", TimeRange::new(TS, TS + MINUTE)).expect("request");
    let mut series_set = block_set.select(&request).expect("select");
    assert!(series_set.next().expect("first").is_some());
    assert!(series_set.next().expect("second").is_some());
    let error = series_set
        .next()
        .expect_err("the third must trip the limit");
    assert!(
        matches!(error, Error::TooManySeries { limit: 2 }),
        "{error}"
    );
}

#[test]
fn an_empty_matcher_result_yields_no_series() {
    let temp = TempDir::new("merge-empty");
    split_series(&temp);
    let block_set = block_set(&temp);

    let request =
        SelectRequest::metric("absent", TimeRange::new(TS, TS + 120 * MINUTE)).expect("request");
    let mut series_set = block_set.select(&request).expect("select");
    assert!(series_set.next().expect("series").is_none());
    assert!(series_set.is_finished());
    assert_eq!(series_set.stats().series_emitted, 0);
    assert_eq!(series_set.block_count(), 2);
}

#[test]
fn an_index_out_of_label_order_is_rejected() {
    let temp = TempDir::new("merge-unsorted");
    // Records written in insertion order: `web` before `api`.
    let spec = BlockSpec::new("01UNSORTED00000000000000001", TS, TS + MINUTE)
        .unsorted_series()
        .series(SeriesSpec::new(
            &[("__name__", "up"), ("job", "web")],
            &[(TS, 1.0)],
        ))
        .series(SeriesSpec::new(
            &[("__name__", "up"), ("job", "api")],
            &[(TS, 1.0)],
        ));
    support::write_block(temp.path(), &spec);
    let block_set = block_set(&temp);

    let request = SelectRequest::metric("up", TimeRange::new(TS, TS + MINUTE)).expect("request");
    let mut series_set = block_set.select(&request).expect("select");
    // The first record is emitted (nothing contradicts it yet); the second one
    // goes backwards, which is what the cursor has to reject.
    assert!(series_set.next().expect("first").is_some());
    let error = series_set
        .next()
        .expect_err("the merge must refuse to group out-of-order series");
    assert!(error.is_corruption(), "{error}");
    assert!(error.to_string().contains("label order"), "{error}");
}

#[test]
fn stats_describe_the_merge() {
    let temp = TempDir::new("merge-stats");
    split_series(&temp);
    let block_set = block_set(&temp);

    let request = SelectRequest::metric("up", TimeRange::new(TS, TS + 120 * MINUTE)).expect("req");
    let mut series_set = block_set.select(&request).expect("select");
    while series_set.next().expect("series").is_some() {}
    let stats = series_set.stats();
    assert_eq!(stats.blocks_selected, 2);
    assert_eq!(stats.blocks_opened, 2);
    assert_eq!(stats.series_emitted, 3);
    // 4 matching series were resolved: 3 distinct + the shared one twice.
    assert_eq!(stats.series_scanned, 4);
    assert!(stats.is_complete());
    assert_eq!(series_set.errors().len(), 0);
    assert!(format!("{series_set:?}").contains("blocks: 2"));
}

#[test]
fn the_series_set_trait_matches_the_inherent_method() {
    let temp = TempDir::new("merge-trait");
    split_series(&temp);
    let block_set = block_set(&temp);
    let request = SelectRequest::metric("up", TimeRange::new(TS, TS + 120 * MINUTE)).expect("req");

    let mut series_set = block_set.select(&request).expect("select");
    let mut via_trait = 0;
    while SeriesSet::next(&mut series_set).expect("series").is_some() {
        via_trait += 1;
    }
    assert_eq!(via_trait, 3);
}
