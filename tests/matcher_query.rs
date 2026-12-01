//! Matcher dispatch across blocks: correctness, ordering, range filtering and
//! the failure policies.

mod support;

use support::{BlockSpec, SeriesSpec, TempDir, MINUTE, TS};
use tsdb_blockset::block_set::BlockErrorPolicy;
use tsdb_blockset::{
    BlockCatalog, BlockSet, BlockSetOptions, Error, LabelMatcher, OverlapPolicy, SelectRequest,
    TimeRange,
};

/// Collects the label sets a set of cursors produces, in order.
fn drain(block_set: &BlockSet, request: &SelectRequest) -> Vec<(String, Vec<String>)> {
    let mut matches = block_set.open_cursors(request).expect("cursors");
    let mut out = Vec::new();
    for cursor in matches.cursors_mut() {
        let block = cursor.block().id().to_string();
        while let Some(series) = cursor.next_series().expect("series") {
            let labels = series
                .labels
                .iter()
                .map(|(n, v)| format!("{n}={v}"))
                .collect::<Vec<_>>()
                .join(",");
            out.push((block.clone(), vec![labels]));
        }
    }
    out
}

fn two_blocks(temp: &TempDir) -> BlockSet {
    let first = BlockSpec::new("01FIRSTHALF00000000000000001", TS, TS + 60 * MINUTE)
        .series(SeriesSpec::new(
            &[("__name__", "up"), ("job", "api"), ("instance", "a")],
            &[(TS, 1.0)],
        ))
        .series(SeriesSpec::new(
            &[("__name__", "up"), ("job", "web"), ("instance", "b")],
            &[(TS + 10 * MINUTE, 1.0)],
        ));
    let second = BlockSpec::new(
        "01SECONDHALF0000000000000001",
        TS + 60 * MINUTE,
        TS + 120 * MINUTE,
    )
    .series(SeriesSpec::new(
        &[("__name__", "up"), ("job", "api"), ("instance", "a")],
        &[(TS + 70 * MINUTE, 1.0)],
    ))
    .series(SeriesSpec::new(
        &[("__name__", "requests"), ("job", "api")],
        &[(TS + 80 * MINUTE, 5.0)],
    ));
    support::write_block(temp.path(), &first);
    support::write_block(temp.path(), &second);
    let catalog = BlockCatalog::open_default(temp.path()).expect("catalog");
    BlockSet::new(catalog).expect("block set")
}

#[test]
fn the_same_matcher_runs_against_every_relevant_block() {
    let temp = TempDir::new("matcher-blocks");
    let block_set = two_blocks(&temp);

    let request =
        SelectRequest::metric("up", TimeRange::new(TS, TS + 120 * MINUTE)).expect("request");
    let mut matches = block_set.open_cursors(&request).expect("cursors");
    assert_eq!(matches.len(), 2, "both blocks hold `up` series");

    let stats = matches.stats();
    assert_eq!(stats.blocks_selected, 2);
    assert_eq!(stats.blocks_opened, 2);
    assert_eq!(stats.errors, 0);
    assert!(stats.is_complete());

    let mut per_block = Vec::new();
    for cursor in matches.cursors_mut() {
        let mut count = 0;
        while cursor.next_series().expect("series").is_some() {
            count += 1;
        }
        per_block.push((cursor.block().id().to_string(), count));
    }
    per_block.sort();
    assert_eq!(
        per_block,
        vec![
            ("01FIRSTHALF00000000000000001".to_string(), 2),
            ("01SECONDHALF0000000000000001".to_string(), 1),
        ]
    );
}

#[test]
fn series_come_back_in_label_order() {
    let temp = TempDir::new("matcher-order");
    let mut spec = BlockSpec::new("01ORDER00000000000000000001", TS, TS + MINUTE);
    // Inserted out of order on purpose; the index writer sorts records.
    for (job, instance) in [("web", "c"), ("api", "b"), ("api", "a"), ("db", "a")] {
        spec.push_series(SeriesSpec::new(
            &[("__name__", "up"), ("job", job), ("instance", instance)],
            &[(TS, 1.0)],
        ));
    }
    support::write_block(temp.path(), &spec);
    let catalog = BlockCatalog::open_default(temp.path()).expect("catalog");
    let block_set = BlockSet::new(catalog).expect("block set");

    let request = SelectRequest::new(vec![], TimeRange::new(TS, TS + MINUTE)).expect("request");
    let mut matches = block_set.open_cursors(&request).expect("cursors");
    let cursor = &mut matches.cursors_mut()[0];
    let mut seen: Vec<Vec<(String, String)>> = Vec::new();
    while let Some(series) = cursor.next_series().expect("series") {
        seen.push(
            series
                .labels
                .iter()
                .map(|(n, v)| (n.to_string(), v.to_string()))
                .collect(),
        );
    }
    let mut sorted = seen.clone();
    sorted.sort();
    assert_eq!(
        seen, sorted,
        "postings must yield ascending label sets, which is what the merge relies on"
    );
    assert_eq!(seen.len(), 4);
    // Prometheus orders by label *position*, so instance decides before job.
    assert_eq!(seen[0][1], ("instance".to_string(), "a".to_string()));
    assert_eq!(seen[0][2], ("job".to_string(), "api".to_string()));
    assert_eq!(seen[1][2], ("job".to_string(), "db".to_string()));
}

#[test]
fn regex_and_negative_matchers_work_across_blocks() {
    let temp = TempDir::new("matcher-regex");
    let block_set = two_blocks(&temp);

    // =~ is fully anchored, as in Prometheus.
    let request = SelectRequest::new(
        vec![
            LabelMatcher::equal("__name__", "up"),
            LabelMatcher::regex("job", "api|web"),
        ],
        TimeRange::new(TS, TS + 120 * MINUTE),
    )
    .expect("request");
    let found = drain(&block_set, &request);
    assert_eq!(found.len(), 3);

    // Anchoring: `we` must not match `web`, so only the two `up{job="api"}`
    // series are left (block 1 and block 2).
    let request = SelectRequest::new(
        vec![
            LabelMatcher::equal("__name__", "up"),
            LabelMatcher::regex("job", "api|we"),
        ],
        TimeRange::new(TS, TS + 120 * MINUTE),
    )
    .expect("request");
    let found = drain(&block_set, &request);
    assert_eq!(found.len(), 2, "only the two `up` series with job=api");

    // Without a __name__ constraint the second block's other metric matches too.
    let request = SelectRequest::new(
        vec![LabelMatcher::regex("job", "api")],
        TimeRange::new(TS, TS + 120 * MINUTE),
    )
    .expect("request");
    assert_eq!(drain(&block_set, &request).len(), 3);

    // != excludes a value; a missing label counts as the empty string.
    let request = SelectRequest::new(
        vec![
            LabelMatcher::equal("__name__", "up"),
            LabelMatcher::not_equal("job", "web"),
        ],
        TimeRange::new(TS, TS + 120 * MINUTE),
    )
    .expect("request");
    let found = drain(&block_set, &request);
    assert_eq!(found.len(), 2);
}

#[test]
fn series_without_chunks_in_range_are_skipped() {
    let temp = TempDir::new("matcher-range");
    let spec = BlockSpec::new("01RANGESKIP0000000000000001", TS, TS + 60 * MINUTE)
        .series(SeriesSpec::new(
            &[("__name__", "up"), ("half", "early")],
            &[(TS, 1.0), (TS + MINUTE, 1.0)],
        ))
        .series(SeriesSpec::new(
            &[("__name__", "up"), ("half", "late")],
            &[(TS + 50 * MINUTE, 1.0)],
        ));
    support::write_block(temp.path(), &spec);
    let catalog = BlockCatalog::open_default(temp.path()).expect("catalog");
    let block_set = BlockSet::new(catalog).expect("block set");

    // The block is selected for the second half, but only the late series has
    // data there.
    let request = SelectRequest::metric("up", TimeRange::new(TS + 40 * MINUTE, TS + 60 * MINUTE))
        .expect("request");
    let mut matches = block_set.open_cursors(&request).expect("cursors");
    let cursor = &mut matches.cursors_mut()[0];
    let mut halfs = Vec::new();
    while let Some(series) = cursor.next_series().expect("series") {
        halfs.push(series.label("half").unwrap_or("").to_string());
    }
    assert_eq!(halfs, vec!["late"]);
    // The early series was resolved, then discarded because its chunks end too
    // early: the skip is visible in the counter.
    assert_eq!(cursor.scanned(), 2);
}

#[test]
fn matched_blocks_prunes_by_time_without_touching_the_data() {
    let temp = TempDir::new("matcher-prune");
    let block_set = two_blocks(&temp);

    let request = SelectRequest::all_series(TimeRange::new(TS + 61 * MINUTE, TS + 62 * MINUTE));
    let blocks = block_set.matched_blocks(&request).expect("selected");
    assert_eq!(blocks.len(), 1);
    assert_eq!(blocks[0].id(), "01SECONDHALF0000000000000001");
}

#[test]
fn an_empty_range_produces_no_cursors() {
    let temp = TempDir::new("matcher-empty");
    let block_set = two_blocks(&temp);

    let request = SelectRequest::all_series(TimeRange::new(TS + 10, TS + 10));
    let matches = block_set.open_cursors(&request).expect("cursors");
    assert!(matches.is_empty());
    assert_eq!(matches.stats().blocks_selected, 0);
    assert!(matches.errors().is_empty());
}

#[test]
fn a_block_without_a_label_space_fails_fast_by_default() {
    let temp = TempDir::new("matcher-broken");
    let good = BlockSpec::new("01GOOD00000000000000000001", TS, TS + MINUTE)
        .series(SeriesSpec::metric("up", &[(TS, 1.0)]));
    // A different time range, so the two blocks do not overlap.
    let broken = BlockSpec::new("01NOPOSTINGS00000000000001", TS + MINUTE, TS + 2 * MINUTE)
        .without_postings()
        .series(SeriesSpec::metric("up", &[(TS + MINUTE, 1.0)]));
    support::write_block(temp.path(), &good);
    support::write_block(temp.path(), &broken);

    let catalog = BlockCatalog::open_default(temp.path()).expect("catalog");
    assert_eq!(catalog.len(), 2, "the block opens, only lookups fail");
    let block_set = BlockSet::new(catalog).expect("block set");

    let request =
        SelectRequest::metric("up", TimeRange::new(TS, TS + 2 * MINUTE)).expect("request");
    let error = block_set
        .open_cursors(&request)
        .expect_err("a block without postings must not be ignored silently");
    assert!(matches!(error, Error::Block { .. }), "{error}");
    assert!(error.to_string().contains("01NOPOSTINGS"), "{error}");
}

#[test]
fn the_collect_policy_reports_the_failure_and_keeps_the_rest() {
    let temp = TempDir::new("matcher-collect");
    let good = BlockSpec::new("01GOOD00000000000000000002", TS, TS + MINUTE)
        .series(SeriesSpec::metric("up", &[(TS, 1.0)]));
    let broken = BlockSpec::new("01NOPOSTINGS00000000000002", TS + MINUTE, TS + 2 * MINUTE)
        .without_postings()
        .series(SeriesSpec::metric("up", &[(TS + MINUTE, 1.0)]));
    support::write_block(temp.path(), &good);
    support::write_block(temp.path(), &broken);

    let catalog = BlockCatalog::open_default(temp.path()).expect("catalog");
    let options = BlockSetOptions {
        block_errors: BlockErrorPolicy::Collect,
        ..BlockSetOptions::default()
    };
    let block_set = BlockSet::with_options(catalog, options).expect("block set");

    let request =
        SelectRequest::metric("up", TimeRange::new(TS, TS + 2 * MINUTE)).expect("request");
    let matches = block_set.open_cursors(&request).expect("cursors");
    assert_eq!(matches.len(), 1, "the readable block still contributes");
    assert_eq!(matches.errors().len(), 1);
    let stats = matches.stats();
    assert_eq!(stats.errors, 1);
    assert!(
        !stats.is_complete(),
        "a collected failure must be visible to the caller"
    );
}

#[test]
fn iteration_can_stop_after_the_first_series() {
    let temp = TempDir::new("matcher-early");
    let mut spec = BlockSpec::new("01EARLYSTOP000000000000001", TS, TS + MINUTE);
    for index in 0..5 {
        spec.push_series(SeriesSpec::new(
            &[("__name__", "up"), ("n", &format!("{index}"))],
            &[(TS, 1.0)],
        ));
    }
    support::write_block(temp.path(), &spec);
    let catalog = BlockCatalog::open_default(temp.path()).expect("catalog");
    let block_set = BlockSet::new(catalog).expect("block set");

    let request = SelectRequest::metric("up", TimeRange::new(TS, TS + MINUTE)).expect("request");
    let mut matches = block_set.open_cursors(&request).expect("cursors");
    let cursor = &mut matches.cursors_mut()[0];
    assert!(cursor.next_series().expect("first").is_some());
    assert_eq!(cursor.scanned(), 1, "only one series was resolved");
    assert!(!cursor.is_exhausted());
    // Dropping the cursor here is the early-termination path: nothing else is
    // read, and no state is shared with other queries.
}

#[test]
fn overlapping_blocks_are_rejected_unless_the_policy_allows_them() {
    let temp = TempDir::new("matcher-overlap");
    for (ulid, metric) in [
        ("01OVERLAPA0000000000000001", "a"),
        ("01OVERLAPB0000000000000001", "b"),
    ] {
        support::write_block(
            temp.path(),
            &BlockSpec::new(ulid, TS, TS + MINUTE).series(SeriesSpec::metric(metric, &[(TS, 1.0)])),
        );
    }
    let catalog = BlockCatalog::open_default(temp.path()).expect("catalog");
    assert_eq!(catalog.conflicts().len(), 1);

    let error = BlockSet::new(catalog).expect_err("overlap must be refused");
    assert!(matches!(error, Error::UnresolvedOverlap { .. }), "{error}");

    // Re-open to get an owned catalog again, this time tolerating the overlap.
    let catalog = BlockCatalog::open_default(temp.path()).expect("catalog");
    let options = BlockSetOptions {
        overlap: OverlapPolicy::Warn,
        ..BlockSetOptions::default()
    };
    let block_set = BlockSet::with_options(catalog, options).expect("block set");
    assert_eq!(block_set.conflicts().len(), 1);
    let request = SelectRequest::all_series(TimeRange::new(TS, TS + MINUTE));
    assert_eq!(block_set.open_cursors(&request).expect("cursors").len(), 2);
}

#[test]
fn cursors_expose_the_block_they_read() {
    let temp = TempDir::new("matcher-meta");
    let block_set = two_blocks(&temp);
    let request = SelectRequest::all_series(TimeRange::new(TS, TS + 120 * MINUTE));
    let mut matches = block_set.open_cursors(&request).expect("cursors");
    for cursor in matches.cursors_mut() {
        assert!(cursor.block().min_time() >= TS);
        assert!(!format!("{cursor:?}").is_empty());
    }
    let (cursors, errors, stats) = matches.into_parts();
    assert_eq!(cursors.len(), 2);
    assert!(errors.is_empty());
    assert_eq!(stats.blocks_opened, 2);
}

#[test]
fn a_request_with_an_invalid_regex_is_rejected_before_any_block_is_read() {
    let temp = TempDir::new("matcher-invalid");
    let block_set = two_blocks(&temp);
    let request = SelectRequest {
        matchers: vec![LabelMatcher::regex("job", "a[")],
        time_range: TimeRange::all(),
    };
    assert!(block_set.open_cursors(&request).is_err());
    assert!(block_set.matched_blocks(&request).is_err());
}
