//! Concurrency, cancellation and resource behaviour of a shared block set.

mod support;

use std::sync::Arc;
use std::thread;

use support::{BlockSpec, SeriesSpec, TempDir, MINUTE, TS};
use tsdb_blockset::{
    BlockCatalog, BlockSet, BlockSetOptions, Cancellation, Error, LabelMatcher, QueryPermit,
    SelectRequest, TimeRange,
};

/// A directory with three adjacent blocks holding the same metric.
fn shared_directory(temp: &TempDir) {
    for index in 0..3 {
        let start = TS + index as i64 * 60 * MINUTE;
        let mut spec = BlockSpec::new(
            &format!("01CONCURRENT{index:016}"),
            start,
            start + 60 * MINUTE,
        );
        for series in 0..5 {
            spec.push_series(SeriesSpec::new(
                &[("__name__", "up"), ("instance", &format!("i{series}"))],
                &[
                    (start, series as f64),
                    (start + 30 * MINUTE, series as f64 + 1.0),
                ],
            ));
        }
        support::write_block(temp.path(), &spec);
    }
}

fn catalog(temp: &TempDir) -> BlockCatalog {
    BlockCatalog::open_default(temp.path()).expect("catalog")
}

/// `(labels, [(timestamp, value)])` for one query run.
type Run = Vec<(String, Vec<(i64, f64)>)>;

fn run_query(block_set: &BlockSet, request: &SelectRequest) -> Run {
    let mut series_set = block_set.select(request).expect("select");
    let mut out = Vec::new();
    while let Some(series) = series_set.next().expect("series") {
        let labels = series.labels().to_string();
        let mut samples = Vec::new();
        let mut stream = series_set.samples(&series);
        while let Some(sample) = stream.next_sample().expect("sample") {
            samples.push((sample.timestamp, sample.value.as_float().expect("float")));
        }
        out.push((labels, samples));
    }
    out
}

#[test]
fn block_catalog_and_block_set_are_send_and_sync() {
    fn assert_send_sync<T: Send + Sync>() {}
    fn assert_send<T: Send>() {}
    assert_send_sync::<BlockCatalog>();
    assert_send_sync::<BlockSet>();
    assert_send_sync::<tsdb_blockset::BlockHandle>();
    // Iterators borrow block state and stay on one thread on purpose.
    assert_send::<QueryPermit>();
}

#[test]
fn concurrent_queries_return_identical_results() {
    let temp = TempDir::new("conc-identical");
    shared_directory(&temp);
    let block_set = Arc::new(BlockSet::new(catalog(&temp)).expect("block set"));
    let request = Arc::new(
        SelectRequest::new(
            vec![LabelMatcher::equal("__name__", "up")],
            TimeRange::new(TS, TS + 180 * MINUTE),
        )
        .expect("request"),
    );

    let expected = run_query(&block_set, &request);
    assert_eq!(expected.len(), 5);
    assert_eq!(expected[0].1.len(), 6, "two samples per block");

    let mut handles = Vec::new();
    for _ in 0..8 {
        let block_set = Arc::clone(&block_set);
        let request = Arc::clone(&request);
        handles.push(thread::spawn(move || run_query(&block_set, &request)));
    }
    for handle in handles {
        let got = handle.join().expect("thread");
        assert_eq!(got, expected, "concurrent queries must not interfere");
    }
    // Every series set was dropped, so no slot is held any more.
    assert_eq!(block_set.active_queries(), 0);
}

#[test]
fn interleaved_iterators_are_independent() {
    let temp = TempDir::new("conc-interleaved");
    shared_directory(&temp);
    let block_set = BlockSet::new(catalog(&temp)).expect("block set");
    let request = SelectRequest::new(
        vec![LabelMatcher::equal("__name__", "up")],
        TimeRange::new(TS, TS + 180 * MINUTE),
    )
    .expect("request");

    let sequential = run_query(&block_set, &request);

    // Two series sets advanced alternately, each with its own merge state.
    let mut first = block_set.select(&request).expect("select");
    let mut second = block_set.select(&request).expect("select");
    assert_eq!(block_set.active_queries(), 2);

    let mut first_series = Vec::new();
    let mut second_series = Vec::new();
    loop {
        let a = first.next().expect("series");
        let b = second.next().expect("series");
        match (&a, &b) {
            (Some(a), Some(b)) => {
                assert_eq!(
                    a.labels(),
                    b.labels(),
                    "two queries must see the same series in the same order"
                );
                first_series.push(a.labels().to_string());
                second_series.push(b.labels().to_string());
            }
            (None, None) => break,
            _ => panic!("the two series sets diverged"),
        }
    }
    let expected: Vec<String> = sequential
        .iter()
        .map(|(labels, _)| labels.clone())
        .collect();
    assert_eq!(first_series, expected);
    assert_eq!(second_series, expected);
}

#[test]
fn cancelling_one_query_leaves_the_other_running() {
    let temp = TempDir::new("conc-cancel");
    shared_directory(&temp);
    let request = SelectRequest::new(
        vec![LabelMatcher::equal("__name__", "up")],
        TimeRange::new(TS, TS + 180 * MINUTE),
    )
    .expect("request");

    let cancelled_token = Cancellation::new();
    let cancelled_set = BlockSet::with_options(
        catalog(&temp),
        BlockSetOptions {
            cancellation: Some(cancelled_token.clone()),
            ..BlockSetOptions::default()
        },
    )
    .expect("block set");
    let healthy_set = BlockSet::new(catalog(&temp)).expect("block set");

    let mut cancelled = cancelled_set.select(&request).expect("select");
    let mut healthy = healthy_set.select(&request).expect("select");

    // Both work until the flag is set.
    assert!(cancelled.next().expect("series").is_some());
    cancelled_token.cancel();
    let error = cancelled.next().expect_err("cancelled query must stop");
    assert!(matches!(error, Error::Cancelled), "{error}");

    // The other query is unaffected and can still be drained.
    let mut count = 0;
    while let Some(series) = healthy.next().expect("series") {
        let mut stream = healthy.samples(&series);
        while stream.next_sample().expect("sample").is_some() {}
        count += 1;
    }
    assert_eq!(count, 5);
}

#[test]
fn the_concurrent_query_limit_is_enforced_without_blocking() {
    let temp = TempDir::new("conc-limit");
    shared_directory(&temp);
    let block_set = BlockSet::with_options(
        catalog(&temp),
        BlockSetOptions {
            max_concurrent_queries: Some(1),
            ..BlockSetOptions::default()
        },
    )
    .expect("block set");
    assert_eq!(block_set.max_concurrent_queries(), Some(1));

    let request = SelectRequest::new(
        vec![LabelMatcher::equal("__name__", "up")],
        TimeRange::new(TS, TS + 180 * MINUTE),
    )
    .expect("request");

    let first = block_set.select(&request).expect("first query");
    assert_eq!(block_set.active_queries(), 1);
    let error = block_set
        .select(&request)
        .expect_err("the second query must be refused, not blocked");
    assert!(
        matches!(error, Error::TooManyQueries { limit: 1 }),
        "{error}"
    );

    // Dropping the first query releases the slot.
    drop(first);
    assert_eq!(block_set.active_queries(), 0);
    let second = block_set.select(&request).expect("slot is free again");
    assert_eq!(block_set.active_queries(), 1);
    drop(second);
}

#[test]
fn a_failed_query_does_not_leak_its_slot() {
    let temp = TempDir::new("conc-failed-slot");
    shared_directory(&temp);
    let block_set = BlockSet::with_options(
        catalog(&temp),
        BlockSetOptions {
            max_concurrent_queries: Some(1),
            ..BlockSetOptions::default()
        },
    )
    .expect("block set");

    // The permit acquired for a failing request must be released again.
    let invalid = SelectRequest {
        matchers: vec![LabelMatcher::regex("job", "a[")],
        time_range: TimeRange::all(),
    };
    assert!(block_set.select(&invalid).is_err());
    assert_eq!(block_set.active_queries(), 0);

    let valid = SelectRequest::new(vec![], TimeRange::new(TS, TS + MINUTE)).expect("request");
    assert!(block_set.select(&valid).is_ok());
}

#[test]
fn a_running_query_uses_its_own_snapshot() {
    let temp = TempDir::new("conc-refresh");
    shared_directory(&temp);
    let block_set = BlockSet::new(catalog(&temp)).expect("block set");

    let request = SelectRequest::new(
        vec![LabelMatcher::equal("__name__", "up")],
        TimeRange::new(TS, TS + 180 * MINUTE),
    )
    .expect("request");
    let mut series_set = block_set.select(&request).expect("select");
    let first = series_set.next().expect("series").expect("series");

    // A block appears on disk and a fresh catalogue sees it.
    let start = TS + 180 * MINUTE;
    support::write_block(
        temp.path(),
        &BlockSpec::new("01ADDEDLATER00000000000001", start, start + 60 * MINUTE)
            .series(SeriesSpec::metric("up", &[(start, 7.0)])),
    );
    let refreshed = catalog(&temp);
    assert_eq!(refreshed.len(), 4);
    assert_eq!(
        BlockSet::new(refreshed).expect("block set").blocks().len(),
        4
    );

    // The running query keeps reading its own snapshot.
    let mut stream = series_set.samples(&first);
    let mut count = 0;
    while stream.next_sample().expect("sample").is_some() {
        count += 1;
    }
    assert_eq!(count, 6);
    assert_eq!(series_set.stats().blocks_selected, 3);
}

#[cfg(unix)]
#[test]
fn repeated_queries_do_not_leak_file_descriptors() {
    let temp = TempDir::new("conc-fds");
    shared_directory(&temp);
    let block_set = BlockSet::new(catalog(&temp)).expect("block set");
    let request = SelectRequest::new(
        vec![LabelMatcher::equal("__name__", "up")],
        TimeRange::new(TS, TS + 180 * MINUTE),
    )
    .expect("request");

    // Warm up: the catalog already opened everything.
    let baseline = open_fds();
    for _ in 0..50 {
        let _ = run_query(&block_set, &request);
    }
    let after = open_fds();
    assert!(
        after <= baseline + 2,
        "queries must not accumulate descriptors: {baseline} -> {after}"
    );

    // A cancelled query releases what it held too.
    let token = Cancellation::new();
    let cancellable = BlockSet::with_options(
        catalog(&temp),
        BlockSetOptions {
            cancellation: Some(token.clone()),
            ..BlockSetOptions::default()
        },
    )
    .expect("block set");
    let mut series_set = cancellable.select(&request).expect("select");
    let _ = series_set.next().expect("series");
    token.cancel();
    let _ = series_set.next();
    drop(series_set);
    assert_eq!(cancellable.active_queries(), 0);
    assert!(open_fds() <= baseline + 2);
}

/// Number of open file descriptors of this process.
#[cfg(unix)]
fn open_fds() -> usize {
    std::fs::read_dir("/dev/fd")
        .map(|entries| entries.count())
        .unwrap_or(0)
}
