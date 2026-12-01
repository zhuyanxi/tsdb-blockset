//! File-descriptor stability, in its own test binary.
//!
//! `/dev/fd` is process-wide, so a test that counts descriptors cannot share a
//! binary with tests that open blocks concurrently: they would show up in the
//! count and make the result depend on thread scheduling. Cargo runs each test
//! binary as a separate process, so keeping this test alone here makes the
//! measurement meaningful.
#![cfg(unix)]

mod support;

use support::{BlockSpec, SeriesSpec, TempDir, MINUTE, TS};
use tsdb_blockset::{
    BlockCatalog, BlockSet, BlockSetOptions, Cancellation, SelectRequest, TimeRange,
};

fn build_directory(temp: &TempDir) {
    for index in 0..3 {
        let start = TS + index as i64 * 60 * MINUTE;
        let mut spec = BlockSpec::new(&format!("01FDTEST{index:019}"), start, start + 60 * MINUTE);
        for series in 0..5 {
            spec.push_series(SeriesSpec::new(
                &[("__name__", "up"), ("instance", &format!("i{series}"))],
                &[(start, series as f64), (start + 30 * MINUTE, 1.0)],
            ));
        }
        support::write_block(temp.path(), &spec);
    }
}

fn open_fds() -> usize {
    std::fs::read_dir("/dev/fd")
        .map(|entries| entries.count())
        .unwrap_or(0)
}

#[test]
fn queries_do_not_accumulate_file_descriptors() {
    let temp = TempDir::new("fd-stability");
    build_directory(&temp);
    let block_set = BlockSet::new(BlockCatalog::open_default(temp.path()).expect("catalog"))
        .expect("block set");
    let request = SelectRequest::new(vec![], TimeRange::new(TS, TS + 180 * MINUTE)).expect("req");

    let run = |block_set: &BlockSet| {
        let mut series_set = block_set.select(&request).expect("select");
        while let Some(series) = series_set.next().expect("series") {
            let mut stream = series_set.samples(&series);
            while stream.next_sample().expect("sample").is_some() {}
        }
    };

    // Warm up first: the catalogue already mapped everything, so a stable count
    // afterwards means the query path itself does not open files.
    run(&block_set);
    let baseline = open_fds();
    for _ in 0..50 {
        run(&block_set);
    }
    let after = open_fds();
    assert!(
        after <= baseline + 2,
        "50 queries must not accumulate descriptors: {baseline} -> {after}"
    );
    assert_eq!(block_set.active_queries(), 0);
}

#[test]
fn a_cancelled_query_releases_what_it_held() {
    let temp = TempDir::new("fd-cancel");
    build_directory(&temp);
    let request = SelectRequest::new(vec![], TimeRange::new(TS, TS + 180 * MINUTE)).expect("req");

    let baseline = {
        let warm = BlockSet::new(BlockCatalog::open_default(temp.path()).expect("catalog"))
            .expect("block set");
        let mut series_set = warm.select(&request).expect("select");
        while series_set.next().expect("series").is_some() {}
        drop(series_set);
        drop(warm);
        open_fds()
    };

    let token = Cancellation::new();
    let block_set = BlockSet::with_options(
        BlockCatalog::open_default(temp.path()).expect("catalog"),
        BlockSetOptions {
            cancellation: Some(token.clone()),
            ..BlockSetOptions::default()
        },
    )
    .expect("block set");

    let mut series_set = block_set.select(&request).expect("select");
    let series = series_set.next().expect("series").expect("series");
    let mut stream = series_set.samples(&series);
    assert!(stream.next_sample().expect("sample").is_some());

    token.cancel();
    assert!(stream.next_sample().is_err());
    drop(stream);
    assert!(series_set.next().is_err());
    drop(series_set);

    assert_eq!(block_set.active_queries(), 0, "the query slot is released");
    assert!(
        open_fds() <= baseline + 2,
        "a cancelled query must not leave descriptors behind"
    );
}
