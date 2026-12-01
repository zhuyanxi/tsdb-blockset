//! Contract compatibility: the guarantees `tsdb-promql` will rely on.
//!
//! These tests are about *shape*, not behaviour: the crate must keep exposing
//! exactly the reader's matcher and time types, must stay free of query-engine
//! dependencies, and its iterators must remain usable as trait objects.

mod support;

use support::{BlockSpec, SeriesSpec, TempDir, MINUTE, TS};
use tsdb_blockset::{
    BlockCatalog, BlockSet, LabelMatcher, MatchType, SampleIterator, SelectRequest, SeriesSet,
    TimeRange,
};

#[test]
fn the_matcher_and_time_types_are_the_readers() {
    // These assignments only compile when the types are literally the same, which
    // is what keeps matcher and [start, end) semantics from drifting.
    fn same_range(range: tsdb_reader::TimeRange) -> tsdb_blockset::TimeRange {
        range
    }
    fn same_matcher(matcher: tsdb_reader::LabelMatcher) -> tsdb_blockset::LabelMatcher {
        matcher
    }
    fn same_match_type(kind: tsdb_reader::MatchType) -> MatchType {
        kind
    }

    let range = same_range(TimeRange::new(1, 2));
    assert!(!range.is_empty());
    let matcher = same_matcher(LabelMatcher::equal("job", "api"));
    assert_eq!(matcher.value, "api");
    assert_eq!(same_match_type(MatchType::Regex), MatchType::Regex);
}

#[test]
fn the_crate_has_no_query_engine_dependencies() {
    let manifest = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml"))
        .expect("read Cargo.toml");
    let mut section = "";
    let mut dependencies = Vec::new();
    for line in manifest.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with('[') {
            section = trimmed;
            continue;
        }
        if section == "[dependencies]" && !trimmed.is_empty() && !trimmed.starts_with('#') {
            if let Some((name, _)) = trimmed.split_once('=') {
                dependencies.push(name.trim().to_string());
            }
        }
    }
    dependencies.sort();
    assert_eq!(
        dependencies,
        vec!["thiserror".to_string(), "tsdb-reader".to_string()],
        "the public API must not pull in Arrow, DataFusion or promql-rs"
    );
}

#[test]
fn the_iterators_are_object_safe() {
    let temp = TempDir::new("compat-object");
    support::write_block(
        temp.path(),
        &BlockSpec::new("01OBJECTSAFE00000000000001", TS, TS + 2 * MINUTE)
            .series(SeriesSpec::metric("up", &[(TS, 1.0), (TS + MINUTE, 2.0)])),
    );
    let block_set = BlockSet::new(BlockCatalog::open_default(temp.path()).expect("catalog"))
        .expect("block set");
    let request = SelectRequest::metric("up", TimeRange::new(TS, TS + 2 * MINUTE)).expect("req");

    // An execution engine will hold these behind a dyn pointer.
    let mut series_set = block_set.select(&request).expect("select");
    let dynamic: &mut dyn SeriesSet = &mut series_set;
    let series = dynamic.next().expect("series").expect("one series");

    let mut stream = series_set.samples(&series);
    let dynamic: &mut dyn SampleIterator = &mut stream;
    let first = dynamic.next_sample().expect("sample").expect("sample");
    assert_eq!(first.timestamp, TS);
}

#[test]
fn errors_are_std_errors_and_thread_safe() {
    fn assert_error<E: std::error::Error + Send + Sync + 'static>() {}
    assert_error::<tsdb_blockset::Error>();

    let error = tsdb_blockset::Error::TooManySeries { limit: 1 };
    let boxed: Box<dyn std::error::Error + Send + Sync> = Box::new(error);
    assert!(boxed.to_string().contains('1'));
}

#[test]
fn an_empty_request_means_everything() {
    let request = SelectRequest::default();
    assert!(request.matchers.is_empty());
    assert!(!request.time_range.is_empty(), "default range is unbounded");
    assert!(request.time_range.contains(0));
    assert!(request.time_range.contains(i64::MAX - 1));
}

/// The postings plan must agree with the matcher semantics for every operator.
///
/// Both sides use the same `LabelMatcher`, so this is not a tautology: the risk is
/// that the index-level plan (`=~".+"`, `!~".*"`, missing labels) selects a
/// different set than a per-value evaluation would.
#[test]
fn matcher_semantics_match_the_reader_for_every_operator() {
    let temp = TempDir::new("compat-matchers");
    let series = [
        ("api", Some("a")),
        ("api2", Some("a")),
        ("web", Some("b")),
        ("", Some("c")), // no `job` label at all
    ];
    let mut spec = BlockSpec::new("01MATRIX000000000000000001", TS, TS + MINUTE);
    for (job, instance) in series {
        let mut labels: Vec<(&str, &str)> = vec![("__name__", "up")];
        if !job.is_empty() {
            labels.push(("job", job));
        }
        if let Some(instance) = instance {
            labels.push(("instance", instance));
        }
        spec.push_series(SeriesSpec::new(&labels, &[(TS, 1.0)]));
    }
    support::write_block(temp.path(), &spec);
    let block_set = BlockSet::new(BlockCatalog::open_default(temp.path()).expect("catalog"))
        .expect("block set");

    let matchers = [
        LabelMatcher::equal("job", "api"),
        LabelMatcher::equal("job", "api2"),
        LabelMatcher::not_equal("job", "api"),
        LabelMatcher::equal("job", ""),
        LabelMatcher::not_equal("job", ""),
        LabelMatcher::regex("job", "api|web"),
        LabelMatcher::regex("job", "api"),
        LabelMatcher::not_regex("job", "api|web"),
        LabelMatcher::regex("job", ".*"),
        LabelMatcher::not_regex("job", ".*"),
        LabelMatcher::regex("job", ".+"),
        LabelMatcher::not_regex("job", ".+"),
    ];

    for matcher in matchers {
        let request = SelectRequest::new(vec![matcher.clone()], TimeRange::new(TS, TS + MINUTE))
            .expect("request");
        let mut series_set = block_set.select(&request).expect("select");
        let mut selected = Vec::new();
        while let Some(found) = series_set.next().expect("series") {
            selected.push(found.labels().get("instance").unwrap_or("").to_string());
        }
        selected.sort();

        let mut expected = Vec::new();
        for (job, instance) in series {
            let value = if job.is_empty() { "" } else { job };
            if matcher.matches(value).expect("matcher") {
                expected.push(instance.unwrap_or("").to_string());
            }
        }
        expected.sort();

        assert_eq!(
            selected, expected,
            "matcher {matcher} selected {selected:?}, semantics say {expected:?}"
        );
    }
}

#[test]
fn the_time_range_boundary_is_half_open_end_to_end() {
    let temp = TempDir::new("compat-boundary");
    let samples = [(TS, 1.0), (TS + MINUTE, 2.0), (TS + 2 * MINUTE, 3.0)];
    support::write_block(
        temp.path(),
        &BlockSpec::new("01BOUNDARY0000000000000009", TS, TS + 3 * MINUTE)
            .chunk_size(3)
            .series(SeriesSpec::metric("up", &samples)),
    );
    let block_set = BlockSet::new(BlockCatalog::open_default(temp.path()).expect("catalog"))
        .expect("block set");

    // `[TS, TS+2m)` includes TS and TS+1m but not TS+2m.
    let request = SelectRequest::metric("up", TimeRange::new(TS, TS + 2 * MINUTE)).expect("req");
    let mut series_set = block_set.select(&request).expect("select");
    let series = series_set.next().expect("series").expect("series");
    let mut stream = series_set.samples(&series);
    let mut timestamps = Vec::new();
    while let Some(sample) = stream.next_sample().expect("sample") {
        timestamps.push(sample.timestamp);
    }
    assert_eq!(timestamps, vec![TS, TS + MINUTE]);
}

#[test]
fn a_block_ending_exactly_at_the_query_start_is_not_read() {
    let temp = TempDir::new("compat-adjacent");
    support::write_block(
        temp.path(),
        &BlockSpec::new("01EARLY0000000000000000009", TS, TS + 60 * MINUTE)
            .series(SeriesSpec::metric("up", &[(TS, 1.0)])),
    );
    support::write_block(
        temp.path(),
        &BlockSpec::new(
            "01LATER0000000000000000009",
            TS + 60 * MINUTE,
            TS + 120 * MINUTE,
        )
        .series(SeriesSpec::metric("up", &[(TS + 60 * MINUTE, 2.0)])),
    );
    let block_set = BlockSet::new(BlockCatalog::open_default(temp.path()).expect("catalog"))
        .expect("block set");

    let request = SelectRequest::metric("up", TimeRange::new(TS + 60 * MINUTE, TS + 61 * MINUTE))
        .expect("request");
    let blocks = block_set.matched_blocks(&request).expect("matched");
    assert_eq!(blocks.len(), 1);
    assert_eq!(blocks[0].id(), "01LATER0000000000000000009");

    let mut series_set = block_set.select(&request).expect("select");
    let series = series_set.next().expect("series").expect("series");
    assert_eq!(series.block_count(), 1);
    assert_eq!(series.labels().metric_name(), Some("up"));
}
