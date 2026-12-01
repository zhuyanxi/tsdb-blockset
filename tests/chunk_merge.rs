//! Sample streams: ordering across blocks and chunks, range boundaries,
//! tombstone handling, histogram and stale-marker fidelity, and duplicates.

mod support;

use support::{BlockSpec, SeriesSpec, TempDir, MINUTE, TS};
use tsdb_blockset::{
    BlockCatalog, BlockSet, BlockSetOptions, Cancellation, DuplicatePolicy, LabelMatcher,
    OverlapPolicy, SampleKind, SelectRequest, TimeRange,
};

fn block_set(temp: &TempDir) -> BlockSet {
    let catalog = BlockCatalog::open_default(temp.path()).expect("catalog");
    BlockSet::new(catalog).expect("block set")
}

/// Drains the samples of the single series matched by `request`.
fn samples_of(block_set: &BlockSet, request: &SelectRequest) -> Vec<(i64, f64)> {
    let mut series_set = block_set.select(request).expect("select");
    let series = series_set.next().expect("series").expect("one series");
    let mut stream = series_set.samples(&series);
    let mut out = Vec::new();
    while let Some(sample) = stream.next_sample().expect("sample") {
        match sample.value {
            tsdb_blockset::SampleValue::Float(value) => out.push((sample.timestamp, value)),
            other => panic!("expected a float sample, got {other:?}"),
        }
    }
    out
}

#[test]
fn samples_from_several_blocks_are_merged_in_time_order() {
    let temp = TempDir::new("samples-merge");
    let first = BlockSpec::new("01SAMPLESFIRST000000000001", TS, TS + 3 * MINUTE).series(
        SeriesSpec::metric(
            "up",
            &[(TS, 1.0), (TS + MINUTE, 2.0), (TS + 2 * MINUTE, 3.0)],
        ),
    );
    let second = BlockSpec::new(
        "01SAMPLESSECOND00000000001",
        TS + 3 * MINUTE,
        TS + 6 * MINUTE,
    )
    .series(SeriesSpec::metric(
        "up",
        &[
            (TS + 3 * MINUTE, 4.0),
            (TS + 4 * MINUTE, 5.0),
            (TS + 5 * MINUTE, 6.0),
        ],
    ));
    support::write_block(temp.path(), &first);
    support::write_block(temp.path(), &second);
    let block_set = block_set(&temp);

    let request =
        SelectRequest::metric("up", TimeRange::new(TS, TS + 6 * MINUTE)).expect("request");
    let got = samples_of(&block_set, &request);
    assert_eq!(
        got,
        vec![
            (TS, 1.0),
            (TS + MINUTE, 2.0),
            (TS + 2 * MINUTE, 3.0),
            (TS + 3 * MINUTE, 4.0),
            (TS + 4 * MINUTE, 5.0),
            (TS + 5 * MINUTE, 6.0),
        ]
    );
}

#[test]
fn several_chunks_inside_one_block_are_read_in_order() {
    let temp = TempDir::new("samples-chunks");
    let samples: Vec<(i64, f64)> = (0..5)
        .map(|index| (TS + index * MINUTE, index as f64))
        .collect();
    let spec = BlockSpec::new("01MANYCHUNKS000000000000001", TS, TS + 5 * MINUTE)
        .chunk_size(2)
        .series(SeriesSpec::metric("up", &samples));
    support::write_block(temp.path(), &spec);
    let block_set = block_set(&temp);

    let request =
        SelectRequest::metric("up", TimeRange::new(TS, TS + 5 * MINUTE)).expect("request");
    let got = samples_of(&block_set, &request);
    assert_eq!(got.len(), 5);
    assert!(got.windows(2).all(|pair| pair[0].0 < pair[1].0));

    // Three chunks were decoded (2 + 2 + 1 samples).
    let mut series_set = block_set.select(&request).expect("select");
    let series = series_set.next().expect("series").expect("series");
    assert_eq!(series.chunk_count(), 3);
    let mut stream = series_set.samples(&series);
    while stream.next_sample().expect("sample").is_some() {}
    assert_eq!(stream.stats().chunks_read, 3);
}

#[test]
fn the_range_end_is_exclusive_and_a_partial_chunk_is_filtered_per_sample() {
    let temp = TempDir::new("samples-boundary");
    let samples: Vec<(i64, f64)> = (0..5)
        .map(|index| (TS + index * MINUTE, index as f64))
        .collect();
    let spec = BlockSpec::new("01BOUNDARY0000000000000001", TS, TS + 5 * MINUTE)
        .chunk_size(5)
        .series(SeriesSpec::metric("up", &samples));
    support::write_block(temp.path(), &spec);
    let block_set = block_set(&temp);

    // One chunk covers the whole block, so the boundary is decided per sample.
    let request =
        SelectRequest::metric("up", TimeRange::new(TS + MINUTE, TS + 3 * MINUTE)).expect("req");
    let got = samples_of(&block_set, &request);
    assert_eq!(got, vec![(TS + MINUTE, 1.0), (TS + 2 * MINUTE, 2.0)]);

    // A single millisecond window.
    let request = SelectRequest::metric("up", TimeRange::new(TS + 2 * MINUTE, TS + 2 * MINUTE + 1))
        .expect("req");
    assert_eq!(
        samples_of(&block_set, &request),
        vec![(TS + 2 * MINUTE, 2.0)]
    );
}

#[test]
fn tombstoned_samples_are_dropped_by_the_reader() {
    let temp = TempDir::new("samples-tombstone");
    let samples: Vec<(i64, f64)> = (0..5)
        .map(|index| (TS + index * MINUTE, index as f64))
        .collect();
    let spec = BlockSpec::new("01TOMBSTONES000000000000002", TS, TS + 5 * MINUTE)
        .chunk_size(5)
        .series(SeriesSpec::metric("up", &samples))
        // Closed interval: removes the samples at +1m and +2m.
        .tombstone(0, TS + MINUTE, TS + 2 * MINUTE);
    support::write_block(temp.path(), &spec);
    let block_set = block_set(&temp);

    let request =
        SelectRequest::metric("up", TimeRange::new(TS, TS + 5 * MINUTE)).expect("request");
    let got = samples_of(&block_set, &request);
    assert_eq!(
        got,
        vec![(TS, 0.0), (TS + 3 * MINUTE, 3.0), (TS + 4 * MINUTE, 4.0)]
    );
}

#[test]
fn stale_markers_are_preserved_bit_for_bit() {
    let temp = TempDir::new("samples-stale");
    let stale = f64::from_bits(tsdb_reader::chunkenc::STALE_NAN_BITS);
    let spec = BlockSpec::new("01STALEMARK0000000000000001", TS, TS + 3 * MINUTE)
        .chunk_size(3)
        .series(SeriesSpec::metric(
            "up",
            &[(TS, 1.0), (TS + MINUTE, stale), (TS + 2 * MINUTE, 2.0)],
        ));
    support::write_block(temp.path(), &spec);
    let block_set = block_set(&temp);

    let request =
        SelectRequest::metric("up", TimeRange::new(TS, TS + 3 * MINUTE)).expect("request");
    let mut series_set = block_set.select(&request).expect("select");
    let series = series_set.next().expect("series").expect("series");
    let mut stream = series_set.samples(&series);

    let first = stream.next_sample().expect("sample").expect("sample");
    assert!(!first.is_stale());
    let marker = stream.next_sample().expect("sample").expect("sample");
    assert!(marker.is_stale(), "the stale marker must survive the merge");
    assert_eq!(marker.timestamp, TS + MINUTE);
    let last = stream.next_sample().expect("sample").expect("sample");
    assert_eq!(last.value.as_float(), Some(2.0));
    assert!(stream.next_sample().expect("end").is_none());
}

#[test]
fn integer_and_float_histograms_keep_their_kind_and_precision() {
    // A Prometheus-written block: 20 integer histograms with 2^60-scale counts
    // and 20 float histograms.
    let catalog = BlockCatalog::open_default(&support::prom_fixture_block()).expect("catalog");
    let block_set = BlockSet::new(catalog).expect("block set");

    let request = SelectRequest::new(
        vec![LabelMatcher::equal("__name__", "diff_hist_int")],
        TimeRange::all(),
    )
    .expect("request");
    let mut series_set = block_set.select(&request).expect("select");
    let series = series_set.next().expect("series").expect("series");
    let mut stream = series_set.samples(&series);
    let mut count = 0;
    // True once a count is seen that an f64 cannot represent exactly.
    let mut saw_lossy_count = false;
    let mut saw_stale = false;
    while let Some(sample) = stream.next_sample().expect("sample") {
        match &sample.value {
            tsdb_blockset::SampleValue::IntHistogram(histogram) => {
                if sample.is_stale() {
                    // The chunk ends with a stale marker, encoded as an empty
                    // histogram with a NaN sum.
                    saw_stale = true;
                    assert_eq!(histogram.count, 0);
                } else {
                    assert!(histogram.count >= (1u64 << 60));
                    if histogram.count as f64 as u64 != histogram.count {
                        saw_lossy_count = true;
                    }
                }
            }
            other => panic!("expected an integer histogram, got {other:?}"),
        }
        assert_eq!(sample.value.kind(), SampleKind::IntHistogram);
        count += 1;
    }
    assert_eq!(count, 20);
    assert!(
        saw_stale,
        "the fixture's histogram chunk ends with a stale marker"
    );
    assert!(
        saw_lossy_count,
        "the fixture must contain at least one count that f64 would corrupt"
    );

    let request = SelectRequest::new(
        vec![LabelMatcher::equal("__name__", "diff_hist_float")],
        TimeRange::all(),
    )
    .expect("request");
    let mut series_set = block_set.select(&request).expect("select");
    let series = series_set.next().expect("series").expect("series");
    let mut stream = series_set.samples(&series);
    let mut count = 0;
    while let Some(sample) = stream.next_sample().expect("sample") {
        match &sample.value {
            tsdb_blockset::SampleValue::FloatHistogram(histogram) => {
                assert!(histogram.count >= 100.0, "{histogram:?}");
            }
            other => panic!("expected a float histogram, got {other:?}"),
        }
        count += 1;
    }
    assert_eq!(count, 20);
}

#[test]
fn the_prometheus_fixture_block_applies_its_tombstone() {
    let catalog = BlockCatalog::open_default(&support::prom_fixture_block()).expect("catalog");
    let block_set = BlockSet::new(catalog).expect("block set");

    let request = SelectRequest::new(
        vec![LabelMatcher::equal("__name__", "diff_float_a")],
        TimeRange::all(),
    )
    .expect("request");
    let mut series_set = block_set.select(&request).expect("select");
    let series = series_set.next().expect("series").expect("series");
    let mut stream = series_set.samples(&series);

    let mut timestamps = Vec::new();
    while let Some(sample) = stream.next_sample().expect("sample") {
        timestamps.push(sample.timestamp);
    }
    // 60 samples in the block, 4 of them inside the tombstone [150000, 195000].
    assert_eq!(timestamps.len(), 56);
    assert!(
        !timestamps
            .iter()
            .any(|ts| (1_700_000_150_000..=1_700_000_195_000).contains(ts)),
        "tombstoned timestamps must not be emitted"
    );
    let stats = stream.stats();
    assert!(stats.samples_filtered >= 4, "{stats:?}");
}

#[test]
fn duplicate_timestamps_are_an_error_by_default() {
    let temp = TempDir::new("samples-duplicate");
    for (ulid, value) in [
        ("01DUPLICATE00000000000000A", 1.0),
        ("01DUPLICATE00000000000000B", 2.0),
    ] {
        support::write_block(
            temp.path(),
            &BlockSpec::new(ulid, TS, TS + MINUTE).series(SeriesSpec::metric("up", &[(TS, value)])),
        );
    }
    let catalog = BlockCatalog::open_default(temp.path()).expect("catalog");
    let options = BlockSetOptions {
        overlap: OverlapPolicy::Warn,
        ..BlockSetOptions::default()
    };
    let block_set = BlockSet::with_options(catalog, options).expect("block set");

    let request = SelectRequest::metric("up", TimeRange::new(TS, TS + MINUTE)).expect("request");
    let mut series_set = block_set.select(&request).expect("select");
    let series = series_set.next().expect("series").expect("series");
    assert_eq!(series.block_count(), 2);
    let mut stream = series_set.samples(&series);
    let error = stream
        .next_sample()
        .expect_err("duplicate must be reported");
    assert!(error.to_string().contains("duplicate timestamp"), "{error}");
}

#[test]
fn identical_values_at_the_same_timestamp_are_also_duplicates() {
    let temp = TempDir::new("samples-duplicate-same");
    for ulid in ["01DUPSAME000000000000000A", "01DUPSAME000000000000000B"] {
        support::write_block(
            temp.path(),
            &BlockSpec::new(ulid, TS, TS + MINUTE).series(SeriesSpec::metric("up", &[(TS, 1.0)])),
        );
    }
    let catalog = BlockCatalog::open_default(temp.path()).expect("catalog");
    let options = BlockSetOptions {
        overlap: OverlapPolicy::Warn,
        ..BlockSetOptions::default()
    };
    let block_set = BlockSet::with_options(catalog, options).expect("block set");

    let request = SelectRequest::metric("up", TimeRange::new(TS, TS + MINUTE)).expect("request");
    let mut series_set = block_set.select(&request).expect("select");
    let series = series_set.next().expect("series").expect("series");
    let mut stream = series_set.samples(&series);
    // Two identical samples are still redundant data; the policy decides.
    assert!(stream.next_sample().is_err());
}

#[test]
fn the_duplicate_policy_can_keep_the_first_or_the_last_block() {
    let temp = TempDir::new("samples-keep");
    for (ulid, value) in [
        ("01KEEPFIRST00000000000000A", 1.0),
        ("01KEEPFIRST00000000000000B", 2.0),
    ] {
        support::write_block(
            temp.path(),
            &BlockSpec::new(ulid, TS, TS + MINUTE)
                .series(SeriesSpec::metric("up", &[(TS, value), (TS + 1, value)])),
        );
    }

    for (policy, expected) in [
        (DuplicatePolicy::KeepFirst, 1.0),
        (DuplicatePolicy::KeepLast, 2.0),
    ] {
        let catalog = BlockCatalog::open_default(temp.path()).expect("catalog");
        let options = BlockSetOptions {
            overlap: OverlapPolicy::Warn,
            duplicates: policy,
            ..BlockSetOptions::default()
        };
        let block_set = BlockSet::with_options(catalog, options).expect("block set");
        let request = SelectRequest::metric("up", TimeRange::new(TS, TS + MINUTE)).expect("req");
        let mut series_set = block_set.select(&request).expect("select");
        let series = series_set.next().expect("series").expect("series");
        let mut stream = series_set.samples(&series);

        let first = stream.next_sample().expect("sample").expect("sample");
        assert_eq!(first.value.as_float(), Some(expected), "policy {policy:?}");
        let second = stream.next_sample().expect("sample").expect("sample");
        assert_eq!(second.timestamp, TS + 1);
        assert!(stream.next_sample().expect("end").is_none());
        // One of the two duplicate samples is recorded as dropped.
        assert!(stream.stats().duplicates_dropped >= 1);
    }
}

#[test]
fn cancelling_stops_the_stream() {
    let temp = TempDir::new("samples-cancel");
    let samples: Vec<(i64, f64)> = (0..20)
        .map(|index| (TS + index * MINUTE, index as f64))
        .collect();
    let spec = BlockSpec::new("01CANCELLED0000000000000001", TS, TS + 20 * MINUTE)
        .chunk_size(4)
        .series(SeriesSpec::metric("up", &samples));
    support::write_block(temp.path(), &spec);

    let token = Cancellation::new();
    let catalog = BlockCatalog::open_default(temp.path()).expect("catalog");
    let options = BlockSetOptions {
        cancellation: Some(token.clone()),
        ..BlockSetOptions::default()
    };
    let block_set = BlockSet::with_options(catalog, options).expect("block set");

    let request =
        SelectRequest::metric("up", TimeRange::new(TS, TS + 20 * MINUTE)).expect("request");
    let mut series_set = block_set.select(&request).expect("select");
    let series = series_set.next().expect("series").expect("series");
    let mut stream = series_set.samples(&series);
    assert!(stream.next_sample().expect("first").is_some());

    token.cancel();
    let error = stream.next_sample().expect_err("cancelled");
    assert!(matches!(error, tsdb_blockset::Error::Cancelled), "{error}");
}

#[test]
fn closing_a_stream_releases_its_buffers() {
    let temp = TempDir::new("samples-close");
    let samples: Vec<(i64, f64)> = (0..10)
        .map(|index| (TS + index * MINUTE, index as f64))
        .collect();
    let spec = BlockSpec::new("01CLOSED000000000000000001", TS, TS + 10 * MINUTE)
        .chunk_size(5)
        .series(SeriesSpec::metric("up", &samples));
    support::write_block(temp.path(), &spec);
    let block_set = block_set(&temp);

    let request =
        SelectRequest::metric("up", TimeRange::new(TS, TS + 10 * MINUTE)).expect("request");
    let mut series_set = block_set.select(&request).expect("select");
    let series = series_set.next().expect("series").expect("series");
    let mut stream = series_set.samples(&series);
    assert!(stream.next_sample().expect("sample").is_some());
    stream.close();
    assert!(stream.is_finished());
    assert!(stream.next_sample().expect("after close").is_none());
    assert_eq!(stream.block_count(), 1);
    assert!(format!("{stream:?}").contains("blocks: 1"));
}

#[test]
fn an_absent_series_produces_no_stream_entries() {
    let temp = TempDir::new("samples-absent");
    support::write_block(
        temp.path(),
        &BlockSpec::new("01ABSENT000000000000000001", TS, TS + MINUTE)
            .series(SeriesSpec::metric("up", &[(TS, 1.0)])),
    );
    let block_set = block_set(&temp);
    let request =
        SelectRequest::metric("absent", TimeRange::new(TS, TS + MINUTE)).expect("request");
    let mut series_set = block_set.select(&request).expect("select");
    assert!(series_set.next().expect("series").is_none());
}

#[test]
fn stats_count_chunks_samples_and_filtered_values() {
    let temp = TempDir::new("samples-stats");
    let samples: Vec<(i64, f64)> = (0..6)
        .map(|index| (TS + index * MINUTE, index as f64))
        .collect();
    let spec = BlockSpec::new("01STATS0000000000000000001", TS, TS + 6 * MINUTE)
        .chunk_size(3)
        .series(SeriesSpec::metric("up", &samples));
    support::write_block(temp.path(), &spec);
    let block_set = block_set(&temp);

    // Range covers 4 of the 6 samples but touches both chunks.
    let request =
        SelectRequest::metric("up", TimeRange::new(TS + MINUTE, TS + 5 * MINUTE)).expect("req");
    let mut series_set = block_set.select(&request).expect("select");
    let series = series_set.next().expect("series").expect("series");
    assert_eq!(series.chunk_count(), 2);
    let mut stream = series_set.samples(&series);
    while stream.next_sample().expect("sample").is_some() {}

    let stats = stream.stats();
    assert_eq!(stats.chunks_read, 2);
    assert_eq!(stats.samples_emitted, 4);
    assert_eq!(stats.samples_filtered, 2);
}
