//! Block discovery, validation, de-duplication and compaction resolution.

mod support;

use support::{BlockSpec, SeriesSpec, TempDir, MINUTE, TS};
use tsdb_blockset::catalog::{CatalogOptions, IgnoreReason};
use tsdb_blockset::{BlockCatalog, Error};

/// Reads a written block straight through `tsdb-reader`, to prove the fixture
/// writer produces genuine blocks before any test relies on it.
#[test]
fn writer_round_trips_through_the_reader() {
    let temp = TempDir::new("writer");
    let spec = BlockSpec::new("01WRITER000000000000000001", TS, TS + 5 * MINUTE).series(
        SeriesSpec::metric(
            "up",
            &[
                (TS, 1.0),
                (TS + MINUTE, 0.0),
                (TS + 2 * MINUTE, 1.0),
                (TS + 3 * MINUTE, 1.0),
            ],
        ),
    );
    let dir = support::write_block(temp.path(), &spec);

    let reader =
        tsdb_reader::BlockReader::open(&dir, tsdb_reader::ReaderOptions::default()).expect("open");
    assert_eq!(reader.block_id(), "01WRITER000000000000000001");
    assert_eq!(reader.meta().min_time, TS);
    assert_eq!(reader.meta().max_time, TS + 5 * MINUTE);

    let series: Vec<_> = reader
        .series(0)
        .collect::<Result<Vec<_>, _>>()
        .expect("read series");
    assert_eq!(series.len(), 1);
    assert_eq!(series[0].metric_name(), Some("up"));
    // 4 samples with a chunk size of 3 => 2 chunks.
    assert_eq!(series[0].chunks.len(), 2);
    // Chunks must be strictly increasing in time, as the index reader enforces.
    assert!(series[0].chunks[0].max_time < series[0].chunks[1].min_time);

    let mut iter = reader.samples(tsdb_reader::TimeRange::all());
    let mut samples = Vec::new();
    while let Some(sample) = iter.next_sample().expect("sample") {
        let value = match sample.value {
            tsdb_reader::SampleValue::Float(v) => v,
            other => panic!("expected a float sample, got {other:?}"),
        };
        samples.push((sample.timestamp, value));
    }
    assert_eq!(
        samples,
        vec![
            (TS, 1.0),
            (TS + MINUTE, 0.0),
            (TS + 2 * MINUTE, 1.0),
            (TS + 3 * MINUTE, 1.0)
        ]
    );
}

/// The XOR encoder has five timestamp-delta widths and a value-window reuse
/// path; a decode round trip is the cheapest way to prove all of them.
#[test]
fn writer_encodes_irregular_timestamps_and_values() {
    let temp = TempDir::new("writer-irregular");
    let stale = f64::from_bits(0x7ff0_0000_0000_0002);
    let next_float = 1.0 + f64::EPSILON;
    let samples = [
        (TS, 1.0),
        (TS + 1_000, 2.0),
        (TS + 2_000, 2.0),
        (TS + 5_000, 3.5),
        (TS + 30_000, next_float),
        (TS + 200_000, stale),
        (TS + 1_200_000, -0.0),
        (TS + 1_200_001, f64::INFINITY),
    ];
    let spec = BlockSpec::new("01IRREGULAR000000000000001", TS, TS + 2_000_000)
        .chunk_size(samples.len())
        .series(SeriesSpec::metric("irregular", &samples));
    let dir = support::write_block(temp.path(), &spec);

    let reader =
        tsdb_reader::BlockReader::open(&dir, tsdb_reader::ReaderOptions::default()).expect("open");
    let mut iter = reader.samples(tsdb_reader::TimeRange::all());
    let mut got = Vec::new();
    while let Some(sample) = iter.next_sample().expect("decode") {
        match sample.value {
            tsdb_reader::SampleValue::Float(value) => got.push((sample.timestamp, value.to_bits())),
            other => panic!("expected a float sample, got {other:?}"),
        }
    }
    let want: Vec<_> = samples.iter().map(|(t, v)| (*t, v.to_bits())).collect();
    assert_eq!(got, want, "values must survive bit for bit");
}

#[test]
fn writer_emits_tombstones_that_the_reader_applies() {
    let temp = TempDir::new("writer-tombstones");
    let samples = [
        (TS, 1.0),
        (TS + MINUTE, 2.0),
        (TS + 2 * MINUTE, 3.0),
        (TS + 3 * MINUTE, 4.0),
    ];
    let spec = BlockSpec::new("01TOMBSTONES00000000000001", TS, TS + 4 * MINUTE)
        .chunk_size(samples.len())
        .series(SeriesSpec::metric("deleted", &samples))
        .tombstone(0, TS + MINUTE, TS + MINUTE);
    let dir = support::write_block(temp.path(), &spec);

    let reader =
        tsdb_reader::BlockReader::open(&dir, tsdb_reader::ReaderOptions::default()).expect("open");
    assert_eq!(reader.tombstones().total(), 1);
    let mut iter = reader.samples(tsdb_reader::TimeRange::all());
    let mut timestamps = Vec::new();
    while let Some(sample) = iter.next_sample().expect("decode") {
        timestamps.push(sample.timestamp);
    }
    assert_eq!(
        timestamps,
        vec![TS, TS + 2 * MINUTE, TS + 3 * MINUTE],
        "the tombstoned sample must be filtered by the reader"
    );
}

#[test]
fn discovers_valid_blocks_in_time_order() {
    let temp = TempDir::new("discover");
    support::write_block(
        temp.path(),
        &BlockSpec::new(
            "01BBBBBBBBBBBBBBBBBBBBBBB",
            TS + 60 * MINUTE,
            TS + 120 * MINUTE,
        )
        .series(SeriesSpec::metric("up", &[(TS + 60 * MINUTE, 1.0)])),
    );
    support::write_block(
        temp.path(),
        &BlockSpec::new("01AAAAAAAAAAAAAAAAAAAAAAA", TS, TS + 60 * MINUTE)
            .series(SeriesSpec::metric("up", &[(TS, 1.0)])),
    );

    let catalog = BlockCatalog::open_default(temp.path()).expect("catalog");
    let ids: Vec<_> = catalog.blocks().iter().map(|b| b.id()).collect();
    assert_eq!(
        ids,
        vec!["01AAAAAAAAAAAAAAAAAAAAAAA", "01BBBBBBBBBBBBBBBBBBBBBBB"],
        "blocks are sorted by min_time, not by directory name"
    );
    assert_eq!(catalog.len(), 2);
    assert!(!catalog.is_empty());
    assert!(catalog.ignored().is_empty(), "{:?}", catalog.ignored());
    assert!(catalog.conflicts().is_empty());
    assert!(catalog.total_bytes() > 0);
    assert_eq!(catalog.root(), temp.path());
    assert_eq!(catalog.options().max_blocks, None);
    assert!(catalog.find("01AAAAAAAAAAAAAAAAAAAAAAA").is_some());
    assert!(catalog.find("missing").is_none());
}

#[test]
fn non_block_directories_are_recorded_not_fatal() {
    let temp = TempDir::new("ignored");
    support::write_block(
        temp.path(),
        &BlockSpec::new("01VALID0000000000000000001", TS, TS + MINUTE)
            .series(SeriesSpec::metric("up", &[(TS, 1.0)])),
    );
    // A `wal/`-like directory and a stray file, as a Prometheus data dir has.
    std::fs::create_dir_all(temp.path().join("wal")).unwrap();
    std::fs::write(temp.path().join("lock"), b"x").unwrap();

    let catalog = BlockCatalog::open_default(temp.path()).expect("catalog");
    assert_eq!(catalog.len(), 1);
    let ignored: Vec<_> = catalog
        .ignored()
        .iter()
        .map(|i| (i.path.file_name().unwrap().to_str().unwrap(), &i.reason))
        .collect();
    assert_eq!(
        ignored.len(),
        1,
        "only the directory is reported: {ignored:?}"
    );
    assert_eq!(ignored[0].0, "wal");
    assert_eq!(ignored[0].1, &IgnoreReason::NotABlockDirectory);
    assert!(catalog.ignored()[0].to_string().contains("wal"));
}

#[test]
fn broken_metadata_and_missing_files_are_reported() {
    let temp = TempDir::new("broken");
    support::write_block(
        temp.path(),
        &BlockSpec::new("01BROKENMETA00000000000001", TS, TS + MINUTE).with_broken_meta(),
    );
    support::write_block(
        temp.path(),
        &BlockSpec::new("01MISSINGINDEX000000000001", TS, TS + MINUTE).without_meta(),
    );
    support::write_block(
        temp.path(),
        &BlockSpec::new("01CORRUPTINDEX000000000001", TS, TS + MINUTE).corrupt_index(),
    );
    support::write_block(
        temp.path(),
        &BlockSpec::new("01GOODBLOCK0000000000000001", TS, TS + MINUTE)
            .series(SeriesSpec::metric("up", &[(TS, 1.0)])),
    );

    let catalog = BlockCatalog::open_default(temp.path()).expect("catalog");
    assert_eq!(catalog.len(), 1, "only the good block is queryable");

    let reasons: Vec<(&str, String)> = catalog
        .ignored()
        .iter()
        .map(|i| {
            (
                i.path.file_name().unwrap().to_str().unwrap(),
                i.reason.to_string(),
            )
        })
        .collect();

    let by_name = |name: &str| {
        reasons
            .iter()
            .find(|(dir, _)| *dir == name)
            .map(|(_, reason)| reason.clone())
            .unwrap_or_else(|| panic!("{name} not reported: {reasons:?}"))
    };

    assert!(by_name("01BROKENMETA00000000000001").contains("invalid meta.json"));
    // The writer skips meta.json but keeps index + chunks, so this is an
    // incomplete block rather than an unrelated directory.
    assert!(by_name("01MISSINGINDEX000000000001").contains("meta.json"));
    assert!(by_name("01CORRUPTINDEX000000000001").contains("cannot open block"));
}

#[test]
fn duplicate_ulids_keep_the_first_directory() {
    let temp = TempDir::new("duplicate");
    support::write_block(
        temp.path(),
        &BlockSpec::new("01SAMEBLOCK0000000000000001", TS, TS + MINUTE)
            .dir_name("a-first")
            .series(SeriesSpec::metric("up", &[(TS, 1.0)])),
    );
    support::write_block(
        temp.path(),
        &BlockSpec::new("01SAMEBLOCK0000000000000001", TS, TS + MINUTE)
            .dir_name("b-second")
            .series(SeriesSpec::metric("up", &[(TS, 1.0)])),
    );

    let catalog = BlockCatalog::open_default(temp.path()).expect("catalog");
    assert_eq!(catalog.len(), 1);
    assert_eq!(catalog.blocks()[0].path(), temp.path().join("a-first"));
    assert_eq!(catalog.ignored().len(), 1);
    assert!(matches!(
        catalog.ignored()[0].reason,
        IgnoreReason::DuplicateId { .. }
    ));
}

#[test]
fn compaction_parent_is_replaced_by_its_child() {
    let temp = TempDir::new("compaction");
    // Parent covers [0, 120m); child covers the same range at level 1.
    support::write_block(
        temp.path(),
        &BlockSpec::new("01PARENT000000000000000001", TS, TS + 120 * MINUTE)
            .series(SeriesSpec::metric("up", &[(TS, 1.0)])),
    );
    support::write_block(
        temp.path(),
        &BlockSpec::new("01CHILD0000000000000000001", TS, TS + 120 * MINUTE)
            .level(1)
            .parent("01PARENT000000000000000001", TS, TS + 120 * MINUTE)
            .series(SeriesSpec::metric("up", &[(TS, 1.0)])),
    );

    let catalog = BlockCatalog::open_default(temp.path()).expect("catalog");
    assert_eq!(catalog.len(), 1);
    assert_eq!(catalog.blocks()[0].id(), "01CHILD0000000000000000001");
    assert_eq!(catalog.superseded().len(), 1);
    let record = &catalog.superseded()[0];
    assert_eq!(record.parent, "01PARENT000000000000000001");
    assert_eq!(record.child, "01CHILD0000000000000000001");
    assert_eq!(record.lineage.as_str(), "parent");
    // With the parent gone there is nothing left to conflict.
    assert!(catalog.conflicts().is_empty());
}

#[test]
fn a_child_that_does_not_cover_its_parent_does_not_replace_it() {
    let temp = TempDir::new("narrow-child");
    support::write_block(
        temp.path(),
        &BlockSpec::new("01PARENT000000000000000001", TS, TS + 120 * MINUTE)
            .series(SeriesSpec::metric("up", &[(TS, 1.0)])),
    );
    // Child only covers the first half: dropping the parent would lose data.
    support::write_block(
        temp.path(),
        &BlockSpec::new("01CHILD0000000000000000001", TS, TS + 60 * MINUTE)
            .level(1)
            .parent("01PARENT000000000000000001", TS, TS + 60 * MINUTE)
            .series(SeriesSpec::metric("up", &[(TS, 1.0)])),
    );

    let catalog = BlockCatalog::open_default(temp.path()).expect("catalog");
    assert_eq!(catalog.len(), 2, "the parent must stay queryable");
    assert!(catalog.superseded().is_empty());
    // And the overlap is now explicit rather than silently resolved.
    assert_eq!(catalog.conflicts().len(), 1);
}

#[test]
fn compaction_is_transitive() {
    let temp = TempDir::new("transitive");
    // A -> B -> C. C declares only B, but must still replace A.
    support::write_block(
        temp.path(),
        &BlockSpec::new("01AAA000000000000000000001", TS, TS + 60 * MINUTE)
            .series(SeriesSpec::metric("up", &[(TS, 1.0)])),
    );
    support::write_block(
        temp.path(),
        &BlockSpec::new("01BBB000000000000000000001", TS, TS + 120 * MINUTE)
            .level(1)
            .parent("01AAA000000000000000000001", TS, TS + 60 * MINUTE)
            .series(SeriesSpec::metric("up", &[(TS, 1.0)])),
    );
    support::write_block(
        temp.path(),
        &BlockSpec::new("01CCC000000000000000000001", TS, TS + 240 * MINUTE)
            .level(2)
            .parent("01BBB000000000000000000001", TS, TS + 120 * MINUTE)
            .series(SeriesSpec::metric("up", &[(TS, 1.0)])),
    );

    let catalog = BlockCatalog::open_default(temp.path()).expect("catalog");
    assert_eq!(catalog.len(), 1, "only the transitive root stays queryable");
    assert_eq!(catalog.blocks()[0].id(), "01CCC000000000000000000001");
    let parents: Vec<_> = catalog
        .superseded()
        .iter()
        .map(|s| s.parent.as_str())
        .collect();
    assert!(
        parents.contains(&"01AAA000000000000000000001"),
        "{parents:?}"
    );
    assert!(
        parents.contains(&"01BBB000000000000000000001"),
        "{parents:?}"
    );
}

#[test]
fn resolve_compaction_can_be_disabled() {
    let temp = TempDir::new("no-resolution");
    support::write_block(
        temp.path(),
        &BlockSpec::new("01PARENT000000000000000001", TS, TS + 60 * MINUTE)
            .series(SeriesSpec::metric("up", &[(TS, 1.0)])),
    );
    support::write_block(
        temp.path(),
        &BlockSpec::new("01CHILD0000000000000000001", TS, TS + 60 * MINUTE)
            .level(1)
            .parent("01PARENT000000000000000001", TS, TS + 60 * MINUTE)
            .series(SeriesSpec::metric("up", &[(TS, 1.0)])),
    );

    let options = CatalogOptions {
        resolve_compaction: false,
        ..CatalogOptions::default()
    };
    let catalog = BlockCatalog::open(temp.path(), options).expect("catalog");
    assert_eq!(catalog.len(), 2);
    assert!(catalog.superseded().is_empty());
    assert_eq!(catalog.conflicts().len(), 1);
}

#[test]
fn a_single_block_directory_can_be_the_root() {
    let temp = TempDir::new("single");
    let dir = support::write_block(
        temp.path(),
        &BlockSpec::new("01ONLYBLOCK0000000000000001", TS, TS + MINUTE)
            .series(SeriesSpec::metric("up", &[(TS, 1.0)])),
    );

    let catalog = BlockCatalog::open_default(&dir).expect("catalog");
    assert_eq!(catalog.len(), 1);
    assert_eq!(catalog.blocks()[0].id(), "01ONLYBLOCK0000000000000001");
}

#[test]
fn refresh_picks_up_and_drops_blocks() {
    let temp = TempDir::new("refresh");
    support::write_block(
        temp.path(),
        &BlockSpec::new("01FIRST0000000000000000001", TS, TS + MINUTE)
            .series(SeriesSpec::metric("up", &[(TS, 1.0)])),
    );
    let mut catalog = BlockCatalog::open_default(temp.path()).expect("catalog");
    assert_eq!(catalog.len(), 1);

    let second = support::write_block(
        temp.path(),
        &BlockSpec::new("01SECOND000000000000000001", TS + MINUTE, TS + 2 * MINUTE)
            .series(SeriesSpec::metric("up", &[(TS + MINUTE, 1.0)])),
    );
    catalog.refresh().expect("refresh");
    assert_eq!(catalog.len(), 2);

    std::fs::remove_dir_all(&second).expect("remove block");
    catalog.refresh().expect("refresh");
    assert_eq!(catalog.len(), 1);
    assert_eq!(catalog.blocks()[0].id(), "01FIRST0000000000000000001");
}

#[test]
fn max_blocks_is_enforced_before_any_query() {
    let temp = TempDir::new("limit");
    for index in 0..3 {
        support::write_block(
            temp.path(),
            &BlockSpec::new(
                &format!("01LIMIT{index:019}"),
                TS + index * MINUTE,
                TS + (index + 1) * MINUTE,
            )
            .series(SeriesSpec::metric("up", &[(TS + index * MINUTE, 1.0)])),
        );
    }
    let options = CatalogOptions {
        max_blocks: Some(2),
        ..CatalogOptions::default()
    };
    let error = BlockCatalog::open(temp.path(), options).expect_err("limit must trip");
    assert!(matches!(error, Error::TooManyBlocks { found: 3, limit: 2 }));
    assert!(error.is_limit());
}

#[test]
fn a_missing_root_is_reported() {
    let error = BlockCatalog::open_default(std::path::Path::new("/nonexistent/tsdb-blockset"))
        .expect_err("missing root");
    assert!(matches!(error, Error::MissingDataDir(_)));
    assert!(error.to_string().contains("tsdb-blockset"));
}

#[test]
fn empty_blocks_are_warned_about() {
    let temp = TempDir::new("empty-block");
    support::write_block(
        temp.path(),
        &BlockSpec::new("01EMPTY0000000000000000001", TS, TS),
    );
    let catalog = BlockCatalog::open_default(temp.path()).expect("catalog");
    assert_eq!(catalog.len(), 1);
    assert!(catalog.blocks()[0].is_empty_block());
    assert!(
        catalog
            .warnings()
            .iter()
            .any(|w| w.contains("empty time range")),
        "{:?}",
        catalog.warnings()
    );
}

#[test]
fn the_prometheus_fixture_block_is_readable() {
    let catalog = BlockCatalog::open_default(&support::prom_fixture_block()).expect("catalog");
    assert_eq!(catalog.len(), 1);
    let block = &catalog.blocks()[0];
    assert_eq!(block.id(), "01M70C8VV61N5H5VWXB17HQQ1S");
    assert_eq!(block.min_time(), 1_700_000_000_000);
    assert_eq!(block.max_time(), 1_700_000_900_000);
    assert_eq!(block.series_count_hint(), 4);
    assert_eq!(block.sample_count_hint(), 160);
    // Written as v1 index by the Prometheus fixture generator.
    assert!((1..=3).contains(&block.index_version()));
    assert!(block.info().tombstones_bytes > 0);
}
