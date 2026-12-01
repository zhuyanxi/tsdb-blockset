//! Minimal end-to-end example: open a data directory, run one matcher query and
//! print every logical series with its sample count.
//!
//! ```sh
//! cargo run --example basic_query -- tests/data/prom-block
//! ```
//!
//! It deliberately uses nothing but the public API of this crate: no PromQL, no
//! Arrow, no DataFusion.

use std::process::ExitCode;

use tsdb_blockset::{BlockCatalog, BlockSet, LabelMatcher, QueryStats, SelectRequest, TimeRange};

fn main() -> ExitCode {
    let root = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "tests/data/prom-block".to_string());
    match run(&root) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::FAILURE
        }
    }
}

fn run(root: &str) -> Result<(), Box<dyn std::error::Error>> {
    let catalog = BlockCatalog::open_default(root.as_ref())?;
    println!(
        "catalog: {} block(s) under {}, {} ignored",
        catalog.len(),
        catalog.root().display(),
        catalog.ignored().len()
    );
    for ignored in catalog.ignored() {
        println!("  skipped: {ignored}");
    }
    for superseded in catalog.superseded() {
        println!(
            "  compacted: {} replaced by {} ({})",
            superseded.parent,
            superseded.child,
            superseded.lineage.as_str()
        );
    }
    if let Some((min, max)) = catalog
        .blocks()
        .iter()
        .map(|b| (b.min_time(), b.max_time()))
        .reduce(|a, b| (a.0.min(b.0), a.1.max(b.1)))
    {
        println!("  data range: [{min}, {max})");
    }

    let block_set = BlockSet::new(catalog)?;

    // Every series in the whole data directory; swap in matchers to narrow it.
    let request = SelectRequest::new(
        vec![LabelMatcher::regex("__name__", ".+")],
        TimeRange::all(),
    )?;

    // Sample-level counters live on the stream (they would otherwise need an
    // atomic update per sample), so they are aggregated here.
    let mut chunks_read = 0u64;
    let mut samples_emitted = 0u64;
    let mut samples_filtered = 0u64;

    let mut series_set = block_set.select(&request)?;
    while let Some(series) = series_set.next()? {
        let mut samples = series_set.samples(&series);
        let mut count = 0u64;
        let mut histograms = 0u64;
        let mut stale = 0u64;
        let mut first = None;
        let mut last = None;
        while let Some(sample) = samples.next_sample()? {
            count += 1;
            if sample.value.histogram_kind().is_some() {
                histograms += 1;
            }
            if sample.is_stale() {
                stale += 1;
            }
            first.get_or_insert(sample.timestamp);
            last = Some(sample.timestamp);
        }
        let stream_stats = samples.stats();
        chunks_read += stream_stats.chunks_read;
        samples_emitted += stream_stats.samples_emitted;
        samples_filtered += stream_stats.samples_filtered;
        println!(
            "{:>6} {:?} samples={} histograms={} stale={} range=[{}, {}] blocks={}",
            series.id(),
            series.labels(),
            count,
            histograms,
            stale,
            first.unwrap_or_default(),
            last.unwrap_or_default(),
            series.block_count(),
        );
    }

    let stats: QueryStats = series_set.stats();
    println!(
        "query: blocks={} opened={} series={} scanned={} chunks={} samples={} filtered={} errors={} in {}ms",
        stats.blocks_selected,
        stats.blocks_opened,
        stats.series_emitted,
        stats.series_scanned,
        chunks_read,
        samples_emitted,
        samples_filtered,
        stats.errors,
        stats.elapsed_ms,
    );
    if !stats.is_complete() {
        eprintln!("warning: the result is incomplete; see the block errors above");
    }
    Ok(())
}
