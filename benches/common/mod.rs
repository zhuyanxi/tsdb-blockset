//! Shared harness for the benchmarks.
//!
//! Deliberately dependency-free: timing is measured with `Instant` and reported
//! as throughput, which is enough to answer the questions these benchmarks exist
//! for (how does cost scale with block count, series count and range size).
//! Criterion would add a large dependency tree for confidence intervals nobody
//! reads in CI.

#![allow(dead_code)]

#[path = "../../tests/support/mod.rs"]
pub mod support;

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use support::{BlockSpec, SeriesSpec, TempDir, MINUTE, TS};

/// A generated, on-disk data set.
pub struct Dataset {
    pub temp: TempDir,
    pub blocks: usize,
    pub series_per_block: usize,
    pub samples_per_series: usize,
}

impl Dataset {
    /// Total series across all blocks.
    pub fn total_series(&self) -> usize {
        self.blocks * self.series_per_block
    }

    /// Total samples across all blocks.
    pub fn total_samples(&self) -> usize {
        self.total_series() * self.samples_per_series
    }
}

/// Writes `blocks` adjacent one-hour blocks with `series_per_block` series each.
///
/// Every series carries the same labels across blocks, so the merge has real work
/// to do: each logical series spans every block.
pub fn build(blocks: usize, series_per_block: usize, samples_per_series: usize) -> Dataset {
    let temp = TempDir::new("bench");
    for block in 0..blocks {
        let start = TS + block as i64 * 60 * MINUTE;
        let mut spec = BlockSpec::new(
            &format!("01BENCHBLOCK{block:015}"),
            start,
            start + 60 * MINUTE,
        )
        .chunk_size(8);
        for series in 0..series_per_block {
            let step = 60 * MINUTE / samples_per_series.max(1) as i64;
            let samples: Vec<(i64, f64)> = (0..samples_per_series)
                .map(|sample| (start + sample as i64 * step, sample as f64))
                .collect();
            spec.push_series(SeriesSpec::new(
                &[
                    ("__name__", "http_requests_total"),
                    ("job", "api"),
                    ("instance", &format!("i{series:05}")),
                ],
                &samples,
            ));
        }
        support::write_block(temp.path(), &spec);
    }
    Dataset {
        temp,
        blocks,
        series_per_block,
        samples_per_series,
    }
}

/// Runs `body` `rounds` times and returns the **total** duration.
///
/// The total is kept instead of the average because a single iteration of a hot
/// path (block selection) can be shorter than the platform clock resolution;
/// dividing first would report zero. One warm-up round keeps first-touch page
/// faults out of the measurement.
pub fn measure(rounds: u64, mut body: impl FnMut()) -> Duration {
    body();
    let start = Instant::now();
    for _ in 0..rounds {
        body();
    }
    start.elapsed()
}

/// Prints one result line: per-item latency and throughput.
pub fn report(label: &str, total: Duration, rounds: u64, items_per_round: u64, unit: &str) {
    let seconds = total.as_secs_f64();
    let items = rounds.saturating_mul(items_per_round).max(1);
    let per_item_us = seconds * 1e6 / items as f64;
    let throughput = items as f64 / seconds.max(f64::MIN_POSITIVE);
    println!(
        "{label:<46} {:>9.3} us  {:>14.0} {unit}/s",
        per_item_us, throughput
    );
}

// ---------------------------------------------------------------------------
// Heap accounting
// ---------------------------------------------------------------------------

/// Tracks live and peak Rust heap bytes.
///
/// This is a sharper memory report than RSS for this crate: block data lives in
/// memory mappings, which are not heap, so the numbers below are exactly what the
/// query layer itself allocates. That is what the "O(blocks), not O(series)"
/// claim is about.
pub struct PeakAlloc;

static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

impl PeakAlloc {
    fn grew(by: usize) {
        let live = LIVE.fetch_add(by, Ordering::Relaxed) + by;
        PEAK.fetch_max(live, Ordering::Relaxed);
    }

    fn shrank(by: usize) {
        LIVE.fetch_sub(by, Ordering::Relaxed);
    }
}

// SAFETY: every method forwards to `System` and only adds atomic bookkeeping.
unsafe impl GlobalAlloc for PeakAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let pointer = unsafe { System.alloc(layout) };
        if !pointer.is_null() {
            Self::grew(layout.size());
        }
        pointer
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let pointer = unsafe { System.alloc_zeroed(layout) };
        if !pointer.is_null() {
            Self::grew(layout.size());
        }
        pointer
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        unsafe { System.dealloc(pointer, layout) };
        Self::shrank(layout.size());
    }

    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let moved = unsafe { System.realloc(pointer, layout, new_size) };
        if !moved.is_null() {
            if new_size >= layout.size() {
                Self::grew(new_size - layout.size());
            } else {
                Self::shrank(layout.size() - new_size);
            }
        }
        moved
    }
}

/// Resets the peak watermark to the current live size.
pub fn reset_peak() -> usize {
    let live = LIVE.load(Ordering::Relaxed);
    PEAK.store(live, Ordering::Relaxed);
    live
}

/// Peak heap bytes since the last [`reset_peak`].
pub fn peak_bytes() -> usize {
    PEAK.load(Ordering::Relaxed)
}

/// Prints a heap line.
pub fn report_heap(label: &str, baseline: usize) {
    let peak = peak_bytes();
    println!(
        "{label:<46} {:>9.1} KiB peak heap ({:.1} KiB above baseline)",
        peak as f64 / 1024.0,
        peak.saturating_sub(baseline) as f64 / 1024.0
    );
}

/// Peak resident set size in KiB, when the platform exposes it.
///
/// Linux reports `VmHWM` in `/proc/self/status`; macOS is asked through `ps`,
/// which avoids a platform crate for one number.
pub fn peak_rss_kb() -> Option<u64> {
    if let Ok(status) = std::fs::read_to_string("/proc/self/status") {
        for line in status.lines() {
            if let Some(rest) = line.strip_prefix("VmHWM:") {
                return rest.trim().trim_end_matches(" kB").trim().parse().ok();
            }
        }
    }
    let output = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &std::process::id().to_string()])
        .output()
        .ok()?;
    String::from_utf8(output.stdout).ok()?.trim().parse().ok()
}

/// Prints a memory line.
pub fn report_memory(label: &str) {
    match peak_rss_kb() {
        Some(kb) => println!("{label:<48} {:>10.1} MiB peak RSS", kb as f64 / 1024.0),
        None => println!("{label:<48}      n/a peak RSS (no /proc)"),
    }
}
