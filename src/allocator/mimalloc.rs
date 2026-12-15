use super::{Snapshot, Stat};
use eva_common::prelude::*;
use serde::Deserialize;
use std::collections::BTreeMap;
use std::ffi::CStr;

// mimalloc counters are signed and may lag across threads.
#[derive(Deserialize, Default, Clone)]
struct Counter {
    current: i64,
    peak: i64,
    total: i64,
}

#[derive(Deserialize, Clone)]
struct Report {
    committed: Counter,
    reserved: Counter,
    malloc_normal: Counter,
    malloc_huge: Counter,
}

impl Report {
    fn snapshot(self) -> Snapshot {
        let mut stats = BTreeMap::new();
        for (now, peak, counter) in [
            (Stat::Committed, Stat::PeakCommitted, self.committed),
            (Stat::Reserved, Stat::PeakReserved, self.reserved),
        ] {
            if counter.total > 0 {
                if let Ok(value) = u64::try_from(counter.current) {
                    stats.insert(now, value);
                }
                if let Ok(value) = u64::try_from(counter.peak) {
                    stats.insert(peak, value);
                }
            }
        }
        // Disabled counters also appear in the JSON as zeroes. Independent
        // normal and huge peaks cannot be added to obtain a global peak.
        // Huge blocks alone may be counted even without normal tracking.
        if self.malloc_normal.total > 0 {
            let bytes =
                i128::from(self.malloc_normal.current) + i128::from(self.malloc_huge.current);
            if let Ok(value) = u64::try_from(bytes) {
                stats.insert(Stat::Allocated, value);
            }
        }
        Snapshot {
            kind: "mimalloc".into(),
            stats,
        }
    }
}

pub(crate) fn snapshot() -> EResult<Snapshot> {
    // SAFETY: null requests a mimalloc-owned NUL-terminated JSON buffer.
    // Copy before freeing it with the matching allocator, not Rust's global one.
    let bytes = unsafe {
        let buf = libmimalloc_sys::mi_stats_get_json(0, std::ptr::null_mut());
        if buf.is_null() {
            return Err(Error::failed("mimalloc statistics unavailable"));
        }
        let bytes = CStr::from_ptr(buf).to_bytes().to_vec();
        libmimalloc_sys::mi_free(buf.cast());
        bytes
    };
    serde_json::from_slice::<Report>(&bytes)
        .map(Report::snapshot)
        .map_err(Error::invalid_data)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn counters() {
        let mut report = Report {
            committed: Counter {
                current: 64,
                peak: 128,
                total: 192,
            },
            reserved: Counter::default(),
            malloc_normal: Counter::default(),
            malloc_huge: Counter::default(),
        };
        assert!(
            !report
                .clone()
                .snapshot()
                .stats
                .contains_key(&Stat::Allocated)
        );
        report.malloc_huge.total = 42;
        assert!(
            !report
                .clone()
                .snapshot()
                .stats
                .contains_key(&Stat::Allocated)
        );
        report.malloc_normal = Counter {
            current: 7,
            peak: 9,
            total: 10,
        };
        report.malloc_huge = Counter {
            current: 8,
            peak: 10,
            total: 12,
        };
        assert_eq!(
            report.snapshot().stats,
            BTreeMap::from([
                (Stat::Allocated, 15),
                (Stat::Committed, 64),
                (Stat::PeakCommitted, 128)
            ])
        );
    }
}
