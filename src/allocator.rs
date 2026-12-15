//! Public wire types for the allocator.stats service method.
pub use eva_common::common_payloads::{AllocatorSnapshot as Snapshot, AllocatorStat as Stat};

#[cfg(feature = "mimalloc")]
mod mimalloc;

#[cfg(feature = "mimalloc")]
pub(crate) use mimalloc::snapshot;
