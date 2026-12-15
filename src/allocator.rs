//! Public wire types for the allocator.stats service method.
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Allocator snapshot with byte counters. Unsupported metrics are omitted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Snapshot {
    pub kind: String,
    pub stats: BTreeMap<Stat, u64>,
}

/// Allocator metrics use snake_case both on the wire and in text.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    strum::Display,
    strum::EnumString,
    strum::AsRefStr,
    strum::IntoStaticStr,
)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum Stat {
    Allocated,
    Committed,
    PeakCommitted,
    Reserved,
    PeakReserved,
}

#[cfg(feature = "mimalloc")]
mod mimalloc;

#[cfg(feature = "mimalloc")]
pub(crate) use mimalloc::snapshot;
