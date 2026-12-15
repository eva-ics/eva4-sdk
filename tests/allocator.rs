use eva_common::payload::{pack, unpack};
use eva_common::services::ServiceInfo;
use eva_sdk::allocator::{Snapshot, Stat};
use eva_sdk::service::svc_handle_default_rpc;

#[test]
fn allocator_stats() {
    let info = ServiceInfo::new("test", "1", "test");
    #[cfg(feature = "mimalloc")]
    // SAFETY: allocate and release a probe block through the same allocator.
    unsafe {
        let block = libmimalloc_sys::mi_malloc(4096);
        assert!(!block.is_null());
        libmimalloc_sys::mi_free(block);
    }
    let result = svc_handle_default_rpc("allocator.stats", &info);
    #[cfg(not(feature = "mimalloc"))]
    assert_eq!(
        result.unwrap_err().code(),
        svc_handle_default_rpc("unknown", &info).unwrap_err().code()
    );
    #[cfg(feature = "mimalloc")]
    {
        let data = result.unwrap().unwrap();
        let snapshot: Snapshot = unpack(&data).unwrap();
        assert_eq!(snapshot.kind, "mimalloc");
        assert!(snapshot.stats[&Stat::PeakCommitted] > 0);
        let reply: serde_json::Value = eva_common::payload::unpack(&data).unwrap();
        assert_eq!(reply["kind"], "mimalloc");
        let stats = reply["stats"].as_object().unwrap();
        for name in ["peak_committed", "peak_reserved"] {
            assert!(stats[name].as_u64().unwrap() > 0);
        }
        assert!(stats.values().all(serde_json::Value::is_u64));
    }
}

#[test]
fn snapshot_wire_compatibility() {
    use std::collections::BTreeMap;
    #[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq)]
    struct Wire {
        kind: String,
        stats: BTreeMap<String, u64>,
    }
    let mut wire = Wire {
        kind: "mimalloc".into(),
        stats: BTreeMap::new(),
    };
    for (i, (key, name)) in [
        (Stat::Allocated, "allocated"),
        (Stat::Committed, "committed"),
        (Stat::PeakCommitted, "peak_committed"),
        (Stat::Reserved, "reserved"),
        (Stat::PeakReserved, "peak_reserved"),
    ]
    .into_iter()
    .enumerate()
    {
        assert_eq!(name.parse::<Stat>().unwrap(), key);
        assert_eq!(key.to_string(), name);
        assert_eq!(key.as_ref(), name);
        wire.stats.insert(name.into(), i as u64);
    }
    let snapshot: eva_common::common_payloads::AllocatorSnapshot =
        unpack(&pack(&wire).unwrap()).unwrap();
    let snapshot: Snapshot = snapshot;
    assert_eq!(snapshot.stats[&Stat::PeakReserved], 4);
    assert_eq!(unpack::<Wire>(&pack(&snapshot).unwrap()).unwrap(), wire);
}
