use eva_common::services::ServiceInfo;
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
        let reply: serde_json::Value = eva_common::payload::unpack(&data).unwrap();
        assert_eq!(reply["kind"], "mimalloc");
        let stats = reply["stats"].as_object().unwrap();
        for name in ["peak_committed", "peak_reserved"] {
            assert!(stats[name].as_u64().unwrap() > 0);
        }
        assert!(stats.values().all(serde_json::Value::is_u64));
    }
}
