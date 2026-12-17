#[test]
fn atomic_u64_lock_free() {
    const {
        assert!(cfg!(target_has_atomic = "64"));
    }
}

#[cfg(feature = "overwrite_permitted")]
#[test]
fn atomic_u32_lock_free_required() {
    const {
        assert!(cfg!(target_has_atomic = "32"));
    }
}
