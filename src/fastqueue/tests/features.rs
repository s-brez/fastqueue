#[test]
fn backend_feature_contract() {
    #[cfg(feature = "overwrite_permitted")]
    let expected = fastqueue::CopyBackendKind::OverwritePermitted;
    #[cfg(feature = "no_overwrite")]
    let expected = fastqueue::CopyBackendKind::NoOverwrite;
    assert_eq!(fastqueue::copy_backend_kind(), expected);
}
