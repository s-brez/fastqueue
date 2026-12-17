#[test]
fn backend_feature_contract() {
    assert_eq!(
        fastqueue::copy_backend_kind(),
        fastqueue::CopyBackendKind::OverwritePermitted
    );
}
