use super::*;

#[test]
fn endpoint_uses_verified_https_and_loopback_only_http() {
    let mut profile = ConnectionProfile::new("local", EngineKind::Kubernetes);
    assert_eq!(
        endpoint(&profile).unwrap().as_str(),
        "https://127.0.0.1:6443/"
    );
    assert!(profile.read_only);
    profile.tls_mode = TlsMode::Disable;
    for host in [
        "localhost:80",
        "outside.invalid",
        "localhost.invalid",
        "a@localhost",
        "https://localhost",
        "localhost/path",
    ] {
        profile.host = host.into();
        assert!(endpoint(&profile).is_err());
    }
    for host in ["localhost", "127.0.0.1", "[::1]"] {
        profile.host = host.into();
        assert_eq!(endpoint(&profile).unwrap().scheme(), "http");
    }
    profile.uri = Some("http://localhost/override".into());
    assert!(endpoint(&profile).is_err());
}

#[test]
fn invalid_scope_is_rejected() {
    let mut profile = ConnectionProfile::new("local", EngineKind::Kubernetes);
    for scope in ["../admin", "-dev", "two words", "other?x=1"] {
        profile.database = scope.into();
        assert!(endpoint(&profile).is_err());
    }
}
