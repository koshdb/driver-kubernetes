//! Kubernetes sessions for the Kosh driver protocol.
use anyhow::{Result, ensure};
use database_domain::{ConnectionProfile, EngineKind};
pub use database_drivers::{DatabaseSession, session_manager};
use std::sync::Arc;

mod service_driver;

/// Reject unrelated profiles before opening any sockets.
pub async fn open(profile: &ConnectionProfile) -> Result<Arc<dyn DatabaseSession>> {
    ensure!(
        profile.engine == EngineKind::Kubernetes,
        "Expected a Kubernetes profile"
    );
    session_manager::ensure_tls_crypto_provider();
    Ok(Arc::new(
        service_driver::ServiceSession::connect(profile).await?,
    ))
}
