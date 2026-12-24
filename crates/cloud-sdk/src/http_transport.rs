//! HTTP trust policy for shipped SDKs and CLIs.
//!
//! HTTPS uses Mozilla roots bundled with `webpki-root-certs`, independently of the
//! host/guest CA store. Root changes ship with dependency updates. System-storage
//! sockets use plaintext HTTP and an empty trust set, so HTTPS fails closed.
//! Configure request policy on these builders; never construct a bare client.

use std::sync::{Arc, Once, OnceLock};

pub(crate) fn ensure_rustls_provider() {
    static INSTALL: Once = Once::new();
    INSTALL.call_once(|| {
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

/// Rustls client configuration using the same bundled Mozilla roots as
/// [`https_builder`], without consulting the host/guest CA store.
pub(crate) fn rustls_client_config() -> Arc<rustls::ClientConfig> {
    static CONFIG: OnceLock<Arc<rustls::ClientConfig>> = OnceLock::new();
    Arc::clone(CONFIG.get_or_init(|| {
        ensure_rustls_provider();
        let mut roots = rustls::RootCertStore::empty();
        for cert in webpki_root_certs::TLS_SERVER_ROOT_CERTS {
            roots
                .add(cert.clone())
                .expect("bundled Mozilla root is a valid X.509 certificate");
        }
        Arc::new(
            rustls::ClientConfig::builder_with_provider(Arc::new(
                rustls::crypto::ring::default_provider(),
            ))
            .with_safe_default_protocol_versions()
            .expect("ring provider supports safe default TLS versions")
            .with_root_certificates(roots)
            .with_no_client_auth(),
        )
    }))
}

/// HTTP(S) transport with bundled Mozilla roots and normal certificate verification.
#[allow(clippy::disallowed_methods)] // The only place that selects HTTPS trust.
pub fn https_builder() -> reqwest::ClientBuilder {
    ensure_rustls_provider();
    // Use full certificates (the sibling of webpki-roots' compact trust anchors), so
    // reqwest still owns TLS/ALPN setup and respects http1_only/http2 configuration.
    reqwest::Client::builder()
        // Keep wire bytes intact unless a client explicitly opts into decoding.
        // Cargo feature unification must not change storage checksum semantics.
        .no_gzip()
        .no_brotli()
        .no_deflate()
        .no_zstd()
        .tls_certs_only(webpki_root_certs::TLS_SERVER_ROOT_CERTS.iter().map(|cert| {
            reqwest::tls::Certificate::from_der(cert.as_ref())
                .expect("bundled Mozilla root is a valid X.509 certificate")
        }))
}

/// Plaintext transport through the authenticated host's Unix socket.
/// No system roots, DNS/TCP fallback, or trusted HTTPS peers.
#[cfg(unix)]
#[allow(clippy::disallowed_methods)] // The only place that selects socket trust.
pub fn unix_socket_builder(socket: &std::path::Path) -> reqwest::ClientBuilder {
    ensure_rustls_provider();
    reqwest::Client::builder()
        .no_gzip()
        .no_brotli()
        .no_deflate()
        .no_zstd()
        .tls_certs_only(Vec::<reqwest::tls::Certificate>::new())
        .unix_socket(socket)
}
