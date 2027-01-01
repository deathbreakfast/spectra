//! The HTTPS client every remote adapter uses: rustls, with the server certificate checked
//! against the host's trusted roots or one pinned CA.

use std::sync::Arc;
use std::time::Duration;

use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::client::legacy::Client as HyperClient;
use hyper_util::rt::TokioExecutor;
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::CertificateDer;
use spectra_core::{Error, Result};

// ClickHouse closes idle keep-alive sockets after 3 s (10 s since 23.11); stay under that.
const POOL_IDLE_TIMEOUT: Duration = Duration::from_secs(2);
const TCP_KEEPALIVE: Duration = Duration::from_secs(60);

/// How a remote client checks the server's TLS certificate.
///
/// Certificates are always verified; there is no way to turn the check off.
///
/// # Examples
///
/// ```
/// use spectra_backend_remote_common::RemoteTls;
///
/// // A private ClickHouse signed by the fleet's own CA.
/// let pem = "-----BEGIN CERTIFICATE-----\n...\n-----END CERTIFICATE-----\n";
/// let tls = RemoteTls::PinnedCa(pem.to_string());
/// assert!(matches!(RemoteTls::default(), RemoteTls::SystemRoots));
/// # let _ = tls;
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum RemoteTls {
    /// The host's trusted root certificates.
    #[default]
    SystemRoots,
    /// Only the CA certificates in this PEM text.
    PinnedCa(String),
}

impl RemoteTls {
    fn root_store(&self) -> Result<rustls::RootCertStore> {
        let mut roots = rustls::RootCertStore::empty();
        match self {
            Self::SystemRoots => {
                let found = rustls_native_certs::load_native_certs();
                let (added, _ignored) = roots.add_parsable_certificates(found.certs);
                if added == 0 {
                    return Err(Error::config(
                        "no trusted root certificates found on this host; \
                         install the system CA bundle or pin a CA with RemoteTls::PinnedCa",
                    ));
                }
            }
            Self::PinnedCa(pem) => {
                for cert in CertificateDer::pem_slice_iter(pem.as_bytes()) {
                    let cert = cert
                        .map_err(|e| Error::config(format!("pinned CA is not valid PEM: {e}")))?;
                    roots.add(cert).map_err(|e| {
                        Error::config(format!("pinned CA is not a usable certificate: {e}"))
                    })?;
                }
                if roots.is_empty() {
                    return Err(Error::config("pinned CA PEM holds no certificate"));
                }
            }
        }
        Ok(roots)
    }
}

/// Builds a ClickHouse HTTP client whose HTTPS connections verify the server certificate
/// with `tls`. Call [`crate::RemoteTransportSecurity::check_url`] on the URL first: the
/// connector itself also speaks `http://`, which only plaintext builds may use.
///
/// # Errors
///
/// Returns [`Error::Config`] when no root certificate can be loaded.
pub fn https_client(tls: &RemoteTls) -> Result<clickhouse::Client> {
    // ring keeps the build free of aws-lc's C toolchain needs; rustls 0.23.48 deprecated its
    // provider only because it lacks post-quantum key exchange.
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| Error::config(format!("TLS setup failed: {e}")))?
        .with_root_certificates(tls.root_store()?)
        .with_no_client_auth();
    let mut http = HttpConnector::new();
    http.enforce_http(false);
    http.set_keepalive(Some(TCP_KEEPALIVE));
    let connector = hyper_rustls::HttpsConnectorBuilder::new()
        .with_tls_config(config)
        .https_or_http()
        .enable_http1()
        .wrap_connector(http);
    let hyper = HyperClient::builder(TokioExecutor::new())
        .pool_idle_timeout(POOL_IDLE_TIMEOUT)
        .build(connector);
    Ok(clickhouse::Client::with_http_client(hyper))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pinned_ca_rejects_garbage() {
        let err = RemoteTls::PinnedCa("not a certificate".into())
            .root_store()
            .expect_err("no cert");
        assert!(err.to_string().contains("no certificate"), "{err}");
        let err = RemoteTls::PinnedCa(
            "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n".into(),
        )
        .root_store()
        .expect_err("bad cert");
        assert!(err.to_string().contains("pinned CA"), "{err}");
    }

    #[test]
    fn pinned_ca_accepts_a_real_certificate() {
        let store = RemoteTls::PinnedCa(TEST_CA.into())
            .root_store()
            .expect("valid CA");
        assert_eq!(store.len(), 1);
    }

    // A throwaway self-signed CA, used only to check PEM parsing.
    const TEST_CA: &str = "-----BEGIN CERTIFICATE-----
MIIBijCCAS+gAwIBAgIUJFlMe+msAd4t7coGDgI7bAGxOIswCgYIKoZIzj0EAwIw
GjEYMBYGA1UEAwwPc3BlY3RyYS10ZXN0LWNhMB4XDTI3MDEwMTE4NTcyMloXDTM2
MTIyOTE4NTcyMlowGjEYMBYGA1UEAwwPc3BlY3RyYS10ZXN0LWNhMFkwEwYHKoZI
zj0CAQYIKoZIzj0DAQcDQgAEKWJwIrP6UpigSidQ4VyDFUCXCTmpFcxZE2DPvdyy
Tdjd/YoJdUyAusSmvLmlKM1Ar/Wuyai+NVfXy9LJHHxn2KNTMFEwHQYDVR0OBBYE
FKRFJc4wVz/KXfdITnuwfiB/NxzyMB8GA1UdIwQYMBaAFKRFJc4wVz/KXfdITnuw
fiB/NxzyMA8GA1UdEwEB/wQFMAMBAf8wCgYIKoZIzj0EAwIDSQAwRgIhAMHR/TQy
R1bzYWExFzA6rL/86rKuGy2snH+paENdcQOgAiEAnt7wTMU3WO+qhO3M7qWXCv41
k3SxUY5tZo6KEFXyj8s=
-----END CERTIFICATE-----
";
}
