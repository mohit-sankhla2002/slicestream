//! Pure-Rust TLS 1.2/1.3 configuration builders for DICOM-over-TLS using
//! `rustls` (with the `ring` crypto provider) and `rustls-pemfile`.

use std::fs::File;
use std::io::BufReader;
use std::path::Path;
use std::sync::Arc;

use rustls::RootCertStore;
use rustls::server::WebPkiClientVerifier;
use rustls_pki_types::{CertificateDer, PrivateKeyDer, ServerName};

use crate::config::TlsConfig;

#[derive(Debug, thiserror::Error)]
pub enum TlsError {
    #[error("TLS configuration error: {0}")]
    Config(String),
    #[error("failed reading {path}: {source}")]
    Io {
        path: String,
        #[source]
        source: std::io::Error,
    },
    #[error("TLS build error: {0}")]
    Rustls(#[from] rustls::Error),
}

#[allow(deprecated)]
fn ring_provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

/// Load PEM-encoded X.509 certificates from `path`.
pub fn load_certs(path: &Path) -> Result<Vec<CertificateDer<'static>>, TlsError> {
    let file = File::open(path).map_err(|source| TlsError::Io {
        path: path.display().to_string(),
        source,
    })?;
    let mut reader = BufReader::new(file);
    let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut reader)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|source| TlsError::Io {
            path: path.display().to_string(),
            source,
        })?;
    if certs.is_empty() {
        return Err(TlsError::Config(format!(
            "no PEM certificates found in {}",
            path.display()
        )));
    }
    Ok(certs)
}

/// Load the first PEM-encoded private key (PKCS#8, RSA, or SEC1 EC) from `path`.
pub fn load_private_key(path: &Path) -> Result<PrivateKeyDer<'static>, TlsError> {
    let file = File::open(path).map_err(|source| TlsError::Io {
        path: path.display().to_string(),
        source,
    })?;
    let mut reader = BufReader::new(file);
    rustls_pemfile::private_key(&mut reader)
        .map_err(|source| TlsError::Io {
            path: path.display().to_string(),
            source,
        })?
        .ok_or_else(|| TlsError::Config(format!("no PEM private key found in {}", path.display())))
}

/// Build a [`rustls::ServerConfig`] for the DIMSE SCP from [`TlsConfig`].
pub fn build_server_config(cfg: &TlsConfig) -> Result<Arc<rustls::ServerConfig>, TlsError> {
    cfg.validate().map_err(TlsError::Config)?;
    let cert_path = cfg
        .cert_path
        .as_deref()
        .ok_or_else(|| TlsError::Config("cert_path is required".to_owned()))?;
    let key_path = cfg
        .key_path
        .as_deref()
        .ok_or_else(|| TlsError::Config("key_path is required".to_owned()))?;

    let certs = load_certs(cert_path)?;
    let key = load_private_key(key_path)?;
    let provider = ring_provider();
    let builder = rustls::ServerConfig::builder_with_provider(Arc::clone(&provider))
        .with_safe_default_protocol_versions()?;

    let server_cfg = if cfg.require_client_cert {
        let ca_path = cfg.ca_cert_path.as_deref().ok_or_else(|| {
            TlsError::Config("ca_cert_path is required when require_client_cert = true".to_owned())
        })?;
        let mut roots = RootCertStore::empty();
        for cert in load_certs(ca_path)? {
            roots
                .add(cert)
                .map_err(|e| TlsError::Config(format!("invalid CA certificate: {e}")))?;
        }
        let verifier = WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider)
            .build()
            .map_err(|e| TlsError::Config(format!("client cert verifier: {e}")))?;
        builder
            .with_client_cert_verifier(verifier)
            .with_single_cert(certs, key)?
    } else {
        builder.with_no_client_auth().with_single_cert(certs, key)?
    };

    Ok(Arc::new(server_cfg))
}

/// Build a [`rustls::ClientConfig`] for outbound DIMSE SCU TLS connections.
///
/// Uses `cfg.ca_cert_path` when configured, falling back to the OS native root
/// store. When both `cfg.cert_path` and `cfg.key_path` are configured, attaches
/// them as the client's mTLS identity.
pub fn build_client_config(cfg: &TlsConfig) -> Result<Arc<rustls::ClientConfig>, TlsError> {
    let mut roots = RootCertStore::empty();
    if let Some(ca_path) = cfg
        .ca_cert_path
        .as_deref()
        .filter(|p| !p.as_os_str().is_empty())
    {
        for cert in load_certs(ca_path)? {
            roots
                .add(cert)
                .map_err(|e| TlsError::Config(format!("invalid CA certificate: {e}")))?;
        }
    } else {
        let native = rustls_native_certs::load_native_certs();
        for cert in native.certs {
            let _ = roots.add(cert);
        }
        if roots.is_empty() {
            return Err(TlsError::Config(
                "no CA certificates available (set [dimse.tls] ca_cert_path)".to_owned(),
            ));
        }
    }

    let provider = ring_provider();
    let builder = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots);

    let client_cfg = match (
        cfg.cert_path
            .as_deref()
            .filter(|p| !p.as_os_str().is_empty()),
        cfg.key_path
            .as_deref()
            .filter(|p| !p.as_os_str().is_empty()),
    ) {
        (Some(cert_path), Some(key_path)) => {
            let certs = load_certs(cert_path)?;
            let key = load_private_key(key_path)?;
            builder.with_client_auth_cert(certs, key)?
        }
        _ => builder.with_no_client_auth(),
    };

    Ok(Arc::new(client_cfg))
}

/// Extract the TLS server name (DNS name or IP literal) from a `host:port` address.
pub fn server_name_from_addr(addr: &str) -> Result<String, TlsError> {
    let trimmed = addr.trim();
    let host = if let Some(rest) = trimmed.strip_prefix('[') {
        rest.split(']')
            .next()
            .filter(|h| !h.is_empty())
            .ok_or_else(|| TlsError::Config(format!("invalid bracketed address {addr:?}")))?
    } else {
        trimmed.rsplit_once(':').map_or(trimmed, |(h, _)| h).trim()
    };
    if host.is_empty() {
        return Err(TlsError::Config(format!("empty host in address {addr:?}")));
    }
    // Verify rustls accepts it as a valid DNS name or IP address.
    ServerName::try_from(host.to_owned())
        .map_err(|_| TlsError::Config(format!("invalid TLS server name {host:?}")))?;
    Ok(host.to_owned())
}

#[cfg(test)]
pub(crate) mod test_certs {
    pub const CA_CERT: &str = "\
-----BEGIN CERTIFICATE-----
MIIBcDCCARagAwIBAgICEAAwCgYIKoZIzj0EAwIwHjEcMBoGA1UEAwwTU2xpY2Vz
dHJlYW0gVGVzdCBDQTAgFw0yMDAxMDEwMDAwMDBaGA8yMDk5MTIzMTIzNTk1OVow
HjEcMBoGA1UEAwwTU2xpY2VzdHJlYW0gVGVzdCBDQTBZMBMGByqGSM49AgEGCCqG
SM49AwEHA0IABJuzFr0kFhq9gZeBdDJ2Rr5XD50FoP+ggSrGzOXpl91D3tX9qKQ5
jZAgYoFfcqaAhCB/Uf+dwnu972UeawMxSzejQjBAMA8GA1UdEwEB/wQFMAMBAf8w
DgYDVR0PAQH/BAQDAgEGMB0GA1UdDgQWBBT0T/Gbw7A4DD/s7GMMiR3u1jM/uTAK
BggqhkjOPQQDAgNIADBFAiB8L87+vEup7M1a6KuSQN/I8msvvD2psbQ/MwK/26c+
+wIhAOWGGOITjjOUuTLNIQBULTMMWbPB3wGTwafINTDhFhCo
-----END CERTIFICATE-----
";

    pub const SERVER_CERT: &str = "\
-----BEGIN CERTIFICATE-----
MIIBsDCCAVegAwIBAgICEAEwCgYIKoZIzj0EAwIwHjEcMBoGA1UEAwwTU2xpY2Vz
dHJlYW0gVGVzdCBDQTAgFw0yMDAxMDEwMDAwMDBaGA8yMDk5MTIzMTIzNTk1OVow
FDESMBAGA1UEAwwJbG9jYWxob3N0MFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAE
46dePinhpcenF5t97sxoqgi784tDNISu2EZIT5Fc45nfeHnmDfQRq8bZOC9FfNct
88jBFFQ55wGWyuLIpUNiq6OBjDCBiTAJBgNVHRMEAjAAMAsGA1UdDwQEAwIFoDAT
BgNVHSUEDDAKBggrBgEFBQcDATAaBgNVHREEEzARgglsb2NhbGhvc3SHBH8AAAEw
HQYDVR0OBBYEFMjJEp5O2O8DlfM4rYr9Pj7gnRw6MB8GA1UdIwQYMBaAFPRP8ZvD
sDgMP+zsYwyJHe7WMz+5MAoGCCqGSM49BAMCA0cAMEQCIFihWdm6WiBLUmMT98wq
rJEs7mTr/70aGZDXqvkAZeEwAiAxj4Fv5kAf/++VH3rreAkI2J/FrzmK3ovZkHy+
+hEzEQ==
-----END CERTIFICATE-----
";

    pub const SERVER_KEY: &str = "\
-----BEGIN EC PRIVATE KEY-----
MHcCAQEEIBITV0hJiSHFoPejxhtEKzObgwUiYNSzG7SXaBD8svxNoAoGCCqGSM49
AwEHoUQDQgAE46dePinhpcenF5t97sxoqgi784tDNISu2EZIT5Fc45nfeHnmDfQR
q8bZOC9FfNct88jBFFQ55wGWyuLIpUNiqw==
-----END EC PRIVATE KEY-----
";

    pub const CLIENT_CERT: &str = "\
-----BEGIN CERTIFICATE-----
MIIBkTCCATigAwIBAgICEAIwCgYIKoZIzj0EAwIwHjEcMBoGA1UEAwwTU2xpY2Vz
dHJlYW0gVGVzdCBDQTAgFw0yMDAxMDEwMDAwMDBaGA8yMDk5MTIzMTIzNTk1OVow
EzERMA8GA1UEAwwIdGVzdC1zY3UwWTATBgcqhkjOPQIBBggqhkjOPQMBBwNCAARL
gl0VMxyzJoBmY+w7pOjeMMYSBISFrWCDLI26JpDATaAPYPZpuHIHODC3Hb59xNhB
TuHug6e7GQI8oj7NxsKOo28wbTAJBgNVHRMEAjAAMAsGA1UdDwQEAwIHgDATBgNV
HSUEDDAKBggrBgEFBQcDAjAdBgNVHQ4EFgQU0+H0YRh0azCxPaUQPZFMvWwfNdww
HwYDVR0jBBgwFoAU9E/xm8OwOAw/7OxjDIkd7tYzP7kwCgYIKoZIzj0EAwIDRwAw
RAIgM/BogXSOTsOUo/Aa7DxM7GAiAvOLTPdIzZgDhv3kgdwCIF/UUySRE7tUpjcr
JdivtpcSiweuuaa2HRL3E49kApbO
-----END CERTIFICATE-----
";

    pub const CLIENT_KEY: &str = "\
-----BEGIN EC PRIVATE KEY-----
MHcCAQEEIGPsNwnfRPHch9M74IHW4jyFT2QHHb/B3tQJIht9n1iqoAoGCCqGSM49
AwEHoUQDQgAES4JdFTMcsyaAZmPsO6To3jDGEgSEha1ggyyNuiaQwE2gD2D2abhy
Bzgwtx2+fcTYQU7h7oOnuxkCPKI+zcbCjg==
-----END EC PRIVATE KEY-----
";
}

#[cfg(test)]
mod tests {
    use super::test_certs::*;
    use super::*;

    #[test]
    fn builds_server_and_client_configs_including_mtls() {
        let dir = tempfile::tempdir().unwrap();
        let ca = dir.path().join("ca.crt");
        let srv_cert = dir.path().join("server.crt");
        let srv_key = dir.path().join("server.key");
        let cli_cert = dir.path().join("client.crt");
        let cli_key = dir.path().join("client.key");

        std::fs::write(&ca, CA_CERT).unwrap();
        std::fs::write(&srv_cert, SERVER_CERT).unwrap();
        std::fs::write(&srv_key, SERVER_KEY).unwrap();
        std::fs::write(&cli_cert, CLIENT_CERT).unwrap();
        std::fs::write(&cli_key, CLIENT_KEY).unwrap();

        let server_cfg = TlsConfig {
            enabled: true,
            cert_path: Some(srv_cert.clone()),
            key_path: Some(srv_key.clone()),
            ca_cert_path: None,
            require_client_cert: false,
        };
        assert!(build_server_config(&server_cfg).is_ok());

        let mtls_server = TlsConfig {
            enabled: true,
            cert_path: Some(srv_cert),
            key_path: Some(srv_key),
            ca_cert_path: Some(ca.clone()),
            require_client_cert: true,
        };
        assert!(build_server_config(&mtls_server).is_ok());

        let client_cfg = TlsConfig {
            enabled: false,
            cert_path: Some(cli_cert),
            key_path: Some(cli_key),
            ca_cert_path: Some(ca),
            require_client_cert: false,
        };
        assert!(build_client_config(&client_cfg).is_ok());
    }

    #[test]
    fn server_name_extraction_handles_ipv4_ipv6_and_dns() {
        assert_eq!(
            server_name_from_addr("127.0.0.1:11112").unwrap(),
            "127.0.0.1"
        );
        assert_eq!(
            server_name_from_addr("localhost:11112").unwrap(),
            "localhost"
        );
        assert_eq!(
            server_name_from_addr("pacs.example.org:2762").unwrap(),
            "pacs.example.org"
        );
        assert_eq!(server_name_from_addr("[::1]:11112").unwrap(), "::1");
        assert!(server_name_from_addr(":11112").is_err());
    }
}
