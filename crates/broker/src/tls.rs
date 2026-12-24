use std::fs::File;
use std::io::{BufReader, Cursor};
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::ServerConfig;
use tokio_rustls::TlsAcceptor;

/// TLS certificate & private key source for the broker.
#[derive(Debug, Clone)]
pub enum TlsConfig {
    Files {
        cert_path: PathBuf,
        key_path: PathBuf,
    },
    Pem {
        cert_pem: Vec<u8>,
        key_pem: Vec<u8>,
    },
}

/// Load PEM certificates and private key and build a `tokio_rustls::TlsAcceptor`.
pub fn build_tls_acceptor(tls: &TlsConfig) -> Result<TlsAcceptor> {
    let (certs, key) = match tls {
        TlsConfig::Files {
            cert_path,
            key_path,
        } => {
            let cert_file = File::open(cert_path)
                .with_context(|| format!("failed to open TLS cert {}", cert_path.display()))?;
            let mut cert_reader = BufReader::new(cert_file);
            let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut cert_reader)
                .collect::<std::result::Result<Vec<_>, _>>()
                .context("failed to parse PEM certificate chain")?;

            let key_file = File::open(key_path)
                .with_context(|| format!("failed to open TLS key {}", key_path.display()))?;
            let mut key_reader = BufReader::new(key_file);
            let key: PrivateKeyDer<'static> = rustls_pemfile::private_key(&mut key_reader)
                .context("failed to parse PEM private key")?
                .ok_or_else(|| anyhow::anyhow!("no private key found in {}", key_path.display()))?;
            (certs, key)
        }
        TlsConfig::Pem { cert_pem, key_pem } => {
            let mut cert_reader = Cursor::new(cert_pem);
            let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut cert_reader)
                .collect::<std::result::Result<Vec<_>, _>>()
                .context("failed to parse in-memory PEM certificate chain")?;

            let mut key_reader = Cursor::new(key_pem);
            let key: PrivateKeyDer<'static> = rustls_pemfile::private_key(&mut key_reader)
                .context("failed to parse in-memory PEM private key")?
                .ok_or_else(|| anyhow::anyhow!("no private key found in PEM buffer"))?;
            (certs, key)
        }
    };

    if certs.is_empty() {
        bail!("TLS certificate file contains no certificates");
    }

    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let server_config = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .context("failed to configure TLS protocol versions")?
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .context("failed to build rustls ServerConfig")?;

    Ok(TlsAcceptor::from(Arc::new(server_config)))
}
