use std::fs::File;
use std::io::{BufReader, Cursor};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::{ClientConfig, DigitallySignedStruct, RootCertStore, ServerConfig, SignatureScheme};
use tokio_rustls::{TlsAcceptor, TlsConnector};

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

/// Client TLS options for built-in CLI (`send`, `recv`, `replay`).
#[derive(Debug, Clone, Default)]
pub struct ClientTlsConfig {
    pub ca_cert_path: Option<PathBuf>,
    pub ca_cert_pem: Option<Vec<u8>>,
    pub insecure: bool,
    pub server_name: Option<String>,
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

/// Build a `tokio_rustls::TlsConnector` for the built-in AMQP 1.0 CLI client.
pub fn build_tls_connector(cfg: &ClientTlsConfig) -> Result<TlsConnector> {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());

    if cfg.insecure {
        let client_config = ClientConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .context("failed to configure TLS protocol versions")?
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(InsecureCertVerifier(provider)))
            .with_no_client_auth();
        return Ok(TlsConnector::from(Arc::new(client_config)));
    }

    let mut roots = RootCertStore::empty();
    if let Some(ref ca_path) = cfg.ca_cert_path {
        load_ca_file(&mut roots, ca_path)?;
    } else if let Some(ref ca_pem) = cfg.ca_cert_pem {
        let mut reader = Cursor::new(ca_pem);
        let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut reader)
            .collect::<std::result::Result<Vec<_>, _>>()
            .context("failed to parse CA PEM")?;
        if certs.is_empty() {
            bail!("CA PEM buffer contains no certificates");
        }
        for c in certs {
            roots.add(c).context("failed to add CA certificate")?;
        }
    } else {
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    }

    let client_config = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .context("failed to configure TLS protocol versions")?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(TlsConnector::from(Arc::new(client_config)))
}

fn load_ca_file(roots: &mut RootCertStore, path: &Path) -> Result<()> {
    let file = File::open(path)
        .with_context(|| format!("failed to open TLS CA file {}", path.display()))?;
    let mut reader = BufReader::new(file);
    let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut reader)
        .collect::<std::result::Result<Vec<_>, _>>()
        .context("failed to parse TLS CA PEM")?;
    if certs.is_empty() {
        bail!("TLS CA file {} contains no certificates", path.display());
    }
    for c in certs {
        roots.add(c).context("failed to add CA certificate")?;
    }
    Ok(())
}

#[derive(Debug)]
struct InsecureCertVerifier(Arc<rustls::crypto::CryptoProvider>);

impl ServerCertVerifier for InsecureCertVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}
