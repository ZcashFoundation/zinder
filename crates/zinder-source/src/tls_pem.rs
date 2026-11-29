//! Shared PEM validation for node clients and public gRPC listeners.

use rustls_pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject as _};

/// PEM input that cannot supply the requested TLS material.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum PemError {
    /// The input contains no PEM certificate.
    #[error("contains no PEM certificate")]
    NoCertificates,
    /// The input contains no supported PEM private key.
    #[error("contains no PEM private key")]
    NoPrivateKey,
    /// The PEM decoder rejected an entry.
    #[error("malformed PEM")]
    Malformed,
}

/// Parses all certificates in PEM order and rejects an empty chain.
pub fn parse_certificates(pem: &[u8]) -> Result<Vec<CertificateDer<'static>>, PemError> {
    let certificates = CertificateDer::pem_slice_iter(pem)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| PemError::Malformed)?;
    if certificates.is_empty() {
        return Err(PemError::NoCertificates);
    }
    Ok(certificates)
}

/// Parses a PKCS#1, PKCS#8, or SEC1 PEM private key.
pub fn parse_private_key(pem: &[u8]) -> Result<PrivateKeyDer<'static>, PemError> {
    PrivateKeyDer::from_pem_slice(pem).map_err(|error| {
        if matches!(error, rustls_pki_types::pem::Error::NoItemsFound) {
            PemError::NoPrivateKey
        } else {
            // The decoder can include input bytes in its diagnostic.
            PemError::Malformed
        }
    })
}
