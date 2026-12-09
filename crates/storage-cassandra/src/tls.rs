// Copyright 2026 ExtendDB Contributors
// SPDX-License-Identifier: Apache-2.0

//! TLS to the Cassandra nodes: the rustls client configuration that
//! `[storage.cassandra.tls]` describes (issue #472).

use std::sync::Arc;

use extenddb_storage::error::StorageError;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::{ClientConfig, RootCertStore};

use crate::config::CassandraTlsConfig;

/// The section the messages name a key by.
const SECTION: &str = "[storage.cassandra.tls]";

impl CassandraTlsConfig {
    /// The name the node certificates are checked against: `server_name`,
    /// or the host of the first contact point (`host:port`, `[v6]:port` or a
    /// bare host).
    ///
    /// # Errors
    ///
    /// The name is neither a DNS name nor an IP address.
    pub(crate) fn server_name(
        &self,
        contact_points: &[String],
    ) -> Result<ServerName<'static>, StorageError> {
        let (name, key) = match &self.server_name {
            Some(name) => (name.as_str(), "server_name"),
            None => (
                contact_host(contact_points.first().map_or("", String::as_str)),
                "the first contact point",
            ),
        };
        ServerName::try_from(name.to_owned()).map_err(|e| {
            StorageError::Connection(format!(
                "{SECTION}: {key} {name:?} is not a DNS name or an IP address: {e}"
            ))
        })
    }

    /// The rustls client configuration: the roots of `ca_path`, or the
    /// platform's when it is not set; the client certificate and key when
    /// both are set; and rustls's default protocol versions (TLS 1.3 and
    /// 1.2) and cipher suites.
    ///
    /// # Errors
    ///
    /// A file cannot be read or holds no usable PEM object, the secret file
    /// rule refuses the client key, or only one of the client certificate and
    /// key is set.
    pub(crate) fn client_config(&self) -> Result<Arc<ClientConfig>, StorageError> {
        let mut roots = RootCertStore::empty();
        match &self.ca_path {
            Some(path) => {
                let (added, ignored) =
                    roots.add_parsable_certificates(certificates("ca_path", path)?);
                if added == 0 {
                    return Err(StorageError::Connection(format!(
                        "{SECTION}: ca_path {path:?} holds no certificate that can be a trust \
                         anchor ({ignored} skipped)"
                    )));
                }
            }
            None => {
                let native = rustls_native_certs::load_native_certs();
                roots.add_parsable_certificates(native.certs);
                if roots.is_empty() {
                    let errors: Vec<String> =
                        native.errors.iter().map(ToString::to_string).collect();
                    return Err(StorageError::Connection(format!(
                        "{SECTION}: no ca_path is set and the platform has no root certificates \
                         to check the node certificate against: {}",
                        errors.join("; ")
                    )));
                }
            }
        }

        let builder = ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .map_err(|e| StorageError::Internal(format!("{SECTION}: rustls protocol versions: {e}")))?
        .with_root_certificates(roots);

        let config = match (&self.client_cert_path, &self.client_key_path) {
            (Some(cert_path), Some(key_path)) => builder
                .with_client_auth_cert(
                    certificates("client_cert_path", cert_path)?,
                    client_key(key_path)?,
                )
                .map_err(|e| failed("use", "client_key_path", key_path, &e))?,
            (None, None) => builder.with_no_client_auth(),
            _ => {
                return Err(StorageError::Connection(format!(
                    "{SECTION}: client_cert_path and client_key_path are set together or not at all"
                )));
            }
        };
        Ok(Arc::new(config))
    }
}

/// The certificates of the PEM file at `path`, at least one.
fn certificates(key: &str, path: &str) -> Result<Vec<CertificateDer<'static>>, StorageError> {
    let certs = CertificateDer::pem_file_iter(path)
        .map_err(|e| failed("read", key, path, &e))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| failed("parse", key, path, &e))?;
    if certs.is_empty() {
        return Err(StorageError::Connection(format!(
            "{SECTION}: {key} {path:?} holds no certificate"
        )));
    }
    Ok(certs)
}

/// The client key, read under the owner, mode and ACL checks of the KEK
/// file's rule (`extenddb_auth::secret_file`): root or the server's user owns
/// it, others have no access, and its group has access only when root owns it
/// and the group is the server's (a Kubernetes Secret volume with `fsGroup`).
/// The path resolves first, so a symlink is judged by its target, and the key
/// is read from the descriptor the rule judged. As for the KEK file, the rule
/// refuses every key on a platform without POSIX ownership and modes, a
/// platform that reads no ACL gets a log line, and no message carries a byte
/// of the file.
fn client_key(key_path: &str) -> Result<PrivateKeyDer<'static>, StorageError> {
    let canonical = std::fs::canonicalize(key_path)
        .map_err(|e| failed("read", "client_key_path", key_path, &e))?;
    if let Some(note) = extenddb_auth::secret_file::acl_not_read("client_key_path") {
        tracing::info!("{SECTION}: {note}");
    }
    let file = extenddb_auth::secret_file::open_checked(&canonical).map_err(|reason| {
        StorageError::Connection(format!("{SECTION}: client_key_path {key_path:?} {reason}"))
    })?;
    PrivateKeyDer::from_pem_reader(file)
        .map_err(|e| failed("read", "client_key_path", key_path, &key_fault(&e)))
}

/// What is wrong with a client key file, in words that hold no byte of it:
/// the PEM parser's own message quotes a line of the file, or a base64
/// symbol as a number.
fn key_fault(error: &rustls::pki_types::pem::Error) -> String {
    use rustls::pki_types::pem::Error;
    match error {
        Error::Io(e) => e.to_string(),
        Error::NoItemsFound => "the file holds no private key".to_owned(),
        Error::MissingSectionEnd { .. } => "a PEM section has no END line".to_owned(),
        Error::IllegalSectionStart { .. } => "a PEM BEGIN line is malformed".to_owned(),
        Error::Base64Decode(_) => "a PEM section is not valid base64".to_owned(),
        _ => "the file is not a PEM private key".to_owned(),
    }
}

fn failed(verb: &str, key: &str, path: &str, error: &dyn std::fmt::Display) -> StorageError {
    StorageError::Connection(format!("{SECTION}: cannot {verb} {key} {path:?}: {error}"))
}

/// The host of a contact point: `host:port`, `[v6]:port` or a bare host.
fn contact_host(contact_point: &str) -> &str {
    let point = contact_point.trim();
    if let Some(rest) = point.strip_prefix('[')
        && let Some((host, _)) = rest.split_once(']')
    {
        return host;
    }
    point.rsplit_once(':').map_or(point, |(host, _)| host)
}

#[cfg(test)]
mod tests;
