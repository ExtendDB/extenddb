// Copyright 2026 ExtendDB Contributors
// SPDX-License-Identifier: Apache-2.0

//! TLS to the Cassandra nodes: the rustls client configuration that
//! `[storage.cassandra.tls]` describes (issue #472).

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;

use cdrs_tokio::authenticators::SaslAuthenticatorProvider;
use cdrs_tokio::cluster::session::RustlsSessionBuilder;
use cdrs_tokio::cluster::{NodeAddress, NodeRustlsConfigBuilder};
use cdrs_tokio::load_balancing::RoundRobinLoadBalancingStrategy;
use extenddb_storage::error::StorageError;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::{ClientConfig, RootCertStore};

use crate::cassandra_util::CassandraSession;
use crate::config::{CassandraStorageConfig, CassandraTlsConfig};
use crate::session::{build_failed, build_session};

/// The section the messages name a key by.
const SECTION: &str = "[storage.cassandra.tls]";

impl CassandraTlsConfig {
    /// The name every node certificate is checked against, when
    /// `server_name` is set. `None` when it is not: a node reached through a
    /// contact point given as a host name is then checked against that name
    /// ([`create_session`]), and every other node against the address the
    /// driver connects to it at ([`node_name`]).
    ///
    /// # Errors
    ///
    /// The name is neither a DNS name nor an IP address.
    pub(crate) fn server_name(&self) -> Result<Option<ServerName<'static>>, StorageError> {
        self.server_name
            .as_ref()
            .map(|name| {
                ServerName::try_from(name.clone()).map_err(|e| {
                    StorageError::Connection(format!(
                        "{SECTION}: server_name {name:?} is not a DNS name or an IP address: {e}"
                    ))
                })
            })
            .transpose()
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

/// The session of `config` over TLS with the section `tls` and
/// `authenticator`. When the build fails, the message gets the cause of one
/// handshake ([`with_handshake_fault`]).
pub(crate) async fn create_session(
    config: &CassandraStorageConfig,
    tls: &CassandraTlsConfig,
    authenticator: Arc<dyn SaslAuthenticatorProvider + Send + Sync>,
) -> Result<CassandraSession, StorageError> {
    let client_config = tls.client_config()?;
    let fixed = tls.server_name()?;
    // Each contact point is resolved once, here, as the driver resolves it,
    // and the driver gets these addresses and dials no other contact point.
    // Without server_name, each address of a contact point given as a host
    // name is checked against that name.
    let (mut addresses, mut names) = (Vec::new(), HashMap::new());
    for point in &config.contact_points {
        let resolved = NodeAddress::from(point.as_str())
            .resolve_address()
            .await
            .map_err(build_failed)?;
        let (host, _) = point.rsplit_once(':').unwrap_or((point.as_str(), ""));
        if fixed.is_none()
            && let Ok(name @ ServerName::DnsName(_)) = ServerName::try_from(host.to_owned())
        {
            names.extend(resolved.iter().map(|&address| (address, name.clone())));
        }
        addresses.extend(resolved.into_iter().map(NodeAddress::Direct));
    }
    let name_of = move |address: SocketAddr| match (&fixed, names.get(&address)) {
        (Some(name), _) | (None, Some(name)) => name.clone(),
        (None, None) => node_name(address),
    };
    // The resolver names every node, so the driver never uses the
    // name `new` takes.
    let unused = node_name(([0, 0, 0, 0], 0).into());
    let cluster_config = NodeRustlsConfigBuilder::new(unused, client_config.clone())
        .with_server_name_resolver(name_of.clone())
        .with_authenticator_provider(authenticator)
        .with_contact_points(addresses)
        .build()
        .await
        .map_err(build_failed)?;
    let builder = RustlsSessionBuilder::new(RoundRobinLoadBalancingStrategy::new(), cluster_config);
    match build_session(builder, config).await {
        Ok(session) => Ok(CassandraSession::Tls(session)),
        Err(StorageError::Connection(text)) => Err(StorageError::Connection(
            with_handshake_fault(text, &config.contact_points, name_of, client_config).await,
        )),
        Err(e) => Err(e),
    }
}

/// The TLS part of the hint of a failed session build, for the section
/// `tls` when TLS is on, and empty when it is off.
pub(crate) fn hint(tls: Option<&CassandraTlsConfig>) -> String {
    match tls {
        Some(tls) => format!(
            " TLS is on ([storage.cassandra.tls]): check that the nodes accept TLS, that {} \
             signed their certificates, that the certificates are for {}, and {}.",
            match &tls.ca_path {
                Some(path) => format!("the CA of ca_path {path:?}"),
                None => "a CA of the platform's roots (ca_path is not set)".to_owned(),
            },
            match &tls.server_name {
                Some(name) => format!("server_name {name:?}"),
                None => "the host name of a contact point given as one, else each node's IP \
                         address (server_name is not set)"
                    .to_owned(),
            },
            match &tls.client_cert_path {
                Some(path) => format!("that the nodes accept the client certificate {path:?}"),
                None => "whether the nodes require a client certificate \
                         (client_cert_path is not set)"
                    .to_owned(),
            }
        ),
        None => String::new(),
    }
}

/// The name a node's certificate is checked against when `server_name` is
/// not set and no contact point given as a host name reached it: the IP
/// address the driver connects to it at.
fn node_name(address: SocketAddr) -> ServerName<'static> {
    ServerName::IpAddress(address.ip().into())
}

/// `text`, the message of a TLS session build that failed, with the cause a
/// handshake with an address of the first contact point gives
/// ([`handshake_fault`]), when one gives a cause. The driver's error names no
/// handshake failure.
async fn with_handshake_fault(
    text: String,
    contact_points: &[String],
    name_of: impl Fn(SocketAddr) -> ServerName<'static> + Send + 'static,
    config: Arc<ClientConfig>,
) -> String {
    let Some(first) = contact_points.first() else {
        return text;
    };
    let addresses = cdrs_tokio::cluster::NodeAddress::from(first.as_str())
        .resolve_address()
        .await
        .unwrap_or_default();
    let fault = tokio::task::spawn_blocking(move || {
        addresses.into_iter().find_map(|address| {
            handshake_fault(address, name_of(address), Arc::clone(&config))
                .map(|fault| format!("The TLS handshake with {address} fails: {fault}."))
        })
    })
    .await
    .ok()
    .flatten();
    match fault {
        Some(fault) => format!("{text} {fault}"),
        None => text,
    }
}

/// Why a TLS session with the node at `address` fails, from one handshake
/// with `config` and one read after it, where a node that requires a client
/// certificate refuses a session without one under TLS 1.3. `None` when
/// nothing listens there, or when the handshake completes and the node sends
/// nothing within the wait.
fn handshake_fault(
    address: SocketAddr,
    name: ServerName<'static>,
    config: Arc<ClientConfig>,
) -> Option<String> {
    use std::io::Read as _;
    const WAIT: std::time::Duration = std::time::Duration::from_secs(2);
    let tcp = std::net::TcpStream::connect_timeout(&address, WAIT).ok()?;
    tcp.set_read_timeout(Some(WAIT)).ok()?;
    tcp.set_write_timeout(Some(WAIT)).ok()?;
    let connection = rustls::ClientConnection::new(config, name).ok()?;
    let mut stream = rustls::StreamOwned::new(connection, tcp);
    match stream.read(&mut [0u8; 1]) {
        Err(e) if e.kind() == std::io::ErrorKind::InvalidData => Some(e.to_string()),
        _ => None,
    }
}

#[cfg(test)]
mod tests;
