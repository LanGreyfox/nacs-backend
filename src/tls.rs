use std::{
    fs,
    io::{self, Write},
    net::{IpAddr, Ipv4Addr, SocketAddr},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use chrono::Datelike;
use rcgen::{
    BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, KeyPair,
    KeyUsagePurpose, SanType, date_time_ymd,
};
use rustls::{
    ServerConfig,
    pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
};
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::{TlsAcceptor, server::TlsStream};

const SELF_SIGNED_CERT_FILE: &str = "tls_cert.pem";
const SELF_SIGNED_KEY_FILE: &str = "tls_key.pem";
const SERVER_CERT_FILE: &str = "tls_server_cert.pem";
const SERVER_KEY_FILE: &str = "tls_server_key.pem";
const CA_VALIDITY_DAYS: u64 = 3650;
const SERVER_VALIDITY_DAYS: u64 = 825;
// DER encoding of the X.509 BasicConstraints extension OID (2.5.29.19).
const BASIC_CONSTRAINTS_OID: &[u8] = &[0x06, 0x03, 0x55, 0x1d, 0x13];

pub const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// Builds the TLS configuration for both listeners. When `TLS_CERT` and
/// `TLS_KEY` are set, those files are used. Otherwise a self-signed certificate
/// is loaded from `sqlite_dir` or generated there on first startup.
pub fn server_config_from_env(
    sqlite_dir: &Path,
    bind_hosts: &[&str],
) -> io::Result<Arc<ServerConfig>> {
    let cert_env = std::env::var_os("TLS_CERT").map(PathBuf::from);
    let key_env = std::env::var_os("TLS_KEY").map(PathBuf::from);

    match (cert_env, key_env) {
        (Some(cert_path), Some(key_path)) => {
            let config = load_server_config(&cert_path, &key_path)?;
            println!(
                "Using TLS certificate {} and key {}",
                cert_path.display(),
                key_path.display()
            );
            Ok(Arc::new(config))
        }
        (Some(_), None) | (None, Some(_)) => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "TLS_CERT and TLS_KEY must be set together",
        )),
        (None, None) => {
            let hosts = collect_host_names(bind_hosts);
            let config = load_or_generate_self_signed(sqlite_dir, &hosts)?;
            Ok(config)
        }
    }
}

struct SelfSignedPaths {
    ca_cert: PathBuf,
    ca_key: PathBuf,
    server_cert: PathBuf,
    server_key: PathBuf,
}

impl SelfSignedPaths {
    fn new(sqlite_dir: &Path) -> Self {
        Self {
            ca_cert: sqlite_dir.join(SELF_SIGNED_CERT_FILE),
            ca_key: sqlite_dir.join(SELF_SIGNED_KEY_FILE),
            server_cert: sqlite_dir.join(SERVER_CERT_FILE),
            server_key: sqlite_dir.join(SERVER_KEY_FILE),
        }
    }

    fn all_exist(&self) -> bool {
        self.ca_cert.is_file()
            && self.ca_key.is_file()
            && self.server_cert.is_file()
            && self.server_key.is_file()
    }
}

/// Loads the persisted local CA and server certificate from `sqlite_dir`, or
/// generates a new CA and signed server certificate when files are missing or
/// were created by an older build. The CA certificate (`tls_cert.pem`) is the
/// file clients import into their trusted root certificate store.
pub fn load_or_generate_self_signed(
    sqlite_dir: &Path,
    host_names: &[String],
) -> io::Result<Arc<ServerConfig>> {
    let paths = SelfSignedPaths::new(sqlite_dir);

    if paths.all_exist() {
        match load_self_signed_config(&paths) {
            Ok(config) if certificate_has_basic_constraints(&paths.ca_cert).unwrap_or(false) => {
                println!(
                    "Using self-signed TLS CA certificate {}",
                    paths.ca_cert.display()
                );
                return Ok(Arc::new(config));
            }
            Ok(_) => {
                eprintln!(
                    "Existing TLS certificate {} lacks CA constraints and cannot be used as a trusted root; generating new certificates",
                    paths.ca_cert.display()
                );
            }
            Err(err) => {
                eprintln!(
                    "Existing TLS certificate {} could not be loaded ({err}); generating new certificates",
                    paths.ca_cert.display()
                );
            }
        }
    }

    generate_self_signed_files(&paths, host_names)?;
    let config = load_self_signed_config(&paths)?;
    println!(
        "Generated self-signed TLS CA certificate {} (import into trusted certificates) and server certificate {}",
        paths.ca_cert.display(),
        paths.server_cert.display()
    );
    Ok(Arc::new(config))
}

fn load_self_signed_config(paths: &SelfSignedPaths) -> io::Result<ServerConfig> {
    let server_pem = fs::read(&paths.server_cert)?;
    let ca_pem = fs::read(&paths.ca_cert)?;
    let mut certificates = CertificateDer::pem_slice_iter(&server_pem)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|err| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "invalid TLS certificate {}: {err}",
                    paths.server_cert.display()
                ),
            )
        })?;
    let ca_certificates = CertificateDer::pem_slice_iter(&ca_pem)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|err| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("invalid TLS certificate {}: {err}", paths.ca_cert.display()),
            )
        })?;
    certificates.extend(ca_certificates);

    let key_pem = fs::read(&paths.server_key)?;
    let key = PrivateKeyDer::from_pem_slice(&key_pem).map_err(|err| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid TLS key {}: {err}", paths.server_key.display()),
        )
    })?;
    build_server_config(certificates, key)
}

fn collect_host_names(bind_hosts: &[&str]) -> Vec<String> {
    let mut hosts = vec![
        "localhost".to_string(),
        "127.0.0.1".to_string(),
        "::1".to_string(),
    ];

    for host in bind_hosts {
        push_host(&mut hosts, host);
    }

    if let Ok(hostname) = fs::read_to_string("/etc/hostname")
        && let Some(host) = hostname.lines().next()
    {
        push_host(&mut hosts, host);
    }
    if let Ok(hostname) = std::env::var("HOSTNAME") {
        push_host(&mut hosts, &hostname);
    }
    if let Ok(extra) = std::env::var("TLS_HOSTNAMES") {
        for host in extra.split(',') {
            push_host(&mut hosts, host);
        }
    }

    hosts
}

fn push_host(hosts: &mut Vec<String>, host: &str) {
    let host = host
        .trim()
        .trim_start_matches('[')
        .trim_end_matches(']')
        .trim();
    if host.is_empty() || matches!(host, "0.0.0.0" | "::") {
        return;
    }
    if !hosts
        .iter()
        .any(|existing| existing.eq_ignore_ascii_case(host))
    {
        hosts.push(host.to_string());
    }
    if host.parse::<IpAddr>().is_ok() {
        return;
    }
    if let Some((short, _)) = host.split_once('.')
        && !short.is_empty()
        && !hosts
            .iter()
            .any(|existing| existing.eq_ignore_ascii_case(short))
    {
        hosts.push(short.to_string());
    }
}

fn certificate_has_basic_constraints(cert_path: &Path) -> io::Result<bool> {
    let cert_pem = fs::read(cert_path)?;
    let certificates = CertificateDer::pem_slice_iter(&cert_pem)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|err| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("invalid TLS certificate {}: {err}", cert_path.display()),
            )
        })?;
    Ok(certificates.iter().any(|cert| {
        cert.as_ref()
            .windows(BASIC_CONSTRAINTS_OID.len())
            .any(|window| window == BASIC_CONSTRAINTS_OID)
    }))
}

fn generate_self_signed_files(paths: &SelfSignedPaths, host_names: &[String]) -> io::Result<()> {
    if let Some(parent) = paths.ca_cert.parent() {
        fs::create_dir_all(parent)?;
    }

    let ca_key = KeyPair::generate()
        .map_err(|err| io::Error::other(format!("failed to generate TLS CA key: {err}")))?;
    let mut ca_params = CertificateParams::new(Vec::<String>::new())
        .map_err(|err| io::Error::other(format!("failed to build CA params: {err}")))?;
    ca_params
        .distinguished_name
        .push(DnType::OrganizationName, "nacs-backend");
    ca_params
        .distinguished_name
        .push(DnType::CommonName, "nacs-backend local CA");
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params.key_usages = vec![
        KeyUsagePurpose::DigitalSignature,
        KeyUsagePurpose::KeyCertSign,
        KeyUsagePurpose::CrlSign,
    ];
    set_validity(&mut ca_params, CA_VALIDITY_DAYS);
    let ca_certificate = ca_params
        .self_signed(&ca_key)
        .map_err(|err| io::Error::other(format!("failed to generate TLS CA certificate: {err}")))?;

    let server_key = KeyPair::generate()
        .map_err(|err| io::Error::other(format!("failed to generate TLS server key: {err}")))?;
    let mut server_params = CertificateParams::new(Vec::<String>::new())
        .map_err(|err| io::Error::other(format!("failed to build certificate params: {err}")))?;
    for host in host_names {
        if let Ok(ip) = host.parse::<IpAddr>() {
            server_params.subject_alt_names.push(SanType::IpAddress(ip));
        } else if let Ok(dns_name) = host.as_str().try_into() {
            server_params
                .subject_alt_names
                .push(SanType::DnsName(dns_name));
        }
    }
    if server_params.subject_alt_names.is_empty() {
        server_params
            .subject_alt_names
            .push(SanType::IpAddress(IpAddr::V4(Ipv4Addr::LOCALHOST)));
    }
    server_params
        .distinguished_name
        .push(DnType::CommonName, "nacs-backend");
    server_params.is_ca = IsCa::NoCa;
    server_params.use_authority_key_identifier_extension = true;
    server_params.key_usages = vec![
        KeyUsagePurpose::DigitalSignature,
        KeyUsagePurpose::KeyEncipherment,
    ];
    server_params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    set_validity(&mut server_params, SERVER_VALIDITY_DAYS);
    let server_certificate = server_params
        .signed_by(&server_key, &ca_certificate, &ca_key)
        .map_err(|err| io::Error::other(format!("failed to sign TLS certificate: {err}")))?;

    write_file(&paths.ca_cert, ca_certificate.pem().as_bytes())?;
    write_private_file(&paths.ca_key, ca_key.serialize_pem().as_bytes())?;
    write_file(&paths.server_cert, server_certificate.pem().as_bytes())?;
    write_private_file(&paths.server_key, server_key.serialize_pem().as_bytes())?;
    Ok(())
}

fn set_validity(params: &mut CertificateParams, validity_days: u64) {
    let today = chrono::Utc::now().date_naive();
    let not_before = today - chrono::Days::new(1);
    let not_after = today + chrono::Days::new(validity_days);
    params.not_before = date_time_ymd(
        not_before.year(),
        not_before.month() as u8,
        not_before.day() as u8,
    );
    params.not_after = date_time_ymd(
        not_after.year(),
        not_after.month() as u8,
        not_after.day() as u8,
    );
}

fn write_private_file(path: &Path, contents: &[u8]) -> io::Result<()> {
    let mut options = fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(path)?;
    file.write_all(contents)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
    }
    Ok(())
}

fn write_file(path: &Path, contents: &[u8]) -> io::Result<()> {
    fs::write(path, contents)
}

fn load_server_config(cert_path: &Path, key_path: &Path) -> io::Result<ServerConfig> {
    let cert_pem = fs::read(cert_path)?;
    let certificates = CertificateDer::pem_slice_iter(&cert_pem)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|err| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("invalid TLS certificate {}: {err}", cert_path.display()),
            )
        })?;
    if certificates.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("no certificate found in {}", cert_path.display()),
        ));
    }

    let key_pem = fs::read(key_path)?;
    let key: PrivateKeyDer<'static> = PrivateKeyDer::from_pem_slice(&key_pem).map_err(|err| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid TLS key {}: {err}", key_path.display()),
        )
    })?;
    build_server_config(certificates, key)
}

fn build_server_config(
    certificates: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
) -> io::Result<ServerConfig> {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let mut config = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|err| io::Error::other(format!("invalid TLS protocol versions: {err}")))?
        .with_no_client_auth()
        .with_single_cert(certificates, key)
        .map_err(|err| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("invalid TLS certificate/key pair: {err}"),
            )
        })?;
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(config)
}

/// Tokio listener that performs the TLS handshake for every accepted socket
/// before handing the encrypted stream to axum.
pub struct TlsListener {
    tcp: TcpListener,
    acceptor: TlsAcceptor,
}

impl TlsListener {
    pub fn new(tcp: TcpListener, acceptor: TlsAcceptor) -> Self {
        Self { tcp, acceptor }
    }
}

impl axum::serve::Listener for TlsListener {
    type Io = TlsStream<TcpStream>;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            let (stream, addr) = match self.tcp.accept().await {
                Ok(accepted) => accepted,
                Err(err) => {
                    eprintln!("REST API accept failed: {err}");
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    continue;
                }
            };
            match tokio::time::timeout(HANDSHAKE_TIMEOUT, self.acceptor.accept(stream)).await {
                Ok(Ok(stream)) => return (stream, addr),
                Ok(Err(err)) => eprintln!("REST API TLS handshake from {addr} failed: {err}"),
                Err(_) => eprintln!("REST API TLS handshake from {addr} timed out"),
            }
        }
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.tcp.local_addr()
    }
}
