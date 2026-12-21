use std::{
    fs,
    io::{self, Write},
    net::{IpAddr, Ipv4Addr, SocketAddr},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use rcgen::{
    CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, KeyPair, KeyUsagePurpose, SanType,
};
use rustls::{
    ServerConfig,
    pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
};
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::{TlsAcceptor, server::TlsStream};

const SELF_SIGNED_CERT_FILE: &str = "tls_cert.pem";
const SELF_SIGNED_KEY_FILE: &str = "tls_key.pem";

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

/// Loads the persisted self-signed certificate/key pair from `sqlite_dir`, or
/// generates and stores a new pair when the files are missing or unusable.
pub fn load_or_generate_self_signed(
    sqlite_dir: &Path,
    host_names: &[String],
) -> io::Result<Arc<ServerConfig>> {
    let cert_path = sqlite_dir.join(SELF_SIGNED_CERT_FILE);
    let key_path = sqlite_dir.join(SELF_SIGNED_KEY_FILE);

    if cert_path.is_file() && key_path.is_file() {
        match load_server_config(&cert_path, &key_path) {
            Ok(config) => {
                println!("Using self-signed TLS certificate {}", cert_path.display());
                return Ok(Arc::new(config));
            }
            Err(err) => {
                eprintln!(
                    "Existing TLS certificate {} could not be loaded ({err}); generating a new one",
                    cert_path.display()
                );
            }
        }
    }

    generate_self_signed_files(&cert_path, &key_path, host_names)?;
    let config = load_server_config(&cert_path, &key_path)?;
    println!(
        "Generated self-signed TLS certificate {}",
        cert_path.display()
    );
    Ok(Arc::new(config))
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
    if let Some((short, _)) = host.split_once('.')
        && !short.is_empty()
        && !hosts
            .iter()
            .any(|existing| existing.eq_ignore_ascii_case(short))
    {
        hosts.push(short.to_string());
    }
}

fn generate_self_signed_files(
    cert_path: &Path,
    key_path: &Path,
    host_names: &[String],
) -> io::Result<()> {
    let key_pair = KeyPair::generate()
        .map_err(|err| io::Error::other(format!("failed to generate TLS key: {err}")))?;

    let mut params = CertificateParams::new(Vec::<String>::new())
        .map_err(|err| io::Error::other(format!("failed to build certificate params: {err}")))?;
    for host in host_names {
        if let Ok(ip) = host.parse::<IpAddr>() {
            params.subject_alt_names.push(SanType::IpAddress(ip));
        } else if let Ok(dns_name) = host.as_str().try_into() {
            params.subject_alt_names.push(SanType::DnsName(dns_name));
        }
    }
    if params.subject_alt_names.is_empty() {
        params
            .subject_alt_names
            .push(SanType::IpAddress(IpAddr::V4(Ipv4Addr::LOCALHOST)));
    }
    params
        .distinguished_name
        .push(DnType::CommonName, "nacs-backend");
    params.is_ca = IsCa::NoCa;
    params.key_usages = vec![
        KeyUsagePurpose::DigitalSignature,
        KeyUsagePurpose::KeyEncipherment,
    ];
    params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];

    let certificate = params
        .self_signed(&key_pair)
        .map_err(|err| io::Error::other(format!("failed to generate TLS certificate: {err}")))?;

    if let Some(parent) = cert_path.parent() {
        fs::create_dir_all(parent)?;
    }
    write_private_file(key_path, key_pair.serialize_pem().as_bytes())?;
    write_file(cert_path, certificate.pem().as_bytes())?;
    Ok(())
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
