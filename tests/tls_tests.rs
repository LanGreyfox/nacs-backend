use std::{
    fs,
    path::PathBuf,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use nacs_backend::tls::load_or_generate_self_signed;
use rustls::pki_types::{CertificateDer, ServerName, pem::PemObject};
use tokio_rustls::{TlsAcceptor, TlsConnector};

fn temp_dir(prefix: &str) -> PathBuf {
    let base = std::env::temp_dir().join(format!(
        "{prefix}-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    fs::create_dir_all(&base).unwrap();
    base
}

#[tokio::test]
async fn self_signed_certificate_is_generated_reused_and_usable() {
    let dir = temp_dir("nacs-tls");
    let hosts = vec!["localhost".to_string(), "127.0.0.1".to_string()];

    let _first = load_or_generate_self_signed(&dir, &hosts).unwrap();
    let cert_path = dir.join("tls_cert.pem");
    let key_path = dir.join("tls_key.pem");
    let server_cert_path = dir.join("tls_server_cert.pem");
    let server_key_path = dir.join("tls_server_key.pem");
    assert!(cert_path.is_file());
    assert!(key_path.is_file());
    assert!(server_cert_path.is_file());
    assert!(server_key_path.is_file());
    let first_cert = fs::read(&cert_path).unwrap();
    let first_key = fs::read(&key_path).unwrap();
    let first_server_cert = fs::read(&server_cert_path).unwrap();
    let first_server_key = fs::read(&server_key_path).unwrap();

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        for path in [&key_path, &server_key_path] {
            let mode = fs::metadata(path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }
    }

    let certificates: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(&cert_path)
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert!(
        certificates[0]
            .as_ref()
            .windows(5)
            .any(|window| { window == [0x06, 0x03, 0x55, 0x1d, 0x13] })
    );

    let reused = load_or_generate_self_signed(&dir, &hosts).unwrap();
    assert_eq!(fs::read(&cert_path).unwrap(), first_cert);
    assert_eq!(fs::read(&key_path).unwrap(), first_key);
    assert_eq!(fs::read(&server_cert_path).unwrap(), first_server_cert);
    assert_eq!(fs::read(&server_key_path).unwrap(), first_server_key);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let acceptor = TlsAcceptor::from(reused);
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut tls = acceptor.accept(stream).await.unwrap();
        let mut buf = [0u8; 5];
        tokio::io::AsyncReadExt::read_exact(&mut tls, &mut buf)
            .await
            .unwrap();
        tokio::io::AsyncWriteExt::write_all(&mut tls, &buf)
            .await
            .unwrap();
    });

    let mut roots = rustls::RootCertStore::empty();
    for certificate in certificates {
        roots.add(certificate).unwrap();
    }
    let client_config = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_root_certificates(roots)
    .with_no_client_auth();
    let connector = TlsConnector::from(Arc::new(client_config));
    let stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    let server_name = ServerName::try_from("localhost").unwrap();
    let mut tls = connector.connect(server_name, stream).await.unwrap();
    tokio::io::AsyncWriteExt::write_all(&mut tls, b"hello")
        .await
        .unwrap();
    let mut response = [0u8; 5];
    tokio::io::AsyncReadExt::read_exact(&mut tls, &mut response)
        .await
        .unwrap();
    assert_eq!(&response, b"hello");
    server.await.unwrap();

    fs::remove_dir_all(&dir).unwrap();
}
