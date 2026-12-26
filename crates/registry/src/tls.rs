//! A certificate for the registry's name, trusted only inside sandboxes. The
//! keys exist only in this process's memory.
use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair, KeyUsagePurpose};
use rustls::pki_types::PrivatePkcs8KeyDer;
use std::{io, net::SocketAddr, sync::Arc, time::Duration};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::mpsc,
};
use tokio_rustls::{server::TlsStream, TlsAcceptor};

pub struct Identity {
    acceptor: TlsAcceptor,
    /// Names to resolve to the listener, a blank line, then the authority's
    /// certificate in PEM.
    pub introduction: String,
}

impl Identity {
    pub fn new(names: Vec<String>) -> Result<Self, String> {
        let text = |e: rcgen::Error| format!("registry certificate: {e}");
        let mut authority = CertificateParams::default();
        authority.is_ca = IsCa::Ca(BasicConstraints::Constrained(0));
        authority.key_usages = vec![KeyUsagePurpose::KeyCertSign];
        authority
            .distinguished_name
            .push(DnType::CommonName, "Regional package gateway");
        let authority_key = KeyPair::generate().map_err(text)?;
        let authority_certificate = authority.self_signed(&authority_key).map_err(text)?;
        let introduction = format!("{}\n\n{}", names.join("\n"), authority_certificate.pem());
        let key = KeyPair::generate().map_err(text)?;
        let certificate = CertificateParams::new(names)
            .and_then(|params| params.signed_by(&key, &Issuer::new(authority, authority_key)))
            .map_err(text)?;
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let mut config = rustls::ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map(|builder| builder.with_no_client_auth())
            .and_then(|builder| {
                builder.with_single_cert(
                    vec![certificate.der().clone()],
                    PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
                )
            })
            .map_err(|e| format!("registry certificate: {e}"))?;
        config.alpn_protocols = vec![b"http/1.1".to_vec()];
        Ok(Self {
            acceptor: TlsAcceptor::from(Arc::new(config)),
            introduction,
        })
    }

    pub fn listen(&self, listener: TcpListener) -> io::Result<Listener> {
        let address = listener.local_addr()?;
        let (ready, connections) = mpsc::channel(64);
        let acceptor = self.acceptor.clone();
        // One slow handshake must not hold up the others.
        tokio::spawn(async move {
            loop {
                let stream = tokio::select! {
                    accepted = listener.accept() => match accepted {
                        Ok((stream, _)) => stream,
                        Err(_) => {
                            tokio::time::sleep(Duration::from_millis(50)).await;
                            continue;
                        }
                    },
                    _ = ready.closed() => return,
                };
                let (acceptor, ready) = (acceptor.clone(), ready.clone());
                tokio::spawn(async move {
                    let _ = stream.set_nodelay(true);
                    let handshake =
                        tokio::time::timeout(Duration::from_secs(10), acceptor.accept(stream));
                    if let Ok(Ok(stream)) = handshake.await {
                        let _ = ready.send(stream).await;
                    }
                });
            }
        });
        Ok(Listener {
            connections,
            address,
        })
    }
}

pub struct Listener {
    connections: mpsc::Receiver<TlsStream<TcpStream>>,
    address: SocketAddr,
}

impl axum::serve::Listener for Listener {
    type Io = TlsStream<TcpStream>;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        match self.connections.recv().await {
            Some(stream) => (stream, self.address),
            // The accept loop only ends after this listener is dropped.
            None => std::future::pending().await,
        }
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        Ok(self.address)
    }
}
