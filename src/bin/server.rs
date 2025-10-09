use std::sync::{Arc, Mutex};

use russh::{
    keys::ssh_key::rand_core::OsRng,
    server::{Config, Handle, Handler, Server as RusshServer},
};
use tokio::net::TcpListener;
use tracing_subscriber::{Layer, layer::SubscriberExt, util::SubscriberInitExt};

#[tokio::main]
async fn main() {
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::fmt::Layer::default()
                .compact()
                .with_filter(
                    tracing_subscriber::EnvFilter::builder()
                        .with_default_directive(tracing::level_filters::LevelFilter::INFO.into())
                        // .with_default_directive(tracing::level_filters::LevelFilter::DEBUG.into())
                        .from_env_lossy(),
                ),
        )
        .try_init()
        .unwrap();

    let ssh_socket = TcpListener::bind(("0.0.0.0", 2222)).await.unwrap();
    let http_socket = TcpListener::bind(("0.0.0.0", 3000)).await.unwrap();
    let client = Arc::new(Mutex::default());
    let mut server = Server {
        client: client.clone(),
    };
    let config = Arc::new(Config {
        keys: vec![
            russh::keys::PrivateKey::random(&mut OsRng, russh::keys::Algorithm::Ed25519).unwrap(),
        ],
        ..Default::default()
    });
    tokio::spawn(async move {
        while let Ok((stream, _)) = http_socket.accept().await {
            let handle = client.lock().unwrap().clone();
            tokio::spawn(async move {
                let service = hyper::service::service_fn(
                    move |req: hyper::Request<hyper::body::Incoming>| proxy(req, handle.clone()),
                );
                let io = hyper_util::rt::TokioIo::new(stream);
                let server = hyper::server::conn::http1::Builder::new();
                let conn = server.serve_connection(io, service);
                let _ = conn.await;
            });
        }
    });

    // server.run_on_socket(config, &ssh_socket).await.unwrap()
    while let Ok((stream, address)) = ssh_socket.accept().await {
        let handler = server.new_client(Some(address));
        let config = config.clone();
        tokio::spawn(async move {
            let session = russh::server::run_stream(config, stream, handler)
                .await
                .unwrap();
            if let Err(err) = session.await {
                println!("Session failed: {err:?}");
            }
        });
    }
}

async fn proxy(
    request: hyper::Request<hyper::body::Incoming>,
    handle: Option<Handle>,
) -> Result<hyper::Response<hyper::body::Incoming>, String> {
    let Some(handle) = handle else {
        return Err("Missing handle".into());
    };
    let Ok(channel) = handle
        .channel_open_forwarded_tcpip("localhost", 3000, "", 12345)
        .await
    else {
        return Err("Channel closed".into());
    };

    let (mut sender, conn) =
        hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(channel.into_stream()))
            .await
            .unwrap();
    tokio::spawn(async move {
        let _ = conn.await;
    });
    sender
        .send_request(request)
        .await
        .map_err(|err| format!("Request failed: {:?}", err))
}

#[derive(Clone)]
struct Server {
    client: Arc<Mutex<Option<Handle>>>,
}

impl RusshServer for Server {
    type Handler = Self;

    fn new_client(&mut self, _peer_addr: Option<std::net::SocketAddr>) -> Self::Handler {
        println!("new client");
        self.clone()
    }
}

impl Handler for Server {
    type Error = russh::Error;

    async fn auth_password(
        &mut self,
        _user: &str,
        _password: &str,
    ) -> Result<russh::server::Auth, Self::Error> {
        Ok(russh::server::Auth::Accept)
    }

    async fn channel_open_session(
        &mut self,
        _channel: russh::Channel<russh::server::Msg>,
        _session: &mut russh::server::Session,
    ) -> Result<bool, Self::Error> {
        Ok(true)
    }

    async fn data(
        &mut self,
        _channel: russh::ChannelId,
        data: &[u8],
        _session: &mut russh::server::Session,
    ) -> Result<(), Self::Error> {
        if data == b"\x03" {
            Err(russh::Error::Disconnect)
        } else {
            Ok(())
        }
    }

    async fn tcpip_forward(
        &mut self,
        _address: &str,
        _port: &mut u32,
        session: &mut russh::server::Session,
    ) -> Result<bool, Self::Error> {
        println!("client requested tcpip_forward");
        *self.client.lock().unwrap() = Some(session.handle());
        Ok(true)
    }
}
