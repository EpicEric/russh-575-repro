use std::sync::Arc;

use axum::{
    Router,
    extract::{DefaultBodyLimit, Multipart},
    response::Html,
    routing::{get, post},
};
use russh::{
    Channel,
    client::{Config, Msg, Session, connect},
    keys::PublicKey,
};

static MAX_SIZE: usize = 200_000_000;

#[tokio::main]
async fn main() {
    let mut session = connect(Arc::new(Config::default()), "localhost:2222", Handler {})
        .await
        .unwrap();
    assert!(
        session
            .authenticate_password("user", "password")
            .await
            .unwrap()
            .success()
    );
    session.tcpip_forward("localhost", 3000).await.unwrap();
    session.await.expect("connection closed unexpectedly");
}

struct Handler;

impl russh::client::Handler for Handler {
    type Error = russh::Error;

    async fn check_server_key(
        &mut self,
        _server_public_key: &PublicKey,
    ) -> Result<bool, Self::Error> {
        Ok(true)
    }

    async fn server_channel_open_forwarded_tcpip(
        &mut self,
        channel: Channel<Msg>,
        _connected_address: &str,
        _connected_port: u32,
        _originator_address: &str,
        _originator_port: u32,
        _session: &mut Session,
    ) -> Result<(), Self::Error> {
        tokio::spawn(async move {
            let router = Router::new()
                .route(
                    "/",
                    get(async || {
                        Html(
                            r#"
                <form action="/form" method="post" enctype="multipart/form-data">
                    <input name="name" required />
                    <input name="file" type="file" />
                    <button type="submit">Submit</button>
                </form>
                "#,
                        )
                    }),
                )
                .route(
                    "/form",
                    post(async |mut multipart: Multipart| {
                        let mut res = String::new();
                        while let Ok(Some(mut field)) = multipart.next_field().await {
                            match field.name().unwrap() {
                                "name" => {
                                    res = format!(
                                        "<p>Your name is: {}</p>",
                                        field.text().await.unwrap()
                                    );
                                }
                                "file" => while let Ok(Some(_)) = field.chunk().await {},
                                _ => (),
                            }
                        }
                        Html(res)
                    })
                    .layer(DefaultBodyLimit::max(MAX_SIZE)),
                );
            hyper::server::conn::http1::Builder::new()
                .serve_connection(
                    hyper_util::rt::TokioIo::new(channel.into_stream()),
                    hyper_util::service::TowerToHyperService::new(router.into_service()),
                )
                .await
                .expect("Invalid request");
        });
        Ok(())
    }
}
