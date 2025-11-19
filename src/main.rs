use std::{
    collections::HashSet,
    convert::Infallible,
    net::{IpAddr, SocketAddr},
    str::FromStr,
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result, anyhow};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use bytes::{Buf, Bytes, BytesMut};
use clap::Parser;
use h3::server::{Connection as H3Connection, RequestResolver, RequestStream};
use h3_quinn::Connection;
use http3 as http03;
use hyper::{
    Body,
    body::HttpBody as _,
    client::{Client, HttpConnector},
    http::{Method, Request, Response, StatusCode, Uri, Version, header, uri::Authority},
    service::{make_service_fn, service_fn},
};
use hyper_tls::HttpsConnector;
use quinn::{
    Endpoint, IdleTimeout, ServerConfig, TransportConfig, crypto::rustls::QuicServerConfig,
};
use tokio::{io, net::TcpStream, sync::watch};
use tracing::{error, info, warn};

#[derive(Parser, Debug)]
#[command(name = "rusty", version, about = "HTTP/2+HTTP/3 proxy", long_about = None)]
struct Args {
    /// TCP/UDP port to bind the proxy on.
    #[arg(long, default_value_t = 8080)]
    port: u16,
    /// Address to bind. Defaults to 0.0.0.0 (all IPv4 interfaces).
    #[arg(long, default_value = "0.0.0.0")]
    host: IpAddr,
}

#[tokio::main]
async fn main() -> Result<()> {
    init_tracing();
    let args = Args::parse();
    let bind_addr = SocketAddr::new(args.host, args.port);
    let proxy = Arc::new(Proxy::new()?);

    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let mut http_task = tokio::spawn(run_http_server(
        bind_addr,
        proxy.clone(),
        shutdown_rx.clone(),
    ));
    let mut http3_task = tokio::spawn(run_http3_server(
        bind_addr,
        proxy.clone(),
        shutdown_rx.clone(),
    ));

    info!("Listening for HTTP/1.1 + HTTP/2 on tcp://{bind_addr}");
    info!("Listening for HTTP/3 on udp://{bind_addr}");

    tokio::select! {
        res = &mut http_task => {
            if let Err(err) = res.context("HTTP/1.1/2 server task failed")?.context("HTTP/1.1/2 server returned error") {
                error!("{err:?}");
            }
        }
        res = &mut http3_task => {
            if let Err(err) = res.context("HTTP/3 server task failed")?.context("HTTP/3 server returned error") {
                error!("{err:?}");
            }
        }
        _ = tokio::signal::ctrl_c() => {
            info!("Shutdown signal received");
        }
    }

    let _ = shutdown_tx.send(true);

    if !http_task.is_finished() {
        if let Err(err) = http_task
            .await
            .context("HTTP/1.1/2 server shutdown failed")?
        {
            error!("{err:?}");
        }
    }
    if !http3_task.is_finished() {
        if let Err(err) = http3_task.await.context("HTTP/3 server shutdown failed")? {
            error!("{err:?}");
        }
    }

    Ok(())
}

fn init_tracing() {
    if std::env::var("RUST_LOG").is_err() {
        unsafe {
            std::env::set_var("RUST_LOG", "info");
        }
    }
    let fmt = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env());
    fmt.init();
}

#[derive(Clone)]
struct Proxy {
    client: Client<HttpsConnector<HttpConnector>, Body>,
}

impl Proxy {
    fn new() -> Result<Self> {
        let https = HttpsConnector::new();
        let client = Client::builder()
            .http2_adaptive_window(true)
            .pool_idle_timeout(Duration::from_secs(30))
            .build::<_, Body>(https);
        Ok(Self { client })
    }

    async fn handle_http(&self, req: Request<Body>) -> Response<Body> {
        match req.method() {
            &Method::CONNECT => match self.handle_connect(req).await {
                Ok(resp) => resp,
                Err(err) => {
                    error!("CONNECT tunnel failed: {err:?}");
                    build_error_response(StatusCode::BAD_GATEWAY, "CONNECT failed")
                }
            },
            _ => match self.forward_request(req).await {
                Ok(resp) => resp,
                Err(err) => {
                    error!("Request forwarding failed: {err:?}");
                    build_error_response(StatusCode::BAD_GATEWAY, "Upstream error")
                }
            },
        }
    }

    async fn forward_request(&self, req: Request<Body>) -> Result<Response<Body>> {
        let (mut parts, body) = req.into_parts();
        let target = resolve_target_uri(&parts)?;
        parts.uri = target.clone();
        if let Some(authority) = target.authority() {
            parts.headers.insert(
                header::HOST,
                header::HeaderValue::from_str(authority.as_str())?,
            );
        }
        sanitize_headers(&mut parts.headers);

        let forwarded = Request::from_parts(parts, body);
        let response = self.client.request(forwarded).await?;
        Ok(response)
    }

    async fn handle_connect(&self, req: Request<Body>) -> Result<Response<Body>> {
        let authority = req
            .uri()
            .authority()
            .ok_or_else(|| anyhow!("CONNECT requires host:port target"))?
            .clone();
        let host = authority.host().to_owned();
        let port = authority.port_u16().unwrap_or(443);
        let upgraded = hyper::upgrade::on(req);
        tokio::spawn(async move {
            match upgraded.await {
                Ok(mut upgraded) => match TcpStream::connect((host.as_str(), port)).await {
                    Ok(mut server) => {
                        if let Err(err) = io::copy_bidirectional(&mut upgraded, &mut server).await {
                            error!("CONNECT tunnel copy failed: {err:?}");
                        }
                    }
                    Err(err) => {
                        error!("Failed to connect to {host}:{port} - {err:?}");
                    }
                },
                Err(err) => {
                    error!("Failed to upgrade CONNECT tunnel: {err:?}");
                }
            }
        });

        Response::builder()
            .status(StatusCode::OK)
            .body(Body::empty())
            .context("building CONNECT response")
    }
}

async fn run_http_server(
    addr: SocketAddr,
    proxy: Arc<Proxy>,
    shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let service = make_service_fn(move |_conn| {
        let proxy = proxy.clone();
        async move {
            Ok::<_, Infallible>(service_fn(move |req| {
                let proxy = proxy.clone();
                async move { Ok::<_, Infallible>(proxy.handle_http(req).await) }
            }))
        }
    });

    let server = hyper::Server::bind(&addr).serve(service);
    server
        .with_graceful_shutdown(wait_for_shutdown(shutdown))
        .await
        .context("HTTP server failure")
}

async fn run_http3_server(
    addr: SocketAddr,
    proxy: Arc<Proxy>,
    shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let (endpoint, cert_info) = configure_quic_endpoint(addr)?;
    info!(
        "HTTP/3 certificate fingerprint: {}",
        cert_info.fingerprint_hex
    );
    info!("HTTP/3 self-signed certificate (PEM):\n{}", cert_info.pem);

    serve_quic(endpoint, proxy, shutdown).await
}

async fn serve_quic(
    endpoint: Endpoint,
    proxy: Arc<Proxy>,
    shutdown: watch::Receiver<bool>,
) -> Result<()> {
    loop {
        tokio::select! {
            _ = wait_for_shutdown(shutdown.clone()) => {
                endpoint.close(0u32.into(), b"shutdown");
                endpoint.wait_idle().await;
                return Ok(());
            }
            connecting = endpoint.accept() => {
                match connecting {
                    Some(incoming) => {
                        let proxy = proxy.clone();
                        tokio::spawn(async move {
                            if let Err(err) = handle_h3_connection(incoming, proxy).await {
                                error!("HTTP/3 connection failed: {err:?}");
                            }
                        });
                    }
                    None => {
                        warn!("QUIC endpoint closed");
                        return Ok(());
                    }
                }
            }
        }
    }
}

async fn handle_h3_connection(incoming: quinn::Incoming, proxy: Arc<Proxy>) -> Result<()> {
    let connection = incoming
        .await
        .context("Failed to establish QUIC connection")?;
    let mut h3_conn: H3Connection<_, Bytes> = H3Connection::new(Connection::new(connection))
        .await
        .context("Failed to initialize HTTP/3 connection")?;

    while let Some(resolver) = h3_conn
        .accept()
        .await
        .context("Failed while accepting HTTP/3 stream")?
    {
        let proxy = proxy.clone();
        tokio::spawn(async move {
            if let Err(err) = handle_h3_request(resolver, proxy).await {
                error!("HTTP/3 stream error: {err:?}");
            }
        });
    }

    Ok(())
}

async fn handle_h3_request<C>(resolver: RequestResolver<C, Bytes>, proxy: Arc<Proxy>) -> Result<()>
where
    C: h3::quic::Connection<Bytes>,
    C::BidiStream: h3::quic::SendStream<Bytes> + h3::quic::RecvStream,
{
    let (request, mut stream) = resolver.resolve_request().await?;

    if request.method() == http03::Method::CONNECT {
        let mut resp = http03::Response::builder()
            .status(http03::StatusCode::NOT_IMPLEMENTED)
            .body(())
            .unwrap();
        resp.headers_mut().insert(
            http03::header::CONTENT_LENGTH,
            http03::HeaderValue::from_static("0"),
        );
        stream.send_response(resp).await?;
        stream.finish().await?;
        return Ok(());
    }

    let body_bytes = collect_h3_body(&mut stream).await?;
    let mut proxied_req = convert_h3_request(request, body_bytes)?;
    sanitize_headers(proxied_req.headers_mut());
    let response = proxy
        .forward_request(proxied_req)
        .await
        .unwrap_or_else(|err| {
            error!("HTTP/3 forward error: {err:?}");
            build_error_response(StatusCode::BAD_GATEWAY, "Upstream error")
        });

    send_h3_response(stream, response).await?;
    Ok(())
}

async fn collect_h3_body<S>(stream: &mut RequestStream<S, Bytes>) -> Result<Bytes>
where
    S: h3::quic::RecvStream,
{
    let mut body = BytesMut::new();
    while let Some(mut chunk) = stream.recv_data().await? {
        while chunk.has_remaining() {
            let slice = chunk.chunk();
            body.extend_from_slice(slice);
            let len = slice.len();
            chunk.advance(len);
        }
    }
    Ok(body.freeze())
}

async fn send_h3_response<S>(
    mut stream: RequestStream<S, Bytes>,
    response: Response<Body>,
) -> Result<()>
where
    S: h3::quic::SendStream<Bytes> + h3::quic::RecvStream,
{
    let (mut parts, mut body) = response.into_parts();
    sanitize_headers(&mut parts.headers);
    let h3_response = hyper_parts_to_h3_response(parts)?;
    stream.send_response(h3_response).await?;

    while let Some(chunk) = body.data().await {
        let chunk = chunk?;
        if !chunk.is_empty() {
            stream.send_data(chunk).await?;
        }
    }
    if let Some(trailers) = body.trailers().await? {
        let trailers = convert_headers_to_h3(trailers)?;
        stream.send_trailers(trailers).await?;
    }
    stream.finish().await?;
    Ok(())
}

fn convert_h3_request(request: http03::Request<()>, body: Bytes) -> Result<Request<Body>> {
    let (parts, _) = request.into_parts();
    let method = Method::from_bytes(parts.method.as_str().as_bytes())
        .context("Invalid HTTP method in HTTP/3 request")?;
    let uri = Uri::from_str(&parts.uri.to_string()).context("Invalid HTTP/3 URI")?;
    let version = map_version_to_hyper(parts.version);
    let mut req = Request::builder()
        .method(method)
        .uri(uri)
        .version(version)
        .body(Body::from(body))
        .context("Failed to build proxied request")?;
    *req.headers_mut() = convert_headers_to_hyper(parts.headers)?;
    Ok(req)
}

fn hyper_parts_to_h3_response(parts: hyper::http::response::Parts) -> Result<http03::Response<()>> {
    let status =
        http03::StatusCode::from_u16(parts.status.as_u16()).context("Invalid status code")?;
    let mut response = http03::Response::builder()
        .status(status)
        .version(map_version_to_h3(parts.version))
        .body(())
        .map_err(|err| anyhow!("Failed to build HTTP/3 response: {err}"))?;
    *response.headers_mut() = convert_headers_to_h3(parts.headers)?;
    Ok(response)
}

fn convert_headers_to_hyper(headers: http03::HeaderMap) -> Result<header::HeaderMap> {
    let mut result = header::HeaderMap::new();
    for (name, value) in headers.into_iter() {
        if let Some(name) = name {
            let header_name = header::HeaderName::from_bytes(name.as_str().as_bytes())
                .context("Invalid header name in HTTP/3 request")?;
            let header_value = header::HeaderValue::from_bytes(value.as_bytes())
                .context("Invalid header value in HTTP/3 request")?;
            result.append(header_name, header_value);
        }
    }
    Ok(result)
}

fn convert_headers_to_h3(headers: header::HeaderMap) -> Result<http03::HeaderMap> {
    let mut result = http03::HeaderMap::new();
    for (name, value) in headers.into_iter() {
        if let Some(name) = name {
            let header_name = http03::header::HeaderName::from_bytes(name.as_str().as_bytes())
                .context("Invalid header name for HTTP/3 response")?;
            let header_value = http03::HeaderValue::from_bytes(value.as_bytes())
                .context("Invalid header value for HTTP/3 response")?;
            result.append(header_name, header_value);
        }
    }
    Ok(result)
}

fn map_version_to_hyper(version: http03::Version) -> Version {
    match version {
        http03::Version::HTTP_09 => Version::HTTP_09,
        http03::Version::HTTP_10 => Version::HTTP_10,
        http03::Version::HTTP_11 => Version::HTTP_11,
        http03::Version::HTTP_2 => Version::HTTP_2,
        http03::Version::HTTP_3 => Version::HTTP_3,
        _ => Version::HTTP_11,
    }
}

fn map_version_to_h3(version: Version) -> http03::Version {
    match version {
        Version::HTTP_09 => http03::Version::HTTP_09,
        Version::HTTP_10 => http03::Version::HTTP_10,
        Version::HTTP_11 => http03::Version::HTTP_11,
        Version::HTTP_2 => http03::Version::HTTP_2,
        Version::HTTP_3 => http03::Version::HTTP_3,
        _ => http03::Version::HTTP_11,
    }
}

fn sanitize_headers(headers: &mut header::HeaderMap) {
    static FILTERED: &[&str] = &[
        "forwarded",
        "x-forwarded-for",
        "x-forwarded-host",
        "x-forwarded-proto",
        "via",
        "x-real-ip",
        "proxy-authorization",
        "proxy-authenticate",
        "proxy-connection",
    ];
    for key in FILTERED {
        headers.remove(*key);
    }

    let connection_headers = headers
        .get(header::CONNECTION)
        .and_then(|value| value.to_str().ok())
        .map(|v| {
            v.split(',')
                .map(|token| token.trim().to_ascii_lowercase())
                .collect::<HashSet<_>>()
        });

    if let Some(tokens) = connection_headers {
        for token in tokens {
            headers.remove(token.as_str());
        }
    }

    headers.remove(header::CONNECTION);
    headers.remove(header::TE);
    headers.remove("keep-alive");
    headers.remove(header::TRANSFER_ENCODING);
    headers.remove(header::UPGRADE);
}

fn resolve_target_uri(parts: &hyper::http::request::Parts) -> Result<Uri> {
    if parts.uri.scheme().is_some() && parts.uri.authority().is_some() {
        return Ok(parts.uri.clone());
    }

    let host = parts
        .headers
        .get(header::HOST)
        .ok_or_else(|| anyhow!("Missing host header"))?
        .to_str()?;
    let authority = Authority::from_str(host)?;
    let scheme = parts.uri.scheme_str().unwrap_or("http");
    let path_and_query = parts
        .uri
        .path_and_query()
        .map(|p| p.as_str())
        .unwrap_or("/");
    let uri = format!("{scheme}://{}{path_and_query}", authority);
    Ok(Uri::from_str(&uri)?)
}

fn build_error_response(status: StatusCode, message: &str) -> Response<Body> {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
        .body(Body::from(message.to_string()))
        .unwrap_or_else(|_| Response::new(Body::empty()))
}

async fn wait_for_shutdown(mut shutdown: watch::Receiver<bool>) {
    if *shutdown.borrow() {
        return;
    }
    let _ = shutdown.changed().await;
}

struct CertificateInfo {
    pem: String,
    fingerprint_hex: String,
}

fn configure_quic_endpoint(addr: SocketAddr) -> Result<(Endpoint, CertificateInfo)> {
    use quinn::rustls::{
        self,
        pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer},
    };
    use rcgen::{Certificate, CertificateParams, SanType};

    let mut params = CertificateParams::new(vec!["localhost".into(), "rusty-proxy".into()]);
    if !addr.ip().is_unspecified() {
        params.subject_alt_names.push(SanType::IpAddress(addr.ip()));
    }
    let cert = Certificate::from_params(params)?;
    let cert_der_bytes = cert.serialize_der()?;
    let cert_der = rustls::pki_types::CertificateDer::from(cert_der_bytes.clone());
    let key = PrivatePkcs8KeyDer::from(cert.serialize_private_key_der());

    let pem = format!(
        "-----BEGIN CERTIFICATE-----\n{}\n-----END CERTIFICATE-----",
        STANDARD.encode(&cert_der_bytes)
    );
    let fingerprint_hex = sha256_hex(&cert_der_bytes);

    let mut server_crypto = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(vec![cert_der.clone()], PrivateKeyDer::Pkcs8(key))?;
    server_crypto.alpn_protocols = vec![b"h3".to_vec()];

    let mut transport_config = TransportConfig::default();
    transport_config.keep_alive_interval(Some(Duration::from_secs(5)));
    transport_config.max_idle_timeout(Some(
        IdleTimeout::try_from(Duration::from_secs(30)).expect("valid idle timeout"),
    ));

    let mut server_config =
        ServerConfig::with_crypto(Arc::new(QuicServerConfig::try_from(server_crypto)?));
    server_config.transport_config(Arc::new(transport_config));

    let endpoint = Endpoint::server(server_config, addr)?;
    Ok((
        endpoint,
        CertificateInfo {
            pem,
            fingerprint_hex,
        },
    ))
}

fn sha256_hex(data: &[u8]) -> String {
    use sha2::{Digest, Sha256};

    let mut hasher = Sha256::new();
    hasher.update(data);
    let digest = hasher.finalize();
    digest
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<Vec<_>>()
        .join(":")
}
