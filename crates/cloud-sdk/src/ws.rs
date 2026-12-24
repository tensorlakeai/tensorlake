//! Proxy-aware WebSocket connector honoring `HTTPS_PROXY`, `HTTP_PROXY`,
//! `ALL_PROXY`, and `NO_PROXY` via HTTP `CONNECT` (`http://` and `https://`).

use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use http::header::HeaderValue;
use hyper_util::client::proxy::matcher::{Intercept, Matcher};
use rustls::pki_types::ServerName;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::TcpStream;
use tokio_tungstenite::{
    Connector, MaybeTlsStream, WebSocketStream,
    tungstenite::{self, client::IntoClientRequest, handshake::client::Response},
};

use crate::http_transport;

const MAX_PROXY_RESPONSE_BYTES: usize = 16 * 1024;

/// Underlying byte transport beneath the WebSocket TLS and framing layers.
#[derive(Debug)]
pub struct WsTransport(WsTransportInner);

#[derive(Debug)]
enum WsTransportInner {
    Plain(TcpStream),
    Tls(Box<tokio_rustls::client::TlsStream<TcpStream>>),
}

impl WsTransport {
    #[cfg(test)]
    pub(crate) fn plain(stream: TcpStream) -> Self {
        Self(WsTransportInner::Plain(stream))
    }
}

macro_rules! fwd_io {
    ($self:expr, $m:ident $(, $a:expr)*) => {
        match &mut $self.get_mut().0 {
            WsTransportInner::Plain(s) => Pin::new(s).$m($($a),*),
            WsTransportInner::Tls(s) => Pin::new(s.as_mut()).$m($($a),*),
        }
    };
}

impl AsyncRead for WsTransport {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        b: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        fwd_io!(self, poll_read, cx, b)
    }
}

impl AsyncWrite for WsTransport {
    fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, b: &[u8]) -> Poll<io::Result<usize>> {
        fwd_io!(self, poll_write, cx, b)
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        fwd_io!(self, poll_flush, cx)
    }
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        fwd_io!(self, poll_shutdown, cx)
    }
}

pub type ProxyWebSocketStream = WebSocketStream<MaybeTlsStream<WsTransport>>;
type ConnectResult = Result<(ProxyWebSocketStream, Response), WsConnectError>;

/// Errors from establishing a WebSocket connection (never includes credentials).
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum WsConnectError {
    #[error("{0}")]
    InvalidTarget(String),
    #[error("proxy CONNECT failed with HTTP {status}")]
    ProxyStatus { status: u16 },
    #[error("proxy connection failed: {source}")]
    ProxyIo {
        #[source]
        source: io::Error,
    },
    #[error("proxy connection failed: {0}")]
    Proxy(String),
    #[error("websocket connection timed out")]
    Timeout,
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error(transparent)]
    WebSocket(#[from] tungstenite::Error),
}

fn proxy_err(msg: impl Into<String>) -> WsConnectError {
    WsConnectError::Proxy(msg.into())
}

fn proxy_io(source: io::Error) -> WsConnectError {
    WsConnectError::ProxyIo { source }
}

fn target_err(msg: impl Into<String>) -> WsConnectError {
    WsConnectError::InvalidTarget(msg.into())
}

/// Raw proxy settings matching `hyper-util`'s env-var precedence while
/// failing closed on unrecognized schemes, malformed authorities/ports,
/// non-UTF-8 env vars, and honoring `NO_PROXY=*` for both hostnames and IPs.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
enum EnvValue {
    #[default]
    Unset,
    Valid(String),
    InvalidUtf8,
}

impl EnvValue {
    fn from_option(v: Option<String>) -> Self {
        match v {
            Some(s) if !s.trim().is_empty() => Self::Valid(s),
            _ => Self::Unset,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub(crate) struct ProxyConfig {
    http: EnvValue,
    https: EnvValue,
    all: EnvValue,
    no: EnvValue,
}

struct ResolvedProxy {
    is_https: bool,
    connect_host: String,
    port: u16,
    basic_auth: Option<HeaderValue>,
}

impl ProxyConfig {
    pub(crate) fn from_env() -> Self {
        // Match hyper-util's CGI convention: ignore proxy env vars under REQUEST_METHOD.
        if std::env::var_os("REQUEST_METHOD").is_some() {
            return Self::disabled();
        }
        Self {
            http: first_env(&["HTTP_PROXY", "http_proxy"]),
            https: first_env(&["HTTPS_PROXY", "https_proxy"]),
            all: first_env(&["ALL_PROXY", "all_proxy"]),
            no: first_env(&["NO_PROXY", "no_proxy"]),
        }
    }

    pub(crate) fn disabled() -> Self {
        Self::default()
    }

    #[cfg(test)]
    pub(crate) fn from_values(
        http: Option<String>,
        https: Option<String>,
        all: Option<String>,
        no: impl Into<String>,
    ) -> Self {
        let no = no.into();
        Self {
            http: EnvValue::from_option(http),
            https: EnvValue::from_option(https),
            all: EnvValue::from_option(all),
            no: if no.trim().is_empty() {
                EnvValue::Unset
            } else {
                EnvValue::Valid(no)
            },
        }
    }

    fn resolve(&self, lookup_uri: &http::Uri) -> Result<Option<ResolvedProxy>, WsConnectError> {
        let no_invalid_utf8 = match &self.no {
            EnvValue::Valid(no) => {
                if no.split(',').any(|entry| entry.trim() == "*") {
                    return Ok(None);
                }
                let no_check = Matcher::builder()
                    .all("http://proxy.invalid:80")
                    .no(no)
                    .build();
                if no_check.intercept(lookup_uri).is_none() {
                    return Ok(None);
                }
                false
            }
            EnvValue::Unset => false,
            EnvValue::InvalidUtf8 => true,
        };

        let scheme_val = match lookup_uri.scheme_str() {
            Some("https") => &self.https,
            Some("http") => &self.http,
            _ => return Ok(None),
        };
        let raw = match scheme_val {
            EnvValue::InvalidUtf8 => {
                return Err(proxy_err(
                    "proxy environment variable contains invalid UTF-8",
                ));
            }
            EnvValue::Valid(s) => s.trim(),
            EnvValue::Unset => match &self.all {
                EnvValue::InvalidUtf8 => {
                    return Err(proxy_err(
                        "proxy environment variable contains invalid UTF-8",
                    ));
                }
                EnvValue::Valid(s) => s.trim(),
                EnvValue::Unset => return Ok(None),
            },
        };
        if no_invalid_utf8 {
            return Err(proxy_err(
                "NO_PROXY environment variable contains invalid UTF-8",
            ));
        }
        let intercept = Matcher::builder()
            .all(raw)
            .build()
            .intercept(lookup_uri)
            .ok_or_else(|| invalid_raw_proxy_err(raw))?;
        parse_resolved_proxy(&intercept).map(Some)
    }
}

fn first_env(names: &[&str]) -> EnvValue {
    for name in names {
        match std::env::var(name) {
            Ok(val) => return EnvValue::from_option(Some(val)),
            Err(std::env::VarError::NotUnicode(_)) => return EnvValue::InvalidUtf8,
            Err(std::env::VarError::NotPresent) => continue,
        }
    }
    EnvValue::Unset
}

fn parse_resolved_proxy(intercept: &Intercept) -> Result<ResolvedProxy, WsConnectError> {
    let uri = intercept.uri();
    let (is_https, default_port) = match uri.scheme_str() {
        Some(s) if s.eq_ignore_ascii_case("http") => (false, 80u16),
        Some(s) if s.eq_ignore_ascii_case("https") => (true, 443u16),
        Some(s) => return Err(proxy_err(format!("unsupported proxy scheme `{s}`"))),
        None => return Err(proxy_err("proxy URL is missing a scheme")),
    };
    let authority = uri
        .authority()
        .ok_or_else(|| proxy_err("proxy URL missing host"))?
        .as_str();
    let (host, port) = parse_authority_host_port(authority, default_port)
        .map_err(|r| proxy_err(format!("proxy URL {r}")))?;
    Ok(ResolvedProxy {
        is_https,
        connect_host: unbracket(host).to_owned(),
        port,
        basic_auth: intercept.basic_auth().cloned(),
    })
}

fn invalid_raw_proxy_err(raw: &str) -> WsConnectError {
    if let Some((scheme, _)) = raw.split_once("://") {
        let valid_scheme = !scheme.is_empty()
            && scheme
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'));
        if valid_scheme
            && !scheme.eq_ignore_ascii_case("http")
            && !scheme.eq_ignore_ascii_case("https")
        {
            return proxy_err(format!("unsupported proxy scheme `{scheme}`"));
        }
    }
    proxy_err("invalid proxy URL")
}

/// Connect to a WebSocket endpoint, honoring proxy environment variables.
pub async fn connect_async<R: IntoClientRequest + Unpin>(
    request: R,
) -> Result<(ProxyWebSocketStream, Response), WsConnectError> {
    connect_inner(request, None, &ProxyConfig::from_env(), None).await
}

/// Connect to a WebSocket endpoint with an end-to-end timeout covering proxy
/// TCP/TLS, HTTP `CONNECT`, target TLS, and the WebSocket upgrade handshake.
pub async fn connect_async_with_timeout<R: IntoClientRequest + Unpin>(
    request: R,
    connect_timeout: Duration,
) -> Result<(ProxyWebSocketStream, Response), WsConnectError> {
    let proxy = ProxyConfig::from_env();
    connect_with_proxy_and_timeout(request, connect_timeout, None, &proxy).await
}

pub(crate) async fn connect_with_proxy_and_timeout<R: IntoClientRequest + Unpin>(
    request: R,
    timeout: Duration,
    connector: Option<Connector>,
    proxy: &ProxyConfig,
) -> ConnectResult {
    let fut = connect_inner(request, connector, proxy, None);
    tokio::time::timeout(timeout, fut)
        .await
        .map_err(|_| WsConnectError::Timeout)?
}

async fn connect_inner<R: IntoClientRequest + Unpin>(
    request: R,
    connector: Option<Connector>,
    proxy: &ProxyConfig,
    proxy_tls: Option<Arc<rustls::ClientConfig>>,
) -> ConnectResult {
    http_transport::ensure_rustls_provider();
    let req = request.into_client_request()?;
    let (host, port, authority, lookup_uri) = parse_target_endpoint(req.uri())?;
    let tls_conn =
        connector.unwrap_or_else(|| Connector::Rustls(http_transport::rustls_client_config()));
    let transport = if let Some(resolved) = proxy.resolve(&lookup_uri)? {
        establish_proxy_tunnel(&resolved, &authority, proxy_tls).await?
    } else {
        let tcp = TcpStream::connect((unbracket(&host), port)).await?;
        tcp.set_nodelay(true)?;
        WsTransport(WsTransportInner::Plain(tcp))
    };
    let res =
        tokio_tungstenite::client_async_tls_with_config(req, transport, None, Some(tls_conn)).await;
    Ok(res?)
}

async fn establish_proxy_tunnel(
    proxy: &ResolvedProxy,
    authority: &str,
    proxy_tls: Option<Arc<rustls::ClientConfig>>,
) -> Result<WsTransport, WsConnectError> {
    let tcp = TcpStream::connect((proxy.connect_host.as_str(), proxy.port))
        .await
        .map_err(proxy_io)?;
    tcp.set_nodelay(true).map_err(proxy_io)?;

    let mut transport = if proxy.is_https {
        let cfg = proxy_tls.unwrap_or_else(http_transport::rustls_client_config);
        let name = ServerName::try_from(proxy.connect_host.clone())
            .map_err(|_| proxy_err("invalid proxy TLS server name"))?;
        let tls = tokio_rustls::TlsConnector::from(cfg)
            .connect(name, tcp)
            .await
            .map_err(proxy_io)?;
        WsTransport(WsTransportInner::Tls(Box::new(tls)))
    } else {
        WsTransport(WsTransportInner::Plain(tcp))
    };

    let req = build_connect_request(authority, proxy.basic_auth.as_ref())?;
    transport.write_all(&req).await.map_err(proxy_io)?;
    transport.flush().await.map_err(proxy_io)?;
    let status = read_connect_status(&mut transport).await?;
    if !(200..300).contains(&status) {
        return Err(WsConnectError::ProxyStatus { status });
    }
    Ok(transport)
}

fn parse_target_endpoint(
    uri: &http::Uri,
) -> Result<(String, u16, String, http::Uri), WsConnectError> {
    let (scheme, default_port) = match uri.scheme_str() {
        Some(s) if s.eq_ignore_ascii_case("wss") => ("https", 443u16),
        Some(s) if s.eq_ignore_ascii_case("ws") => ("http", 80u16),
        _ => return Err(target_err("unsupported WebSocket URL scheme")),
    };
    let raw_authority = uri
        .authority()
        .ok_or_else(|| target_err("WebSocket URL missing host"))?
        .as_str();
    let host_port = raw_authority
        .rsplit_once('@')
        .map_or(raw_authority, |(_, hp)| hp);
    let (host, port) = parse_authority_host_port(host_port, default_port)
        .map_err(|r| target_err(format!("WebSocket target {r}")))?;
    let authority = format_authority(host, port);
    let lookup_uri = http::Uri::builder()
        .scheme(scheme)
        .authority(authority.as_str())
        .path_and_query("/")
        .build()
        .map_err(|_| target_err("invalid WebSocket target authority"))?;
    Ok((host.to_owned(), port, authority, lookup_uri))
}

fn parse_authority_host_port(
    authority: &str,
    default_port: u16,
) -> Result<(&str, u16), &'static str> {
    if authority.is_empty() {
        return Err("is missing a host");
    }
    if authority.contains('@') {
        return Err("contains invalid characters");
    }
    if let Some(after_open) = authority.strip_prefix('[') {
        let (inner, rest) = after_open
            .split_once(']')
            .ok_or("has malformed IPv6 brackets")?;
        if inner.parse::<std::net::Ipv6Addr>().is_err() {
            return Err("has an invalid IPv6 literal");
        }
        let host = &authority[..inner.len() + 2];
        let port = match rest {
            "" => default_port,
            s => parse_explicit_port(s.strip_prefix(':').ok_or("has invalid port")?)?,
        };
        return Ok((host, port));
    }
    if authority.contains(['[', ']']) {
        return Err("has malformed IPv6 brackets");
    }
    let (host, port) = match authority.split_once(':') {
        Some((h, p)) => (h, parse_explicit_port(p)?),
        None => (authority, default_port),
    };
    validate_host(host)?;
    Ok((host, port))
}

fn parse_explicit_port(port: &str) -> Result<u16, &'static str> {
    if port.is_empty() || !port.bytes().all(|b| b.is_ascii_digit()) {
        return Err("has invalid port");
    }
    let parsed = port.parse::<u16>().map_err(|_| "has invalid port")?;
    if parsed == 0 {
        return Err("has invalid port");
    }
    Ok(parsed)
}

fn validate_host(host: &str) -> Result<(), &'static str> {
    let bad = |c: char| c.is_control() || c.is_whitespace() || "@/?#\\[]".contains(c);
    if host.is_empty() || host.chars().any(bad) {
        return Err("contains invalid characters");
    }
    Ok(())
}

fn format_authority(host: &str, port: u16) -> String {
    if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

fn unbracket(host: &str) -> &str {
    host.strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(host)
}

fn build_connect_request(
    authority: &str,
    auth: Option<&HeaderValue>,
) -> Result<Vec<u8>, WsConnectError> {
    let mut buf = format!("CONNECT {authority} HTTP/1.1\r\nHost: {authority}\r\n").into_bytes();
    if let Some(auth) = auth {
        let bytes = auth.as_bytes();
        if bytes.iter().any(|&b| b == b'\r' || b == b'\n') {
            return Err(proxy_err("invalid proxy authorization header"));
        }
        buf.extend_from_slice(b"Proxy-Authorization: ");
        buf.extend_from_slice(bytes);
        buf.extend_from_slice(b"\r\n");
    }
    buf.extend_from_slice(b"\r\n");
    Ok(buf)
}

async fn read_connect_status<S: AsyncRead + Unpin>(stream: &mut S) -> Result<u16, WsConnectError> {
    let mut total_bytes = 0usize;
    loop {
        let headers = read_header_block(stream, &mut total_bytes).await?;
        let status = parse_connect_status(&headers)?;
        if status == 100 || (102..=199).contains(&status) {
            continue;
        }
        return Ok(status);
    }
}

async fn read_header_block<S: AsyncRead + Unpin>(
    stream: &mut S,
    total_bytes: &mut usize,
) -> Result<Vec<u8>, WsConnectError> {
    let (mut buf, mut byte) = (Vec::with_capacity(256), [0u8; 1]);
    while *total_bytes < MAX_PROXY_RESPONSE_BYTES {
        if stream.read(&mut byte).await.map_err(proxy_io)? == 0 {
            return Err(proxy_err("proxy closed before completing CONNECT response"));
        }
        *total_bytes += 1;
        buf.push(byte[0]);
        if buf.ends_with(b"\r\n\r\n") {
            return Ok(buf);
        }
    }
    Err(proxy_err(format!(
        "CONNECT headers exceeded {MAX_PROXY_RESPONSE_BYTES} bytes"
    )))
}

fn parse_connect_status(headers: &[u8]) -> Result<u16, WsConnectError> {
    let bad = |msg: &str| proxy_err(format!("malformed CONNECT response: {msg}"));
    let end = headers
        .windows(2)
        .position(|w| w == b"\r\n")
        .ok_or_else(|| bad("no status line"))?;
    let line = &headers[..end];
    let rest = line
        .strip_prefix(b"HTTP/1.1 ")
        .or_else(|| line.strip_prefix(b"HTTP/1.0 "))
        .ok_or_else(|| bad("unsupported HTTP version"))?;
    if rest.len() < 3 || !rest[..3].iter().all(u8::is_ascii_digit) {
        return Err(bad("invalid status code"));
    }
    if rest.len() > 3 && rest[3] != b' ' {
        return Err(bad("invalid status code"));
    }
    let code = std::str::from_utf8(&rest[..3]).map_err(|_| bad("invalid status code"))?;
    code.parse::<u16>().map_err(|_| bad("invalid status code"))
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::net::SocketAddr;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use base64::Engine;
    use futures::{SinkExt, StreamExt};
    use tokio::net::TcpListener;
    use tokio::sync::oneshot;
    use tokio::task::JoinHandle;
    use tokio_tungstenite::{accept_async, accept_hdr_async, tungstenite::Message};

    pub(crate) fn test_tls() -> (Arc<rustls::ClientConfig>, tokio_rustls::TlsAcceptor) {
        http_transport::ensure_rustls_provider();
        let key = rcgen::KeyPair::generate().unwrap();
        let cert = rcgen::CertificateParams::new(vec!["127.0.0.1".into()])
            .unwrap()
            .self_signed(&key)
            .unwrap();
        let mut roots = rustls::RootCertStore::empty();
        roots.add(cert.der().clone()).unwrap();
        let client = Arc::new(
            rustls::ClientConfig::builder()
                .with_root_certificates(roots)
                .with_no_client_auth(),
        );
        let key_der = rustls::pki_types::PrivatePkcs8KeyDer::from(key.serialize_der()).into();
        let server = Arc::new(
            rustls::ServerConfig::builder()
                .with_no_client_auth()
                .with_single_cert(vec![cert.der().clone()], key_der)
                .unwrap(),
        );
        (client, tokio_rustls::TlsAcceptor::from(server))
    }

    pub(crate) async fn spawn_mock_proxy(
        tls: Option<tokio_rustls::TlsAcceptor>,
        reply: &'static [u8],
        tunnel: bool,
    ) -> (SocketAddr, oneshot::Receiver<String>, JoinHandle<()>) {
        async fn serve<S: AsyncRead + AsyncWrite + Unpin>(
            mut s: S,
            reply: &[u8],
            tunnel: bool,
            tx: oneshot::Sender<String>,
        ) {
            let (mut raw, mut b) = (Vec::new(), [0u8; 1]);
            while !raw.ends_with(b"\r\n\r\n") {
                assert!(s.read(&mut b).await.unwrap() > 0);
                raw.push(b[0]);
            }
            let req = String::from_utf8(raw).unwrap();
            let line = req.lines().next().unwrap();
            let target = line.split_whitespace().nth(1).unwrap().to_owned();
            let _ = tx.send(req);
            if tunnel {
                let mut up = TcpStream::connect(&target).await.unwrap();
                s.write_all(reply).await.unwrap();
                s.flush().await.unwrap();
                let _ = tokio::io::copy_bidirectional(&mut s, &mut up).await;
            } else {
                let _ = s.write_all(reply).await;
                let _ = s.shutdown().await;
            }
        }
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        let (tx, rx) = oneshot::channel();
        let h = tokio::spawn(async move {
            let (tcp, _) = l.accept().await.unwrap();
            match tls {
                Some(a) => serve(a.accept(tcp).await.unwrap(), reply, tunnel, tx).await,
                None => serve(tcp, reply, tunnel, tx).await,
            }
        });
        (addr, rx, h)
    }

    async fn spawn_echo_ws(
        tls: Option<tokio_rustls::TlsAcceptor>,
        expect_hdr: Option<(&'static str, &'static str)>,
    ) -> (SocketAddr, JoinHandle<()>) {
        #[allow(clippy::result_large_err)]
        async fn serve<S: AsyncRead + AsyncWrite + Unpin>(
            s: S,
            hdr: Option<(&'static str, &'static str)>,
        ) {
            let mut ws = accept_hdr_async(s, |req: &tungstenite::handshake::server::Request, r| {
                if let Some((k, v)) = hdr {
                    assert_eq!(req.headers().get(k).unwrap(), v);
                }
                Ok(r)
            })
            .await
            .unwrap();
            while let Some(Ok(msg)) = ws.next().await {
                match msg {
                    Message::Binary(d) => ws.send(Message::Binary(d)).await.unwrap(),
                    Message::Close(_) => break,
                    _ => {}
                }
            }
        }
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        let h = tokio::spawn(async move {
            let (tcp, _) = l.accept().await.unwrap();
            match tls {
                Some(a) => serve(a.accept(tcp).await.unwrap(), expect_hdr).await,
                None => serve(tcp, expect_hdr).await,
            }
        });
        (addr, h)
    }

    async fn echo_and_close(mut ws: ProxyWebSocketStream, data: &'static [u8]) {
        ws.send(Message::Binary(data.into())).await.unwrap();
        let msg = ws.next().await.unwrap().unwrap();
        assert_eq!(msg, Message::Binary(data.into()));
        ws.close(None).await.unwrap();
    }

    async fn run_proxied_case(
        wss: bool,
        https_proxy: bool,
        proxy_auth: &str,
        reply: &'static [u8],
        origin_hdr: Option<(&'static str, &'static str)>,
    ) -> (SocketAddr, String) {
        let (tc, ta) = wss.then(test_tls).unzip();
        let (pc, pa) = https_proxy.then(test_tls).unzip();
        let (ws_addr, ws_srv) = spawn_echo_ws(ta, origin_hdr).await;
        let (p_addr, rx, p_srv) = spawn_mock_proxy(pa, reply, true).await;
        let p_scheme = if https_proxy { "https" } else { "http" };
        let p_url = format!("{p_scheme}://{proxy_auth}127.0.0.1:{}", p_addr.port());
        let proxy = if wss {
            ProxyConfig::from_values(None, Some(p_url), None, "")
        } else {
            ProxyConfig::from_values(Some(p_url), None, None, "")
        };
        let ws_scheme = if wss { "wss" } else { "ws" };
        let url = format!("{ws_scheme}://{ws_addr}/api/v1/tunnels/tcp?port=22");
        let mut req = url.into_client_request().unwrap();
        if let Some((k, v)) = origin_hdr {
            req.headers_mut().insert(k, v.parse().unwrap());
        }
        let (ws, _) = connect_inner(req, tc.map(Connector::Rustls), &proxy, pc)
            .await
            .unwrap();
        echo_and_close(ws, b"ok-payload").await;
        let (w, p) = tokio::join!(ws_srv, p_srv);
        w.unwrap();
        p.unwrap();
        (ws_addr, rx.await.unwrap())
    }

    #[tokio::test]
    async fn http_and_https_connect_proxies_with_basic_auth_and_tls() {
        // 1. wss:// TLS-in-CONNECT via http:// proxy (origin auth stays off proxy wire)
        let (ws_addr, hdr) = run_proxied_case(
            true,
            false,
            "",
            b"HTTP/1.1 200 Connection Established\r\nProxy-Agent: mock\r\n\r\n",
            Some(("authorization", "Bearer tok")),
        )
        .await;
        assert!(hdr.starts_with(&format!("CONNECT {ws_addr} HTTP/1.1\r\n")));
        assert!(hdr.contains(&format!("Host: {ws_addr}\r\n")) && !hdr.contains("Bearer tok"));

        // 2. ws:// via HTTP/1.0 200 proxy with percent-encoded Basic Proxy-Authorization
        let (_, hdr) = run_proxied_case(
            false,
            false,
            "alice:p%40ss@",
            b"HTTP/1.0 200 OK\r\n\r\n",
            Some(("x-pty-token", "pty-1")),
        )
        .await;
        let b64 = base64::engine::general_purpose::STANDARD.encode("alice:p@ss");
        assert!(hdr.contains(&format!("Proxy-Authorization: Basic {b64}\r\n")));

        // 3. wss:// through https:// TLS-to-proxy (TLS-over-TLS CONNECT)
        let (ws_addr, hdr) =
            run_proxied_case(true, true, "", b"HTTP/1.1 200 OK\r\n\r\n", None).await;
        assert!(hdr.starts_with(&format!("CONNECT {ws_addr} HTTP/1.1\r\n")));
    }

    #[tokio::test]
    async fn no_proxy_rejections_timeouts_and_unsupported_schemes() {
        // NO_PROXY=* bypasses proxy even for IPv4 loopback
        let (ws_addr, ws_srv) = spawn_echo_ws(None, None).await;
        let pl = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let p_url = format!("http://{}", pl.local_addr().unwrap());
        let hits = Arc::new(AtomicUsize::new(0));
        let h_bg = Arc::clone(&hits);
        let p_task = tokio::spawn(async move {
            if pl.accept().await.is_ok() {
                h_bg.fetch_add(1, Ordering::SeqCst);
            }
        });
        let proxy = ProxyConfig::from_values(Some(p_url.clone()), Some(p_url), None, "*");
        let (ws, _) = connect_inner(format!("ws://{ws_addr}/ws"), None, &proxy, None)
            .await
            .unwrap();
        echo_and_close(ws, b"direct").await;
        ws_srv.await.unwrap();
        p_task.abort();
        assert_eq!(hits.load(Ordering::SeqCst), 0);

        // 407 / 403 fail closed without leaking proxy credentials or bearer tokens
        for (code, reply) in [
            (
                "407",
                b"HTTP/1.1 407 Proxy Auth Required\r\n\r\n".as_slice(),
            ),
            ("403", b"HTTP/1.1 403 Forbidden\r\n\r\n".as_slice()),
        ] {
            let (p_addr, _rx, p_srv) = spawn_mock_proxy(None, reply, false).await;
            let p_url = format!("http://proxyuser:secret-pw@127.0.0.1:{}", p_addr.port());
            let proxy = ProxyConfig::from_values(None, Some(p_url), None, "");
            let mut req = "wss://sandbox.example.test/ws"
                .into_client_request()
                .unwrap();
            req.headers_mut()
                .insert("authorization", "Bearer secret-tok".parse().unwrap());
            let msg = connect_inner(req, None, &proxy, None)
                .await
                .unwrap_err()
                .to_string();
            assert!(msg.contains(code), "missing {code}: {msg}");
            for s in ["proxyuser", "secret-pw", "secret-tok", "Basic"] {
                assert!(!msg.contains(s), "leaked `{s}`: {msg}");
            }
            p_srv.await.unwrap();
        }

        // Unsupported schemes (socks://, socks5://, socks5h://, ftp://) and malformed URIs
        // fail closed without bypassing to a live target or leaking credentials
        let ws_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ws_addr = ws_l.local_addr().unwrap();
        let thits = Arc::new(AtomicUsize::new(0));
        let th_bg = Arc::clone(&thits);
        let ws_task = tokio::spawn(async move {
            if let Ok((s, _)) = ws_l.accept().await {
                th_bg.fetch_add(1, Ordering::SeqCst);
                let _ = accept_async(s).await;
            }
        });
        for (proxy, expected) in [
            (
                ProxyConfig::from_values(
                    Some("socks://u:secret-pw@127.0.0.1:1080".into()),
                    None,
                    None,
                    "",
                ),
                "unsupported proxy scheme `socks`",
            ),
            (
                ProxyConfig::from_values(
                    None,
                    None,
                    Some("socks://u:secret-pw@127.0.0.1:1080".into()),
                    "",
                ),
                "unsupported proxy scheme `socks`",
            ),
            (
                ProxyConfig::from_values(
                    Some("socks5://u:secret-pw@127.0.0.1:1080".into()),
                    None,
                    None,
                    "",
                ),
                "unsupported proxy scheme `socks5`",
            ),
            (
                ProxyConfig::from_values(
                    None,
                    None,
                    Some("ftp://u:secret-pw@127.0.0.1:21".into()),
                    "",
                ),
                "unsupported proxy scheme `ftp`",
            ),
            (
                ProxyConfig::from_values(Some("://u:secret-pw@bad".into()), None, None, ""),
                "invalid proxy URL",
            ),
            (
                ProxyConfig::from_values(
                    Some(format!("http://u:secret-pw@[127.0.0.1]:{}", ws_addr.port())),
                    None,
                    None,
                    "",
                ),
                "invalid IPv6 literal",
            ),
            (
                ProxyConfig::from_values(
                    Some("http://u:secret-pw@127.0.0.1:99999".into()),
                    None,
                    None,
                    "",
                ),
                "invalid port",
            ),
        ] {
            let msg = connect_inner(format!("ws://{ws_addr}/ws"), None, &proxy, None)
                .await
                .unwrap_err()
                .to_string();
            assert!(msg.contains(expected), "expected `{expected}`, got: {msg}");
            assert!(!msg.contains("secret-pw") && !msg.contains("u:"), "{msg}");
        }
        ws_task.abort();
        assert_eq!(thits.load(Ordering::SeqCst), 0);

        // Stalled proxy times out within connect_timeout
        let sl = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let p_url = format!("http://{}", sl.local_addr().unwrap());
        let proxy = ProxyConfig::from_values(None, Some(p_url), None, "");
        let stall = tokio::spawn(async move {
            let _accepted = sl.accept().await;
            tokio::time::sleep(Duration::from_secs(10)).await;
        });
        let err = connect_with_proxy_and_timeout(
            "wss://sandbox.example.test/ws",
            Duration::from_millis(100),
            None,
            &proxy,
        )
        .await
        .unwrap_err();
        assert!(matches!(err, WsConnectError::Timeout), "got: {err:?}");
        stall.abort();

        // Unreachable proxy TCP & untrusted https:// proxy TLS both wrap in ProxyIo with source
        let closed_port = {
            let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
            l.local_addr().unwrap().port()
        };
        let dead_proxy = ProxyConfig::from_values(
            None,
            Some(format!("http://u:secret-pw@127.0.0.1:{closed_port}")),
            None,
            "",
        );
        let err = connect_inner("wss://sandbox.example.test/ws", None, &dead_proxy, None)
            .await
            .unwrap_err();
        assert!(
            matches!(err, WsConnectError::ProxyIo { .. }),
            "got: {err:?}"
        );
        assert!(std::error::Error::source(&err).is_some());
        let msg = err.to_string();
        assert!(msg.contains("proxy") && !msg.contains("secret-pw"), "{msg}");

        let (_, untrusted_acc) = test_tls();
        let tls_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tls_port = tls_l.local_addr().unwrap().port();
        let tls_srv = tokio::spawn(async move {
            if let Ok((tcp, _)) = tls_l.accept().await {
                let _ = untrusted_acc.accept(tcp).await;
            }
        });
        let untrusted_proxy = ProxyConfig::from_values(
            None,
            Some(format!("https://u:secret-pw@127.0.0.1:{tls_port}")),
            None,
            "",
        );
        let err = connect_inner(
            "wss://sandbox.example.test/ws",
            None,
            &untrusted_proxy,
            None,
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err, WsConnectError::ProxyIo { .. }),
            "got: {err:?}"
        );
        assert!(std::error::Error::source(&err).is_some());
        let msg = err.to_string();
        assert!(msg.contains("proxy") && !msg.contains("secret-pw"), "{msg}");
        tls_srv.abort();
    }

    #[tokio::test]
    async fn response_bounds_informational_1xx_zero_overread_and_proxy_resolution() {
        async fn status_from(data: &[u8]) -> (Result<u16, WsConnectError>, Vec<u8>) {
            let (mut w, mut r) = tokio::io::duplex(data.len().max(64) + 64);
            w.write_all(data).await.unwrap();
            drop(w);
            let res = read_connect_status(&mut r).await;
            let mut tail = Vec::new();
            let _ = r.read_to_end(&mut tail).await;
            (res, tail)
        }

        // 103 Early Hints -> 200 OK skips interim 1xx and preserves trailing TLS bytes intact
        let (res, tail) = status_from(
            b"HTTP/1.1 103 Early Hints\r\nLink: </a>; rel=preload\r\n\r\n\
              HTTP/1.1 200 Connection Established\r\n\r\n\x16\x03\x03TLS-HELLO",
        )
        .await;
        assert_eq!(res.unwrap(), 200);
        assert_eq!(tail, b"\x16\x03\x03TLS-HELLO");

        // RFC 9112 obs-text (0x80..=0xFF) in reason-phrase is accepted with zero over-read
        let (res, tail) = status_from(b"HTTP/1.1 200 \x80\xffOK\r\n\r\n\x16\x03\x03TAIL").await;
        assert_eq!(res.unwrap(), 200);
        assert_eq!(tail, b"\x16\x03\x03TAIL");

        // 101 is not treated as skippable informational; repeated 103s obey cumulative 16 KiB cap
        assert_eq!(
            status_from(b"HTTP/1.1 101 Switching Protocols\r\n\r\n")
                .await
                .0
                .unwrap(),
            101
        );
        let hint = b"HTTP/1.1 103 Early Hints\r\nX-H: 1234567890\r\n\r\n";
        let mut flood = hint.repeat((MAX_PROXY_RESPONSE_BYTES / hint.len()) + 2);
        flood.extend_from_slice(b"HTTP/1.1 200 OK\r\n\r\n");
        let err = status_from(&flood).await.0.unwrap_err().to_string();
        assert!(err.contains("exceeded"), "got: {err}");

        // Single oversized header block & premature EOF fail closed
        let mut big = b"HTTP/1.1 200 OK\r\nX-Pad: ".to_vec();
        big.resize(MAX_PROXY_RESPONSE_BYTES + 64, b'A');
        big.extend_from_slice(b"\r\n\r\n");
        assert!(
            status_from(&big)
                .await
                .0
                .unwrap_err()
                .to_string()
                .contains("exceeded")
        );
        assert!(matches!(
            status_from(b"HTTP/1.1 200 OK\r\n").await.0,
            Err(WsConnectError::Proxy(_))
        ));

        // Status lines, scheme normalization, IPv6, host validation & ProxyConfig edge cases
        assert_eq!(parse_connect_status(b"HTTP/1.1 200\r\n\r\n").unwrap(), 200);
        assert_eq!(
            parse_connect_status(b"HTTP/1.0 200 OK\r\n\r\n").unwrap(),
            200
        );
        for bad in [
            b"GARBAGE\r\n\r\n".as_slice(),
            b"HTTP/2 200 OK\r\n\r\n",
            b"HTTP/1.1 2000 OK\r\n\r\n",
            b"HTTP/1.1 200OK\r\n\r\n",
        ] {
            assert!(parse_connect_status(bad).is_err());
        }
        let ep = |u: &str| parse_target_endpoint(&u.parse().unwrap());
        let (_, _, wss_a, wss_u) = ep("wss://sbx.test/ws").unwrap();
        let (_, _, ws_a, ws_u) = ep("ws://sbx.test/ws").unwrap();
        let (v6_h, _, v6_a, v6_u) = ep("wss://[::1]:8443/ws").unwrap();
        let (_, _, _, v4_u) = ep("wss://127.0.0.1:8443/ws").unwrap();
        let (_, _, _, lh_u) = ep("wss://localhost:8443/ws").unwrap();
        assert_eq!(
            (wss_a.as_str(), wss_u.scheme_str()),
            ("sbx.test:443", Some("https"))
        );
        assert_eq!(
            (ws_a.as_str(), ws_u.scheme_str()),
            ("sbx.test:80", Some("http"))
        );
        assert_eq!(
            (
                v6_a.as_str(),
                unbracket(&v6_h),
                format_authority("::1", 443).as_str()
            ),
            ("[::1]:8443", "::1", "[::1]:443")
        );
        assert!(ep("https://sbx.test/ws").is_err());
        for bad_target in [
            "wss://example.test:99999/ws",
            "wss://example.test:808O/ws",
            "wss://example.test:0/ws",
            "wss://example.test:/ws",
            "wss://[::1]:bad/ws",
            "wss://[127.0.0.1]:443/ws",
            "wss://[proxy.test]:443/ws",
        ] {
            assert!(
                parse_target_endpoint(&bad_target.parse().unwrap()).is_err(),
                "accepted malformed target `{bad_target}`"
            );
        }

        // Precedence, malformed proxy authorities & fail-closed matrix
        let auth = |p: &ProxyConfig, u: &http::Uri| {
            p.resolve(u)
                .map(|o| o.map(|r| format_authority(&r.connect_host, r.port)))
        };
        let http_only_bad =
            ProxyConfig::from_values(Some("socks://bad:1080".into()), None, None, "");
        assert_eq!(auth(&http_only_bad, &wss_u).unwrap(), None);
        assert!(auth(&http_only_bad, &ws_u).is_err());

        let https_wins = ProxyConfig::from_values(
            None,
            Some("http://good:8080".into()),
            Some("socks://bad:1080".into()),
            "",
        );
        assert_eq!(
            auth(&https_wins, &wss_u).unwrap().as_deref(),
            Some("good:8080")
        );

        let https_bad_blocks_all = ProxyConfig::from_values(
            None,
            Some("socks://u:pw@bad:1080".into()),
            Some("http://good:8080".into()),
            "",
        );
        let msg = auth(&https_bad_blocks_all, &wss_u).unwrap_err().to_string();
        assert!(msg.contains("socks") && !msg.contains("pw"));

        // Malformed proxy authorities/ports/IPv6 brackets must fail closed without leaking creds
        for bad_proxy in [
            "http://proxy.test:808O",
            "http://proxy.test:99999",
            "http://proxy.test:0",
            "http://proxy.test:",
            "https://[::1]:bad",
            "http://[proxy.test]:8080",
            "http://[not-ipv6]:8080",
            "http://[127.0.0.1]:8080",
            "http://u:secret-pw@proxy.test:99999",
            "http://u:p@ss@proxy.test:8080",
        ] {
            let p = ProxyConfig::from_values(None, Some(bad_proxy.into()), None, "");
            let msg = auth(&p, &wss_u).unwrap_err().to_string();
            assert!(
                !msg.contains("secret-pw") && !msg.contains("p@ss") && !msg.contains("u:"),
                "leaked credentials for `{bad_proxy}`: {msg}"
            );
        }
        // Valid IPv6 proxy authority still works
        let v6_proxy = ProxyConfig::from_values(None, Some("https://[::1]:8443".into()), None, "");
        assert_eq!(
            auth(&v6_proxy, &wss_u).unwrap().as_deref(),
            Some("[::1]:8443")
        );

        // Non-UTF-8 env-var fail-closed semantics
        let https_non_utf8 = ProxyConfig {
            http: EnvValue::Unset,
            https: EnvValue::InvalidUtf8,
            all: EnvValue::Valid("http://good:8080".into()),
            no: EnvValue::Unset,
        };
        assert!(
            auth(&https_non_utf8, &wss_u)
                .unwrap_err()
                .to_string()
                .contains("invalid UTF-8")
        );
        let http_non_utf8 = ProxyConfig {
            http: EnvValue::InvalidUtf8,
            https: EnvValue::Unset,
            all: EnvValue::Unset,
            no: EnvValue::Unset,
        };
        assert_eq!(auth(&http_non_utf8, &wss_u).unwrap(), None);
        assert!(auth(&http_non_utf8, &ws_u).is_err());
        let non_utf8_with_no_proxy = ProxyConfig {
            http: EnvValue::Unset,
            https: EnvValue::InvalidUtf8,
            all: EnvValue::Unset,
            no: EnvValue::Valid("127.0.0.1".into()),
        };
        assert_eq!(auth(&non_utf8_with_no_proxy, &v4_u).unwrap(), None);
        let non_utf8_no_proxy_active = ProxyConfig {
            http: EnvValue::Unset,
            https: EnvValue::Valid("http://good:8080".into()),
            all: EnvValue::Unset,
            no: EnvValue::InvalidUtf8,
        };
        assert!(
            auth(&non_utf8_no_proxy_active, &wss_u)
                .unwrap_err()
                .to_string()
                .contains("NO_PROXY")
        );
        let non_utf8_no_proxy_inactive = ProxyConfig {
            http: EnvValue::Unset,
            https: EnvValue::Unset,
            all: EnvValue::Unset,
            no: EnvValue::InvalidUtf8,
        };
        assert_eq!(auth(&non_utf8_no_proxy_inactive, &wss_u).unwrap(), None);

        // NO_PROXY wins over unsupported ALL_PROXY, and NO_PROXY=* bypasses host, IPv4, and IPv6
        let no_ip =
            ProxyConfig::from_values(None, None, Some("socks://bad:1080".into()), "127.0.0.1");
        assert_eq!(auth(&no_ip, &v4_u).unwrap(), None);
        let star = ProxyConfig::from_values(
            Some("http://p:8080".into()),
            Some("http://p:8443".into()),
            Some("socks://bad:1080".into()),
            "example.com, * ",
        );
        for u in [&lh_u, &v4_u, &v6_u] {
            assert_eq!(auth(&star, u).unwrap(), None);
        }
        for bad in ["", "a\r\nb", "a\nb", "a b", "a\0b", "[::1", "[]"] {
            assert!(validate_host(bad).is_err());
        }
    }

    #[tokio::test]
    async fn from_env_honors_https_proxy_rejects_socks_and_bypasses_star_no_proxy() {
        use std::ffi::OsString;

        const MODE: &str = "TENSORLAKE_WS_ENV_TEST_MODE";
        const TARGET: &str = "TENSORLAKE_WS_ENV_TEST_TARGET";

        if let Ok(mode) = std::env::var(MODE) {
            let target = std::env::var(TARGET).unwrap();
            match mode.as_str() {
                "https" => {
                    let err = connect_async_with_timeout(target, Duration::from_secs(3))
                        .await
                        .unwrap_err();
                    assert!(
                        matches!(err, WsConnectError::ProxyStatus { status: 407 }),
                        "{err:?}"
                    );
                }
                "socks" => {
                    let msg = connect_async_with_timeout(target, Duration::from_secs(3))
                        .await
                        .unwrap_err()
                        .to_string();
                    assert!(
                        msg.contains("unsupported proxy scheme `socks`") && !msg.contains("pw"),
                        "{msg}"
                    );
                }
                "star" => {
                    let (ws, _) = connect_async(target).await.unwrap();
                    echo_and_close(ws, b"env-direct").await;
                }
                "nonutf8" => {
                    let msg = connect_async_with_timeout(target, Duration::from_secs(3))
                        .await
                        .unwrap_err()
                        .to_string();
                    assert!(
                        msg.contains("invalid UTF-8")
                            && !msg.contains("bad")
                            && !msg.contains("pw"),
                        "{msg}"
                    );
                }
                other => panic!("unexpected child mode: {other}"),
            }
            return;
        }

        async fn run_child(mode: &str, target: &str, envs: &[(&str, OsString)]) {
            let mut cmd = tokio::process::Command::new(std::env::current_exe().unwrap());
            cmd.args([
                "--exact",
                "ws::tests::from_env_honors_https_proxy_rejects_socks_and_bypasses_star_no_proxy",
                "--nocapture",
            ])
            .env(MODE, mode)
            .env(TARGET, target)
            .kill_on_drop(true);
            for k in [
                "HTTP_PROXY",
                "http_proxy",
                "HTTPS_PROXY",
                "https_proxy",
                "ALL_PROXY",
                "all_proxy",
                "NO_PROXY",
                "no_proxy",
                "REQUEST_METHOD",
            ] {
                cmd.env_remove(k);
            }
            for (k, v) in envs {
                cmd.env(k, v);
            }
            let out = cmd.output().await.unwrap();
            assert!(
                out.status.success(),
                "{mode} child failed: {}",
                String::from_utf8_lossy(&out.stderr)
            );
        }

        // 1. HTTPS_PROXY intercepts wss:// (scheme normalization wss -> https, default port 443)
        let (p_addr, rx, p_srv) =
            spawn_mock_proxy(None, b"HTTP/1.1 407 Proxy Auth Required\r\n\r\n", false).await;
        run_child(
            "https",
            "wss://sbx.example.test/ws",
            &[("HTTPS_PROXY", format!("http://{p_addr}").into())],
        )
        .await;
        assert!(
            rx.await
                .unwrap()
                .starts_with("CONNECT sbx.example.test:443 HTTP/1.1\r\n")
        );
        p_srv.await.unwrap();

        // 2. ALL_PROXY=socks://... fails closed without leaking credentials
        run_child(
            "socks",
            "wss://sbx.example.test/ws",
            &[("ALL_PROXY", "socks://u:pw@127.0.0.1:1080".into())],
        )
        .await;

        // 3. NO_PROXY=* bypasses rejecting proxies for IPv4 127.0.0.1
        let (ws_addr, ws_srv) = spawn_echo_ws(None, None).await;
        run_child(
            "star",
            &format!("ws://{ws_addr}/ws"),
            &[
                ("HTTP_PROXY", "http://127.0.0.1:1".into()),
                ("ALL_PROXY", "http://127.0.0.1:1".into()),
                ("NO_PROXY", "*".into()),
            ],
        )
        .await;
        ws_srv.await.unwrap();

        // 4. Non-UTF-8 HTTPS_PROXY / HTTP_PROXY fails closed on Unix without connecting to origin
        #[cfg(unix)]
        {
            use std::os::unix::ffi::OsStringExt;
            let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let ws_addr = l.local_addr().unwrap();
            let hits = Arc::new(AtomicUsize::new(0));
            let hits_bg = Arc::clone(&hits);
            let task = tokio::spawn(async move {
                if l.accept().await.is_ok() {
                    hits_bg.fetch_add(1, Ordering::SeqCst);
                }
            });
            let bad = OsString::from_vec(b"http://u:bad\xffpw@127.0.0.1:8080".to_vec());
            run_child(
                "nonutf8",
                "wss://sbx.example.test/ws",
                &[("HTTPS_PROXY", bad.clone())],
            )
            .await;
            run_child(
                "nonutf8",
                &format!("ws://{ws_addr}/ws"),
                &[("HTTP_PROXY", bad)],
            )
            .await;
            task.abort();
            assert_eq!(hits.load(Ordering::SeqCst), 0);
        }
    }
}
