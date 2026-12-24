//! 每流流控、本地 WebSocket 写队列、重连退避与时钟跳变探测测试。

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant, SystemTime};

use axum::Router;
use axum::body::Body;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::http::{HeaderMap, HeaderValue, Response, StatusCode};
use axum::routing::{any, get};
use futures_util::StreamExt as _;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use tokio_util::sync::CancellationToken;

use super::client::{ClockJump, next_retry_delay};
use super::flow::{
    FLOW_CONTROL_FRAME_OVERHEAD, FLOW_CONTROL_WINDOW, FlowControl, frame_cost,
    response_enables_flow_control,
};
use super::{
    Client, ClientOption, HttpTunnelRequest, TunnelRequest, TunnelResponse, TunnelWindowUpdate,
    WsTunnelMessage, WsTunnelOpen, new_client, tunnel_request, tunnel_response,
};

const LOCAL_CLOSED: &[u8] = b"<local socket closed>";
const TUNNEL_PATH: &str = "/v2/sandbox/tunnel";

async fn start_server(router: Router) -> (i32, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = i32::from(listener.local_addr().unwrap().port());
    let task = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    (port, task)
}

async fn start_tunnel_server(
    advertise_flow_control: bool,
) -> (
    i32,
    mpsc::UnboundedReceiver<HeaderMap>,
    mpsc::UnboundedReceiver<WebSocket>,
    JoinHandle<()>,
) {
    let (header_tx, header_rx) = mpsc::unbounded_channel();
    let (socket_tx, socket_rx) = mpsc::unbounded_channel();
    let router = Router::new().route(
        TUNNEL_PATH,
        any(move |headers: HeaderMap, ws: WebSocketUpgrade| {
            let header_tx = header_tx.clone();
            let socket_tx = socket_tx.clone();
            async move {
                header_tx.send(headers).unwrap();
                let mut response = ws.on_upgrade(move |socket| async move {
                    socket_tx.send(socket).unwrap();
                });
                if advertise_flow_control {
                    response.headers_mut().insert(
                        "x-tunnel-capabilities",
                        HeaderValue::from_static("flow-control-v1"),
                    );
                }
                response
            }
        }),
    );
    let (port, task) = start_server(router).await;
    (port, header_rx, socket_rx, task)
}

async fn connected_client(
    advertise_flow_control: bool,
    options: Vec<ClientOption>,
) -> (Arc<Client>, WebSocket, HeaderMap, JoinHandle<()>) {
    let (port, mut header_rx, mut socket_rx, server) =
        start_tunnel_server(advertise_flow_control).await;
    let client = new_client(
        "session-flow",
        format!("ws://localhost:{port}"),
        "",
        options,
    )
    .unwrap();
    client.connect(&CancellationToken::new()).await.unwrap();
    let headers = timeout(Duration::from_secs(2), header_rx.recv())
        .await
        .unwrap()
        .unwrap();
    let socket = timeout(Duration::from_secs(2), socket_rx.recv())
        .await
        .unwrap()
        .unwrap();
    (client, socket, headers, server)
}

fn run_client(
    client: &Arc<Client>,
) -> (
    CancellationToken,
    JoinHandle<Result<(), super::TunnelError>>,
) {
    let cancellation = CancellationToken::new();
    let running = Arc::clone(client);
    let token = cancellation.clone();
    (
        cancellation,
        tokio::spawn(async move { running.run(&token).await }),
    )
}

async fn send_request(socket: &mut WebSocket, payload: tunnel_request::Payload) {
    let request = TunnelRequest {
        session_id: "session-flow".to_owned(),
        payload: Some(payload),
    };
    socket
        .send(Message::Text(
            serde_json::to_string(&request).unwrap().into(),
        ))
        .await
        .unwrap();
}

async fn next_response(socket: &mut WebSocket, wait: Duration) -> Option<TunnelResponse> {
    loop {
        let message = timeout(wait, socket.next()).await.ok()??.ok()?;
        if let Message::Text(text) = message {
            return Some(serde_json::from_str(&text).unwrap());
        }
    }
}

async fn streaming_target(total: usize) -> (i32, JoinHandle<()>) {
    let router = Router::new().route(
        "/big",
        get(move || async move {
            let chunk = vec![b'b'; 32 * 1024];
            let stream = futures_util::stream::iter(
                (0..total / chunk.len()).map(move |_| Ok::<_, std::io::Error>(chunk.clone())),
            );
            Response::builder()
                .status(StatusCode::OK)
                .body(Body::from_stream(stream))
                .unwrap()
        }),
    );
    start_server(router).await
}

fn http_request(request_id: &str, port: i32, path: &str) -> tunnel_request::Payload {
    tunnel_request::Payload::HttpRequest(HttpTunnelRequest {
        request_id: request_id.to_owned(),
        port,
        method: "GET".to_owned(),
        path: path.to_owned(),
        ..Default::default()
    })
}

async fn chunk_bytes_within(socket: &mut WebSocket, request_id: &str, wait: Duration) -> usize {
    let mut total = 0;
    while let Some(response) = next_response(socket, wait).await {
        if let Some(tunnel_response::Payload::HttpChunk(chunk)) = response.payload
            && chunk.request_id == request_id
        {
            total += chunk.data.len();
        }
    }
    total
}

#[tokio::test]
async fn test_flow_control_acquire_fails_when_stream_closed_or_reset() {
    let flow = FlowControl::default();
    flow.begin_connection(true);
    assert!(flow.acquire("unknown", 1).await.is_err());
    flow.open("closed");
    flow.acquire("closed", usize::try_from(FLOW_CONTROL_WINDOW).unwrap())
        .await
        .unwrap();
    let flow = Arc::new(flow);
    let waiting = Arc::clone(&flow);
    let waiter = tokio::spawn(async move { waiting.acquire("closed", 1).await });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!waiter.is_finished());
    flow.close("closed");
    assert!(waiter.await.unwrap().is_err());

    flow.open("reset");
    flow.acquire("reset", usize::try_from(FLOW_CONTROL_WINDOW).unwrap())
        .await
        .unwrap();
    let waiting = Arc::clone(&flow);
    let waiter = tokio::spawn(async move { waiting.acquire("reset", 1).await });
    tokio::time::sleep(Duration::from_millis(50)).await;
    flow.begin_connection(true);
    assert!(waiter.await.unwrap().is_err());
}

#[tokio::test]
async fn test_flow_control_waits_for_window_update() {
    let flow = Arc::new(FlowControl::default());
    flow.begin_connection(false);
    flow.acquire("legacy", 10 * 1024 * 1024).await.unwrap();
    flow.acquire("legacy", 10 * 1024 * 1024).await.unwrap();

    flow.begin_connection(true);
    flow.open("stream");
    flow.acquire(
        "stream",
        usize::try_from(FLOW_CONTROL_WINDOW - FLOW_CONTROL_FRAME_OVERHEAD - 1).unwrap(),
    )
    .await
    .unwrap();
    flow.acquire("stream", 64 * 1024).await.unwrap();
    let waiting = Arc::clone(&flow);
    let waiter = tokio::spawn(async move { waiting.acquire("stream", 1).await });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!waiter.is_finished(), "overdrawn stream must wait");
    flow.grant("stream", 32 * 1024);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!waiter.is_finished(), "credit still not positive");
    flow.grant("stream", 64 * 1024);
    timeout(Duration::from_secs(1), waiter)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[test]
fn test_response_capability_header_parsing() {
    let mut headers = http::HeaderMap::new();
    assert!(!response_enables_flow_control(&headers));
    headers.insert(
        "x-tunnel-capabilities",
        http::HeaderValue::from_static("other, flow-control-v1"),
    );
    assert!(response_enables_flow_control(&headers));
    headers.insert(
        "x-tunnel-capabilities",
        http::HeaderValue::from_static("flow-control-v2"),
    );
    assert!(!response_enables_flow_control(&headers));
}

#[test]
fn test_retry_delay_is_capped_at_five_seconds() {
    let mut delay = Duration::from_secs(1);
    let mut seen = Vec::new();
    for _ in 0..6 {
        delay = next_retry_delay(delay);
        seen.push(delay.as_secs());
    }
    assert_eq!(seen, vec![2, 4, 5, 5, 5, 5]);
    assert!(super::add_jitter(delay) < Duration::from_millis(7_500));
}

#[tokio::test]
async fn test_legacy_server_does_not_limit_chunks() {
    let (target_port, target) = streaming_target(3 * 1024 * 1024).await;
    let (client, mut socket, headers, server) = connected_client(false, Vec::new()).await;
    assert_eq!(
        headers.get("x-tunnel-capabilities").unwrap(),
        "flow-control-v1"
    );
    assert!(!client.flow_control.is_enabled());
    let (cancellation, run) = run_client(&client);
    send_request(&mut socket, http_request("legacy", target_port, "/big")).await;
    let received = chunk_bytes_within(&mut socket, "legacy", Duration::from_millis(800)).await;
    assert_eq!(received, 3 * 1024 * 1024);
    cancellation.cancel();
    let _ = run.await;
    target.abort();
    server.abort();
}

#[tokio::test]
async fn test_http_chunks_stop_at_window_until_window_update() {
    let (target_port, target) = streaming_target(4 * 1024 * 1024).await;
    let (client, mut socket, _headers, server) = connected_client(true, Vec::new()).await;
    assert!(client.flow_control.is_enabled());
    let (cancellation, run) = run_client(&client);
    send_request(&mut socket, http_request("bounded", target_port, "/big")).await;
    let first = chunk_bytes_within(&mut socket, "bounded", Duration::from_millis(500)).await;
    let window = usize::try_from(FLOW_CONTROL_WINDOW).unwrap();
    assert!(first >= window, "sent only {first} bytes of the window");
    assert!(
        first <= window + 32 * 1024,
        "sent {first} bytes past the window"
    );
    send_request(
        &mut socket,
        tunnel_request::Payload::WindowUpdate(TunnelWindowUpdate {
            stream_id: "bounded".to_owned(),
            bytes: u32::try_from(window).unwrap(),
        }),
    )
    .await;
    let second = chunk_bytes_within(&mut socket, "bounded", Duration::from_millis(500)).await;
    assert!(second >= window - 32 * 1024 && second <= window + 32 * 1024);
    cancellation.cancel();
    let _ = run.await;
    target.abort();
    server.abort();
}

async fn local_websocket_server() -> (i32, mpsc::UnboundedReceiver<Vec<u8>>, JoinHandle<()>) {
    let (received_tx, received_rx) = mpsc::unbounded_channel();
    let router = Router::new().route(
        "/ws",
        any(move |ws: WebSocketUpgrade| {
            let received_tx = received_tx.clone();
            async move {
                ws.on_upgrade(move |mut socket| async move {
                    while let Some(Ok(message)) = socket.next().await {
                        if let Message::Binary(data) = message {
                            let _ = received_tx.send(data.to_vec());
                        }
                    }
                    let _ = received_tx.send(LOCAL_CLOSED.to_vec());
                })
            }
        }),
    );
    let (port, task) = start_server(router).await;
    (port, received_rx, task)
}

#[tokio::test]
async fn test_slow_local_websocket_does_not_block_tunnel_read_loop() {
    let (local_port, mut received, local) = local_websocket_server().await;
    let (target_port, target) = streaming_target(32 * 1024).await;
    let (client, mut socket, _headers, server) = connected_client(true, Vec::new()).await;
    let (cancellation, run) = run_client(&client);
    send_request(
        &mut socket,
        tunnel_request::Payload::WsOpen(WsTunnelOpen {
            tunnel_id: "ws-1".to_owned(),
            port: local_port,
            path: "/ws".to_owned(),
            ..Default::default()
        }),
    )
    .await;
    let opened = next_response(&mut socket, Duration::from_secs(2))
        .await
        .unwrap();
    assert!(matches!(
        opened.payload,
        Some(tunnel_response::Payload::WsOpened(_))
    ));
    let tunnel = client
        .ws_handler
        .as_ref()
        .unwrap()
        .lookup_tunnel("ws-1")
        .await
        .unwrap();
    let blocked_sink = tunnel.sink.lock().await;
    for _ in 0..3 {
        send_request(
            &mut socket,
            tunnel_request::Payload::WsMessage(WsTunnelMessage {
                tunnel_id: "ws-1".to_owned(),
                data: vec![b'w'; 300 * 1024],
                is_binary: true,
            }),
        )
        .await;
    }
    send_request(&mut socket, http_request("during", target_port, "/big")).await;
    let mut saw_headers = false;
    while let Some(response) = next_response(&mut socket, Duration::from_secs(1)).await {
        if let Some(tunnel_response::Payload::HttpHeaders(headers)) = response.payload {
            saw_headers |= headers.request_id == "during";
            break;
        }
    }
    assert!(
        saw_headers,
        "read loop blocked behind a stalled local websocket"
    );
    drop(blocked_sink);
    let mut delivered = 0;
    while delivered < 3 * 300 * 1024 {
        delivered += timeout(Duration::from_secs(2), received.recv())
            .await
            .unwrap()
            .unwrap()
            .len();
    }
    let mut granted = 0_u64;
    while let Some(response) = next_response(&mut socket, Duration::from_millis(500)).await {
        if let Some(tunnel_response::Payload::WindowUpdate(update)) = response.payload {
            assert_eq!(update.stream_id, "ws-1");
            granted += u64::from(update.bytes);
        }
    }
    assert!(granted >= u64::try_from(FLOW_CONTROL_WINDOW / 2).unwrap());
    cancellation.cancel();
    let _ = run.await;
    local.abort();
    target.abort();
    server.abort();
}

fn jumping_clock(offset: Arc<AtomicU64>) -> ClientOption {
    Box::new(move |client: &mut Client| {
        let offset = Arc::clone(&offset);
        client.wall_clock = Arc::new(move || {
            SystemTime::now() + Duration::from_secs(offset.load(Ordering::SeqCst))
        });
        client.clock_jump_tick = Duration::from_millis(50);
        client.clock_jump_probe_timeout = Duration::from_millis(300);
    })
}

#[tokio::test]
async fn test_clock_jump_without_inbound_frame_requests_immediate_reconnect() {
    let offset = Arc::new(AtomicU64::new(0));
    let (client, _silent_socket, _headers, server) =
        connected_client(true, vec![jumping_clock(Arc::clone(&offset))]).await;
    let (_cancellation, run) = run_client(&client);
    tokio::time::sleep(Duration::from_millis(150)).await;
    offset.store(60, Ordering::SeqCst);
    let result = timeout(Duration::from_secs(3), run).await.unwrap().unwrap();
    let error = result.unwrap_err().to_string();
    assert!(error.contains("lost after clock jump"), "{error}");
    assert!(client.skip_reconnect_backoff.load(Ordering::SeqCst));
    server.abort();
}

#[tokio::test]
async fn test_clock_jump_with_live_connection_keeps_running() {
    let offset = Arc::new(AtomicU64::new(0));
    let (client, mut socket, _headers, server) =
        connected_client(true, vec![jumping_clock(Arc::clone(&offset))]).await;
    let reader = tokio::spawn(async move { while let Some(Ok(_)) = socket.next().await {} });
    let (cancellation, run) = run_client(&client);
    tokio::time::sleep(Duration::from_millis(150)).await;
    offset.store(60, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(800)).await;
    assert!(
        !run.is_finished(),
        "live connection was dropped after a clock jump"
    );
    assert!(!client.skip_reconnect_backoff.load(Ordering::SeqCst));
    cancellation.cancel();
    let _ = run.await;
    reader.abort();
    server.abort();
}

#[tokio::test]
async fn test_subsecond_wall_vs_mono_skew_triggers_clock_jump_probe() {
    let offset_ms = Arc::new(AtomicU64::new(0));
    let option: ClientOption = {
        let offset_ms = Arc::clone(&offset_ms);
        Box::new(move |client: &mut Client| {
            let offset_ms = Arc::clone(&offset_ms);
            client.wall_clock = Arc::new(move || {
                SystemTime::now() + Duration::from_millis(offset_ms.load(Ordering::SeqCst))
            });
            client.clock_jump_tick = Duration::from_millis(50);
            client.clock_jump_threshold = Duration::from_secs(1);
            client.clock_jump_probe_timeout = Duration::from_millis(250);
        })
    };
    let (client, _silent_socket, _headers, server) = connected_client(true, vec![option]).await;
    let (_cancellation, run) = run_client(&client);
    tokio::time::sleep(Duration::from_millis(120)).await;
    offset_ms.store(700, Ordering::SeqCst);
    let result = timeout(Duration::from_secs(2), run).await.unwrap().unwrap();
    let error = result.unwrap_err().to_string();
    assert!(error.contains("lost after clock jump"), "{error}");
    assert!(client.skip_reconnect_backoff.load(Ordering::SeqCst));
    server.abort();
}

#[tokio::test]
async fn test_connect_and_run_reconnects_immediately_when_read_fails_before_clock_tick() {
    let (port, _header_rx, mut socket_rx, server) = start_tunnel_server(true).await;
    let offset_secs = Arc::new(AtomicU64::new(0));
    let option: ClientOption = {
        let offset_secs = Arc::clone(&offset_secs);
        Box::new(move |client: &mut Client| {
            let offset_secs = Arc::clone(&offset_secs);
            client.wall_clock = Arc::new(move || {
                SystemTime::now() + Duration::from_secs(offset_secs.load(Ordering::SeqCst))
            });
            client.clock_jump_tick = Duration::from_secs(60);
            client.initial_retry_delay = Duration::from_secs(2);
            client.healthy_connection_threshold = Duration::from_secs(60);
        })
    };
    let client = new_client(
        "session-race",
        format!("ws://127.0.0.1:{port}"),
        "",
        vec![option],
    )
    .unwrap();
    let cancellation = CancellationToken::new();
    let runner = Arc::clone(&client);
    let runner_token = cancellation.clone();
    let task = tokio::spawn(async move { runner.connect_and_run(&runner_token).await });

    let first_socket = timeout(Duration::from_secs(2), socket_rx.recv())
        .await
        .unwrap()
        .unwrap();
    timeout(Duration::from_secs(2), async {
        while client.writer.lock().await.is_none() || client.reader.lock().await.is_some() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("client did not enter run loop");
    offset_secs.store(60, Ordering::SeqCst);
    let dropped_at = Instant::now();
    drop(first_socket);

    let _second_socket = timeout(Duration::from_secs(1), socket_rx.recv())
        .await
        .expect("read_loop disconnect after clock jump must reconnect immediately")
        .unwrap();
    assert!(
        dropped_at.elapsed() < Duration::from_millis(500),
        "reconnected too slowly: {:?}",
        dropped_at.elapsed()
    );
    cancellation.cancel();
    let _ = timeout(Duration::from_secs(2), task).await;
    server.abort();
}

#[tokio::test]
async fn test_connect_and_run_skips_backoff_for_healthy_drop_and_backs_off_on_flapping() {
    let (port, _header_rx, mut socket_rx, server) = start_tunnel_server(true).await;
    let option: ClientOption = Box::new(|client: &mut Client| {
        client.clock_jump_tick = Duration::from_secs(60);
        client.healthy_connection_threshold = Duration::from_millis(180);
        client.healthy_reconnect_jitter = Duration::from_millis(50);
        client.initial_retry_delay = Duration::from_millis(220);
    });
    let client = new_client(
        "session-flap",
        format!("ws://127.0.0.1:{port}"),
        "",
        vec![option],
    )
    .unwrap();
    let cancellation = CancellationToken::new();
    let runner = Arc::clone(&client);
    let runner_token = cancellation.clone();
    let task = tokio::spawn(async move { runner.connect_and_run(&runner_token).await });

    let first = timeout(Duration::from_secs(2), socket_rx.recv())
        .await
        .unwrap()
        .unwrap();
    tokio::time::sleep(Duration::from_millis(220)).await;
    let first_drop = Instant::now();
    drop(first);

    let second = timeout(Duration::from_secs(1), socket_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(
        first_drop.elapsed() < Duration::from_millis(180),
        "healthy disconnect should reconnect immediately, took {:?}",
        first_drop.elapsed()
    );

    let second_drop = Instant::now();
    drop(second);
    let _third = timeout(Duration::from_secs(2), socket_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(
        second_drop.elapsed() >= Duration::from_millis(180),
        "flapping disconnect must back off, took {:?}",
        second_drop.elapsed()
    );

    cancellation.cancel();
    let _ = timeout(Duration::from_secs(2), task).await;
    server.abort();
}

#[tokio::test]
async fn test_connect_with_retries_uses_progressive_timeout_and_fast_backoff() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let attempts = Arc::new(AtomicUsize::new(0));
    let server_attempts = Arc::clone(&attempts);
    let server = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((mut stream, _)) = listener.accept().await {
            let attempt = server_attempts.fetch_add(1, Ordering::SeqCst) + 1;
            if attempt == 1 {
                held.push(stream);
                continue;
            }
            let mut request = Vec::new();
            let mut byte = [0_u8; 1];
            while !request.ends_with(b"\r\n\r\n") {
                if stream.read_exact(&mut byte).await.is_err() {
                    break;
                }
                request.push(byte[0]);
            }
            let request = String::from_utf8_lossy(&request);
            let key = request
                .lines()
                .find_map(|line| line.strip_prefix("Sec-WebSocket-Key: "))
                .expect("missing websocket key");
            let accept = derive_accept_key(key.as_bytes());
            let response = format!(
                "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
            );
            let _ = stream.write_all(response.as_bytes()).await;
            held.push(stream);
            break;
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
    });

    let option: ClientOption = Box::new(|client: &mut Client| {
        client.initial_connect_timeout = Duration::from_millis(180);
        client.connect_timeout = Duration::from_secs(5);
        client.initial_retry_delay = Duration::from_millis(50);
    });
    let client = new_client(
        "session-progressive",
        format!("ws://127.0.0.1:{port}"),
        "",
        vec![option],
    )
    .unwrap();
    let started = Instant::now();
    let cancellation = CancellationToken::new();
    let runner = Arc::clone(&client);
    let runner_token = cancellation.clone();
    let task = tokio::spawn(async move { runner.connect_and_run(&runner_token).await });

    timeout(Duration::from_secs(2), async {
        while attempts.load(Ordering::SeqCst) < 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("second connect attempt did not arrive promptly");
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "first stalled handshake should fail at initial_connect_timeout, took {:?}",
        started.elapsed()
    );
    cancellation.cancel();
    let _ = timeout(Duration::from_secs(2), task).await;
    server.abort();
}

#[tokio::test]
async fn test_run_error_cleanup_drops_connection_without_sending_close_frame() {
    let offset = Arc::new(AtomicU64::new(0));
    let (client, mut silent_socket, _headers, server) =
        connected_client(true, vec![jumping_clock(Arc::clone(&offset))]).await;
    let (_cancellation, run) = run_client(&client);
    tokio::time::sleep(Duration::from_millis(120)).await;
    offset.store(60, Ordering::SeqCst);
    let started = Instant::now();
    let result = timeout(Duration::from_secs(2), run).await.unwrap().unwrap();
    assert!(result.is_err());
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "error cleanup stalled: {:?}",
        started.elapsed()
    );
    let mut saw_close_frame = false;
    while let Ok(Some(Ok(message))) =
        timeout(Duration::from_millis(150), silent_socket.next()).await
    {
        if matches!(message, Message::Close(_)) {
            saw_close_frame = true;
            break;
        }
    }
    assert!(
        !saw_close_frame,
        "broken tunnel error path must drop socket instead of sending a blocking close frame"
    );
    server.abort();
}

/// 对端不读且发送缓冲已满时断连：等待本地响应的请求会在取消后回写错误，不得拖住清理。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_run_error_cleanup_is_not_blocked_by_cancelled_handlers() {
    for _ in 0..3 {
        let offset = Arc::new(AtomicU64::new(0));
        let (big_port, big_server) = streaming_target(64 * 1024 * 1024).await;
        let (idle_port, idle_server) = start_server(Router::new().route(
            "/idle",
            get(|| async { std::future::pending::<StatusCode>().await }),
        ))
        .await;
        let (client, mut socket, _headers, server) =
            connected_client(false, vec![jumping_clock(Arc::clone(&offset))]).await;
        let (_cancellation, run) = run_client(&client);
        for index in 0..64 {
            let request = http_request(&format!("idle-{index}"), idle_port, "/idle");
            send_request(&mut socket, request).await;
        }
        for index in 0..4 {
            let request = http_request(&format!("big-{index}"), big_port, "/big");
            send_request(&mut socket, request).await;
        }
        tokio::time::sleep(Duration::from_millis(800)).await;
        offset.store(60, Ordering::SeqCst);
        timeout(Duration::from_secs(3), run)
            .await
            .expect("cancelled handlers must not hold the writer during cleanup")
            .unwrap()
            .unwrap_err();
        for task in [big_server, idle_server, server] {
            task.abort();
        }
    }
}

#[tokio::test]
async fn test_clock_jump_kind_distinguishes_skew_from_scheduling_stall() {
    let client = new_client("session-kind", "ws://127.0.0.1:1", "", Vec::new()).unwrap();
    let start = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000);
    let detect = |wall_ms: u64, mono_ms: u64| {
        client.detected_clock_jump(
            start,
            start + Duration::from_millis(wall_ms),
            Duration::from_millis(mono_ms),
        )
    };
    assert_eq!(detect(200, 200), None);
    assert_eq!(detect(900, 200), Some(ClockJump::Skew));
    assert_eq!(detect(60_000, 200), Some(ClockJump::Skew));
    assert_eq!(detect(1_500, 1_500), Some(ClockJump::Stall));
    assert!(client.clock_stall_probe_timeout > client.clock_jump_probe_timeout);
}

#[tokio::test]
async fn test_send_response_aborts_immediately_when_run_cancels_writer_wait() {
    let (client, _socket, _headers, server) = connected_client(true, Vec::new()).await;
    let run_token = CancellationToken::new();
    *client.run_cancellation.lock().unwrap() = Some(run_token.clone());
    let held_writer = client.writer.lock().await;
    let sender_client = Arc::clone(&client);
    let send_task = tokio::spawn(async move {
        sender_client
            .send_response(TunnelResponse { payload: None })
            .await
    });
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert!(
        !send_task.is_finished(),
        "send_response should wait while writer is locked"
    );
    let started = Instant::now();
    run_token.cancel();
    let error = timeout(Duration::from_secs(1), send_task)
        .await
        .expect("send_response must abort immediately when run_cancellation fires")
        .unwrap()
        .expect_err("cancelled send_response must return error");
    assert_eq!(error.to_string(), "operation cancelled");
    assert!(started.elapsed() < Duration::from_millis(200));
    drop(held_writer);
    *client.run_cancellation.lock().unwrap() = None;
    server.abort();
}

#[test]
fn test_frame_cost_charges_fixed_overhead_for_every_frame() {
    assert_eq!(FLOW_CONTROL_FRAME_OVERHEAD, 64);
    assert_eq!(frame_cost(0), 64);
    assert_eq!(frame_cost(32 * 1024), 32 * 1024 + 64);
}

#[tokio::test]
async fn test_zero_length_frames_consume_credit() {
    let flow = Arc::new(FlowControl::default());
    flow.begin_connection(true);
    flow.open("empty");
    let frames = FLOW_CONTROL_WINDOW / FLOW_CONTROL_FRAME_OVERHEAD;
    for _ in 0..frames {
        flow.acquire("empty", 0).await.unwrap();
    }
    let waiting = Arc::clone(&flow);
    let waiter = tokio::spawn(async move { waiting.acquire("empty", 0).await });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        !waiter.is_finished(),
        "empty frames must exhaust the window"
    );
    flow.grant("empty", 64);
    timeout(Duration::from_secs(1), waiter)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

async fn open_local_websocket(
    write_timeout: Duration,
) -> (
    Arc<Client>,
    WebSocket,
    mpsc::UnboundedReceiver<Vec<u8>>,
    CancellationToken,
    Vec<JoinHandle<()>>,
) {
    let (local_port, received, local) = local_websocket_server().await;
    let option: ClientOption = Box::new(move |client: &mut Client| {
        client.flow_controlled_write_timeout = write_timeout;
    });
    let (client, mut socket, _headers, server) = connected_client(true, vec![option]).await;
    let (cancellation, run) = run_client(&client);
    tokio::spawn(async move {
        let _ = run.await;
    });
    send_request(
        &mut socket,
        tunnel_request::Payload::WsOpen(WsTunnelOpen {
            tunnel_id: "ws-local".to_owned(),
            port: local_port,
            path: "/ws".to_owned(),
            ..Default::default()
        }),
    )
    .await;
    let opened = next_response(&mut socket, Duration::from_secs(2))
        .await
        .unwrap();
    assert!(matches!(
        opened.payload,
        Some(tunnel_response::Payload::WsOpened(_))
    ));
    (client, socket, received, cancellation, vec![local, server])
}

fn local_message(data: &[u8]) -> tunnel_request::Payload {
    tunnel_request::Payload::WsMessage(WsTunnelMessage {
        tunnel_id: "ws-local".to_owned(),
        data: data.to_vec(),
        is_binary: true,
    })
}

#[tokio::test]
async fn test_local_websocket_write_blocked_beyond_limit_closes_stream() {
    let (client, mut socket, mut received, cancellation, tasks) =
        open_local_websocket(Duration::from_millis(300)).await;
    let tunnel = client
        .ws_handler
        .as_ref()
        .unwrap()
        .lookup_tunnel("ws-local")
        .await
        .unwrap();
    let blocked_sink = tunnel.sink.lock().await;
    send_request(&mut socket, local_message(b"stuck")).await;
    let mut close = None;
    while let Some(response) = next_response(&mut socket, Duration::from_secs(2)).await {
        if let Some(tunnel_response::Payload::WsClose(message)) = response.payload {
            close = Some(message);
            break;
        }
    }
    let close = close.expect("server was not told the stream closed");
    assert_eq!(close.tunnel_id, "ws-local");
    assert_eq!(close.code, 1011);
    assert_eq!(close.reason, "local websocket write timed out");
    drop(blocked_sink);
    drop(tunnel);
    let closed = timeout(Duration::from_secs(2), received.recv())
        .await
        .expect("local websocket stayed open")
        .unwrap();
    assert_eq!(closed, LOCAL_CLOSED);
    cancellation.cancel();
    for task in tasks {
        task.abort();
    }
}

#[tokio::test]
async fn test_local_websocket_write_blocked_within_limit_delivers_in_order() {
    let (client, mut socket, mut received, cancellation, tasks) =
        open_local_websocket(Duration::from_secs(2)).await;
    let tunnel = client
        .ws_handler
        .as_ref()
        .unwrap()
        .lookup_tunnel("ws-local")
        .await
        .unwrap();
    let blocked_sink = tunnel.sink.lock().await;
    for index in 0..5_u8 {
        send_request(&mut socket, local_message(&[index; 16])).await;
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    drop(blocked_sink);
    for index in 0..5_u8 {
        let data = timeout(Duration::from_secs(2), received.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(data, vec![index; 16]);
    }
    while let Some(response) = next_response(&mut socket, Duration::from_millis(300)).await {
        assert!(
            !matches!(
                response.payload,
                Some(tunnel_response::Payload::WsClose(_) | tunnel_response::Payload::WsError(_))
            ),
            "stream closed although the write recovered within the limit"
        );
    }
    drop(tunnel);
    cancellation.cancel();
    for task in tasks {
        task.abort();
    }
}
