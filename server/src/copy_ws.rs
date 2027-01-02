//! Phase 4: WebSocket detection feed for Copy Mint.
//!
//! Two subscriptions, chosen by config:
//! - `newHeads`: notified the moment a new block exists; the monitor then
//!   fetches that block immediately instead of waiting for the next poll.
//!   This is the fastest honest detection on sequencer chains (Base,
//!   Arbitrum, Optimism, Monad, …) which have no public mempool.
//! - `newPendingTransactions`: notified about pending transaction hashes
//!   before inclusion. Only meaningful where a public mempool exists
//!   (Ethereum, Polygon); config validation refuses it elsewhere.
//! - Phase 7a filtered pending feed: `alchemy_pendingTransactions` with a
//!   `fromAddress` filter, so the provider pushes only the watched
//!   wallets' full pending transactions. This removes the per-hash
//!   `eth_getTransactionByHash` fetch for every mempool transaction (the
//!   dominant RPC cost of unfiltered Fast Copy). If the provider refuses
//!   the method, "auto" falls back to `newPendingTransactions`. The
//!   provider's filter is a cost optimisation only: every transaction is
//!   still re-checked locally against the enabled watch list.
//!
//! Safety properties:
//! - The endpoint's chain id is verified over the socket before
//!   subscribing; a wrong-network endpoint is never trusted.
//! - The feed only *wakes* the existing, fully-checked attempt path. It
//!   cannot bypass allowlist, caps, simulation, ledger or STOP ALL.
//! - Disconnection is reported, reconnect uses backoff and rotates
//!   endpoints, and the monitor keeps its HTTP polling fallback running,
//!   so a dead feed degrades to Phase 3 behaviour instead of blindness.

use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

/// Usage hook for a feed (Phase 7b RPC meter). Kept as a trait so the
/// feed does not depend on how usage is stored.
pub trait FeedMeter: Send + Sync {
    /// One request sent over the socket (e.g. "ws:eth_subscribe").
    fn record(&self, method: &str);
    /// One subscription notification received (`bytes` long).
    fn record_notification(&self, bytes: usize);
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WsEvent {
    Connected,
    Disconnected,
    NewHead(u64),
    PendingTx(String),
    /// Full pending transaction object pushed by a filtered feed. Used
    /// directly (no refetch); still fully re-checked by the monitor.
    PendingFull(Box<Value>),
    /// Which pending feed this connection ended up with (Phase 7a):
    /// "filtered", "unfiltered" or "unsupported".
    PendingFeed(&'static str),
}

/// What to subscribe to on one feed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FeedSpec {
    NewHeads,
    /// Original unfiltered `newPendingTransactions` (hash per tx).
    Pending,
    /// Phase 7a: `alchemy_pendingTransactions` filtered to these senders.
    /// `fallback` = on provider refusal use the unfiltered feed ("auto");
    /// otherwise report "unsupported" and retry other endpoints.
    PendingFiltered { from: Vec<String>, fallback: bool },
}

impl FeedSpec {
    pub fn from_config(detection: &str, pending_filter: &str, from: Vec<String>) -> Self {
        match (detection, pending_filter) {
            ("pending", "off") => FeedSpec::Pending,
            ("pending", "alchemy") => FeedSpec::PendingFiltered { from, fallback: false },
            ("pending", _) => FeedSpec::PendingFiltered { from, fallback: true },
            _ => FeedSpec::NewHeads,
        }
    }

    fn pending(&self) -> bool {
        !matches!(self, FeedSpec::NewHeads)
    }
}

pub struct WsHandle {
    /// Events for untagged feeds (tests); tagged feeds use a shared channel.
    #[cfg_attr(not(test), allow(dead_code))]
    pub rx: mpsc::Receiver<WsEvent>,
    aborts: Vec<tokio::task::AbortHandle>,
}

impl Drop for WsHandle {
    fn drop(&mut self) {
        for abort in &self.aborts {
            abort.abort();
        }
    }
}

/// Candidate WebSocket endpoints: the operator's explicit URL first, then
/// wss:// derivations of the chain's HTTPS RPC URLs.
pub fn derive_ws_urls(explicit: &str, https_urls: &[String]) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    let mut push = |u: String| {
        if !u.is_empty() && !out.contains(&u) {
            out.push(u);
        }
    };
    push(explicit.trim().to_string());
    for url in https_urls {
        if let Some(rest) = url.strip_prefix("https://") {
            push(format!("wss://{rest}"));
        } else if let Some(rest) = url.strip_prefix("http://") {
            push(format!("ws://{rest}"));
        }
    }
    out
}

/// Parse one subscription notification. Returns None for anything that is
/// not a well-formed notification for the expected subscription kind.
pub fn parse_notification(text: &str, pending: bool) -> Option<WsEvent> {
    let v: Value = serde_json::from_str(text).ok()?;
    if v.get("method")?.as_str()? != "eth_subscription" {
        return None;
    }
    let result = v.get("params")?.get("result")?;
    if pending {
        // Standard nodes send the hash; some providers send the full
        // transaction object. Accept both, trust neither beyond the hash.
        if let Some(hash) = result.as_str() {
            return Some(WsEvent::PendingTx(hash.to_string()));
        }
        // A block head also has a hash; require transaction fields so a
        // misrouted head can never masquerade as a pending mint.
        result.get("from")?.as_str()?;
        let hash = result.get("hash")?.as_str()?;
        return Some(WsEvent::PendingTx(hash.to_string()));
    }
    let number = result.get("number")?.as_str()?;
    let n = u64::from_str_radix(number.strip_prefix("0x")?, 16).ok()?;
    Some(WsEvent::NewHead(n))
}

/// Parse a notification from a filtered (full-object) pending feed. The
/// object must carry `from` and `hash` so a misrouted head can never pass;
/// a bare hash (provider ignored `hashesOnly: false`) degrades to the
/// refetch path.
pub fn parse_full_notification(text: &str) -> Option<WsEvent> {
    let v: Value = serde_json::from_str(text).ok()?;
    if v.get("method")?.as_str()? != "eth_subscription" {
        return None;
    }
    let result = v.get("params")?.get("result")?;
    if let Some(hash) = result.as_str() {
        return Some(WsEvent::PendingTx(hash.to_string()));
    }
    result.get("from")?.as_str()?;
    result.get("hash")?.as_str()?;
    Some(WsEvent::PendingFull(Box::new(result.clone())))
}

fn is_subscription_notification(text: &str) -> bool {
    text.contains("\"eth_subscription\"")
}

fn parse_chain_id_response(text: &str) -> Option<u64> {
    let v: Value = serde_json::from_str(text).ok()?;
    if v.get("id")?.as_u64()? != 1 {
        return None;
    }
    let hex = v.get("result")?.as_str()?;
    u64::from_str_radix(hex.strip_prefix("0x")?, 16).ok()
}

#[cfg(test)]
pub fn spawn_ws(urls: Vec<String>, expected_chain_id: u64, pending: bool) -> WsHandle {
    let spec = if pending { FeedSpec::Pending } else { FeedSpec::NewHeads };
    spawn_ws_spec(urls, expected_chain_id, spec, None)
}

/// Untagged feed with an explicit subscription spec and optional meter.
#[cfg(test)]
pub fn spawn_ws_spec(
    urls: Vec<String>,
    expected_chain_id: u64,
    spec: FeedSpec,
    meter: Option<Arc<dyn FeedMeter>>,
) -> WsHandle {
    let (tx, mut tagged_rx) = mpsc::channel(256);
    let feed = spawn_ws_into(urls, expected_chain_id, spec, 0, tx, meter);
    let (out_tx, rx) = mpsc::channel(256);
    let forward = tokio::spawn(async move {
        while let Some((_, event)) = tagged_rx.recv().await {
            if out_tx.send(event).await.is_err() {
                break;
            }
        }
    });
    WsHandle {
        rx,
        aborts: vec![feed.abort_handle(), forward.abort_handle()],
    }
}

/// Spawn a feed that reports into a shared channel (Phase 5: one channel
/// for all network profiles, tagged by profile index; Phase 7a: explicit
/// subscription spec and optional usage meter). The returned handle's own
/// receiver is unused; dropping it stops the feed.
pub fn spawn_ws_tagged_spec(
    urls: Vec<String>,
    expected_chain_id: u64,
    spec: FeedSpec,
    tag: usize,
    shared: mpsc::Sender<(usize, WsEvent)>,
    meter: Option<Arc<dyn FeedMeter>>,
) -> WsHandle {
    let feed = spawn_ws_into(urls, expected_chain_id, spec, tag, shared, meter);
    let (_tx, rx) = mpsc::channel(1);
    WsHandle {
        rx,
        aborts: vec![feed.abort_handle()],
    }
}

fn spawn_ws_into(
    urls: Vec<String>,
    expected_chain_id: u64,
    spec: FeedSpec,
    tag: usize,
    tx: mpsc::Sender<(usize, WsEvent)>,
    meter: Option<Arc<dyn FeedMeter>>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        if urls.is_empty() {
            let _ = tx.send((tag, WsEvent::Disconnected)).await;
            return;
        }
        let mut backoff = Duration::from_secs(1);
        let mut idx = 0usize;
        loop {
            if tx.is_closed() {
                return;
            }
            let url = &urls[idx % urls.len()];
            idx += 1;
            match run_once(url, expected_chain_id, &spec, tag, &tx, meter.as_deref()).await {
                Ok(()) => backoff = Duration::from_secs(1),
                Err(e) => {
                    eprintln!("[copy-mint-ws] {e}; reconnecting in {backoff:?}");
                }
            }
            if tx.send((tag, WsEvent::Disconnected)).await.is_err() {
                return;
            }
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(Duration::from_secs(30));
        }
    })
}

type Ws = tokio_tungstenite::WebSocketStream<
    tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
>;

/// Send one request and wait for the response with the same id.
/// Notifications that arrive meanwhile are ignored (none are expected
/// before a subscription exists). Returns the whole response object.
async fn request(
    ws: &mut Ws,
    id: u64,
    method: &str,
    params: Value,
    meter: Option<&dyn FeedMeter>,
) -> Result<Value, String> {
    if let Some(m) = meter {
        m.record(&format!("ws:{method}"));
    }
    ws.send(Message::Text(
        json!({"jsonrpc":"2.0","id":id,"method":method,"params":params})
            .to_string()
            .into(),
    ))
    .await
    .map_err(|e| e.to_string())?;
    tokio::time::timeout(Duration::from_secs(10), async {
        while let Some(msg) = ws.next().await {
            match msg.map_err(|e| e.to_string())? {
                Message::Text(text) => {
                    if let Ok(v) = serde_json::from_str::<Value>(&text) {
                        if v.get("id").and_then(Value::as_u64) == Some(id) {
                            return Ok(v);
                        }
                    }
                }
                Message::Ping(data) => {
                    ws.send(Message::Pong(data)).await.map_err(|e| e.to_string())?;
                }
                Message::Close(_) => return Err("socket closed by peer".to_string()),
                _ => {}
            }
        }
        Err(format!("socket closed waiting for {method}"))
    })
    .await
    .map_err(|_| format!("{method} timed out"))?
}

async fn run_once(
    url: &str,
    expected_chain_id: u64,
    spec: &FeedSpec,
    tag: usize,
    tx: &mpsc::Sender<(usize, WsEvent)>,
    meter: Option<&dyn FeedMeter>,
) -> Result<(), String> {
    let (mut ws, _) = tokio::time::timeout(
        Duration::from_secs(10),
        tokio_tungstenite::connect_async(url),
    )
    .await
    .map_err(|_| "connect timed out".to_string())?
    .map_err(|e| format!("connect failed: {e}"))?;

    // Verify the network before trusting anything from this socket.
    let resp = request(&mut ws, 1, "eth_chainId", json!([]), meter).await?;
    let chain_id = parse_chain_id_response(&resp.to_string())
        .ok_or_else(|| "bad chain id response".to_string())?;
    if chain_id != expected_chain_id {
        return Err(format!(
            "endpoint chain id {chain_id} != expected {expected_chain_id}; refusing feed"
        ));
    }

    // `full` = notifications carry whole transaction objects (filtered).
    let full = match spec {
        FeedSpec::NewHeads | FeedSpec::Pending => {
            let kind = if spec.pending() { "newPendingTransactions" } else { "newHeads" };
            let resp = request(&mut ws, 2, "eth_subscribe", json!([kind]), meter).await?;
            if let Some(err) = resp.get("error") {
                return Err(format!("provider refused {kind}: {err}"));
            }
            false
        }
        FeedSpec::PendingFiltered { from, fallback } => {
            let resp = request(
                &mut ws,
                2,
                "eth_subscribe",
                json!(["alchemy_pendingTransactions",
                       {"fromAddress": from, "hashesOnly": false}]),
                meter,
            )
            .await?;
            if resp.get("error").is_none() && resp.get("result").is_some() {
                let _ = tx.send((tag, WsEvent::PendingFeed("filtered"))).await;
                true
            } else if *fallback {
                eprintln!(
                    "[copy-mint-ws] provider refused alchemy_pendingTransactions; \
                     using unfiltered newPendingTransactions"
                );
                let resp = request(
                    &mut ws,
                    3,
                    "eth_subscribe",
                    json!(["newPendingTransactions"]),
                    meter,
                )
                .await?;
                if resp.get("error").is_some() {
                    return Err("provider refused newPendingTransactions".into());
                }
                let _ = tx.send((tag, WsEvent::PendingFeed("unfiltered"))).await;
                false
            } else {
                let _ = tx.send((tag, WsEvent::PendingFeed("unsupported"))).await;
                return Err(
                    "provider does not support alchemy_pendingTransactions \
                     (pending filter = alchemy)"
                        .into(),
                );
            }
        }
    };
    let pending = spec.pending();
    tx.send((tag, WsEvent::Connected))
        .await
        .map_err(|_| "monitor gone".to_string())?;

    let mut ping = tokio::time::interval(Duration::from_secs(30));
    ping.tick().await;
    loop {
        tokio::select! {
            _ = ping.tick() => {
                ws.send(Message::Ping(Vec::new().into())).await.map_err(|e| e.to_string())?;
            }
            msg = ws.next() => {
                let Some(msg) = msg else { return Err("socket closed".into()) };
                match msg.map_err(|e| e.to_string())? {
                    Message::Text(text) => {
                        // Providers bill every pushed notification, even
                        // ones we drop below, so count before parsing.
                        if let Some(m) = meter {
                            if is_subscription_notification(&text) {
                                m.record_notification(text.len());
                            }
                        }
                        let event = if full {
                            parse_full_notification(&text)
                        } else {
                            parse_notification(&text, pending)
                        };
                        if let Some(event) = event {
                            // A full channel means the monitor is busy
                            // executing; dropping a wakeup is safe because
                            // the polling fallback covers missed blocks and
                            // pending hashes are deduped downstream.
                            let _ = tx.try_send((tag, event));
                        }
                    }
                    Message::Ping(data) => {
                        ws.send(Message::Pong(data)).await.map_err(|e| e.to_string())?;
                    }
                    Message::Close(_) => return Err("socket closed by peer".into()),
                    _ => {}
                }
            }
        }
        if tx.is_closed() {
            return Ok(());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn derives_ws_urls_explicit_first() {
        let urls = derive_ws_urls(
            "wss://example.com/ws",
            &[
                "https://rpc.example.com/key".into(),
                "https://rpc.example.com/key".into(),
                "http://127.0.0.1:8545".into(),
            ],
        );
        assert_eq!(
            urls,
            vec![
                "wss://example.com/ws",
                "wss://rpc.example.com/key",
                "ws://127.0.0.1:8545"
            ]
        );
        assert!(derive_ws_urls("", &[]).is_empty());
    }

    #[test]
    fn parses_new_head_and_pending_notifications() {
        let head = r#"{"jsonrpc":"2.0","method":"eth_subscription","params":{"subscription":"0x1","result":{"number":"0x2a","hash":"0xabc"}}}"#;
        assert_eq!(parse_notification(head, false), Some(WsEvent::NewHead(42)));
        assert_eq!(parse_notification(head, true), None);

        let pending = r#"{"jsonrpc":"2.0","method":"eth_subscription","params":{"subscription":"0x1","result":"0xdeadbeef"}}"#;
        assert_eq!(
            parse_notification(pending, true),
            Some(WsEvent::PendingTx("0xdeadbeef".into()))
        );
        let pending_obj = r#"{"jsonrpc":"2.0","method":"eth_subscription","params":{"subscription":"0x1","result":{"hash":"0xcafe","from":"0x1"}}}"#;
        assert_eq!(
            parse_notification(pending_obj, true),
            Some(WsEvent::PendingTx("0xcafe".into()))
        );
        assert_eq!(parse_notification("not json", false), None);
        assert_eq!(
            parse_notification(r#"{"jsonrpc":"2.0","id":2,"result":"0x1"}"#, false),
            None
        );
    }

    /// End-to-end against a local mock WS node: chain verification,
    /// subscribe, head delivery, and wrong-chain refusal.
    #[tokio::test]
    async fn ws_feed_verifies_chain_and_delivers_heads() {
        use tokio::net::TcpListener;
        use tokio_tungstenite::accept_async;

        async fn mock_node(listener: TcpListener, chain_hex: &'static str) {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(stream).await.unwrap();
            while let Some(msg) = ws.next().await {
                let Ok(Message::Text(text)) = msg else { break };
                let v: Value = serde_json::from_str(&text).unwrap();
                match v["method"].as_str() {
                    Some("eth_chainId") => {
                        ws.send(Message::Text(
                            json!({"jsonrpc":"2.0","id":1,"result":chain_hex})
                                .to_string()
                                .into(),
                        ))
                        .await
                        .unwrap();
                    }
                    Some("eth_subscribe") => {
                        assert_eq!(v["params"][0], "newHeads");
                        ws.send(Message::Text(
                            json!({"jsonrpc":"2.0","id":2,"result":"0xsub"})
                                .to_string()
                                .into(),
                        ))
                        .await
                        .unwrap();
                        ws.send(Message::Text(
                            json!({"jsonrpc":"2.0","method":"eth_subscription",
                                   "params":{"subscription":"0xsub",
                                             "result":{"number":"0x64","hash":"0xabc"}}})
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();
                    }
                    _ => {}
                }
            }
        }

        // Correct chain: Connected then NewHead(100).
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(mock_node(listener, "0x2105")); // 8453 Base
        let mut handle = spawn_ws(vec![format!("ws://{addr}")], 8453, false);
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), handle.rx.recv())
                .await
                .unwrap(),
            Some(WsEvent::Connected)
        );
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), handle.rx.recv())
                .await
                .unwrap(),
            Some(WsEvent::NewHead(100))
        );
        drop(handle);

        // Wrong chain: never Connected, only Disconnected (and retries).
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(mock_node(listener, "0x1")); // Ethereum, expected Base
        let mut handle = spawn_ws(vec![format!("ws://{addr}")], 8453, false);
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), handle.rx.recv())
                .await
                .unwrap(),
            Some(WsEvent::Disconnected)
        );
        drop(handle);
    }

    /// Mock Ethereum WS node for Phase 7a. `alchemy` = supports the
    /// filtered `alchemy_pendingTransactions` subscription; otherwise it
    /// answers method-not-found like a standard node and only offers
    /// `newPendingTransactions` (hash notifications).
    async fn mock_pending_node(
        listener: tokio::net::TcpListener,
        alchemy: bool,
        seen: Arc<parking_lot::Mutex<Vec<Value>>>,
    ) {
        use tokio_tungstenite::accept_async;
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        while let Some(msg) = ws.next().await {
            let Ok(Message::Text(text)) = msg else { break };
            let v: Value = serde_json::from_str(&text).unwrap();
            seen.lock().push(v.clone());
            let id = v["id"].clone();
            let reply = |body: Value| Message::Text(body.to_string().into());
            match (v["method"].as_str(), v["params"][0].as_str()) {
                (Some("eth_chainId"), _) => {
                    ws.send(reply(json!({"jsonrpc":"2.0","id":id,"result":"0x1"})))
                        .await
                        .unwrap();
                }
                (Some("eth_subscribe"), Some("alchemy_pendingTransactions")) if alchemy => {
                    ws.send(reply(json!({"jsonrpc":"2.0","id":id,"result":"0xa1"})))
                        .await
                        .unwrap();
                    ws.send(reply(json!({"jsonrpc":"2.0","method":"eth_subscription",
                        "params":{"subscription":"0xa1","result":{
                            "hash":"0xfeed","from":"0x1111111111111111111111111111111111111111",
                            "to":"0x2222222222222222222222222222222222222222",
                            "value":"0x0","input":"0x1249c58b","nonce":"0x1"}}})))
                        .await
                        .unwrap();
                }
                (Some("eth_subscribe"), Some("alchemy_pendingTransactions")) => {
                    ws.send(reply(json!({"jsonrpc":"2.0","id":id,
                        "error":{"code":-32601,"message":"the method alchemy_pendingTransactions does not exist/is not available"}})))
                        .await
                        .unwrap();
                }
                (Some("eth_subscribe"), Some("newPendingTransactions")) => {
                    ws.send(reply(json!({"jsonrpc":"2.0","id":id,"result":"0xb2"})))
                        .await
                        .unwrap();
                    ws.send(reply(json!({"jsonrpc":"2.0","method":"eth_subscription",
                        "params":{"subscription":"0xb2","result":"0xbeef"}})))
                        .await
                        .unwrap();
                }
                _ => {}
            }
        }
    }

    async fn next(handle: &mut WsHandle) -> Option<WsEvent> {
        tokio::time::timeout(Duration::from_secs(5), handle.rx.recv())
            .await
            .unwrap()
    }

    fn filtered(fallback: bool) -> FeedSpec {
        FeedSpec::PendingFiltered {
            from: vec!["0x1111111111111111111111111111111111111111".into()],
            fallback,
        }
    }

    #[test]
    fn feed_spec_follows_detection_and_filter() {
        let from = vec!["0xaa".to_string()];
        assert_eq!(FeedSpec::from_config("newheads", "auto", from.clone()), FeedSpec::NewHeads);
        assert_eq!(FeedSpec::from_config("pending", "off", from.clone()), FeedSpec::Pending);
        assert_eq!(
            FeedSpec::from_config("pending", "auto", from.clone()),
            FeedSpec::PendingFiltered { from: from.clone(), fallback: true }
        );
        assert_eq!(
            FeedSpec::from_config("pending", "alchemy", from.clone()),
            FeedSpec::PendingFiltered { from, fallback: false }
        );
    }

    #[test]
    fn full_notification_requires_from_and_hash() {
        let ok = r#"{"jsonrpc":"2.0","method":"eth_subscription","params":{"subscription":"0x1","result":{"hash":"0xcafe","from":"0x1","to":"0x2"}}}"#;
        match parse_full_notification(ok) {
            Some(WsEvent::PendingFull(tx)) => assert_eq!(tx["hash"], "0xcafe"),
            other => panic!("unexpected {other:?}"),
        }
        let head = r#"{"jsonrpc":"2.0","method":"eth_subscription","params":{"subscription":"0x1","result":{"number":"0x2a","hash":"0xabc"}}}"#;
        assert_eq!(parse_full_notification(head), None);
        let bare = r#"{"jsonrpc":"2.0","method":"eth_subscription","params":{"subscription":"0x1","result":"0xbeef"}}"#;
        assert_eq!(parse_full_notification(bare), Some(WsEvent::PendingTx("0xbeef".into())));
    }

    /// Filtered feed: the subscription carries the watched senders and the
    /// provider pushes the FULL transaction (no hash-only notification).
    #[tokio::test]
    async fn filtered_feed_subscribes_with_from_filter_and_gets_full_tx() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen = Arc::new(parking_lot::Mutex::new(Vec::new()));
        tokio::spawn(mock_pending_node(listener, true, seen.clone()));
        let meter = Arc::new(crate::rpc_meter::RpcMeter::default());
        let mut handle = spawn_ws_spec(
            vec![format!("ws://{addr}")],
            1,
            filtered(true),
            Some(meter.clone() as Arc<dyn FeedMeter>),
        );
        assert_eq!(next(&mut handle).await, Some(WsEvent::PendingFeed("filtered")));
        assert_eq!(next(&mut handle).await, Some(WsEvent::Connected));
        match next(&mut handle).await {
            Some(WsEvent::PendingFull(tx)) => {
                assert_eq!(tx["hash"], "0xfeed");
                assert_eq!(tx["input"], "0x1249c58b");
            }
            other => panic!("expected full pending tx, got {other:?}"),
        }
        let sub = seen
            .lock()
            .iter()
            .find(|v| v["method"] == "eth_subscribe")
            .cloned()
            .unwrap();
        assert_eq!(sub["params"][0], "alchemy_pendingTransactions");
        assert_eq!(
            sub["params"][1]["fromAddress"],
            json!(["0x1111111111111111111111111111111111111111"])
        );
        assert_eq!(sub["params"][1]["hashesOnly"], false);
        assert!(!seen
            .lock()
            .iter()
            .any(|v| v["params"][0] == "newPendingTransactions"));
        // Phase 7b meter: socket requests and every pushed notification.
        let usage = meter.snapshot();
        assert_eq!(usage.by_method["ws:eth_chainId"].calls, 1);
        assert_eq!(usage.by_method["ws:eth_subscribe"].calls, 1);
        assert_eq!(usage.by_method["ws:notification"].calls, 1);
        assert_eq!(usage.est_cu_today, 10 + crate::rpc_meter::NOTIFICATION_CU);
    }

    /// "auto": a standard node refuses the Alchemy method, so the feed
    /// falls back to unfiltered newPendingTransactions and says so.
    #[tokio::test]
    async fn auto_filter_falls_back_to_unfiltered_on_method_not_found() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen = Arc::new(parking_lot::Mutex::new(Vec::new()));
        tokio::spawn(mock_pending_node(listener, false, seen.clone()));
        let mut handle = spawn_ws_spec(vec![format!("ws://{addr}")], 1, filtered(true), None);
        assert_eq!(next(&mut handle).await, Some(WsEvent::PendingFeed("unfiltered")));
        assert_eq!(next(&mut handle).await, Some(WsEvent::Connected));
        assert_eq!(next(&mut handle).await, Some(WsEvent::PendingTx("0xbeef".into())));
    }

    /// "alchemy" (strict): no silent fallback; reported as unsupported.
    #[tokio::test]
    async fn strict_alchemy_filter_reports_unsupported_without_fallback() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen = Arc::new(parking_lot::Mutex::new(Vec::new()));
        tokio::spawn(mock_pending_node(listener, false, seen.clone()));
        let mut handle = spawn_ws_spec(vec![format!("ws://{addr}")], 1, filtered(false), None);
        assert_eq!(next(&mut handle).await, Some(WsEvent::PendingFeed("unsupported")));
        assert_eq!(next(&mut handle).await, Some(WsEvent::Disconnected));
        drop(handle);
        assert!(!seen
            .lock()
            .iter()
            .any(|v| v["params"][0] == "newPendingTransactions"));
    }
}
