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
//!
//! Safety properties:
//! - The endpoint's chain id is verified over the socket before
//!   subscribing; a wrong-network endpoint is never trusted.
//! - The feed only *wakes* the existing, fully-checked attempt path. It
//!   cannot bypass allowlist, caps, simulation, ledger or STOP ALL.
//! - Disconnection is reported, reconnect uses backoff and rotates
//!   endpoints, and the monitor keeps its HTTP polling fallback running,
//!   so a dead feed degrades to Phase 3 behaviour instead of blindness.

use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WsEvent {
    Connected,
    Disconnected,
    NewHead(u64),
    PendingTx(String),
}

pub struct WsHandle {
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

fn parse_chain_id_response(text: &str) -> Option<u64> {
    let v: Value = serde_json::from_str(text).ok()?;
    if v.get("id")?.as_u64()? != 1 {
        return None;
    }
    let hex = v.get("result")?.as_str()?;
    u64::from_str_radix(hex.strip_prefix("0x")?, 16).ok()
}

pub fn spawn_ws(urls: Vec<String>, expected_chain_id: u64, pending: bool) -> WsHandle {
    let (tx, mut tagged_rx) = mpsc::channel(256);
    let feed = spawn_ws_into(urls, expected_chain_id, pending, 0, tx);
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
/// for all network profiles, tagged by profile index). The returned
/// handle's own receiver is unused; dropping it stops the feed.
pub fn spawn_ws_tagged(
    urls: Vec<String>,
    expected_chain_id: u64,
    pending: bool,
    tag: usize,
    shared: mpsc::Sender<(usize, WsEvent)>,
) -> WsHandle {
    let feed = spawn_ws_into(urls, expected_chain_id, pending, tag, shared);
    let (_tx, rx) = mpsc::channel(1);
    WsHandle {
        rx,
        aborts: vec![feed.abort_handle()],
    }
}

fn spawn_ws_into(
    urls: Vec<String>,
    expected_chain_id: u64,
    pending: bool,
    tag: usize,
    tx: mpsc::Sender<(usize, WsEvent)>,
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
            match run_once(url, expected_chain_id, pending, tag, &tx).await {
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

async fn run_once(
    url: &str,
    expected_chain_id: u64,
    pending: bool,
    tag: usize,
    tx: &mpsc::Sender<(usize, WsEvent)>,
) -> Result<(), String> {
    let (mut ws, _) = tokio::time::timeout(
        Duration::from_secs(10),
        tokio_tungstenite::connect_async(url),
    )
    .await
    .map_err(|_| "connect timed out".to_string())?
    .map_err(|e| format!("connect failed: {e}"))?;

    // Verify the network before trusting anything from this socket.
    ws.send(Message::Text(
        json!({"jsonrpc":"2.0","id":1,"method":"eth_chainId","params":[]})
            .to_string()
            .into(),
    ))
    .await
    .map_err(|e| e.to_string())?;
    let chain_id = tokio::time::timeout(Duration::from_secs(10), async {
        while let Some(msg) = ws.next().await {
            let msg = msg.map_err(|e| e.to_string())?;
            if let Message::Text(text) = msg {
                if let Some(id) = parse_chain_id_response(&text) {
                    return Ok::<u64, String>(id);
                }
            }
        }
        Err("socket closed during chain check".to_string())
    })
    .await
    .map_err(|_| "chain check timed out".to_string())??;
    if chain_id != expected_chain_id {
        return Err(format!(
            "endpoint chain id {chain_id} != expected {expected_chain_id}; refusing feed"
        ));
    }

    let subscription = if pending {
        "newPendingTransactions"
    } else {
        "newHeads"
    };
    ws.send(Message::Text(
        json!({"jsonrpc":"2.0","id":2,"method":"eth_subscribe","params":[subscription]})
            .to_string()
            .into(),
    ))
    .await
    .map_err(|e| e.to_string())?;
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
                        if let Some(event) = parse_notification(&text, pending) {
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
}
