use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use minter_core::copy_mint::{Candidate, Config};
use minter_core::rpc::RpcClient;
use serde::Serialize;
use serde_json::json;

use crate::copy_ledger::{day_key, BeginEvent, LedgerBudget, NewEvent};
use crate::copy_ws::{derive_ws_urls, spawn_ws, WsEvent, WsHandle};
use crate::state::{now_unix, now_unix_ms, AppState, MintBusyGuard, RunLabel};

const MAX_BLOCKS_PER_POLL: u64 = 8;
const HISTORY_SIZE: usize = 50;

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct Event {
    at: u64,
    source_tx: String,
    contract: String,
    dry_run: bool,
    quantity: u32,
    status: String,
    results: Vec<WalletResult>,
    /// Block the source mint was seen in (None for pending detection).
    #[serde(default)]
    source_block: Option<u64>,
    /// When detection fired, for delay visibility in the dashboard.
    #[serde(default)]
    detected_at_ms: u64,
}

/// How a candidate was detected (Phase 4 delay visibility).
struct AttemptMeta {
    source_block: Option<u64>,
    detected_at_ms: u64,
    pending: bool,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct WalletResult {
    address: String,
    status: String,
    tx_hash: Option<String>,
    gas_used: Option<u64>,
}

/// Cooldown between reserved attempts. NFT/spending/duplicate limits are
/// durable in the safety ledger (Phase 2), not here: restarting the server
/// or stopping/starting Copy Mint must not reset them.
#[derive(Default)]
struct Cooldown {
    last: Option<Instant>,
}

impl Cooldown {
    fn active(&self, cfg: &Config, now: Instant) -> bool {
        self.last
            .is_some_and(|last| now.duration_since(last).as_secs() < cfg.cooldown_sec)
    }
}

struct Run {
    id: u64,
    /// Durable identity of this Start, persisted in `copy_mint_run.json` so
    /// a restart continues the same run allowance instead of granting a new
    /// one. Cleared when the run ends (stop / limit / lock / halt).
    key: String,
    next_block: Option<u64>,
    cooldown: Cooldown,
    /// Pending hashes already fetched this run (avoid refetch spam; the
    /// durable duplicate lock is the ledger, this is just a cache).
    seen_pending: std::collections::HashSet<String>,
}

#[derive(Default)]
pub struct Monitor {
    config: Option<Config>,
    next_id: u64,
    run: Option<Run>,
    in_flight: bool,
    issue: Option<&'static str>,
    events: VecDeque<Event>,
    ws_connected: bool,
    last_block: Option<u64>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Status {
    config: Config,
    running: bool,
    in_flight: bool,
    issue: Option<&'static str>,
    /// NFTs counted against the current (or last) run's total cap, from the
    /// durable ledger.
    used: u32,
    /// Native currency counted against today's daily cap (UTC day).
    daily_used: String,
    daily_cap: String,
    /// Set when the safety ledger cannot be opened: live mode is blocked.
    ledger_error: Option<String>,
    /// Phase 4: WebSocket feed state and latest block seen.
    ws_connected: bool,
    last_block: Option<u64>,
    events: VecDeque<Event>,
}

fn run_key_path(state: &AppState) -> PathBuf {
    state
        .session
        .lock()
        .config_path()
        .with_file_name("copy_mint_run.json")
}

/// The current run's durable key, if a run was active when the process last
/// stopped. A restart continues that run's NFT allowance; it does not grant
/// a fresh one. The key is removed when a run ends deliberately.
fn load_run_key(state: &AppState) -> Option<String> {
    let data = std::fs::read(run_key_path(state)).ok()?;
    let v: serde_json::Value = serde_json::from_slice(&data).ok()?;
    v.get("runKey")?.as_str().map(str::to_string)
}

fn clear_run_key(state: &AppState) {
    let _ = std::fs::remove_file(run_key_path(state));
}

fn path(state: &AppState) -> PathBuf {
    state
        .session
        .lock()
        .config_path()
        .with_file_name("copy_mint.json")
}

impl Monitor {
    fn load(&mut self, path: PathBuf) -> Result<&Config, String> {
        if self.config.is_none() {
            let cfg = match std::fs::read(path) {
                Ok(data) => {
                    let mut cfg: Config =
                        serde_json::from_slice(&data).map_err(|e| e.to_string())?;
                    cfg.validate().map_err(|e| e.to_string())?;
                    cfg
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => Config::default(),
                Err(e) => return Err(e.to_string()),
            };
            self.config = Some(cfg);
        }
        Ok(self.config.as_ref().unwrap())
    }

    fn status(&self) -> Status {
        Status {
            config: self.config.clone().unwrap_or_default(),
            running: self.run.is_some(),
            in_flight: self.in_flight,
            issue: self.issue,
            used: 0,
            daily_used: "0".into(),
            daily_cap: String::new(),
            ledger_error: None,
            ws_connected: self.ws_connected,
            last_block: self.last_block,
            events: self.events.clone(),
        }
    }

    fn record(&mut self, event: Event) {
        eprintln!(
            "copy-mint dry_run={} source={} contract={} quantity={} status={} results={:?}",
            event.dry_run,
            event.source_tx,
            event.contract,
            event.quantity,
            event.status,
            event.results
        );
        if self.events.len() == HISTORY_SIZE {
            self.events.pop_back();
        }
        self.events.push_front(event);
    }
}

pub fn status(state: &AppState) -> Result<Status, String> {
    let path = path(state);
    let (mut status, run_key) = {
        let mut monitor = state.copy_mint.lock();
        let cfg = monitor.load(path)?.clone();
        let mut status = monitor.status();
        status.daily_cap = cfg.daily_spend_cap.clone();
        let run_key = monitor.run.as_ref().map(|r| r.key.clone());
        (status, run_key)
    };
    match state.ledger() {
        Ok(ledger) => {
            if let Some(run_key) = &run_key {
                status.used = ledger.run_nfts(run_key, None).unwrap_or(0);
            }
            if let Ok(spent) = ledger.spent_on(&day_key(now_unix())) {
                status.daily_used = minter_core::amount::wei_to_eth_string(spent);
            }
            // Durable history survives restarts; in-memory events are only
            // a fallback when the ledger is unavailable.
            if let Ok(events) = ledger.recent_events(HISTORY_SIZE) {
                if !events.is_empty() {
                    status.events = events
                        .into_iter()
                        .map(|e| Event {
                            at: e.at,
                            source_tx: e.source_tx,
                            contract: e.contract,
                            dry_run: e.dry_run,
                            quantity: e.quantity,
                            status: e.status,
                            source_block: e.source_block,
                            detected_at_ms: e.detected_at_ms,
                            results: e
                                .results
                                .into_iter()
                                .map(|r| WalletResult {
                                    address: r.address,
                                    status: r.status,
                                    tx_hash: r.tx_hash,
                                    gas_used: r.gas_used,
                                })
                                .collect(),
                        })
                        .collect();
                }
            }
        }
        Err(e) => status.ledger_error = Some(e),
    }
    Ok(status)
}

pub fn save(state: &AppState, mut cfg: Config) -> Result<Status, String> {
    cfg.validate().map_err(|e| e.to_string())?;
    let path = path(state);
    let mut monitor = state.copy_mint.lock();
    if monitor.run.is_some() || monitor.in_flight {
        return Err("Stop copy mint and wait for any active attempt before editing".into());
    }
    crate::statefiles::save_json_file(&path, &cfg)?;
    monitor.config = Some(cfg);
    monitor.issue = None;
    drop(monitor);
    status(state)
}

pub fn start(state: &AppState, confirm: &str) -> Result<Status, String> {
    if state.is_halted() {
        return Err(crate::halt::HALTED_MESSAGE.into());
    }
    // Open the ledger and read the persisted run key BEFORE taking the
    // session/monitor locks (lock order: never session while holding
    // copy_ledger, never copy_ledger while holding copy_mint).
    let ledger_ready = state.ledger();
    let persisted_run_key = load_run_key(state);
    let session = state.session.lock();
    if !session.is_unlocked() {
        return Err("Unlock the vault first".into());
    }
    let mut monitor = state.copy_mint.lock();
    if monitor.run.is_some() || monitor.in_flight {
        return Err("Copy mint is already active".into());
    }
    let cfg = monitor.load(session.config_path().with_file_name("copy_mint.json"))?;
    if cfg.watch.is_empty() || cfg.wallets.is_empty() {
        return Err("Add watched addresses and select local wallets".into());
    }
    if cfg
        .wallets
        .iter()
        .any(|a| !session.signers.iter().any(|s| s.address() == *a))
    {
        return Err("All selected wallets must be in the unlocked vault".into());
    }
    if cfg
        .watch
        .iter()
        .any(|a| session.signers.iter().any(|s| s.address() == *a))
    {
        return Err("Watched addresses must be external to the vault".into());
    }
    if !cfg.dry_run && cfg.allow.is_empty() {
        return Err("Live copy mint requires a contract allowlist".into());
    }
    if !cfg.dry_run && cfg.daily_spend_cap.is_empty() {
        return Err(
            "Live copy mint requires a daily spending cap (native currency, resets at UTC midnight)"
                .into(),
        );
    }
    if !cfg.dry_run {
        // Fail closed: no durable ledger, no live spending.
        ledger_ready?;
    }
    if !cfg.dry_run && !minter_core::live_confirm_word_ok(confirm) {
        return Err("copy.liveConfirmRequired".into());
    }
    monitor.next_id += 1;
    // Continue the previous run's allowance after a restart; a fresh key is
    // minted only when the previous run ended deliberately.
    let key = persisted_run_key.unwrap_or_else(|| {
        let key = format!("run-{}-{}", now_unix(), monitor.next_id);
        // Written after the locks drop below would race a second start;
        // save_json_file only touches the filesystem, no locks involved.
        let path = session
            .config_path()
            .with_file_name("copy_mint_run.json");
        let _ = crate::statefiles::save_json_file(
            &path,
            &json!({ "runKey": key, "startedAt": now_unix() }),
        );
        key
    });
    monitor.run = Some(Run {
        id: monitor.next_id,
        key,
        next_block: None,
        cooldown: Cooldown::default(),
        seen_pending: std::collections::HashSet::new(),
    });
    monitor.ws_connected = false;
    monitor.last_block = None;
    monitor.issue = Some("starting");
    drop(monitor);
    drop(session);
    status(state)
}

pub fn stop(state: &AppState) -> Status {
    {
        let mut monitor = state.copy_mint.lock();
        monitor.run = None;
        monitor.issue = None;
        monitor.ws_connected = false;
    }
    clear_run_key(state);
    status(state).unwrap_or_else(|_| state.copy_mint.lock().status())
}

/// STOP ALL: drop the run so no new events are taken. Returns whether a
/// monitor was actually running. An attempt already in flight sees the
/// tripped cancel token and stops before its next signature.
pub fn on_halt(state: &AppState) -> bool {
    let was_running = {
        let mut monitor = state.copy_mint.lock();
        let was_running = monitor.run.take().is_some();
        monitor.ws_connected = false;
        if was_running || monitor.in_flight {
            monitor.issue = Some("halted");
        }
        was_running
    };
    if was_running {
        clear_run_key(state);
    }
    was_running
}

pub fn on_vault_lock(state: &AppState) {
    let was_running = {
        let mut monitor = state.copy_mint.lock();
        let was_running = monitor.run.take().is_some();
        monitor.ws_connected = false;
        if was_running {
            monitor.issue = Some("locked");
        }
        was_running
    };
    if was_running {
        clear_run_key(state);
    }
}

pub fn spawn(state: Arc<AppState>) {
    tokio::spawn(async move {
        // HTTP polling is always running: it is the detection method in
        // "poll" mode and the safety fallback if the WebSocket feed dies.
        let mut timer = tokio::time::interval(Duration::from_secs(2));
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut ws: Option<(u64, WsHandle)> = None;
        loop {
            // Wait for the next poll tick or a WebSocket event.
            let mut ws_event: Option<WsEvent> = None;
            match &mut ws {
                Some((_, handle)) => {
                    tokio::select! {
                        _ = timer.tick() => {}
                        event = handle.rx.recv() => { ws_event = event; }
                    }
                }
                None => {
                    timer.tick().await;
                }
            }
            let snapshot = {
                let monitor = state.copy_mint.lock();
                monitor
                    .run
                    .as_ref()
                    .zip(monitor.config.as_ref())
                    .map(|(run, cfg)| (run.id, run.next_block, cfg.clone()))
            };
            let Some((id, next, cfg)) = snapshot else {
                ws = None;
                continue;
            };
            let (rpc, urls) = {
                let session = state.session.lock();
                if !session.is_unlocked() {
                    let ended = {
                        let mut monitor = state.copy_mint.lock();
                        if monitor.run.as_ref().is_some_and(|r| r.id == id) {
                            monitor.run = None;
                            monitor.issue = Some("locked");
                            monitor.ws_connected = false;
                            true
                        } else {
                            false
                        }
                    };
                    if ended {
                        clear_run_key(&state);
                    }
                    ws = None;
                    continue;
                }
                let urls = minter_core::api::collect_rpc_urls_for_chain(
                    &session.env,
                    Some(&cfg.chain),
                    &[],
                );
                let rpc = crate::state::cached_rpc(&state, &cfg.chain, urls.clone());
                (rpc, urls)
            };
            // (Re)spawn the feed for this run when detection wants one.
            if cfg.detection != "poll" && ws.as_ref().is_none_or(|(run_id, _)| *run_id != id) {
                let ws_urls = derive_ws_urls(&cfg.ws_url, &urls);
                let chain_id = cfg.chain_id().unwrap_or(0);
                ws = Some((
                    id,
                    spawn_ws(ws_urls, chain_id, cfg.detection == "pending"),
                ));
            }
            if cfg.detection == "poll" {
                ws = None;
            }
            match ws_event {
                Some(WsEvent::Connected) => {
                    state.copy_mint.lock().ws_connected = true;
                    continue;
                }
                Some(WsEvent::Disconnected) => {
                    state.copy_mint.lock().ws_connected = false;
                    // Fall through to a poll so a dead feed never blinds us.
                }
                Some(WsEvent::NewHead(number)) => {
                    state.copy_mint.lock().last_block = Some(number);
                    // Fall through: poll immediately, cursor dedupes.
                }
                Some(WsEvent::PendingTx(hash)) => {
                    handle_pending(&state, &rpc, &cfg, id, &hash).await;
                    continue;
                }
                None => {}
            }
            let result = poll(&state, &rpc, &cfg, id, next).await;
            if result == Ok(true) {
                timer.reset_immediately();
            }
            let issue = result.err();
            let mut monitor = state.copy_mint.lock();
            if monitor.run.as_ref().is_some_and(|r| r.id == id) {
                monitor.issue = issue;
            }
        }
    });
}

/// Phase 4 Fast Copy entry point: a pending transaction from a watched
/// wallet. The source mint is NOT confirmed yet, so the rules are stricter
/// than the confirmed path: the contract must be allowlisted even in dry
/// run, and the attempt then goes through the exact same eligibility,
/// simulation, budget, ledger and STOP ALL checks as a confirmed copy.
/// If the source transaction is later replaced or reverts, our already
/// broadcast copies cannot be recalled — that is the inherent Fast Copy
/// risk, which is why this mode is opt-in per network.
async fn handle_pending(state: &AppState, rpc: &RpcClient, cfg: &Config, id: u64, hash: &str) {
    let detected_at_ms = now_unix_ms();
    {
        let mut monitor = state.copy_mint.lock();
        let Some(run) = monitor.run.as_mut().filter(|r| r.id == id) else {
            return;
        };
        if run.seen_pending.len() > 8192 {
            run.seen_pending.clear();
        }
        if !run.seen_pending.insert(hash.to_ascii_lowercase()) {
            return;
        }
    }
    let tx = match rpc
        .call("eth_getTransactionByHash", json!([hash]))
        .await
    {
        Ok(tx) if !tx.is_null() => tx,
        _ => return,
    };
    let Some(candidate) = Candidate::from_transaction(&tx, cfg) else {
        return;
    };
    if !cfg.allow.contains(&candidate.contract) {
        return;
    }
    attempt(
        state,
        rpc,
        cfg,
        id,
        candidate,
        AttemptMeta {
            source_block: None,
            detected_at_ms,
            pending: true,
        },
    )
    .await;
}

async fn poll(
    state: &AppState,
    rpc: &RpcClient,
    cfg: &Config,
    id: u64,
    next: Option<u64>,
) -> Result<bool, &'static str> {
    if rpc.chain_id().await.map_err(|_| "rpcError")?
        != cfg.chain_id().map_err(|_| "chainMismatch")?
    {
        return Err("chainMismatch");
    }
    let tip = rpc.block_number().await.map_err(|_| "rpcError")?;
    state.copy_mint.lock().last_block = Some(tip);
    let Some(next) = next else {
        advance(state, id, tip.saturating_add(1));
        return Ok(false);
    };
    let confirmed = tip.saturating_sub(cfg.confirmation_depth);
    let last = confirmed.min(next.saturating_add(MAX_BLOCKS_PER_POLL - 1));
    for number in next..=last {
        if state
            .copy_mint
            .lock()
            .run
            .as_ref()
            .is_none_or(|r| r.id != id)
        {
            return Ok(false);
        }
        let tag = format!("0x{number:x}");
        let block = rpc
            .call("eth_getBlockByNumber", json!([tag, true]))
            .await
            .map_err(|_| "rpcError")?;
        if block["number"].as_str() != Some(&tag) {
            return Err("rpcError");
        }
        let hash = block["hash"].as_str().ok_or("rpcError")?;
        for tx in block["transactions"].as_array().ok_or("rpcError")? {
            let Some(candidate) = Candidate::from_transaction(tx, cfg) else {
                continue;
            };
            let receipt = rpc
                .call("eth_getTransactionReceipt", json!([candidate.hash]))
                .await
                .map_err(|_| "rpcError")?;
            if receipt.is_null() || receipt["blockHash"].as_str() != Some(hash) {
                return Err("rpcError");
            }
            if candidate.confirms_mint(&receipt, hash) {
                attempt(
                    state,
                    rpc,
                    cfg,
                    id,
                    candidate,
                    AttemptMeta {
                        source_block: Some(number),
                        detected_at_ms: now_unix_ms(),
                        pending: false,
                    },
                )
                .await;
            }
        }
        advance(state, id, number.saturating_add(1));
    }
    Ok(last < confirmed)
}

fn advance(state: &AppState, id: u64, next: u64) {
    if let Some(run) = state.copy_mint.lock().run.as_mut().filter(|r| r.id == id) {
        run.next_block = Some(next);
    }
}

async fn attempt(
    state: &AppState,
    rpc: &RpcClient,
    cfg: &Config,
    id: u64,
    candidate: Candidate,
    meta: AttemptMeta,
) {
    let mut event = Event {
        at: now_unix(),
        source_tx: format!("{:?}", candidate.hash),
        contract: format!("{:?}", candidate.contract),
        dry_run: cfg.dry_run,
        quantity: candidate.quantity,
        status: "completed".into(),
        results: vec![],
        source_block: meta.source_block,
        detected_at_ms: meta.detected_at_ms,
    };
    let _ = meta.pending; // recorded via source_block=None + status flow
    // Durable ledger (Phase 2). Live mode fails closed without it; a dry run
    // may proceed (it cannot spend) but still records history when possible.
    let ledger = match state.ledger() {
        Ok(ledger) => Some(ledger),
        Err(e) => {
            if !cfg.dry_run {
                let mut monitor = state.copy_mint.lock();
                monitor.run = None;
                monitor.issue = Some("ledgerError");
                drop(monitor);
                clear_run_key(state);
                eprintln!("[copy-mint] live attempt blocked: {e}");
                return;
            }
            None
        }
    };
    let chain_id = cfg.chain_id().unwrap_or(0);
    // Persistent duplicate protection: a source mint attempted in any
    // previous run/restart is never attempted again.
    if let Some(ledger) = &ledger {
        match ledger.seen(chain_id, &event.source_tx) {
            Ok(true) => return,
            Ok(false) => {}
            Err(e) if !cfg.dry_run => {
                eprintln!("[copy-mint] duplicate check failed, skipping live attempt: {e}");
                return;
            }
            Err(_) => {}
        }
        // Replaced/cancelled source mints keep their nonce under a new
        // hash; never copy the same watched-wallet nonce twice.
        if let Some(nonce) = candidate.source_nonce {
            match ledger.seen_source_nonce(
                chain_id,
                &format!("{:?}", candidate.source),
                nonce,
            ) {
                Ok(true) => return,
                Ok(false) => {}
                Err(e) if !cfg.dry_run => {
                    eprintln!("[copy-mint] nonce duplicate check failed, skipping: {e}");
                    return;
                }
                Err(_) => {}
            }
        }
    }
    let (session, wallets, busy, run_key) = {
        let session = state.session.lock();
        let mut monitor = state.copy_mint.lock();
        let Some(run) = monitor.run.as_mut().filter(|r| r.id == id) else {
            return;
        };
        if !session.is_unlocked() {
            monitor.run = None;
            monitor.issue = Some("locked");
            drop(monitor);
            drop(session);
            clear_run_key(state);
            return;
        }
        let present = |i: usize| {
            cfg.wallets
                .get(i)
                .is_some_and(|a| session.signers.iter().any(|s| s.address() == *a))
        };
        if !(0..cfg.wallets.len()).any(present) {
            monitor.run = None;
            monitor.issue = Some("walletsRemoved");
            drop(monitor);
            drop(session);
            clear_run_key(state);
            return;
        }
        let now = Instant::now();
        if run.cooldown.active(cfg, now) {
            return;
        }
        // Eligible wallets from DURABLE run counts (live) — a restart or a
        // stop/start cannot hand back spent allowance. Dry runs use the
        // same caps against this run's dry history only via the in-memory
        // event count below; they never consume live allowance.
        let run_key = run.key.clone();
        let (run_used, per_wallet_used): (u32, Vec<u32>) = if cfg.dry_run {
            (0, vec![0; cfg.wallets.len()])
        } else {
            let Some(ledger) = &ledger else { return };
            let total = ledger.run_nfts(&run_key, None).unwrap_or(u32::MAX);
            let per = cfg
                .wallets
                .iter()
                .map(|a| {
                    ledger
                        .run_nfts(&run_key, Some(&format!("{a:?}").to_ascii_lowercase()))
                        .unwrap_or(u32::MAX)
                })
                .collect();
            (total, per)
        };
        let slots = if cfg.dry_run {
            cfg.total_cap / candidate.quantity
        } else {
            cfg.total_cap
                .saturating_sub(run_used)
                .checked_div(candidate.quantity)
                .unwrap_or(0)
        };
        let wallets: Vec<usize> = (0..cfg.wallets.len())
            .filter(|&i| {
                present(i)
                    && (cfg.dry_run
                        || per_wallet_used[i].saturating_add(candidate.quantity)
                            <= cfg.per_wallet_cap)
            })
            .take(slots as usize)
            .collect();
        if wallets.is_empty() {
            if !cfg.dry_run && run_used >= cfg.total_cap {
                monitor.run = None;
                monitor.issue = Some("limitReached");
                drop(monitor);
                drop(session);
                clear_run_key(state);
            }
            return;
        }
        // Cancellable: Stop / STOP ALL trip the token, and the engine checks
        // it before each wallet's signature and broadcast.
        let busy = match MintBusyGuard::try_acquire_cancellable(&state.run_state, &state.run_id) {
            Ok(busy) => busy,
            Err(_) if state.is_halted() => {
                monitor.run = None;
                monitor.issue = Some("halted");
                event.status = "halted".into();
                monitor.record(event);
                drop(monitor);
                drop(session);
                clear_run_key(state);
                return;
            }
            Err(_) => {
                event.status = "busy".into();
                monitor.record(event);
                return;
            }
        };
        run.cooldown.last = Some(now);
        monitor.in_flight = true;
        (session.clone(), wallets, busy, run_key)
    };
    // Record the event durably BEFORE execution: this row is the duplicate
    // lock and the anchor for per-wallet reservations.
    let event_id = match &ledger {
        Some(ledger) => match ledger.begin_event(&NewEvent {
            chain_id,
            chain: &cfg.chain,
            source_tx: &event.source_tx,
            source_wallet: &format!("{:?}", candidate.source),
            source_nonce: candidate.source_nonce,
            contract: &event.contract,
            signature: candidate.signature,
            quantity: candidate.quantity,
            value_wei: candidate.value,
            dry_run: cfg.dry_run,
            run_key: &run_key,
            at: event.at,
            source_block: event.source_block,
            detected_at_ms: event.detected_at_ms,
        }) {
            Ok(BeginEvent::Started(id)) => Some(id),
            Ok(BeginEvent::Duplicate) => {
                state.copy_mint.lock().in_flight = false;
                return;
            }
            Err(e) => {
                if !cfg.dry_run {
                    eprintln!("[copy-mint] ledger begin failed, live attempt aborted: {e}");
                    state.copy_mint.lock().in_flight = false;
                    return;
                }
                None
            }
        },
        None => None,
    };
    let persistent_budget: Option<Arc<dyn minter_core::strategy::PersistentBudget>> =
        if cfg.dry_run {
            None
        } else {
            match (&ledger, event_id) {
                (Some(ledger), Some(event_id)) => Some(Arc::new(LedgerBudget::new(
                    ledger.clone(),
                    event_id,
                    run_key.clone(),
                    minter_core::amount::eth_to_wei(&cfg.daily_spend_cap)
                        .unwrap_or(alloy_primitives::U256::ZERO),
                    cfg.per_wallet_cap,
                    cfg.total_cap,
                ))),
                _ => {
                    state.copy_mint.lock().in_flight = false;
                    return;
                }
            }
        };
    *state.run_label.lock() = Some(RunLabel {
        task_name: Some("Copy Mint".into()),
        dry_run: cfg.dry_run,
        started_at: event.at,
        ..RunLabel::default()
    });
    let run_id = format!("copy-mint-{}-{}", event.at, busy.run_id());
    let cancel = state.arm_mint_cancel(busy.run_id());
    match minter_core::copy_mint::execute(
        &session,
        rpc,
        cfg,
        &candidate,
        &wallets,
        &run_id,
        Some(cancel.clone()),
        persistent_budget,
    )
    .await
    {
        Ok(rows) => {
            if cfg.dry_run {
                if let (Some(ledger), Some(event_id)) = (&ledger, event_id) {
                    for r in &rows {
                        ledger.record_dry_attempt(
                            event_id,
                            &r.address.to_ascii_lowercase(),
                            candidate.quantity,
                            if r.status == "DRY_RUN_OK" {
                                "dry_run_ok"
                            } else {
                                "dry_run_failed"
                            },
                            r.gas_used,
                            r.error.as_deref(),
                            event.at,
                        );
                    }
                }
            }
            event.results = rows
                .into_iter()
                .map(|r| WalletResult {
                    address: r.address,
                    status: r.status,
                    tx_hash: r.tx_hash,
                    gas_used: r.gas_used,
                })
                .collect();
        }
        Err(e) => {
            event.status = "attemptFailed".into();
            eprintln!("[copy-mint] attempt failed: {e}");
        }
    }
    if cancel.load(Ordering::SeqCst) {
        event.status = if state.is_halted() { "halted" } else { "stopped" }.into();
    }
    if let (Some(ledger), Some(event_id)) = (&ledger, event_id) {
        ledger.finish_event(event_id, &event.status, now_unix());
    }
    *state.run_label.lock() = None;
    drop(session);
    drop(busy);
    // Stop the monitor when the durable run allowance is exhausted.
    let exhausted = !cfg.dry_run
        && ledger
            .as_ref()
            .is_some_and(|l| l.run_nfts(&run_key, None).unwrap_or(0) >= cfg.total_cap);
    let mut monitor = state.copy_mint.lock();
    monitor.in_flight = false;
    if exhausted && monitor.run.as_ref().is_some_and(|r| r.id == id) {
        monitor.run = None;
        monitor.issue = Some("limitReached");
        drop(monitor);
        clear_run_key(state);
        state.copy_mint.lock().record(event);
        return;
    }
    monitor.record(event);
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{extract::State, routing::post, Json, Router};
    use serde_json::Value;

    const WATCH: &str = "0x1111111111111111111111111111111111111111";
    const TARGET: &str = "0x2222222222222222222222222222222222222222";
    const TX: &str = "0x3333333333333333333333333333333333333333333333333333333333333333";
    const BLOCK: &str = "0x4444444444444444444444444444444444444444444444444444444444444444";

    fn fixture_tx() -> Value {
        json!({
            "hash": TX, "from": WATCH, "to": TARGET, "value": "0x0",
            "input": format!("0x40c10f19{:0>64}{:064x}", &WATCH[2..], 1)
        })
    }

    fn fixture_receipt() -> Value {
        json!({
            "transactionHash": TX, "blockHash": BLOCK, "status": "0x1",
            "logs": [{
                "address": TARGET,
                "topics": [
                    "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef",
                    format!("0x{:064x}", 0),
                    format!("0x{:0>64}", &WATCH[2..]),
                    format!("0x{:064x}", 7)
                ],
                "data": "0x"
            }]
        })
    }

    #[test]
    fn only_allowed_public_mints_with_successful_matching_receipts() {
        let mut cfg = Config {
            watch: vec![WATCH.parse().unwrap()],
            ..Config::default()
        };
        assert!(cfg.dry_run);
        let tx = fixture_tx();
        let candidate = Candidate::from_transaction(&tx, &cfg).unwrap();
        let mut receipt = fixture_receipt();
        assert!(candidate.confirms_mint(&receipt, BLOCK));
        receipt["status"] = json!("0x0");
        assert!(!candidate.confirms_mint(&receipt, BLOCK));
        receipt["status"] = json!("0x1");
        receipt["logs"][0]["address"] = json!(WATCH);
        assert!(!candidate.confirms_mint(&receipt, BLOCK));

        let mut untrusted = tx.clone();
        untrusted["from"] = json!(TARGET);
        assert!(Candidate::from_transaction(&untrusted, &cfg).is_none());
        untrusted = tx.clone();
        untrusted["value"] = json!("0x1");
        assert!(Candidate::from_transaction(&untrusted, &cfg).is_none());
        untrusted = tx.clone();
        untrusted["input"] = json!(format!("0x40c10f19{:0>64}{:064x}", &TARGET[2..], 1));
        assert!(Candidate::from_transaction(&untrusted, &cfg).is_none());
        untrusted["input"] = json!(format!("0xa0712d68{:064x}", 2));
        assert!(Candidate::from_transaction(&untrusted, &cfg).is_none());
        untrusted["input"] = json!(format!("0x095ea7b3{:0>64}{:064x}", &WATCH[2..], 1));
        assert!(Candidate::from_transaction(&untrusted, &cfg).is_none());

        cfg.dry_run = false;
        assert!(Candidate::from_transaction(&tx, &cfg).is_none());
        cfg.allow.push(TARGET.parse().unwrap());
        assert!(Candidate::from_transaction(&tx, &cfg).is_some());
        cfg.deny.push(TARGET.parse().unwrap());
        assert!(Candidate::from_transaction(&tx, &cfg).is_none());
    }

    #[test]
    fn cooldown_blocks_rapid_attempts() {
        let cfg = Config::default();
        let mut cooldown = Cooldown::default();
        let t0 = Instant::now();
        assert!(!cooldown.active(&cfg, t0));
        cooldown.last = Some(t0);
        assert!(cooldown.active(&cfg, t0));
        assert!(!cooldown.active(&cfg, t0 + Duration::from_secs(cfg.cooldown_sec)));
    }

    async fn mock_rpc(
        State(calls): State<Arc<parking_lot::Mutex<Vec<Value>>>>,
        Json(req): Json<Value>,
    ) -> Json<Value> {
        calls.lock().push(req.clone());
        let result = match req["method"].as_str().unwrap() {
            "eth_chainId" => json!("0x1"),
            "eth_blockNumber" => json!("0x12"),
            "eth_getBlockByNumber" => {
                assert_eq!(req["params"], json!(["0x10", true]));
                json!({ "number": "0x10", "hash": BLOCK, "transactions": [fixture_tx()] })
            }
            "eth_getTransactionReceipt" => fixture_receipt(),
            "eth_getCode" => json!("0x6000"),
            "eth_estimateGas" => json!("0x12345"),
            other => panic!("unexpected RPC method: {other}"),
        };
        Json(json!({"jsonrpc": "2.0", "id": req["id"], "result": result}))
    }

    #[tokio::test]
    async fn polls_mock_chain_and_dry_runs_exact_adapted_call_without_sending() {
        use crate::http::dispatch::dispatch;
        let dir = std::env::temp_dir().join(format!(
            "minter-copy-mint-{}-{}",
            std::process::id(),
            crate::state::now_unix_ms()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let state = Arc::new(AppState::new(Arc::new(crate::host::NullHost), dir.clone()));
        let wallet = {
            let mut session = minter_core::api::Session::with_paths(
                dir.join("vault"),
                dir.join("config"),
                dir.join("env"),
            );
            session.unlock("test").unwrap();
            let signer: minter_core::Signer = "01".repeat(32).parse().unwrap();
            let address = format!("{:?}", signer.address());
            session.signers.push(signer);
            *state.session.lock() = session;
            address
        };
        let v = dispatch(
            state.clone(),
            "copy_mint_save",
            json!({
                "input": { "watch": [WATCH], "wallets": [&wallet] }
            }),
        )
        .await
        .unwrap();
        assert_eq!(v["config"]["dryRun"], true);
        assert!(path(&state).exists());
        let mut restarted = Monitor::default();
        let persisted = restarted.load(path(&state)).unwrap();
        assert_eq!(persisted.watch.len(), 1);
        assert_eq!(format!("{:?}", persisted.watch[0]), WATCH);
        assert!(persisted.dry_run);
        assert!(restarted.run.is_none());
        let v = dispatch(state.clone(), "copy_mint_start", json!({}))
            .await
            .unwrap();
        assert_eq!(v["running"], true);

        let calls = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let rpc = RpcClient::new(vec![format!("http://{}", listener.local_addr().unwrap())]);
        let app = Router::new()
            .route("/", post(mock_rpc))
            .with_state(calls.clone());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let cfg = state.copy_mint.lock().config.clone().unwrap();
        poll(&state, &rpc, &cfg, 1, None).await.unwrap();
        assert_eq!(
            state.copy_mint.lock().run.as_ref().unwrap().next_block,
            Some(0x13)
        );
        assert_eq!(calls.lock().len(), 2);
        poll(&state, &rpc, &cfg, 1, Some(0x10)).await.unwrap();

        let v = dispatch(state.clone(), "copy_mint_status", json!({}))
            .await
            .unwrap();
        assert_eq!(v["used"], 0, "dry runs never consume live allowance");
        assert_eq!(v["running"], true);
        assert_eq!(v["events"][0]["sourceTx"], TX);
        assert_eq!(v["events"][0]["results"][0]["address"], wallet);
        assert_eq!(v["events"][0]["results"][0]["gasUsed"], 0x12345);
        assert_eq!(v["events"][0]["results"][0]["status"], "dry_run_ok");
        assert!(v["events"][0]["results"][0]["txHash"].is_null());

        let calls = calls.lock();
        assert!(!calls
            .iter()
            .any(|req| req["method"] == "eth_sendRawTransaction"));
        let estimate = calls
            .iter()
            .find(|req| req["method"] == "eth_estimateGas")
            .unwrap();
        assert_eq!(estimate["params"][0]["from"], wallet);
        assert_eq!(estimate["params"][0]["to"], TARGET);
        assert_eq!(
            estimate["params"][0]["data"],
            format!("0x40c10f19{:0>64}{:064x}", &wallet[2..], 1)
        );
        server.abort();
        std::fs::remove_dir_all(dir).unwrap();
    }

    async fn lagging_rpc(
        State(calls): State<Arc<parking_lot::Mutex<Vec<Value>>>>,
        Json(req): Json<Value>,
    ) -> Json<Value> {
        calls.lock().push(req.clone());
        let result = match req["method"].as_str().unwrap() {
            "eth_chainId" => json!("0x1"),
            // Confirmed tip is block 120.
            "eth_blockNumber" => json!("0x7a"),
            "eth_getBlockByNumber" => {
                let number = req["params"][0].clone();
                let txs = if number == "0x65" {
                    vec![fixture_tx()]
                } else {
                    vec![]
                };
                json!({ "number": number, "hash": BLOCK, "transactions": txs })
            }
            "eth_getTransactionReceipt" => fixture_receipt(),
            "eth_getCode" => json!("0x6000"),
            "eth_estimateGas" => json!("0x12345"),
            other => panic!("unexpected RPC method: {other}"),
        };
        Json(json!({"jsonrpc": "2.0", "id": req["id"], "result": result}))
    }

    struct Harness {
        state: AppState,
        cfg: Config,
        rpc: RpcClient,
        calls: Arc<parking_lot::Mutex<Vec<Value>>>,
        server: tokio::task::JoinHandle<()>,
    }

    impl Harness {
        async fn start(name: &str, per_wallet_cap: u32) -> Self {
            let dir = std::env::temp_dir().join(format!(
                "minter-copy-mint-{name}-{}-{}",
                std::process::id(),
                crate::state::now_unix_ms()
            ));
            std::fs::create_dir_all(&dir).unwrap();
            let state = AppState::new(Arc::new(crate::host::NullHost), dir.clone());
            let cfg = {
                let mut session = state.session.lock();
                *session = minter_core::api::Session::with_paths(
                    dir.join("vault"),
                    dir.join("config"),
                    dir.join("env"),
                );
                session.unlock("test").unwrap();
                for key in ["01", "02"] {
                    let signer: minter_core::Signer = key.repeat(32).parse().unwrap();
                    session.signers.push(signer);
                }
                Config {
                    watch: vec![WATCH.parse().unwrap()],
                    wallets: session.signers.iter().map(|s| s.address()).collect(),
                    per_wallet_cap,
                    ..Config::default()
                }
            };
            state.copy_mint.lock().config = Some(cfg.clone());
            super::start(&state, "").unwrap();
            let calls = Arc::new(parking_lot::Mutex::new(Vec::new()));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let rpc = RpcClient::new(vec![format!("http://{}", listener.local_addr().unwrap())]);
            let app = Router::new()
                .route("/", post(lagging_rpc))
                .with_state(calls.clone());
            let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            Self {
                state,
                cfg,
                rpc,
                calls,
                server,
            }
        }

        async fn poll(&self, next: u64) -> Result<bool, &'static str> {
            poll(&self.state, &self.rpc, &self.cfg, 1, Some(next)).await
        }

        fn next_block(&self) -> u64 {
            let monitor = self.state.copy_mint.lock();
            monitor.run.as_ref().unwrap().next_block.unwrap()
        }

        fn params(&self, method: &str) -> Vec<Value> {
            self.calls
                .lock()
                .iter()
                .filter(|req| req["method"] == method)
                .map(|req| req["params"][0].clone())
                .collect()
        }

        fn remove_wallet(&self, index: usize) {
            let removed = self.cfg.wallets[index];
            self.state
                .session
                .lock()
                .signers
                .retain(|s| s.address() != removed);
        }
    }

    impl Drop for Harness {
        fn drop(&mut self) {
            self.server.abort();
            let dir = path(&self.state);
            let _ = std::fs::remove_dir_all(dir.parent().unwrap());
        }
    }

    #[tokio::test]
    async fn lag_is_read_in_batches_from_the_cursor_without_skipping_blocks() {
        let h = Harness::start("lag", 2).await;
        assert_eq!(h.poll(101).await, Ok(true));
        assert_eq!(h.next_block(), 109);
        assert_eq!(h.params("eth_getBlockByNumber").len(), 8);
        assert_eq!(h.poll(109).await, Ok(true));
        assert_eq!(h.poll(117).await, Ok(false));
        assert_eq!(h.next_block(), 121);
        let expected: Vec<Value> = (101..=120).map(|n| json!(format!("0x{n:x}"))).collect();
        assert_eq!(h.params("eth_getBlockByNumber"), expected);
        let status = status(&h.state).unwrap();
        assert_eq!(status.events.len(), 1);
        assert_eq!(status.events[0].results.len(), 2);
    }

    #[tokio::test]
    async fn removed_wallet_is_skipped_without_spending_its_budget() {
        let h = Harness::start("removed", 1).await;
        h.remove_wallet(0);
        h.poll(101).await.unwrap();
        let remaining = format!("{:?}", h.cfg.wallets[1]);
        let status = status(&h.state).unwrap();
        assert_eq!(status.used, 0, "dry run spends no live allowance");
        assert_eq!(status.events[0].status, "completed");
        assert_eq!(status.events[0].results.len(), 1);
        assert_eq!(status.events[0].results[0].address, remaining);
        assert_eq!(status.events[0].results[0].gas_used, Some(0x12345));
        assert!(status.running);
        let estimates = h.params("eth_estimateGas");
        assert_eq!(estimates.len(), 1);
        assert_eq!(estimates[0]["from"], remaining);
        assert!(h.params("eth_sendRawTransaction").is_empty());
    }

    #[tokio::test]
    async fn removing_every_wallet_stops_the_monitor_without_spending_budget() {
        let h = Harness::start("all-removed", 1).await;
        h.remove_wallet(0);
        h.remove_wallet(1);
        h.poll(101).await.unwrap();
        let status = status(&h.state).unwrap();
        assert!(!status.running);
        assert_eq!(status.issue, Some("walletsRemoved"));
        assert_eq!(status.used, 0);
        assert!(status.events.is_empty());
        assert!(h.params("eth_estimateGas").is_empty());
    }

    /// Phase 4: a pending (unconfirmed) source mint in dry-run mode is
    /// detected, allowlist-checked and simulated, but nothing is signed
    /// or sent; a second sighting of the same hash/nonce is deduped.
    #[tokio::test]
    async fn pending_detection_dry_runs_and_dedupes() {
        async fn pending_rpc(
            State(calls): State<Arc<parking_lot::Mutex<Vec<Value>>>>,
            Json(req): Json<Value>,
        ) -> Json<Value> {
            calls.lock().push(req.clone());
            let result = match req["method"].as_str().unwrap() {
                "eth_getTransactionByHash" => {
                    let mut tx = fixture_tx();
                    tx["nonce"] = json!("0x5");
                    tx
                }
                "eth_chainId" => json!("0x1"),
                "eth_getCode" => json!("0x6000"),
                "eth_estimateGas" => json!("0x12345"),
                other => panic!("unexpected RPC method: {other}"),
            };
            Json(json!({"jsonrpc": "2.0", "id": req["id"], "result": result}))
        }
        let h = Harness::start("pending", 1).await;
        // Allowlist the target (pending requires it even in dry run) and
        // switch detection to pending.
        let mut cfg = h.cfg.clone();
        cfg.allow = vec![TARGET.parse().unwrap()];
        cfg.detection = "pending".into();
        cfg.cooldown_sec = 1;
        h.state.copy_mint.lock().config = Some(cfg.clone());
        // Point the harness RPC at the pending mock instead.
        let calls = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let rpc = RpcClient::new(vec![format!("http://{}", listener.local_addr().unwrap())]);
        let app = Router::new()
            .route("/", post(pending_rpc))
            .with_state(calls.clone());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        handle_pending(&h.state, &rpc, &cfg, 1, TX).await;
        let st = status(&h.state).unwrap();
        assert_eq!(st.events.len(), 1);
        assert_eq!(st.events[0].status, "completed");
        assert_eq!(st.events[0].source_block, None, "pending has no block yet");
        assert!(st.events[0].detected_at_ms > 0);
        assert_eq!(st.events[0].results[0].status, "dry_run_ok");

        // Same hash again: in-memory dedupe, no second event.
        handle_pending(&h.state, &rpc, &cfg, 1, TX).await;
        assert_eq!(status(&h.state).unwrap().events.len(), 1);
        assert!(!calls
            .lock()
            .iter()
            .any(|r| r["method"] == "eth_sendRawTransaction"));
        server.abort();
    }

    #[test]
    fn stored_live_config_needs_explicit_rearm_and_vault_lock_stops_it() {
        let dir =
            std::env::temp_dir().join(format!("minter-copy-mint-live-{}", std::process::id()));
        let state = AppState::new(Arc::new(crate::host::NullHost), dir.clone());
        let cfg = {
            let mut session = state.session.lock();
            *session = minter_core::api::Session::with_paths(
                dir.join("vault"),
                dir.join("config"),
                dir.join("env"),
            );
            session.unlock("test").unwrap();
            let signer: minter_core::Signer = "01".repeat(32).parse().unwrap();
            let cfg = Config {
                dry_run: false,
                watch: vec![WATCH.parse().unwrap()],
                wallets: vec![signer.address()],
                allow: vec![TARGET.parse().unwrap()],
                daily_spend_cap: "0.5".into(),
                ..Config::default()
            };
            session.signers.push(signer);
            cfg
        };
        state.copy_mint.lock().config = Some(cfg);
        assert!(!status(&state).unwrap().running);
        assert!(start(&state, "").is_err());
        assert_eq!(
            start(&state, "wrong").err().as_deref(),
            Some("copy.liveConfirmRequired")
        );
        assert!(start(&state, "LIVE").unwrap().running);
        state.session.lock().lock();
        on_vault_lock(&state);
        assert!(!status(&state).unwrap().running);
        assert_eq!(status(&state).unwrap().issue, Some("locked"));
        assert!(start(&state, "LIVE").is_err());
    }

    /// Phase 2 end-to-end (mock chain, no real funds): a live attempt
    /// reserves against the daily cap before broadcast; after a simulated
    /// restart the same source mint is a duplicate and the day's spending
    /// is still counted, so a second mint that would exceed the cap is
    /// rejected before signing.
    #[tokio::test]
    async fn live_attempt_is_capped_and_deduped_across_restart() {
        async fn live_rpc(
            State(calls): State<Arc<parking_lot::Mutex<Vec<Value>>>>,
            Json(req): Json<Value>,
        ) -> Json<Value> {
            calls.lock().push(req.clone());
            let result = match req["method"].as_str().unwrap() {
                "eth_chainId" => json!("0x1"),
                "eth_blockNumber" => json!("0x12"),
                "eth_getBlockByNumber" => {
                    json!({ "number": "0x10", "hash": BLOCK, "transactions": [fixture_tx()] })
                }
                "eth_getTransactionReceipt" => {
                    let hash = req["params"][0].as_str().unwrap_or("");
                    if hash == TX {
                        fixture_receipt()
                    } else {
                        json!({ "transactionHash": hash, "blockHash": BLOCK,
                                "status": "0x1", "gasUsed": "0x12345",
                                "blockNumber": "0x11", "logs": [] })
                    }
                }
                "eth_getTransactionCount" => json!("0x0"),
                "eth_feeHistory" => json!({
                    "baseFeePerGas": ["0x2540be400", "0x2540be400"],
                    "reward": [["0x3b9aca00"]]
                }),
                "eth_call" => json!("0x"),
                "eth_estimateGas" => json!("0x186a0"),
                "eth_sendRawTransaction" => {
                    json!("0x5555555555555555555555555555555555555555555555555555555555555555")
                }
                other => panic!("unexpected RPC method: {other}"),
            };
            Json(json!({"jsonrpc": "2.0", "id": req["id"], "result": result}))
        }

        let dir = std::env::temp_dir().join(format!(
            "minter-copy-live-{}-{}",
            std::process::id(),
            crate::state::now_unix_ms()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let make_state = |dir: &std::path::Path| {
            let state = AppState::new(Arc::new(crate::host::NullHost), dir.to_path_buf());
            let mut session = minter_core::api::Session::with_paths(
                dir.join("vault"),
                dir.join("config"),
                dir.join("env"),
            );
            session.unlock("test").unwrap();
            let signer: minter_core::Signer = "01".repeat(32).parse().unwrap();
            let wallet = signer.address();
            session.signers.push(signer);
            *state.session.lock() = session;
            (state, wallet)
        };
        let (state, wallet) = make_state(&dir);
        let cfg = Config {
            dry_run: false,
            watch: vec![WATCH.parse().unwrap()],
            wallets: vec![wallet],
            allow: vec![TARGET.parse().unwrap()],
            // Reservation = 0 value + 100_000 gas * 21 gwei = 0.0021.
            // Cap 0.003 allows exactly one such attempt today.
            daily_spend_cap: "0.003".into(),
            per_wallet_cap: 5,
            total_cap: 5,
            cooldown_sec: 1,
            ..Config::default()
        };
        state.copy_mint.lock().config = Some(cfg.clone());
        start(&state, "LIVE").unwrap();

        let calls = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let rpc = RpcClient::new(vec![format!("http://{}", listener.local_addr().unwrap())]);
        let app = Router::new().route("/", post(live_rpc)).with_state(calls.clone());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        poll(&state, &rpc, &cfg, 1, Some(0x10)).await.unwrap();
        let sends = |calls: &Arc<parking_lot::Mutex<Vec<Value>>>| {
            calls
                .lock()
                .iter()
                .filter(|r| r["method"] == "eth_sendRawTransaction")
                .count()
        };
        assert_eq!(sends(&calls), 1, "first live attempt broadcast once");
        let st = status(&state).unwrap();
        assert_eq!(st.used, 1);
        assert_eq!(st.daily_used, "0.0021");
        assert_eq!(st.events[0].results[0].status, "confirmed");

        // Simulated restart: fresh AppState, same directory. The run key
        // and ledger persist; the same source mint is a duplicate.
        drop(state);
        let (state, _wallet) = make_state(&dir);
        state.copy_mint.lock().config = Some(cfg.clone());
        start(&state, "LIVE").unwrap();
        poll(&state, &rpc, &cfg, 1, Some(0x10)).await.unwrap();
        assert_eq!(sends(&calls), 1, "duplicate source mint never re-sent");
        let st = status(&state).unwrap();
        assert_eq!(st.used, 1, "run allowance survived restart");
        assert_eq!(st.daily_used, "0.0021", "daily spending survived restart");
        assert_eq!(st.events.len(), 1, "durable history, no duplicate event");

        // A different source mint would reserve another 0.0021 and exceed
        // the 0.003 daily cap: rejected before signing, nothing sent.
        let ledger = state.ledger().unwrap();
        let run_key = load_run_key(&state).unwrap();
        let mut ev = crate::copy_ledger::NewEvent {
            chain_id: 1,
            chain: "ethereum",
            source_tx: "0x6666666666666666666666666666666666666666666666666666666666666666",
            source_wallet: WATCH,
            source_nonce: Some(9),
            contract: TARGET,
            signature: "mint(address,uint256)",
            quantity: 1,
            value_wei: alloy_primitives::U256::ZERO,
            dry_run: false,
            run_key: &run_key,
            at: now_unix(),
            source_block: Some(0x10),
            detected_at_ms: now_unix_ms(),
        };
        let event_id = match ledger.begin_event(&ev).unwrap() {
            BeginEvent::Started(id) => id,
            BeginEvent::Duplicate => panic!("new source tx"),
        };
        ev.source_tx = "unused";
        let err = ledger
            .reserve_attempt(
                event_id,
                &run_key,
                &format!("{wallet:?}").to_ascii_lowercase(),
                1,
                alloy_primitives::U256::ZERO,
                alloy_primitives::U256::from(2_100_000_000_000_000u64),
                &day_key(now_unix()),
                now_unix(),
                minter_core::amount::eth_to_wei("0.003").unwrap(),
                cfg.per_wallet_cap,
                cfg.total_cap,
            )
            .unwrap_err();
        assert!(err.contains("daily spending cap"), "{err}");
        server.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
