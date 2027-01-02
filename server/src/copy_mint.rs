//! Copy Mint monitor: Smart Copy Rules engine (Phases 1–5).
//!
//! Multiple network profiles can run at once (Phase 5); each profile is
//! one chain with its own watched wallets, rules, detection mode and
//! durable run allowance. Execution across profiles is serialized by the
//! global money-path busy guard, and every attempt — confirmed, pending
//! or manually approved — goes through the same eligibility, simulation,
//! persistent-ledger and STOP ALL checks.

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use minter_core::copy_mint::{Candidate, Config};
use minter_core::rpc::RpcClient;
use serde::Serialize;
use serde_json::json;

use crate::copy_ledger::{day_key, BeginEvent, LedgerBudget, NewEvent};
use crate::copy_ws::{derive_ws_urls, spawn_ws_tagged_spec, FeedMeter, FeedSpec, WsEvent, WsHandle};
use crate::rpc_meter::{parse_budget, RpcMeter, RpcUsage};
use crate::state::{now_unix, now_unix_ms, AppState, MintBusyGuard, RunLabel};

const MAX_BLOCKS_PER_POLL: u64 = 8;
const HISTORY_SIZE: usize = 50;
const MAX_PROFILES: usize = 8;
/// Manual Approval: how long a detected mint waits for the operator.
const APPROVAL_TTL_SEC: u64 = 180;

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

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct WalletResult {
    address: String,
    status: String,
    tx_hash: Option<String>,
    gas_used: Option<u64>,
}

/// How a candidate was detected (Phase 4 delay visibility).
#[derive(Clone, Copy)]
struct AttemptMeta {
    source_block: Option<u64>,
    detected_at_ms: u64,
    pending: bool,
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
    /// Durable identity of this Start, persisted in `copy_mint_run.json`
    /// so a restart continues the same run allowance instead of granting a
    /// new one. Cleared when the run ends (stop / limit / lock / halt).
    key: String,
    next_block: Option<u64>,
    cooldown: Cooldown,
    /// Pending hashes already fetched this run (avoid refetch spam; the
    /// durable duplicate lock is the ledger, this is just a cache).
    seen_pending: HashSet<String>,
}

/// A detected mint waiting for Manual Approval (Phase 5). Stored BEFORE
/// any durable event row exists, so approving later is not blocked by
/// duplicate protection; all rules are re-checked at execution time.
struct PendingApproval {
    candidate: Candidate,
    cfg: Config,
    run_id: u64,
    meta: AttemptMeta,
    expires_at: u64,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ApprovalView {
    source_tx: String,
    contract: String,
    source_wallet: String,
    quantity: u32,
    value: String,
    pending: bool,
    detected_at_ms: u64,
    expires_at: u64,
}

#[derive(Default)]
struct Profile {
    config: Option<Config>,
    run: Option<Run>,
    in_flight: bool,
    issue: Option<&'static str>,
    events: VecDeque<Event>,
    ws_connected: bool,
    last_block: Option<u64>,
    pending_approval: Option<PendingApproval>,
    /// Phase 7a: which pending feed the provider gave us ("filtered",
    /// "unfiltered", "unsupported"); None until a pending feed connects.
    pending_feed: Option<&'static str>,
    /// Phase 7b: RPC usage of this profile's detection.
    meter: Arc<RpcMeter>,
}

impl Profile {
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

    fn approval_view(&self) -> Option<ApprovalView> {
        self.pending_approval.as_ref().map(|p| ApprovalView {
            source_tx: format!("{:?}", p.candidate.hash),
            contract: format!("{:?}", p.candidate.contract),
            source_wallet: format!("{:?}", p.candidate.source),
            quantity: p.candidate.quantity,
            value: minter_core::amount::wei_to_eth_string(p.candidate.value),
            pending: p.meta.pending,
            detected_at_ms: p.meta.detected_at_ms,
            expires_at: p.expires_at,
        })
    }
}

pub struct Monitor {
    profiles: Vec<Profile>,
    loaded: bool,
    next_id: u64,
}

impl Default for Monitor {
    fn default() -> Self {
        Self {
            profiles: vec![Profile::default()],
            loaded: false,
            next_id: 0,
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProfileStatus {
    config: Config,
    running: bool,
    in_flight: bool,
    issue: Option<&'static str>,
    /// NFTs counted against the current run's total cap, from the ledger.
    used: u32,
    /// Native currency counted against today's cap on this chain (UTC).
    daily_used: String,
    daily_cap: String,
    ws_connected: bool,
    last_block: Option<u64>,
    /// Phase 7a: "filtered" | "unfiltered" | "unsupported" | null.
    pending_feed: Option<&'static str>,
    /// Phase 7b: estimated RPC usage (calls exact, CU estimated).
    rpc_usage: RpcUsage,
    pending_approval: Option<ApprovalView>,
    events: VecDeque<Event>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Status {
    profiles: Vec<ProfileStatus>,
    /// Set when the safety ledger cannot be opened: live mode is blocked.
    ledger_error: Option<String>,
}

fn config_path(state: &AppState) -> PathBuf {
    state
        .session
        .lock()
        .config_path()
        .with_file_name("copy_mint.json")
}

fn run_keys_path(state: &AppState) -> PathBuf {
    state
        .session
        .lock()
        .config_path()
        .with_file_name("copy_mint_run.json")
}

/// Durable run keys per profile id. Legacy files held one `runKey` for the
/// single profile; it is honoured for the first profile.
fn load_run_keys(state: &AppState) -> HashMap<String, String> {
    let mut out = HashMap::new();
    if let Ok(data) = std::fs::read(run_keys_path(state)) {
        if let Ok(v) = serde_json::from_slice::<serde_json::Value>(&data) {
            if let Some(runs) = v.get("runs").and_then(|r| r.as_object()) {
                for (k, val) in runs {
                    if let Some(key) = val.as_str() {
                        out.insert(k.clone(), key.to_string());
                    }
                }
            } else if let Some(key) = v.get("runKey").and_then(|k| k.as_str()) {
                out.insert(String::new(), key.to_string());
            }
        }
    }
    out
}

fn save_run_keys(state: &AppState, keys: &HashMap<String, String>) {
    let _ = crate::statefiles::save_json_file(
        &run_keys_path(state),
        &json!({ "runs": keys, "updatedAt": now_unix() }),
    );
}

fn clear_run_key(state: &AppState, profile_id: &str) {
    let mut keys = load_run_keys(state);
    keys.remove(profile_id);
    keys.remove("");
    save_run_keys(state, &keys);
}

impl Monitor {
    /// Load profiles from disk once. Accepts the Phase 5 format
    /// `{"profiles":[...]}` and the legacy single-config object.
    fn ensure_loaded(&mut self, path: PathBuf) -> Result<(), String> {
        if self.loaded {
            return Ok(());
        }
        // In-memory profiles already configured (e.g. tests, or a save
        // that raced the first load) win over the file.
        if self.profiles.iter().any(|p| p.config.is_some()) {
            self.loaded = true;
            return Ok(());
        }
        let configs: Vec<Config> = match std::fs::read(&path) {
            Ok(data) => {
                let v: serde_json::Value =
                    serde_json::from_slice(&data).map_err(|e| e.to_string())?;
                if let Some(list) = v.get("profiles") {
                    serde_json::from_value(list.clone()).map_err(|e| e.to_string())?
                } else {
                    vec![serde_json::from_value(v).map_err(|e| e.to_string())?]
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => vec![Config::default()],
            Err(e) => return Err(e.to_string()),
        };
        let mut profiles = Vec::new();
        for mut cfg in configs.into_iter().take(MAX_PROFILES) {
            cfg.validate().map_err(|e| e.to_string())?;
            if cfg.profile_id.is_empty() {
                cfg.profile_id = format!("p{}-{}", now_unix_ms(), profiles.len());
            }
            profiles.push(Profile {
                config: Some(cfg),
                ..Profile::default()
            });
        }
        if profiles.is_empty() {
            profiles.push(Profile {
                config: Some(Config::default()),
                ..Profile::default()
            });
        }
        self.profiles = profiles;
        self.loaded = true;
        Ok(())
    }

    fn persist(&self, path: &PathBuf) -> Result<(), String> {
        let configs: Vec<&Config> = self
            .profiles
            .iter()
            .filter_map(|p| p.config.as_ref())
            .collect();
        crate::statefiles::save_json_file(path, &json!({ "profiles": configs }))
    }
}

pub fn status(state: &AppState) -> Result<Status, String> {
    let path = config_path(state);
    let (mut profiles, run_keys, chain_ids) = {
        let mut monitor = state.copy_mint.lock();
        monitor.ensure_loaded(path)?;
        let mut out = Vec::new();
        let mut keys = Vec::new();
        let mut chains = Vec::new();
        for profile in &monitor.profiles {
            let cfg = profile.config.clone().unwrap_or_default();
            chains.push(cfg.chain_id().unwrap_or(0));
            keys.push(profile.run.as_ref().map(|r| r.key.clone()));
            out.push(ProfileStatus {
                daily_cap: cfg.daily_spend_cap.clone(),
                config: cfg,
                running: profile.run.is_some(),
                in_flight: profile.in_flight,
                issue: profile.issue,
                used: 0,
                daily_used: "0".into(),
                ws_connected: profile.ws_connected,
                last_block: profile.last_block,
                pending_feed: profile.pending_feed,
                rpc_usage: profile.meter.snapshot(),
                pending_approval: profile.approval_view(),
                events: profile.events.clone(),
            });
        }
        (out, keys, chains)
    };
    let mut ledger_error = None;
    match state.ledger() {
        Ok(ledger) => {
            for (i, profile) in profiles.iter_mut().enumerate() {
                if let Some(Some(run_key)) = run_keys.get(i) {
                    profile.used = ledger.run_nfts(run_key, None).unwrap_or(0);
                }
                if let Ok(spent) = ledger.spent_on(&day_key(now_unix()), chain_ids[i]) {
                    profile.daily_used = minter_core::amount::wei_to_eth_string(spent);
                }
                // Durable history survives restarts; in-memory events are
                // only a fallback when the ledger is unavailable.
                if let Ok(events) = ledger.recent_events(HISTORY_SIZE) {
                    let mine: VecDeque<Event> = events
                        .into_iter()
                        .filter(|e| e.chain_id == chain_ids[i])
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
                    if !mine.is_empty() {
                        profile.events = mine;
                    }
                }
            }
        }
        Err(e) => ledger_error = Some(e),
    }
    Ok(Status {
        profiles,
        ledger_error,
    })
}

pub fn save(state: &AppState, index: usize, mut cfg: Config) -> Result<Status, String> {
    cfg.validate().map_err(|e| e.to_string())?;
    let path = config_path(state);
    let mut monitor = state.copy_mint.lock();
    monitor.ensure_loaded(path.clone())?;
    let profile = monitor
        .profiles
        .get_mut(index)
        .ok_or("No such Copy Mint profile")?;
    if profile.run.is_some() || profile.in_flight {
        return Err("Stop this profile and wait for any active attempt before editing".into());
    }
    if cfg.profile_id.is_empty() {
        cfg.profile_id = profile
            .config
            .as_ref()
            .map(|c| c.profile_id.clone())
            .filter(|id| !id.is_empty())
            .unwrap_or_else(|| format!("p{}-{}", now_unix_ms(), index));
    }
    profile.config = Some(cfg);
    profile.issue = None;
    profile.pending_approval = None;
    monitor.persist(&path)?;
    drop(monitor);
    status(state)
}

pub fn add_profile(state: &AppState) -> Result<Status, String> {
    let path = config_path(state);
    let mut monitor = state.copy_mint.lock();
    monitor.ensure_loaded(path.clone())?;
    if monitor.profiles.len() >= MAX_PROFILES {
        return Err(format!("At most {MAX_PROFILES} Copy Mint profiles"));
    }
    let n = monitor.profiles.len() + 1;
    let cfg = Config {
        profile_id: format!("p{}-{}", now_unix_ms(), n),
        name: format!("Profile {n}"),
        ..Config::default()
    };
    monitor.profiles.push(Profile {
        config: Some(cfg),
        ..Profile::default()
    });
    monitor.persist(&path)?;
    drop(monitor);
    status(state)
}

pub fn remove_profile(state: &AppState, index: usize) -> Result<Status, String> {
    let path = config_path(state);
    let mut monitor = state.copy_mint.lock();
    monitor.ensure_loaded(path.clone())?;
    if monitor.profiles.len() <= 1 {
        return Err("Keep at least one Copy Mint profile".into());
    }
    let profile = monitor
        .profiles
        .get(index)
        .ok_or("No such Copy Mint profile")?;
    if profile.run.is_some() || profile.in_flight {
        return Err("Stop this profile before removing it".into());
    }
    let removed = monitor.profiles.remove(index);
    monitor.persist(&path)?;
    drop(monitor);
    if let Some(cfg) = removed.config {
        clear_run_key(state, &cfg.profile_id);
    }
    status(state)
}

pub fn start(state: &AppState, index: usize, confirm: &str) -> Result<Status, String> {
    if state.is_halted() {
        return Err(crate::halt::HALTED_MESSAGE.into());
    }
    // Open the ledger and read persisted run keys BEFORE taking the
    // session/monitor locks (lock order: never session while holding
    // copy_ledger, never copy_ledger while holding copy_mint).
    let ledger_ready = state.ledger();
    let persisted_keys = load_run_keys(state);
    // Phase 7b: restore today's RPC usage before the budget check (ledger
    // read with no monitor/session lock held).
    if let Ok(ledger) = &ledger_ready {
        let pre = {
            let path = config_path(state);
            let mut monitor = state.copy_mint.lock();
            let _ = monitor.ensure_loaded(path);
            monitor.profiles.get(index).and_then(|p| {
                p.config
                    .as_ref()
                    .map(|c| (p.meter.clone(), c.profile_id.clone()))
            })
        };
        if let Some((meter, profile_id)) = pre {
            seed_meter(ledger, &meter, &profile_id);
        }
    }
    let session = state.session.lock();
    if !session.is_unlocked() {
        return Err("Unlock the vault first".into());
    }
    let mut monitor = state.copy_mint.lock();
    monitor.ensure_loaded(session.config_path().with_file_name("copy_mint.json"))?;
    let profile = monitor
        .profiles
        .get_mut(index)
        .ok_or("No such Copy Mint profile")?;
    if profile.run.is_some() || profile.in_flight {
        return Err("This Copy Mint profile is already active".into());
    }
    let cfg = profile.config.clone().unwrap_or_default();
    if cfg.enabled_watch_count() == 0 || cfg.wallets.is_empty() {
        return Err("Add enabled watched addresses and select local wallets".into());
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
    if let Some(budget) = parse_budget(&cfg.rpc_budget_cu_per_day) {
        if profile.meter.cu_today() >= budget {
            return Err(
                "Today's RPC budget for this profile is used up (estimated compute units). \
                 Raise the RPC budget or wait for UTC midnight."
                    .into(),
            );
        }
    }
    if !cfg.dry_run && !minter_core::live_confirm_word_ok(confirm) {
        return Err("copy.liveConfirmRequired".into());
    }
    monitor.next_id += 1;
    let run_id = monitor.next_id;
    // Continue the previous run's allowance after a restart; a fresh key
    // is minted only when the previous run ended deliberately.
    let key = persisted_keys
        .get(&cfg.profile_id)
        .or_else(|| persisted_keys.get(""))
        .cloned()
        .unwrap_or_else(|| {
            let key = format!("run-{}-{}", now_unix(), run_id);
            let mut keys = persisted_keys.clone();
            keys.insert(cfg.profile_id.clone(), key.clone());
            // NB: session lock is held here; write via its path directly
            // instead of save_run_keys(), which would re-lock the session.
            let path = session
                .config_path()
                .with_file_name("copy_mint_run.json");
            let _ = crate::statefiles::save_json_file(
                &path,
                &json!({ "runs": keys, "updatedAt": now_unix() }),
            );
            key
        });
    let profile = &mut monitor.profiles[index];
    profile.run = Some(Run {
        id: run_id,
        key,
        next_block: None,
        cooldown: Cooldown::default(),
        seen_pending: HashSet::new(),
    });
    profile.issue = Some("starting");
    profile.ws_connected = false;
    profile.last_block = None;
    profile.pending_feed = None;
    profile.pending_approval = None;
    drop(monitor);
    drop(session);
    status(state)
}

fn end_run(state: &AppState, index: usize, issue: Option<&'static str>) {
    let profile_id = {
        let mut monitor = state.copy_mint.lock();
        let Some(profile) = monitor.profiles.get_mut(index) else {
            return;
        };
        let was_running = profile.run.take().is_some();
        profile.ws_connected = false;
        profile.pending_feed = None;
        profile.pending_approval = None;
        if was_running || issue.is_some() {
            profile.issue = issue;
        }
        if was_running {
            profile.config.as_ref().map(|c| c.profile_id.clone())
        } else {
            None
        }
    };
    if let Some(profile_id) = profile_id {
        clear_run_key(state, &profile_id);
    }
}

pub fn stop(state: &AppState, index: usize) -> Status {
    end_run(state, index, None);
    status(state).unwrap_or(Status {
        profiles: vec![],
        ledger_error: None,
    })
}

/// STOP ALL: drop every run so no new events are taken. Returns whether
/// any monitor was actually running. Attempts already in flight see the
/// tripped cancel token and stop before their next signature.
pub fn on_halt(state: &AppState) -> bool {
    let (was_running, profile_ids) = {
        let mut monitor = state.copy_mint.lock();
        let mut was_running = false;
        let mut ids = Vec::new();
        for profile in &mut monitor.profiles {
            if profile.run.take().is_some() {
                was_running = true;
                if let Some(cfg) = &profile.config {
                    ids.push(cfg.profile_id.clone());
                }
            }
            profile.ws_connected = false;
            profile.pending_approval = None;
            if was_running || profile.in_flight {
                profile.issue = Some("halted");
            }
        }
        (was_running, ids)
    };
    for id in profile_ids {
        clear_run_key(state, &id);
    }
    was_running
}

pub fn on_vault_lock(state: &AppState) {
    let profile_ids = {
        let mut monitor = state.copy_mint.lock();
        let mut ids = Vec::new();
        for profile in &mut monitor.profiles {
            if profile.run.take().is_some() {
                profile.issue = Some("locked");
                if let Some(cfg) = &profile.config {
                    ids.push(cfg.profile_id.clone());
                }
            }
            profile.ws_connected = false;
            profile.pending_approval = None;
        }
        ids
    };
    for id in profile_ids {
        clear_run_key(state, &id);
    }
}

/// Manual Approval: operator approved the waiting mint. Execution runs in
/// the background through the full attempt path (all rules re-checked);
/// the dashboard polls status for the outcome.
pub fn approve(state: Arc<AppState>, index: usize) -> Result<Status, String> {
    if state.is_halted() {
        return Err(crate::halt::HALTED_MESSAGE.into());
    }
    let pending = {
        let mut monitor = state.copy_mint.lock();
        let profile = monitor
            .profiles
            .get_mut(index)
            .ok_or("No such Copy Mint profile")?;
        let pending = profile
            .pending_approval
            .take()
            .ok_or("No mint is waiting for approval")?;
        if pending.expires_at < now_unix() {
            profile.record(Event {
                at: now_unix(),
                source_tx: format!("{:?}", pending.candidate.hash),
                contract: format!("{:?}", pending.candidate.contract),
                dry_run: pending.cfg.dry_run,
                quantity: pending.candidate.quantity,
                status: "approvalExpired".into(),
                results: vec![],
                source_block: pending.meta.source_block,
                detected_at_ms: pending.meta.detected_at_ms,
            });
            return Err("That approval expired; the mint was not copied".into());
        }
        if profile.run.as_ref().is_none_or(|r| r.id != pending.run_id) {
            return Err("Monitoring stopped; the mint was not copied".into());
        }
        pending
    };
    let rpc = {
        let session = state.session.lock();
        if !session.is_unlocked() {
            return Err("Unlock the vault first".into());
        }
        let urls =
            minter_core::api::collect_rpc_urls_for_chain(&session.env, Some(&pending.cfg.chain), &[]);
        crate::state::cached_rpc(&state, &pending.cfg.chain, urls)
    };
    let state2 = state.clone();
    tokio::spawn(async move {
        attempt(
            &state2,
            &rpc,
            &pending.cfg,
            index,
            pending.run_id,
            pending.candidate,
            pending.meta,
            true,
        )
        .await;
    });
    status(&state)
}

pub fn reject(state: &AppState, index: usize) -> Result<Status, String> {
    let mut monitor = state.copy_mint.lock();
    let profile = monitor
        .profiles
        .get_mut(index)
        .ok_or("No such Copy Mint profile")?;
    let pending = profile
        .pending_approval
        .take()
        .ok_or("No mint is waiting for approval")?;
    profile.record(Event {
        at: now_unix(),
        source_tx: format!("{:?}", pending.candidate.hash),
        contract: format!("{:?}", pending.candidate.contract),
        dry_run: pending.cfg.dry_run,
        quantity: pending.candidate.quantity,
        status: "rejected".into(),
        results: vec![],
        source_block: pending.meta.source_block,
        detected_at_ms: pending.meta.detected_at_ms,
    });
    drop(monitor);
    status(state)
}

pub fn spawn(state: Arc<AppState>) {
    tokio::spawn(async move {
        // HTTP polling is always running: it is the detection method in
        // "poll" mode and the safety fallback if a WebSocket feed dies.
        let mut timer = tokio::time::interval(Duration::from_secs(2));
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let (ws_tx, mut ws_rx) = tokio::sync::mpsc::channel::<(usize, WsEvent)>(512);
        // Keyed by profile index; a feed is respawned when its run or its
        // subscription spec (detection, filter, enabled watch set) changes.
        let mut feeds: HashMap<usize, (u64, FeedSpec, WsHandle)> = HashMap::new();
        let mut last_usage_flush = Instant::now();
        loop {
            let mut ws_event: Option<(usize, WsEvent)> = None;
            tokio::select! {
                _ = timer.tick() => {}
                event = ws_rx.recv() => { ws_event = event; }
            }
            // Budget check on every wake (WebSocket events `continue` before
            // the timer path below).
            if ws_event.is_some() {
                enforce_rpc_budgets(&state);
            }
            // Snapshot running profiles.
            let snapshot: Vec<(usize, u64, Option<u64>, Config)> = {
                let monitor = state.copy_mint.lock();
                monitor
                    .profiles
                    .iter()
                    .enumerate()
                    .filter_map(|(i, p)| {
                        p.run
                            .as_ref()
                            .zip(p.config.as_ref())
                            .map(|(run, cfg)| (i, run.id, run.next_block, cfg.clone()))
                    })
                    .collect()
            };
            // Drop feeds for profiles no longer running / polling.
            feeds.retain(|index, (run_id, spec, _)| {
                snapshot.iter().any(|(i, id, _, cfg)| {
                    i == index
                        && id == run_id
                        && cfg.detection != "poll"
                        && feed_spec(cfg) == *spec
                })
            });
            // Approval expiry sweep.
            {
                let mut monitor = state.copy_mint.lock();
                for profile in &mut monitor.profiles {
                    if profile
                        .pending_approval
                        .as_ref()
                        .is_some_and(|p| p.expires_at < now_unix())
                    {
                        let pending = profile.pending_approval.take().unwrap();
                        profile.record(Event {
                            at: now_unix(),
                            source_tx: format!("{:?}", pending.candidate.hash),
                            contract: format!("{:?}", pending.candidate.contract),
                            dry_run: pending.cfg.dry_run,
                            quantity: pending.candidate.quantity,
                            status: "approvalExpired".into(),
                            results: vec![],
                            source_block: pending.meta.source_block,
                            detected_at_ms: pending.meta.detected_at_ms,
                        });
                    }
                }
            }
            let rpc_for = |cfg: &Config| -> Option<(Arc<RpcClient>, Vec<String>)> {
                let session = state.session.lock();
                if !session.is_unlocked() {
                    return None;
                }
                let urls = minter_core::api::collect_rpc_urls_for_chain(
                    &session.env,
                    Some(&cfg.chain),
                    &[],
                );
                let rpc = crate::state::cached_rpc(&state, &cfg.chain, urls.clone());
                Some((rpc, urls))
            };
            if let Some((index, event)) = ws_event {
                let Some((_, run_id, _, cfg)) =
                    snapshot.iter().find(|(i, _, _, _)| *i == index).cloned()
                else {
                    continue;
                };
                match event {
                    WsEvent::Connected => {
                        note_feed(&state, index, &event);
                        continue;
                    }
                    WsEvent::Disconnected => {
                        note_feed(&state, index, &event);
                        // Fall through to polling below.
                    }
                    WsEvent::NewHead(number) => {
                        if let Some(p) = state.copy_mint.lock().profiles.get_mut(index) {
                            p.last_block = Some(number);
                        }
                        // Poll this profile immediately; cursor dedupes.
                        if let Some((rpc, _)) = rpc_for(&cfg) {
                            let next = state
                                .copy_mint
                                .lock()
                                .profiles
                                .get(index)
                                .and_then(|p| p.run.as_ref().map(|r| r.next_block));
                            if let Some(next) = next {
                                let _ = poll(&state, &rpc, &cfg, index, run_id, next).await;
                            }
                        }
                        continue;
                    }
                    WsEvent::PendingTx(hash) => {
                        if let Some((rpc, _)) = rpc_for(&cfg) {
                            handle_pending(
                                &state,
                                &rpc,
                                &cfg,
                                index,
                                run_id,
                                PendingInput::Hash(&hash),
                            )
                            .await;
                        }
                        continue;
                    }
                    WsEvent::PendingFull(tx) => {
                        if let Some((rpc, _)) = rpc_for(&cfg) {
                            handle_pending(
                                &state,
                                &rpc,
                                &cfg,
                                index,
                                run_id,
                                PendingInput::Full(&tx),
                            )
                            .await;
                        }
                        continue;
                    }
                    WsEvent::PendingFeed(_) => {
                        note_feed(&state, index, &event);
                        continue;
                    }
                }
            }
            // Timer path: ensure feeds, then poll every running profile.
            for (index, run_id, next, cfg) in &snapshot {
                let Some((rpc, urls)) = rpc_for(cfg) else {
                    end_run(&state, *index, Some("locked"));
                    continue;
                };
                if cfg.detection != "poll"
                    && feeds.get(index).is_none_or(|(id, _, _)| id != run_id)
                {
                    let ws_urls = derive_ws_urls(&cfg.ws_url, &urls);
                    let chain_id = cfg.chain_id().unwrap_or(0);
                    let spec = feed_spec(cfg);
                    let handle = spawn_ws_tagged_spec(
                        ws_urls,
                        chain_id,
                        spec.clone(),
                        *index,
                        ws_tx.clone(),
                        meter_of(&state, *index).map(|m| m as Arc<dyn FeedMeter>),
                    );
                    feeds.insert(*index, (*run_id, spec, handle));
                }
                let result = poll(&state, &rpc, cfg, *index, *run_id, *next).await;
                if result == Ok(true) {
                    timer.reset_immediately();
                }
                let issue = result.err();
                let mut monitor = state.copy_mint.lock();
                if let Some(profile) = monitor.profiles.get_mut(*index) {
                    if profile.run.as_ref().is_some_and(|r| r.id == *run_id) {
                        profile.issue = issue;
                    }
                }
            }
            // Phase 7b: restore/persist today's usage and enforce budgets.
            if last_usage_flush.elapsed() >= USAGE_FLUSH_EVERY {
                last_usage_flush = Instant::now();
                persist_usage(&state);
            }
            enforce_rpc_budgets(&state);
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
async fn handle_pending(
    state: &AppState,
    rpc: &RpcClient,
    cfg: &Config,
    index: usize,
    id: u64,
    input: PendingInput<'_>,
) {
    let detected_at_ms = now_unix_ms();
    let hash: &str = match &input {
        PendingInput::Hash(hash) => hash,
        PendingInput::Full(tx) => match tx.get("hash").and_then(|h| h.as_str()) {
            Some(hash) => hash,
            None => return,
        },
    };
    {
        let mut monitor = state.copy_mint.lock();
        let Some(profile) = monitor.profiles.get_mut(index) else {
            return;
        };
        let Some(run) = profile.run.as_mut().filter(|r| r.id == id) else {
            return;
        };
        if run.seen_pending.len() > 8192 {
            run.seen_pending.clear();
        }
        if !run.seen_pending.insert(hash.to_ascii_lowercase()) {
            return;
        }
    }
    // Filtered feed (Phase 7a): the provider already pushed the full
    // transaction, so there is no per-hash fetch. Unfiltered feed: fetch it.
    let fetched;
    let tx: &serde_json::Value = match input {
        PendingInput::Full(tx) => tx,
        PendingInput::Hash(_) => {
            if let Some(meter) = meter_of(state, index) {
                meter.record("eth_getTransactionByHash");
            }
            fetched = match rpc.call("eth_getTransactionByHash", json!([hash])).await {
                Ok(tx) if !tx.is_null() => tx,
                _ => return,
            };
            &fetched
        }
    };
    // Authoritative local check, identical for both feeds: the sender must
    // be an ENABLED watched wallet (a provider-side filter is never
    // trusted on its own), plus every other candidate rule.
    let Some(candidate) = Candidate::from_transaction(tx, cfg) else {
        return;
    };
    if !cfg.allow.contains(&candidate.contract) {
        return;
    }
    attempt(
        state,
        rpc,
        cfg,
        index,
        id,
        candidate,
        AttemptMeta {
            source_block: None,
            detected_at_ms,
            pending: true,
        },
        false,
    )
    .await;
}

/// How often today's RPC usage is written to the safety ledger.
const USAGE_FLUSH_EVERY: Duration = Duration::from_secs(30);

fn meter_of(state: &AppState, index: usize) -> Option<Arc<RpcMeter>> {
    state
        .copy_mint
        .lock()
        .profiles
        .get(index)
        .map(|p| p.meter.clone())
}

/// Merge today's saved usage into a fresh meter (once).
fn seed_meter(ledger: &crate::copy_ledger::CopyLedger, meter: &RpcMeter, profile_id: &str) {
    if meter.is_seeded() || profile_id.is_empty() {
        return;
    }
    let now = now_unix();
    let day = day_key(now);
    if let Ok((calls, cu)) = ledger.rpc_usage_get(&day, profile_id) {
        meter.seed(&day, calls, cu, now);
    }
}

/// Seed unseeded meters and save seeded ones. Lock order: the monitor lock
/// is released before the ledger is touched.
fn persist_usage(state: &AppState) {
    let meters: Vec<(Arc<RpcMeter>, String)> = {
        let monitor = state.copy_mint.lock();
        monitor
            .profiles
            .iter()
            .filter_map(|p| p.config.as_ref().map(|c| (p.meter.clone(), c.profile_id.clone())))
            .collect()
    };
    let Ok(ledger) = state.ledger() else {
        return;
    };
    let now = now_unix();
    for (meter, profile_id) in meters {
        if profile_id.is_empty() {
            continue;
        }
        seed_meter(&ledger, &meter, &profile_id);
        if let Some((day, calls, cu)) = meter.today_for_persist(now) {
            let _ = ledger.rpc_usage_put(&day, &profile_id, calls, cu, now);
        }
    }
}

/// Phase 7b: pause any running profile whose estimated RPC usage today has
/// reached its budget. Pausing only stops watching (like Stop); attempts
/// already broadcast are unaffected, and it never resumes by itself.
fn enforce_rpc_budgets(state: &AppState) {
    let over: Vec<usize> = {
        let monitor = state.copy_mint.lock();
        monitor
            .profiles
            .iter()
            .enumerate()
            .filter(|(_, p)| p.run.is_some())
            .filter_map(|(i, p)| {
                let budget = parse_budget(&p.config.as_ref()?.rpc_budget_cu_per_day)?;
                (p.meter.cu_today() >= budget).then_some(i)
            })
            .collect()
    };
    for index in over {
        eprintln!("[copy-mint] profile {index}: daily RPC budget reached; watching paused");
        end_run(state, index, Some("rpcBudget"));
    }
}

/// Record feed state changes (connection, which pending feed) for status.
fn note_feed(state: &AppState, index: usize, event: &WsEvent) {
    let mut monitor = state.copy_mint.lock();
    let Some(p) = monitor.profiles.get_mut(index) else {
        return;
    };
    match event {
        WsEvent::Connected => p.ws_connected = true,
        WsEvent::Disconnected => p.ws_connected = false,
        WsEvent::PendingFeed(kind) => p.pending_feed = Some(kind),
        _ => {}
    }
}

/// What a pending feed delivered: a bare hash (unfiltered feed; fetched
/// via `eth_getTransactionByHash`) or a full object (filtered feed).
enum PendingInput<'a> {
    Hash(&'a str),
    Full(&'a serde_json::Value),
}

/// The WebSocket subscription a profile needs right now.
fn feed_spec(cfg: &Config) -> FeedSpec {
    FeedSpec::from_config(&cfg.detection, &cfg.pending_filter, cfg.enabled_watch_hex())
}

async fn poll(
    state: &AppState,
    rpc: &RpcClient,
    cfg: &Config,
    index: usize,
    id: u64,
    next: Option<u64>,
) -> Result<bool, &'static str> {
    let meter = meter_of(state, index).unwrap_or_default();
    meter.record("eth_chainId");
    if rpc.chain_id().await.map_err(|_| "rpcError")?
        != cfg.chain_id().map_err(|_| "chainMismatch")?
    {
        return Err("chainMismatch");
    }
    meter.record("eth_blockNumber");
    let tip = rpc.block_number().await.map_err(|_| "rpcError")?;
    if let Some(p) = state.copy_mint.lock().profiles.get_mut(index) {
        p.last_block = Some(tip);
    }
    let Some(next) = next else {
        advance(state, index, id, tip.saturating_add(1));
        return Ok(false);
    };
    let confirmed = tip.saturating_sub(cfg.confirmation_depth);
    let last = confirmed.min(next.saturating_add(MAX_BLOCKS_PER_POLL - 1));
    for number in next..=last {
        let still_running = state
            .copy_mint
            .lock()
            .profiles
            .get(index)
            .is_some_and(|p| p.run.as_ref().is_some_and(|r| r.id == id));
        if !still_running {
            return Ok(false);
        }
        let tag = format!("0x{number:x}");
        meter.record("eth_getBlockByNumber");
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
            meter.record("eth_getTransactionReceipt");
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
                    index,
                    id,
                    candidate,
                    AttemptMeta {
                        source_block: Some(number),
                        detected_at_ms: now_unix_ms(),
                        pending: false,
                    },
                    false,
                )
                .await;
            }
        }
        advance(state, index, id, number.saturating_add(1));
    }
    Ok(last < confirmed)
}

fn advance(state: &AppState, index: usize, id: u64, next: u64) {
    if let Some(run) = state
        .copy_mint
        .lock()
        .profiles
        .get_mut(index)
        .and_then(|p| p.run.as_mut())
        .filter(|r| r.id == id)
    {
        run.next_block = Some(next);
    }
}

#[allow(clippy::too_many_arguments)]
async fn attempt(
    state: &AppState,
    rpc: &RpcClient,
    cfg: &Config,
    index: usize,
    id: u64,
    candidate: Candidate,
    meta: AttemptMeta,
    approved: bool,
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
    // Durable ledger (Phase 2). Live mode fails closed without it; a dry run
    // may proceed (it cannot spend) but still records history when possible.
    let ledger = match state.ledger() {
        Ok(ledger) => Some(ledger),
        Err(e) => {
            if !cfg.dry_run {
                end_run(state, index, Some("ledgerError"));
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
            match ledger.seen_source_nonce(chain_id, &format!("{:?}", candidate.source), nonce) {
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
    // Manual Approval mode (Phase 5): park the mint for the operator.
    // Nothing is reserved or recorded durably yet; approval re-runs this
    // whole path, so every rule is checked again at execution time.
    if cfg.manual_approval && !cfg.dry_run && !approved {
        let mut monitor = state.copy_mint.lock();
        let Some(profile) = monitor.profiles.get_mut(index) else {
            return;
        };
        if profile.run.as_ref().is_none_or(|r| r.id != id) {
            return;
        }
        if profile.pending_approval.is_some() {
            event.status = "approvalBusy".into();
            profile.record(event);
            return;
        }
        profile.pending_approval = Some(PendingApproval {
            candidate,
            cfg: cfg.clone(),
            run_id: id,
            meta,
            expires_at: now_unix() + APPROVAL_TTL_SEC,
        });
        event.status = "awaitingApproval".into();
        profile.record(event);
        return;
    }
    let (session, wallets, busy, run_key) = {
        let session = state.session.lock();
        let mut monitor = state.copy_mint.lock();
        let Some(profile) = monitor.profiles.get_mut(index) else {
            return;
        };
        let Some(run) = profile.run.as_mut().filter(|r| r.id == id) else {
            return;
        };
        if !session.is_unlocked() {
            drop(monitor);
            drop(session);
            end_run(state, index, Some("locked"));
            return;
        }
        let present = |i: usize| {
            cfg.wallets
                .get(i)
                .is_some_and(|a| session.signers.iter().any(|s| s.address() == *a))
        };
        if !(0..cfg.wallets.len()).any(present) {
            drop(monitor);
            drop(session);
            end_run(state, index, Some("walletsRemoved"));
            return;
        }
        let now = Instant::now();
        if run.cooldown.active(cfg, now) {
            return;
        }
        // Eligible wallets from DURABLE run counts (live) — a restart or a
        // stop/start cannot hand back spent allowance. Dry runs never
        // consume live allowance.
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
        let mut slots = if cfg.dry_run {
            cfg.total_cap / candidate.quantity
        } else {
            cfg.total_cap
                .saturating_sub(run_used)
                .checked_div(candidate.quantity)
                .unwrap_or(0)
        };
        if cfg.max_wallets_per_event > 0 {
            slots = slots.min(cfg.max_wallets_per_event);
        }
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
            let limit = !cfg.dry_run && run_used >= cfg.total_cap;
            drop(monitor);
            drop(session);
            if limit {
                end_run(state, index, Some("limitReached"));
            }
            return;
        }
        // Cancellable: Stop / STOP ALL trip the token, and the engine
        // checks it before each wallet's signature and broadcast.
        let busy = match MintBusyGuard::try_acquire_cancellable(&state.run_state, &state.run_id) {
            Ok(busy) => busy,
            Err(_) if state.is_halted() => {
                event.status = "halted".into();
                profile.record(event);
                drop(monitor);
                drop(session);
                end_run(state, index, Some("halted"));
                return;
            }
            Err(_) => {
                event.status = "busy".into();
                profile.record(event);
                return;
            }
        };
        run.cooldown.last = Some(now);
        profile.in_flight = true;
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
                if let Some(p) = state.copy_mint.lock().profiles.get_mut(index) {
                    p.in_flight = false;
                }
                return;
            }
            Err(e) => {
                if !cfg.dry_run {
                    eprintln!("[copy-mint] ledger begin failed, live attempt aborted: {e}");
                    if let Some(p) = state.copy_mint.lock().profiles.get_mut(index) {
                        p.in_flight = false;
                    }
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
                    chain_id,
                    if cfg.max_event_spend.is_empty() {
                        None
                    } else {
                        minter_core::amount::eth_to_wei(&cfg.max_event_spend).ok()
                    },
                ))),
                _ => {
                    if let Some(p) = state.copy_mint.lock().profiles.get_mut(index) {
                        p.in_flight = false;
                    }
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
        event.status = if state.is_halted() {
            "halted"
        } else {
            "stopped"
        }
        .into();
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
    {
        let mut monitor = state.copy_mint.lock();
        if let Some(profile) = monitor.profiles.get_mut(index) {
            profile.in_flight = false;
            profile.record(event);
        }
    }
    if exhausted {
        end_run(state, index, Some("limitReached"));
    }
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
        assert_eq!(v["profiles"][0]["config"]["dryRun"], true);
        assert!(config_path(&state).exists());
        let mut restarted = Monitor::default();
        restarted.ensure_loaded(config_path(&state)).unwrap();
        let persisted = restarted.profiles[0].config.clone().unwrap();
        assert_eq!(persisted.watch.len(), 1);
        assert_eq!(format!("{:?}", persisted.watch[0]), WATCH);
        assert!(persisted.dry_run);
        assert!(restarted.profiles[0].run.is_none());
        let v = dispatch(state.clone(), "copy_mint_start", json!({}))
            .await
            .unwrap();
        assert_eq!(v["profiles"][0]["running"], true);

        let calls = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let rpc = RpcClient::new(vec![format!("http://{}", listener.local_addr().unwrap())]);
        let app = Router::new()
            .route("/", post(mock_rpc))
            .with_state(calls.clone());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let cfg = state.copy_mint.lock().profiles[0].config.clone().unwrap();
        poll(&state, &rpc, &cfg, 0, 1, None).await.unwrap();
        assert_eq!(
            state.copy_mint.lock().profiles[0].run.as_ref().unwrap().next_block,
            Some(0x13)
        );
        assert_eq!(calls.lock().len(), 2);
        poll(&state, &rpc, &cfg, 0, 1, Some(0x10)).await.unwrap();

        let v = dispatch(state.clone(), "copy_mint_status", json!({}))
            .await
            .unwrap();
        assert_eq!(v["profiles"][0]["used"], 0, "dry runs never consume live allowance");
        assert_eq!(v["profiles"][0]["running"], true);
        assert_eq!(v["profiles"][0]["events"][0]["sourceTx"], TX);
        assert_eq!(v["profiles"][0]["events"][0]["results"][0]["address"], wallet);
        assert_eq!(v["profiles"][0]["events"][0]["results"][0]["gasUsed"], 0x12345);
        assert_eq!(v["profiles"][0]["events"][0]["results"][0]["status"], "dry_run_ok");
        assert!(v["profiles"][0]["events"][0]["results"][0]["txHash"].is_null());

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
            state.copy_mint.lock().profiles[0].config = Some(cfg.clone());
            super::start(&state, 0, "").unwrap();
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
            poll(&self.state, &self.rpc, &self.cfg, 0, 1, Some(next)).await
        }

        fn next_block(&self) -> u64 {
            let monitor = self.state.copy_mint.lock();
            monitor.profiles[0].run.as_ref().unwrap().next_block.unwrap()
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
            let dir = config_path(&self.state);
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
        let status = status(&h.state).unwrap().profiles.into_iter().next().unwrap();
        assert_eq!(status.events.len(), 1);
        assert_eq!(status.events[0].results.len(), 2);
    }

    #[tokio::test]
    async fn removed_wallet_is_skipped_without_spending_its_budget() {
        let h = Harness::start("removed", 1).await;
        h.remove_wallet(0);
        h.poll(101).await.unwrap();
        let remaining = format!("{:?}", h.cfg.wallets[1]);
        let status = status(&h.state).unwrap().profiles.into_iter().next().unwrap();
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
        let status = status(&h.state).unwrap().profiles.into_iter().next().unwrap();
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
        h.state.copy_mint.lock().profiles[0].config = Some(cfg.clone());
        // Point the harness RPC at the pending mock instead.
        let calls = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let rpc = RpcClient::new(vec![format!("http://{}", listener.local_addr().unwrap())]);
        let app = Router::new()
            .route("/", post(pending_rpc))
            .with_state(calls.clone());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        handle_pending(&h.state, &rpc, &cfg, 0, 1, PendingInput::Hash(TX)).await;
        let st = status(&h.state).unwrap().profiles.into_iter().next().unwrap();
        assert_eq!(st.events.len(), 1);
        assert_eq!(st.events[0].status, "completed");
        assert_eq!(st.events[0].source_block, None, "pending has no block yet");
        assert!(st.events[0].detected_at_ms > 0);
        assert_eq!(st.events[0].results[0].status, "dry_run_ok");

        // Same hash again: in-memory dedupe, no second event.
        handle_pending(&h.state, &rpc, &cfg, 0, 1, PendingInput::Hash(TX)).await;
        assert_eq!(status(&h.state).unwrap().profiles[0].events.len(), 1);
        assert!(!calls
            .lock()
            .iter()
            .any(|r| r["method"] == "eth_sendRawTransaction"));
        server.abort();
    }

    /// Simulation-only mock for pending tests; records every request so
    /// tests can prove which methods were (not) called.
    async fn sim_rpc(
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

    async fn sim_server() -> (
        RpcClient,
        Arc<parking_lot::Mutex<Vec<Value>>>,
        tokio::task::JoinHandle<()>,
    ) {
        let calls = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let rpc = RpcClient::new(vec![format!("http://{}", listener.local_addr().unwrap())]);
        let app = Router::new()
            .route("/", post(sim_rpc))
            .with_state(calls.clone());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (rpc, calls, server)
    }

    fn pending_cfg(h: &Harness, filter: &str) -> Config {
        let mut cfg = h.cfg.clone();
        cfg.allow = vec![TARGET.parse().unwrap()];
        cfg.detection = "pending".into();
        cfg.pending_filter = filter.into();
        cfg.cooldown_sec = 1;
        cfg.validate().unwrap();
        h.state.copy_mint.lock().profiles[0].config = Some(cfg.clone());
        cfg
    }

    /// Phase 7a: a full transaction pushed by the filtered feed is copied
    /// (dry run) WITHOUT any eth_getTransactionByHash call, and still goes
    /// through simulation; nothing is signed or sent.
    #[tokio::test]
    async fn filtered_full_tx_dry_runs_without_fetching_by_hash() {
        let h = Harness::start("filtered", 1).await;
        let cfg = pending_cfg(&h, "auto");
        let (rpc, calls, server) = sim_server().await;
        let mut tx = fixture_tx();
        tx["nonce"] = json!("0x5");
        handle_pending(&h.state, &rpc, &cfg, 0, 1, PendingInput::Full(&tx)).await;
        let st = status(&h.state).unwrap().profiles.into_iter().next().unwrap();
        assert_eq!(st.events.len(), 1);
        assert_eq!(st.events[0].source_tx, TX);
        assert_eq!(st.events[0].source_block, None);
        assert_eq!(st.events[0].results[0].status, "dry_run_ok");
        {
            let calls = calls.lock();
            assert!(!calls.iter().any(|r| r["method"] == "eth_getTransactionByHash"));
            assert!(calls.iter().any(|r| r["method"] == "eth_estimateGas"));
            assert!(!calls.iter().any(|r| r["method"] == "eth_sendRawTransaction"));
        }
        // Same object again (provider resend): deduped, no new event.
        handle_pending(&h.state, &rpc, &cfg, 0, 1, PendingInput::Full(&tx)).await;
        assert_eq!(status(&h.state).unwrap().profiles[0].events.len(), 1);
        server.abort();
    }

    /// Phase 7a: the provider filter is never trusted on its own. A
    /// misbehaving provider pushing a transaction from a non-watched (or
    /// disabled) sender is rejected by the local check, and a pushed
    /// object without a hash is ignored.
    #[tokio::test]
    async fn filtered_tx_from_unwatched_sender_is_rejected_locally() {
        let h = Harness::start("filtered-untrusted", 1).await;
        let mut cfg = pending_cfg(&h, "alchemy");
        let (rpc, calls, server) = sim_server().await;
        let mut stranger = fixture_tx();
        stranger["from"] = json!("0x9999999999999999999999999999999999999999");
        stranger["hash"] = json!(format!("0x{:064x}", 0xabcu64));
        handle_pending(&h.state, &rpc, &cfg, 0, 1, PendingInput::Full(&stranger)).await;
        let mut no_hash = fixture_tx();
        no_hash.as_object_mut().unwrap().remove("hash");
        handle_pending(&h.state, &rpc, &cfg, 0, 1, PendingInput::Full(&no_hash)).await;
        // Watched but DISABLED sender: rejected too.
        cfg.watch_meta = vec![minter_core::copy_mint::WatchMeta {
            address: WATCH.parse().unwrap(),
            label: "off".into(),
            enabled: false,
        }];
        cfg.validate().unwrap();
        handle_pending(&h.state, &rpc, &cfg, 0, 1, PendingInput::Full(&fixture_tx())).await;
        assert!(status(&h.state).unwrap().profiles[0].events.is_empty());
        assert!(calls.lock().is_empty(), "rejected before any RPC call");
        server.abort();
    }

    /// Phase 7a: against a standard node (no Alchemy method), "auto" falls
    /// back to the unfiltered feed, the profile status says "unfiltered",
    /// and the hash path (fetch by hash) still copies the mint.
    #[tokio::test]
    async fn auto_filter_fallback_is_visible_in_status_and_still_copies() {
        use futures_util::{SinkExt, StreamExt};
        use tokio_tungstenite::tungstenite::Message;
        let h = Harness::start("filtered-fallback", 1).await;
        let cfg = pending_cfg(&h, "auto");
        // Standard node: refuses alchemy_pendingTransactions.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            while let Some(Ok(Message::Text(text))) = ws.next().await {
                let v: Value = serde_json::from_str(&text).unwrap();
                let id = v["id"].clone();
                let out = match (v["method"].as_str(), v["params"][0].as_str()) {
                    (Some("eth_chainId"), _) => vec![json!({"jsonrpc":"2.0","id":id,"result":"0x1"})],
                    (Some("eth_subscribe"), Some("alchemy_pendingTransactions")) => vec![json!({
                        "jsonrpc":"2.0","id":id,
                        "error":{"code":-32601,"message":"method not found"}})],
                    (Some("eth_subscribe"), Some("newPendingTransactions")) => vec![
                        json!({"jsonrpc":"2.0","id":id,"result":"0xs"}),
                        json!({"jsonrpc":"2.0","method":"eth_subscription",
                               "params":{"subscription":"0xs","result":TX}}),
                    ],
                    _ => vec![],
                };
                for m in out {
                    ws.send(Message::Text(m.to_string().into())).await.unwrap();
                }
            }
        });
        let (shared_tx, mut shared_rx) = tokio::sync::mpsc::channel(16);
        let _feed = spawn_ws_tagged_spec(
            vec![format!("ws://{addr}")],
            1,
            feed_spec(&cfg),
            0,
            shared_tx,
            None,
        );
        let (rpc, calls, server) = sim_server().await;
        // Drive the same handling the monitor loop does.
        for _ in 0..3 {
            let (index, event) =
                tokio::time::timeout(Duration::from_secs(5), shared_rx.recv())
                    .await
                    .unwrap()
                    .unwrap();
            match &event {
                WsEvent::PendingTx(hash) => {
                    handle_pending(&h.state, &rpc, &cfg, index, 1, PendingInput::Hash(hash)).await
                }
                other => note_feed(&h.state, index, other),
            }
        }
        let st = status(&h.state).unwrap().profiles.into_iter().next().unwrap();
        assert_eq!(st.pending_feed, Some("unfiltered"));
        assert!(st.ws_connected);
        assert_eq!(st.events.len(), 1);
        assert_eq!(st.events[0].results[0].status, "dry_run_ok");
        assert!(calls
            .lock()
            .iter()
            .any(|r| r["method"] == "eth_getTransactionByHash"));
        let v = serde_json::to_value(&st).unwrap();
        assert_eq!(v["pendingFeed"], "unfiltered");
        server.abort();
    }

    /// Phase 7b: the meter counts exactly the detection calls the monitor
    /// sent to the (mock) RPC, with the estimated CU from the table.
    #[tokio::test]
    async fn rpc_meter_counts_detection_calls_from_mock_rpc() {
        let h = Harness::start("meter", 2).await;
        assert_eq!(h.poll(101).await, Ok(true));
        let st = status(&h.state).unwrap().profiles.into_iter().next().unwrap();
        let u = &st.rpc_usage;
        for method in ["eth_blockNumber", "eth_getBlockByNumber", "eth_getTransactionReceipt"] {
            assert_eq!(
                u.by_method[method].calls,
                h.params(method).len() as u64,
                "{method}"
            );
        }
        assert_eq!(u.by_method["eth_getBlockByNumber"].calls, 8);
        assert_eq!(u.by_method["eth_getTransactionReceipt"].calls, 1);
        assert_eq!(u.by_method["eth_chainId"].calls, 1);
        // 1×chainId(0) + 1×blockNumber(10) + 8×block(20) + 1×receipt(20).
        assert_eq!(u.est_cu_today, 10 + 160 + 20);
        assert_eq!(u.calls_today, 11);
        assert_eq!(u.calls_last_hour, 11);
        assert!(!u.by_method.contains_key("eth_estimateGas"), "attempt path not metered");
        let v = serde_json::to_value(&st).unwrap();
        assert_eq!(v["rpcUsage"]["estCuToday"], 190);
        assert!(v["rpcUsage"]["byMethod"]["eth_getBlockByNumber"]["calls"].is_number());
    }

    /// Phase 7b: reaching the daily RPC budget pauses watching with a clear
    /// issue, does not resume by itself, and Start refuses until the day
    /// rolls over or the budget is raised. Usage survives a restart.
    #[tokio::test]
    async fn rpc_budget_pauses_profile_and_usage_survives_restart() {
        let h = Harness::start("budget", 2).await;
        {
            let mut monitor = h.state.copy_mint.lock();
            let cfg = monitor.profiles[0].config.as_mut().unwrap();
            cfg.rpc_budget_cu_per_day = "150".into();
            cfg.profile_id = "p-budget".into();
        }
        enforce_rpc_budgets(&h.state);
        assert!(status(&h.state).unwrap().profiles[0].running, "under budget");
        assert_eq!(h.poll(101).await, Ok(true)); // ~190 CU
        enforce_rpc_budgets(&h.state);
        let st = status(&h.state).unwrap().profiles.into_iter().next().unwrap();
        assert!(!st.running);
        assert_eq!(st.issue, Some("rpcBudget"));
        // Still paused after further sweeps (never auto-resumes).
        enforce_rpc_budgets(&h.state);
        assert!(!status(&h.state).unwrap().profiles[0].running);
        let Err(err) = super::start(&h.state, 0, "") else {
            panic!("start must be refused while over the RPC budget");
        };
        assert!(err.contains("RPC budget"), "{err}");

        // Persist, then simulate a restart with a fresh meter: today's
        // estimate is restored from the safety ledger, so the budget holds.
        persist_usage(&h.state);
        h.state.copy_mint.lock().profiles[0].meter = Arc::new(RpcMeter::default());
        assert!(super::start(&h.state, 0, "").is_err(), "restored usage still over budget");
        assert_eq!(status(&h.state).unwrap().profiles[0].rpc_usage.est_cu_today, 190);

        // Raising the budget lets the operator start again.
        h.state.copy_mint.lock().profiles[0]
            .config
            .as_mut()
            .unwrap()
            .rpc_budget_cu_per_day = "1000".into();
        assert!(super::start(&h.state, 0, "").is_ok());
        assert!(status(&h.state).unwrap().profiles[0].running);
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
        state.copy_mint.lock().profiles[0].config = Some(cfg);
        assert!(!status(&state).unwrap().profiles[0].running);
        assert!(start(&state, 0, "").is_err());
        assert_eq!(
            start(&state, 0, "wrong").err().as_deref(),
            Some("copy.liveConfirmRequired")
        );
        assert!(start(&state, 0, "LIVE").unwrap().profiles[0].running);
        state.session.lock().lock();
        on_vault_lock(&state);
        assert!(!status(&state).unwrap().profiles[0].running);
        assert_eq!(status(&state).unwrap().profiles[0].issue, Some("locked"));
        assert!(start(&state, 0, "LIVE").is_err());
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
        state.copy_mint.lock().profiles[0].config = Some(cfg.clone());
        start(&state, 0, "LIVE").unwrap();

        let calls = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let rpc = RpcClient::new(vec![format!("http://{}", listener.local_addr().unwrap())]);
        let app = Router::new().route("/", post(live_rpc)).with_state(calls.clone());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        poll(&state, &rpc, &cfg, 0, 1, Some(0x10)).await.unwrap();
        let sends = |calls: &Arc<parking_lot::Mutex<Vec<Value>>>| {
            calls
                .lock()
                .iter()
                .filter(|r| r["method"] == "eth_sendRawTransaction")
                .count()
        };
        assert_eq!(sends(&calls), 1, "first live attempt broadcast once");
        let st = status(&state).unwrap().profiles.into_iter().next().unwrap();
        assert_eq!(st.used, 1);
        assert_eq!(st.daily_used, "0.0021");
        assert_eq!(st.events[0].results[0].status, "confirmed");

        // Simulated restart: fresh AppState, same directory. The run key
        // and ledger persist; the same source mint is a duplicate.
        drop(state);
        let (state, _wallet) = make_state(&dir);
        state.copy_mint.lock().profiles[0].config = Some(cfg.clone());
        start(&state, 0, "LIVE").unwrap();
        poll(&state, &rpc, &cfg, 0, 1, Some(0x10)).await.unwrap();
        assert_eq!(sends(&calls), 1, "duplicate source mint never re-sent");
        let st = status(&state).unwrap().profiles.into_iter().next().unwrap();
        assert_eq!(st.used, 1, "run allowance survived restart");
        assert_eq!(st.daily_used, "0.0021", "daily spending survived restart");
        assert_eq!(st.events.len(), 1, "durable history, no duplicate event");

        // A different source mint would reserve another 0.0021 and exceed
        // the 0.003 daily cap: rejected before signing, nothing sent.
        let ledger = state.ledger().unwrap();
        let run_key = load_run_keys(&state).into_values().next().unwrap();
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
                1,
                None,
            )
            .unwrap_err();
        assert!(err.contains("daily spending cap"), "{err}");
        server.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Phase 5 Manual Approval: detection parks the mint, nothing is
    /// reserved or recorded durably, reject clears it with a history row.
    #[tokio::test]
    async fn manual_approval_parks_mint_until_operator_decides() {
        let h = Harness::start("manual", 1).await;
        stop(&h.state, 0);
        let mut cfg = h.cfg.clone();
        cfg.dry_run = false;
        cfg.manual_approval = true;
        cfg.allow = vec![TARGET.parse().unwrap()];
        cfg.daily_spend_cap = "1".into();
        cfg.cooldown_sec = 1;
        h.state.copy_mint.lock().profiles[0].config = Some(cfg.clone());
        start(&h.state, 0, "LIVE").unwrap();
        let run_id = h.state.copy_mint.lock().profiles[0].run.as_ref().unwrap().id;
        let candidate = Candidate::from_transaction(&fixture_tx(), &cfg).unwrap();
        attempt(
            &h.state,
            &h.rpc,
            &cfg,
            0,
            run_id,
            candidate,
            AttemptMeta {
                source_block: Some(0x10),
                detected_at_ms: now_unix_ms(),
                pending: false,
            },
            false,
        )
        .await;
        let st = status(&h.state).unwrap();
        let profile = &st.profiles[0];
        assert!(profile.pending_approval.is_some(), "mint parked for approval");
        assert_eq!(profile.events[0].status, "awaitingApproval");
        assert!(
            !h.state.ledger().unwrap().seen(1, TX).unwrap(),
            "no durable event before approval"
        );
        assert!(h.params("eth_sendRawTransaction").is_empty());
        let st = reject(&h.state, 0).unwrap();
        assert!(st.profiles[0].pending_approval.is_none());
        assert_eq!(st.profiles[0].events[0].status, "rejected");
    }

    /// Phase 5 profiles: legacy single-config file loads as one profile;
    /// add/remove works and the last profile cannot be removed.
    #[test]
    fn profiles_legacy_load_add_and_remove() {
        let dir = std::env::temp_dir().join(format!(
            "minter-copy-profiles-{}-{}",
            std::process::id(),
            crate::state::now_unix_ms()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let state = AppState::new(Arc::new(crate::host::NullHost), dir.clone());
        // Legacy format: one bare Config object.
        let legacy = Config {
            chain: "base".into(),
            ..Config::default()
        };
        std::fs::write(
            config_path(&state),
            serde_json::to_string(&legacy).unwrap(),
        )
        .unwrap();
        let st = status(&state).unwrap();
        assert_eq!(st.profiles.len(), 1);
        assert_eq!(st.profiles[0].config.chain, "base");
        assert!(!st.profiles[0].config.profile_id.is_empty());
        let st = add_profile(&state).unwrap();
        assert_eq!(st.profiles.len(), 2);
        let st = remove_profile(&state, 1).unwrap();
        assert_eq!(st.profiles.len(), 1);
        assert!(remove_profile(&state, 0).is_err());
        // Persisted in the new format and reloadable.
        let mut restarted = Monitor::default();
        restarted.ensure_loaded(config_path(&state)).unwrap();
        assert_eq!(restarted.profiles.len(), 1);
        assert_eq!(
            restarted.profiles[0].config.as_ref().unwrap().chain,
            "base"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
