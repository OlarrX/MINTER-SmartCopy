//! Emergency STOP ALL (smart-copy-engine, Phase 1).
//!
//! One server-wide halt that is enforced in the backend, not just shown in
//! the UI:
//!
//! * The halt is a bit in the same atomic as the money-path run slot
//!   (`run_state::HALTED`), so `MintBusyGuard::acquire` refuses every new
//!   money action (mint, raw mint, sniper, scatter, OS buy, flip, sweep,
//!   disperse, custom adapt, copy-mint attempts) in one `compare_exchange`.
//! * The cancel token of the run in flight is tripped. Cancellable paths
//!   (OpenSea/Scatter mint, raw sniper, Raw Mint, Copy Mint) check it before
//!   each wallet is signed and before each broadcast.
//! * The Copy Mint monitor is stopped and cannot be started while halted.
//! * Batch WL checks / calendar scans are cancelled.
//! * The halt survives a restart (`halt.json` beside `config.json`) and only
//!   clears through `rearm`, which needs the typed word `REARM`.
//!
//! What it cannot do: recall a transaction that already left the process.
//! Non-cancellable paths (OS buy / flip Seaport fills, sweep, disperse,
//! custom adapt) finish the step they are in; they cannot start again.

use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::state::{now_unix, run_state, AppState};

pub const HALTED_MESSAGE: &str =
    "STOP ALL is active — no new transactions can start. Re-arm from the dashboard first.";

/// The typed word required to clear the halt. Deliberately different from
/// the `LIVE` confirm so muscle memory cannot re-arm by accident.
pub const REARM_WORD: &str = "REARM";

const FILE_NAME: &str = "halt.json";

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HaltInfo {
    /// Unix seconds when STOP ALL was engaged.
    pub at: u64,
    /// Short operator-supplied reason (sanitised, may be empty).
    pub reason: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct HaltStatus {
    pub halted: bool,
    pub at: u64,
    pub reason: String,
    /// A money path still holds the slot (finishing its current step).
    pub run_in_flight: bool,
    /// That run observes the cancel token.
    pub run_cancellable: bool,
    /// Human summary of what STOP ALL did, set on the engage call only.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub actions: Vec<String>,
    /// Set when the halt could not be written to disk (it still applies
    /// in memory until the process exits).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub persist_error: Option<String>,
}

fn path(state: &AppState) -> PathBuf {
    state
        .session
        .lock()
        .config_path()
        .with_file_name(FILE_NAME)
}

fn sanitize_reason(reason: &str) -> String {
    reason
        .chars()
        .filter(|c| !c.is_control())
        .take(200)
        .collect::<String>()
        .trim()
        .to_string()
}

pub fn status(state: &AppState) -> HaltStatus {
    let raw = state.run_state.load(Ordering::SeqCst);
    let info = state.halt_info.lock().clone();
    HaltStatus {
        halted: run_state::is_halted(raw),
        at: info.as_ref().map(|i| i.at).unwrap_or(0),
        reason: info.map(|i| i.reason).unwrap_or_default(),
        run_in_flight: run_state::slot(raw) != run_state::IDLE,
        run_cancellable: run_state::slot(raw) == run_state::RUNNING_CANCELLABLE,
        actions: vec![],
        persist_error: None,
    }
}

/// Engage STOP ALL. Idempotent: pressing it twice keeps the first timestamp.
pub fn engage(state: &Arc<AppState>, reason: &str) -> HaltStatus {
    // 1. Close the gate FIRST, so nothing can acquire the slot from here on.
    let previous = state.run_state.fetch_or(run_state::HALTED, Ordering::SeqCst);
    let mut actions = Vec::new();
    if !run_state::is_halted(previous) {
        *state.halt_info.lock() = Some(HaltInfo {
            at: now_unix(),
            reason: sanitize_reason(reason),
        });
        actions.push("New transactions blocked".to_string());
    }

    // 2. Trip the cancel token of whatever run currently holds it. Taking
    //    the lock after the bit is set pairs with `arm_mint_cancel`, which
    //    re-checks the bit under the same lock.
    if let Some((_, cancel)) = state.mint_cancel.lock().as_ref() {
        cancel.store(true, Ordering::SeqCst);
    }
    match run_state::slot(previous) {
        run_state::RUNNING_CANCELLABLE => {
            actions.push("Running task told to stop before its next signature".into())
        }
        run_state::RUNNING => actions.push(
            "Running task cannot be interrupted mid-step; it will finish that step and cannot restart"
                .into(),
        ),
        _ => {}
    }

    // 3. Copy Mint monitor: no new events.
    if crate::copy_mint::on_halt(state) {
        actions.push("Copy Mint monitor stopped".into());
    }

    // 4. Batch WL checks / calendar scans.
    state.batch_cancel.cancel();

    let mut st = status(state);
    st.persist_error = persist(state).err();
    st.actions = actions;
    eprintln!(
        "[halt] STOP ALL engaged (reason: {:?})",
        st.reason
    );
    st
}

/// Clear STOP ALL. Requires the typed `REARM` word and an idle run slot, so
/// the operator re-arms deliberately after the last in-flight step ended.
/// Nothing restarts automatically: Copy Mint and tasks must be started again.
pub fn rearm(state: &Arc<AppState>, confirm: &str) -> Result<HaltStatus, String> {
    if !confirm.trim().eq_ignore_ascii_case(REARM_WORD) {
        return Err(format!("Type {REARM_WORD} to re-arm"));
    }
    // Only clear when the slot is idle: the exchange fails if a run is still
    // finishing, which keeps "halted" visible until it is really over.
    state
        .run_state
        .compare_exchange(
            run_state::HALTED,
            run_state::IDLE,
            Ordering::SeqCst,
            Ordering::SeqCst,
        )
        .map_err(|current| {
            if run_state::is_halted(current) {
                "A task is still finishing its current step — wait until it ends, then re-arm"
                    .to_string()
            } else {
                "STOP ALL is not active".to_string()
            }
        })?;
    *state.halt_info.lock() = None;
    // Do not leave a stale tripped token for a run that no longer exists.
    *state.mint_cancel.lock() = None;
    state.batch_cancel.reset();
    let mut st = status(state);
    if let Err(e) = std::fs::remove_file(path(state)) {
        if e.kind() != std::io::ErrorKind::NotFound {
            st.persist_error = Some(format!("could not remove {FILE_NAME}: {e}"));
        }
    }
    eprintln!("[halt] STOP ALL cleared by operator re-arm");
    Ok(st)
}

fn persist(state: &AppState) -> Result<(), String> {
    let info = state.halt_info.lock().clone();
    match info {
        Some(info) => crate::statefiles::save_json_file(&path(state), &info),
        None => Ok(()),
    }
}

/// Startup: a halt engaged before a restart is still in force. A corrupt
/// file also comes back halted (fail closed) with the reason noted.
pub fn restore(state: &AppState) {
    let p = path(state);
    let Ok(bytes) = std::fs::read(&p) else {
        return;
    };
    let info = serde_json::from_slice::<HaltInfo>(&bytes).unwrap_or_else(|e| HaltInfo {
        at: now_unix(),
        reason: format!("restored from unreadable {FILE_NAME}: {e}"),
    });
    *state.halt_info.lock() = Some(info);
    state.run_state.fetch_or(run_state::HALTED, Ordering::SeqCst);
    eprintln!("[halt] STOP ALL still active from before restart ({})", p.display());
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::MintBusyGuard;

    fn test_state() -> Arc<AppState> {
        let dir = std::env::temp_dir().join(format!(
            "minter-halt-test-{}-{}",
            std::process::id(),
            state_seq()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let st = AppState::new(Arc::new(crate::host::NullHost), dir.clone());
        set_dir(&st, dir.join("config.json"));
        Arc::new(st)
    }

    fn set_dir(st: &AppState, config: PathBuf) {
        let dir = config.parent().unwrap().to_path_buf();
        *st.session.lock() = minter_core::api::Session::with_paths(
            dir.join("keys.vault"),
            config,
            dir.join(".env"),
        );
    }

    fn state_seq() -> u64 {
        use std::sync::atomic::AtomicU64;
        static N: AtomicU64 = AtomicU64::new(0);
        N.fetch_add(1, Ordering::SeqCst)
    }

    #[test]
    fn halt_blocks_every_new_money_run() {
        let st = test_state();
        engage(&st, "test");
        let err = MintBusyGuard::try_acquire(&st.run_state, &st.run_id).err().unwrap();
        assert_eq!(err, HALTED_MESSAGE);
        let err = MintBusyGuard::try_acquire_cancellable(&st.run_state, &st.run_id).err().unwrap();
        assert_eq!(err, HALTED_MESSAGE);
        assert!(!st.mint_running());
    }

    #[test]
    fn halt_trips_the_running_cancel_token_and_survives_guard_drop() {
        let st = test_state();
        let busy = MintBusyGuard::try_acquire_cancellable(&st.run_state, &st.run_id).unwrap();
        let cancel = st.arm_mint_cancel(busy.run_id());
        let s = engage(&st, "");
        assert!(cancel.load(Ordering::SeqCst), "token must be tripped");
        assert!(s.run_in_flight && s.run_cancellable);
        // The run cannot re-arm STOP ALL away while it is still finishing.
        assert!(rearm(&st, "REARM").is_err());
        drop(busy);
        assert!(st.is_halted(), "dropping the guard must keep the halt bit");
        assert!(!st.mint_running());
        assert!(MintBusyGuard::try_acquire(&st.run_state, &st.run_id).is_err());
    }

    #[test]
    fn token_armed_after_halt_is_born_cancelled() {
        let st = test_state();
        // Simulate a run that won the slot just before the halt bit landed.
        let busy = MintBusyGuard::try_acquire_cancellable(&st.run_state, &st.run_id).unwrap();
        engage(&st, "");
        let cancel = st.arm_mint_cancel(busy.run_id());
        assert!(cancel.load(Ordering::SeqCst));
    }

    #[test]
    fn rearm_needs_the_word_and_then_reopens_the_slot() {
        let st = test_state();
        engage(&st, "");
        assert!(rearm(&st, "LIVE").is_err());
        assert!(rearm(&st, "").is_err());
        assert!(st.is_halted());
        let s = rearm(&st, " rearm ").unwrap();
        assert!(!s.halted);
        let busy = MintBusyGuard::try_acquire(&st.run_state, &st.run_id);
        assert!(busy.is_ok(), "money paths work again after re-arm");
    }

    #[test]
    fn rearm_when_not_halted_is_refused() {
        let st = test_state();
        assert_eq!(rearm(&st, "REARM").err().unwrap(), "STOP ALL is not active");
    }

    #[test]
    fn halt_persists_across_restart_until_rearmed() {
        let st = test_state();
        let cfg = st.session.lock().config_path().to_path_buf();
        engage(&st, "suspicious contract");
        // "Restart": a fresh AppState on the same directory.
        let st2 = AppState::new(Arc::new(crate::host::NullHost), std::env::temp_dir());
        set_dir(&st2, cfg.clone());
        let st2 = Arc::new(st2);
        restore(&st2);
        assert!(st2.is_halted());
        assert_eq!(status(&st2).reason, "suspicious contract");
        assert!(MintBusyGuard::try_acquire(&st2.run_state, &st2.run_id).is_err());
        rearm(&st2, "REARM").unwrap();
        let st3 = AppState::new(Arc::new(crate::host::NullHost), std::env::temp_dir());
        set_dir(&st3, cfg);
        restore(&st3);
        assert!(!st3.is_halted());
    }

    #[test]
    fn corrupt_halt_file_fails_closed() {
        let st = test_state();
        std::fs::write(path(&st), b"{not json").unwrap();
        restore(&st);
        assert!(st.is_halted());
        assert!(status(&st).reason.contains("unreadable"));
    }

    #[tokio::test]
    async fn dispatch_commands_engage_block_and_rearm() {
        use serde_json::json;
        let st = test_state();
        let d = |cmd: &'static str, v| crate::http::dispatch::dispatch(st.clone(), cmd, v);
        let engaged = d("halt_engage", json!({"reason": "drill"})).await.unwrap();
        assert_eq!(engaged["halted"], true);
        // Copy Mint cannot be started while halted.
        assert_eq!(crate::copy_mint::start(&st, 0, "LIVE").err().unwrap(), HALTED_MESSAGE);
        // Status polling works and reports the reason.
        let s = d("halt_status", json!(null)).await.unwrap();
        assert_eq!(s["reason"], "drill");
        assert!(d("halt_rearm", json!({"confirm": "nope"})).await.is_err());
        let s = d("halt_rearm", json!({"confirm": "REARM"})).await.unwrap();
        assert_eq!(s["halted"], false);
    }

    #[test]
    fn engage_is_idempotent_and_keeps_first_reason() {
        let st = test_state();
        engage(&st, "first");
        engage(&st, "second");
        assert_eq!(status(&st).reason, "first");
    }
}
