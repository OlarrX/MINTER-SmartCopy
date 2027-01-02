//! Persistent Copy Mint safety ledger (smart-copy-engine, Phase 2).
//!
//! SQLite file `safety-ledger.db` beside `config.json` / `copy_mint.json`.
//! It is the durable memory that the old in-memory budget lacked:
//!
//! * **Daily spending cap** — every live wallet attempt reserves
//!   `mint value + worst-case gas fee` here *before* it is signed (the
//!   strategy engine's `PersistentBudget` hook). Restarting the server or
//!   stopping/starting Copy Mint cannot reset the day's total.
//! * **Per-run / per-wallet NFT limits** — counted from the same rows, so
//!   they survive restarts too. A "run" is one Start of the monitor; its key
//!   is stored in `copy_mint_run.json`, so a restart mid-run continues the
//!   same run instead of quietly granting a fresh allowance.
//! * **Duplicate protection** — `UNIQUE(chain_id, source_tx)`; a source mint
//!   can only ever be attempted once, across restarts.
//! * **Execution history** — every event and per-wallet outcome, beyond the
//!   50 in-memory dashboard events.
//!
//! Money accounting is deliberately conservative: a reservation counts
//! against the daily cap from the moment it is recorded until it is
//! *released*, and release only happens when the attempt provably never
//! left the process (rejected/cancelled before broadcast). Broadcast,
//! reverted, dropped and unknown attempts keep counting — the fee may
//! still be paid. The reserved fee is the worst case (`gas_limit ×
//! max_fee`), so the cap is never exceeded by a fee surprise.
//!
//! Fail closed: if this file cannot be opened or written, live Copy Mint
//! refuses to start / sign. A corrupt file is **never** silently reset —
//! that would erase the day's spending. The operator must inspect it.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use alloy_primitives::{Address, B256, U256};
use parking_lot::Mutex;
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use serde::Serialize;

use minter_core::strategy::{PersistentBudget, WalletTxState};

pub const FILE_NAME: &str = "safety-ledger.db";
const SCHEMA_VERSION: i64 = 3;

const SCHEMA_V1: &str = "
CREATE TABLE IF NOT EXISTS copy_events (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    chain_id      INTEGER NOT NULL,
    chain         TEXT    NOT NULL,
    source_tx     TEXT    NOT NULL,
    source_wallet TEXT    NOT NULL,
    source_nonce  INTEGER,
    contract      TEXT    NOT NULL,
    signature     TEXT    NOT NULL,
    quantity      INTEGER NOT NULL,
    value_wei     TEXT    NOT NULL,
    dry_run       INTEGER NOT NULL,
    run_key       TEXT    NOT NULL,
    status        TEXT    NOT NULL DEFAULT 'started',
    created_at    INTEGER NOT NULL,
    finished_at   INTEGER,
    UNIQUE(chain_id, source_tx)
);
CREATE TABLE IF NOT EXISTS copy_attempts (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id         INTEGER NOT NULL REFERENCES copy_events(id),
    wallet           TEXT    NOT NULL,
    quantity         INTEGER NOT NULL,
    value_wei        TEXT    NOT NULL,
    fee_upper_wei    TEXT    NOT NULL,
    reserved_wei     TEXT    NOT NULL,
    day              TEXT    NOT NULL,
    state            TEXT    NOT NULL DEFAULT 'reserved',
    tx_hash          TEXT,
    nonce            INTEGER,
    gas_used         INTEGER,
    error            TEXT,
    created_at       INTEGER NOT NULL,
    updated_at       INTEGER NOT NULL,
    UNIQUE(event_id, wallet)
);
CREATE INDEX IF NOT EXISTS idx_attempts_day ON copy_attempts(day, state);
CREATE INDEX IF NOT EXISTS idx_events_run ON copy_events(run_key);
CREATE INDEX IF NOT EXISTS idx_attempts_event ON copy_attempts(event_id);
";

pub fn path_beside_config(config_path: &Path) -> PathBuf {
    config_path.with_file_name(FILE_NAME)
}

/// UTC day key `YYYY-MM-DD` for a unix timestamp. The daily cap resets at
/// UTC midnight; the dashboard says so explicitly.
pub fn day_key(unix_sec: u64) -> String {
    // Civil-from-days algorithm (Howard Hinnant), no chrono dependency.
    let days = (unix_sec / 86_400) as i64;
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    format!("{y:04}-{m:02}-{d:02}")
}

fn wei(s: &str) -> U256 {
    U256::from_str_radix(s, 10).unwrap_or(U256::MAX)
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LedgerEvent {
    pub chain_id: u64,
    pub at: u64,
    pub source_tx: String,
    pub contract: String,
    pub dry_run: bool,
    pub quantity: u32,
    pub status: String,
    pub results: Vec<LedgerAttempt>,
    pub source_block: Option<u64>,
    pub detected_at_ms: u64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LedgerAttempt {
    pub address: String,
    pub status: String,
    pub tx_hash: Option<String>,
    pub gas_used: Option<u64>,
}

pub struct NewEvent<'a> {
    pub chain_id: u64,
    pub chain: &'a str,
    pub source_tx: &'a str,
    pub source_wallet: &'a str,
    pub source_nonce: Option<u64>,
    pub contract: &'a str,
    pub signature: &'a str,
    pub quantity: u32,
    pub value_wei: U256,
    pub dry_run: bool,
    pub run_key: &'a str,
    pub at: u64,
    pub source_block: Option<u64>,
    pub detected_at_ms: u64,
}

pub enum BeginEvent {
    Started(i64),
    /// This source mint was already attempted (possibly before a restart).
    Duplicate,
}

pub struct CopyLedger {
    conn: Mutex<Connection>,
    path: PathBuf,
}

impl CopyLedger {
    /// Open (creating if needed) and migrate. Unlike the market DB, a
    /// corrupt safety ledger is an error, never a silent fresh start.
    pub fn open(path: &Path) -> Result<Self, String> {
        if let Some(parent) = path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let conn = Connection::open(path)
            .map_err(|e| format!("safety ledger {}: {e}", path.display()))?;
        let ledger = Self {
            conn: Mutex::new(conn),
            path: path.to_path_buf(),
        };
        ledger.migrate()?;
        // Prove the file is really a readable database now, not at the
        // first live mint.
        ledger
            .conn
            .lock()
            .query_row("SELECT count(*) FROM copy_events", [], |r| r.get::<_, i64>(0))
            .map_err(|e| {
                format!(
                    "safety ledger {} is unreadable ({e}) — live Copy Mint stays blocked; \
                     inspect or move the file manually, it is never reset automatically",
                    path.display()
                )
            })?;
        Ok(ledger)
    }

    fn migrate(&self) -> Result<(), String> {
        let conn = self.conn.lock();
        let run = |conn: &Connection| -> rusqlite::Result<()> {
            conn.pragma_update(None, "journal_mode", "WAL")?;
            // FULL: a reservation must survive a power cut before signing.
            conn.pragma_update(None, "synchronous", "FULL")?;
            conn.busy_timeout(std::time::Duration::from_secs(5))?;
            let v: i64 = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
            if v < 1 {
                conn.execute_batch(SCHEMA_V1)?;
            }
            if v < 2 {
                // Phase 4 delay visibility: where/when detection fired.
                // ADD COLUMN is not idempotent; guard via table_info so a
                // partially-migrated file still opens.
                let mut stmt = conn.prepare("PRAGMA table_info(copy_events)")?;
                let cols: Vec<String> = stmt
                    .query_map([], |r| r.get::<_, String>(1))?
                    .collect::<rusqlite::Result<_>>()?;
                drop(stmt);
                if !cols.iter().any(|c| c == "source_block") {
                    conn.execute_batch(
                        "ALTER TABLE copy_events ADD COLUMN source_block INTEGER;
                         ALTER TABLE copy_events ADD COLUMN detected_at_ms INTEGER NOT NULL DEFAULT 0;",
                    )?;
                }
            }
            if v < 3 {
                // Phase 7b: today's RPC usage estimate per profile, so a
                // restart does not zero the day. Not money; never gates
                // spending. IF NOT EXISTS keeps this idempotent.
                conn.execute_batch(
                    "CREATE TABLE IF NOT EXISTS rpc_usage (
                        day TEXT NOT NULL,
                        profile_id TEXT NOT NULL,
                        calls INTEGER NOT NULL DEFAULT 0,
                        est_cu INTEGER NOT NULL DEFAULT 0,
                        updated_at INTEGER NOT NULL DEFAULT 0,
                        PRIMARY KEY (day, profile_id)
                    );",
                )?;
            }
            if v < SCHEMA_VERSION {
                conn.pragma_update(None, "user_version", SCHEMA_VERSION)?;
            }
            Ok(())
        };
        run(&conn).map_err(|e| format!("safety ledger {}: {e}", self.path.display()))
    }

    /// Phase 7b: today's saved RPC usage for a profile (calls, est. CU).
    pub fn rpc_usage_get(&self, day: &str, profile_id: &str) -> Result<(u64, u64), String> {
        self.conn
            .lock()
            .query_row(
                "SELECT calls, est_cu FROM rpc_usage WHERE day = ?1 AND profile_id = ?2",
                params![day, profile_id],
                |r| Ok((r.get::<_, i64>(0)?.max(0) as u64, r.get::<_, i64>(1)?.max(0) as u64)),
            )
            .optional()
            .map(|v| v.unwrap_or((0, 0)))
            .map_err(|e| e.to_string())
    }

    /// Phase 7b: save today's absolute RPC usage totals for a profile.
    /// Never lowers a saved value (MAX), so a racing writer cannot erase
    /// usage. Old days are pruned after 30 days.
    pub fn rpc_usage_put(
        &self,
        day: &str,
        profile_id: &str,
        calls: u64,
        est_cu: u64,
        at: u64,
    ) -> Result<(), String> {
        let conn = self.conn.lock();
        conn.execute(
            "INSERT INTO rpc_usage (day, profile_id, calls, est_cu, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(day, profile_id) DO UPDATE SET
               calls = MAX(calls, excluded.calls),
               est_cu = MAX(est_cu, excluded.est_cu),
               updated_at = excluded.updated_at",
            params![
                day,
                profile_id,
                calls.min(i64::MAX as u64) as i64,
                est_cu.min(i64::MAX as u64) as i64,
                at as i64
            ],
        )
        .map_err(|e| e.to_string())?;
        let cutoff = day_key(at.saturating_sub(30 * 86_400));
        let _ = conn.execute("DELETE FROM rpc_usage WHERE day < ?1", params![cutoff]);
        Ok(())
    }

    /// Record a source mint before any wallet is attempted. The UNIQUE
    /// constraint is the duplicate protection; it holds across restarts and
    /// concurrent callers.
    pub fn begin_event(&self, ev: &NewEvent<'_>) -> Result<BeginEvent, String> {
        let conn = self.conn.lock();
        let inserted = conn
            .execute(
                "INSERT OR IGNORE INTO copy_events
                 (chain_id, chain, source_tx, source_wallet, source_nonce, contract,
                  signature, quantity, value_wei, dry_run, run_key, status, created_at,
                  source_block, detected_at_ms)
                 VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,'started',?12,?13,?14)",
                params![
                    ev.chain_id as i64,
                    ev.chain,
                    ev.source_tx,
                    ev.source_wallet,
                    ev.source_nonce.map(|n| n as i64),
                    ev.contract,
                    ev.signature,
                    ev.quantity as i64,
                    ev.value_wei.to_string(),
                    ev.dry_run as i64,
                    ev.run_key,
                    ev.at as i64,
                    ev.source_block.map(|b| b as i64),
                    ev.detected_at_ms as i64,
                ],
            )
            .map_err(|e| format!("safety ledger write failed: {e}"))?;
        if inserted == 0 {
            return Ok(BeginEvent::Duplicate);
        }
        Ok(BeginEvent::Started(conn.last_insert_rowid()))
    }

    pub fn finish_event(&self, event_id: i64, status: &str, at: u64) {
        let _ = self.conn.lock().execute(
            "UPDATE copy_events SET status=?1, finished_at=?2 WHERE id=?3",
            params![status, at as i64, event_id],
        );
    }

    /// Was this source mint already attempted (any run, any restart)?
    pub fn seen(&self, chain_id: u64, source_tx: &str) -> Result<bool, String> {
        self.conn
            .lock()
            .query_row(
                "SELECT 1 FROM copy_events WHERE chain_id=?1 AND source_tx=?2",
                params![chain_id as i64, source_tx],
                |_| Ok(()),
            )
            .optional()
            .map(|o| o.is_some())
            .map_err(|e| format!("safety ledger read failed: {e}"))
    }

    /// Phase 4: has this watched wallet's nonce already been copied on
    /// this chain (under any hash)? A replaced/cancelled source mint gets
    /// a new hash but keeps its nonce; copying both would double-spend
    /// the run/daily allowance on one intention.
    pub fn seen_source_nonce(
        &self,
        chain_id: u64,
        source_wallet: &str,
        source_nonce: u64,
    ) -> Result<bool, String> {
        self.conn
            .lock()
            .query_row(
                "SELECT 1 FROM copy_events WHERE chain_id=?1 AND source_wallet=?2 AND source_nonce=?3",
                params![chain_id as i64, source_wallet, source_nonce as i64],
                |_| Ok(()),
            )
            .optional()
            .map(|o| o.is_some())
            .map_err(|e| format!("safety ledger read failed: {e}"))
    }

    /// Wei counted against today's cap on ONE chain (Phase 5: daily caps
    /// are per network/currency — 0.1 ETH on Ethereum and 0.1 MATIC on
    /// Polygon are different money and must not share one budget).
    pub fn spent_on(&self, day: &str, chain_id: u64) -> Result<U256, String> {
        let conn = self.conn.lock();
        let mut stmt = conn
            .prepare(
                "SELECT a.reserved_wei FROM copy_attempts a
                 JOIN copy_events e ON e.id = a.event_id
                 WHERE a.day=?1 AND a.state != 'released' AND e.chain_id=?2",
            )
            .map_err(|e| e.to_string())?;
        let rows = stmt
            .query_map(params![day, chain_id as i64], |r| r.get::<_, String>(0))
            .map_err(|e| e.to_string())?;
        let mut total = U256::ZERO;
        for row in rows {
            total = total.saturating_add(wei(&row.map_err(|e| e.to_string())?));
        }
        Ok(total)
    }

    /// NFTs counted for one run (live attempts only; dry runs never spend
    /// the live allowance), optionally for one wallet.
    pub fn run_nfts(&self, run_key: &str, wallet: Option<&str>) -> Result<u32, String> {
        let conn = self.conn.lock();
        let sql = "SELECT COALESCE(SUM(a.quantity),0) FROM copy_attempts a
                   JOIN copy_events e ON e.id = a.event_id
                   WHERE e.run_key=?1 AND e.dry_run=0 AND a.state != 'released'
                     AND (?2 IS NULL OR a.wallet=?2)";
        let n: i64 = conn
            .query_row(sql, params![run_key, wallet], |r| r.get(0))
            .map_err(|e| format!("safety ledger read failed: {e}"))?;
        Ok(n.max(0) as u32)
    }

    /// The atomic heart of Phase 2: check the daily cap and the run NFT
    /// limits and insert the reservation in ONE immediate transaction, so
    /// concurrent events cannot both pass the same headroom.
    #[allow(clippy::too_many_arguments)]
    pub fn reserve_attempt(
        &self,
        event_id: i64,
        run_key: &str,
        wallet: &str,
        quantity: u32,
        value_wei: U256,
        fee_upper_wei: U256,
        day: &str,
        at: u64,
        daily_cap_wei: U256,
        per_wallet_cap: u32,
        total_cap: u32,
        chain_id: u64,
        event_cap_wei: Option<U256>,
    ) -> Result<(), String> {
        let reserved = value_wei
            .checked_add(fee_upper_wei)
            .ok_or("reservation amount overflow")?;
        let mut conn = self.conn.lock();
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|e| format!("safety ledger unavailable: {e}"))?;

        // Daily cap for THIS chain only (per-network budget, Phase 5).
        let mut stmt = tx
            .prepare(
                "SELECT a.reserved_wei FROM copy_attempts a
                 JOIN copy_events e ON e.id = a.event_id
                 WHERE a.day=?1 AND a.state != 'released' AND e.chain_id=?2",
            )
            .map_err(|e| e.to_string())?;
        let rows = stmt
            .query_map(params![day, chain_id as i64], |r| r.get::<_, String>(0))
            .map_err(|e| e.to_string())?;
        let mut spent = U256::ZERO;
        for row in rows {
            spent = spent.saturating_add(wei(&row.map_err(|e| e.to_string())?));
        }
        drop(stmt);
        if spent.saturating_add(reserved) > daily_cap_wei {
            return Err(format!(
                "daily spending cap reached ({} of {} native used today, UTC)",
                minter_core::amount::wei_to_eth_string(spent),
                minter_core::amount::wei_to_eth_string(daily_cap_wei)
            ));
        }

        // Run NFT limits, counted from durable rows.
        let count = |wallet: Option<&str>| -> Result<i64, String> {
            tx.query_row(
                "SELECT COALESCE(SUM(a.quantity),0) FROM copy_attempts a
                 JOIN copy_events e ON e.id = a.event_id
                 WHERE e.run_key=?1 AND e.dry_run=0 AND a.state != 'released'
                   AND (?2 IS NULL OR a.wallet=?2)",
                params![run_key, wallet],
                |r| r.get(0),
            )
            .map_err(|e| e.to_string())
        };
        if count(Some(wallet))? + quantity as i64 > per_wallet_cap as i64 {
            return Err("per-wallet NFT limit for this run reached".into());
        }
        if count(None)? + quantity as i64 > total_cap as i64 {
            return Err("total NFT limit for this run reached".into());
        }

        // Per-event spend cap (Smart Copy Rule): this event's reservations
        // across all wallets, value + worst-case gas.
        if let Some(event_cap) = event_cap_wei {
            let mut stmt = tx
                .prepare(
                    "SELECT reserved_wei FROM copy_attempts
                     WHERE event_id=?1 AND state != 'released'",
                )
                .map_err(|e| e.to_string())?;
            let rows = stmt
                .query_map(params![event_id], |r| r.get::<_, String>(0))
                .map_err(|e| e.to_string())?;
            let mut event_spent = U256::ZERO;
            for row in rows {
                event_spent =
                    event_spent.saturating_add(wei(&row.map_err(|e| e.to_string())?));
            }
            drop(stmt);
            if event_spent.saturating_add(reserved) > event_cap {
                return Err(format!(
                    "per-event spending cap reached ({} of {} native for this mint)",
                    minter_core::amount::wei_to_eth_string(event_spent),
                    minter_core::amount::wei_to_eth_string(event_cap)
                ));
            }
        }

        tx.execute(
            "INSERT INTO copy_attempts
             (event_id, wallet, quantity, value_wei, fee_upper_wei, reserved_wei,
              day, state, created_at, updated_at)
             VALUES (?1,?2,?3,?4,?5,?6,?7,'reserved',?8,?8)",
            params![
                event_id,
                wallet,
                quantity as i64,
                value_wei.to_string(),
                fee_upper_wei.to_string(),
                reserved.to_string(),
                day,
                at as i64,
            ],
        )
        .map_err(|e| format!("safety ledger write failed: {e}"))?;
        tx.commit()
            .map_err(|e| format!("safety ledger commit failed: {e}"))?;
        Ok(())
    }

    fn update_attempt(&self, event_id: i64, wallet: &str, sql: &str, extra: &[&dyn rusqlite::ToSql]) {
        let conn = self.conn.lock();
        let mut params: Vec<&dyn rusqlite::ToSql> = extra.to_vec();
        let at = crate::state::now_unix() as i64;
        params.push(&at);
        params.push(&event_id);
        params.push(&wallet);
        if let Err(e) = conn.execute(sql, params.as_slice()) {
            // Never silent: the money stays counted (safe direction), but
            // the operator/log must know the record is stale.
            eprintln!("[ledger] attempt update failed (event {event_id}, {wallet}): {e}");
        }
    }

    pub fn mark_broadcast(&self, event_id: i64, wallet: &str, tx_hash: &str, nonce: u64) {
        self.update_attempt(
            event_id,
            wallet,
            "UPDATE copy_attempts SET state='broadcast', tx_hash=?1, nonce=?2, updated_at=?3
             WHERE event_id=?4 AND wallet=?5 AND state='reserved'",
            &[&tx_hash, &(nonce as i64)],
        );
    }

    pub fn settle_attempt(
        &self,
        event_id: i64,
        wallet: &str,
        state: &str,
        gas_used: Option<u64>,
        error: Option<&str>,
    ) {
        self.update_attempt(
            event_id,
            wallet,
            "UPDATE copy_attempts SET state=?1, gas_used=COALESCE(?2, gas_used),
             error=COALESCE(?3, error), updated_at=?4
             WHERE event_id=?5 AND wallet=?6 AND state != 'released'",
            &[&state, &gas_used.map(|g| g as i64), &error],
        );
    }

    /// Return a reservation that provably never left the process.
    pub fn release_attempt(&self, event_id: i64, wallet: &str) {
        self.update_attempt(
            event_id,
            wallet,
            "UPDATE copy_attempts SET state='released', updated_at=?1
             WHERE event_id=?2 AND wallet=?3 AND state='reserved'",
            &[],
        );
    }

    /// Record a dry-run wallet outcome (history only; never counted).
    pub fn record_dry_attempt(
        &self,
        event_id: i64,
        wallet: &str,
        quantity: u32,
        status: &str,
        gas_used: Option<u64>,
        error: Option<&str>,
        at: u64,
    ) {
        let _ = self.conn.lock().execute(
            "INSERT OR REPLACE INTO copy_attempts
             (event_id, wallet, quantity, value_wei, fee_upper_wei, reserved_wei,
              day, state, gas_used, error, created_at, updated_at)
             VALUES (?1,?2,?3,'0','0','0',?4,?5,?6,?7,?8,?8)",
            params![
                event_id,
                wallet,
                quantity as i64,
                day_key(at),
                status,
                gas_used.map(|g| g as i64),
                error,
                at as i64,
            ],
        );
    }

    /// Newest-first durable history for the dashboard.
    pub fn recent_events(&self, limit: usize) -> Result<Vec<LedgerEvent>, String> {
        let conn = self.conn.lock();
        let mut stmt = conn
            .prepare(
                "SELECT id, created_at, source_tx, contract, dry_run, quantity, status,
                        source_block, detected_at_ms, chain_id
                 FROM copy_events ORDER BY id DESC LIMIT ?1",
            )
            .map_err(|e| e.to_string())?;
        let events = stmt
            .query_map(params![limit as i64], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    LedgerEvent {
                        chain_id: r.get::<_, i64>(9)? as u64,
                        at: r.get::<_, i64>(1)? as u64,
                        source_tx: r.get(2)?,
                        contract: r.get(3)?,
                        dry_run: r.get::<_, i64>(4)? != 0,
                        quantity: r.get::<_, i64>(5)? as u32,
                        status: r.get(6)?,
                        results: vec![],
                        source_block: r.get::<_, Option<i64>>(7)?.map(|b| b as u64),
                        detected_at_ms: r.get::<_, i64>(8)? as u64,
                    },
                ))
            })
            .map_err(|e| e.to_string())?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| e.to_string())?;
        drop(stmt);
        let mut out = Vec::with_capacity(events.len());
        for (id, mut event) in events {
            let mut stmt = conn
                .prepare(
                    "SELECT wallet, state, tx_hash, gas_used FROM copy_attempts
                     WHERE event_id=?1 ORDER BY id",
                )
                .map_err(|e| e.to_string())?;
            event.results = stmt
                .query_map(params![id], |r| {
                    Ok(LedgerAttempt {
                        address: r.get(0)?,
                        status: r.get(1)?,
                        tx_hash: r.get(2)?,
                        gas_used: r.get::<_, Option<i64>>(3)?.map(|g| g as u64),
                    })
                })
                .map_err(|e| e.to_string())?
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| e.to_string())?;
            out.push(event);
        }
        Ok(out)
    }
}

/// Engine hook binding one Copy Mint event to the ledger.
pub struct LedgerBudget {
    ledger: Arc<CopyLedger>,
    event_id: i64,
    run_key: String,
    daily_cap_wei: U256,
    per_wallet_cap: u32,
    total_cap: u32,
    chain_id: u64,
    event_cap_wei: Option<U256>,
}

impl LedgerBudget {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        ledger: Arc<CopyLedger>,
        event_id: i64,
        run_key: String,
        daily_cap_wei: U256,
        per_wallet_cap: u32,
        total_cap: u32,
        chain_id: u64,
        event_cap_wei: Option<U256>,
    ) -> Self {
        Self {
            ledger,
            event_id,
            run_key,
            daily_cap_wei,
            per_wallet_cap,
            total_cap,
            chain_id,
            event_cap_wei,
        }
    }
}

fn wallet_key(wallet: &Address) -> String {
    format!("{wallet:?}").to_ascii_lowercase()
}

impl PersistentBudget for LedgerBudget {
    fn reserve(
        &self,
        wallet: &Address,
        quantity: u32,
        value: U256,
        fee_upper: U256,
    ) -> Result<(), String> {
        let at = crate::state::now_unix();
        self.ledger.reserve_attempt(
            self.event_id,
            &self.run_key,
            &wallet_key(wallet),
            quantity,
            value,
            fee_upper,
            &day_key(at),
            at,
            self.daily_cap_wei,
            self.per_wallet_cap,
            self.total_cap,
            self.chain_id,
            self.event_cap_wei,
        )
    }

    fn broadcast(&self, wallet: &Address, hash: B256, nonce: u64) {
        self.ledger
            .mark_broadcast(self.event_id, &wallet_key(wallet), &format!("{hash:?}"), nonce);
    }

    fn settle(&self, wallet: &Address, state: WalletTxState, gas_used: Option<u64>) {
        let label = match state {
            WalletTxState::ConfirmedSuccess => "confirmed",
            WalletTxState::ConfirmedRevert => "reverted",
            WalletTxState::Dropped => "dropped",
            WalletTxState::Replaced => "replaced",
            WalletTxState::Unknown => "unknown",
            WalletTxState::Broadcast => "broadcast",
            _ => "unknown",
        };
        self.ledger
            .settle_attempt(self.event_id, &wallet_key(wallet), label, gas_used, None);
    }

    fn release(&self, wallet: &Address) {
        self.ledger.release_attempt(self.event_id, &wallet_key(wallet));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ledger(name: &str) -> (Arc<CopyLedger>, PathBuf) {
        let dir = std::env::temp_dir().join(format!(
            "minter-ledger-test-{}-{name}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join(FILE_NAME);
        (Arc::new(CopyLedger::open(&path).unwrap()), path)
    }

    fn event<'a>(source_tx: &'a str, run_key: &'a str) -> NewEvent<'a> {
        NewEvent {
            chain_id: 8453,
            chain: "base",
            source_tx,
            source_wallet: "0x1111111111111111111111111111111111111111",
            source_nonce: Some(7),
            contract: "0x2222222222222222222222222222222222222222",
            signature: "mint(uint256)",
            quantity: 1,
            value_wei: U256::from(10u64),
            dry_run: false,
            run_key,
            at: 1_800_000_000,
            source_block: Some(123),
            detected_at_ms: 1_800_000_000_000,
        }
    }

    fn started(l: &CopyLedger, tx: &str, run: &str) -> i64 {
        match l.begin_event(&event(tx, run)).unwrap() {
            BeginEvent::Started(id) => id,
            BeginEvent::Duplicate => panic!("unexpected duplicate"),
        }
    }

    #[test]
    fn day_key_is_utc_calendar() {
        assert_eq!(day_key(0), "1970-01-01");
        assert_eq!(day_key(1_800_000_000), "2027-01-15");
        assert_eq!(day_key(1_800_000_000 + 86_400), "2027-01-16");
    }

    #[test]
    fn duplicate_source_mint_is_rejected_across_reopen() {
        let (l, path) = ledger("dup");
        started(&l, "0xaaa", "run-1");
        assert!(matches!(
            l.begin_event(&event("0xaaa", "run-2")).unwrap(),
            BeginEvent::Duplicate
        ));
        drop(l);
        let l = CopyLedger::open(&path).unwrap();
        assert!(l.seen(8453, "0xaaa").unwrap());
        assert!(matches!(
            l.begin_event(&event("0xaaa", "run-3")).unwrap(),
            BeginEvent::Duplicate
        ));
        // Same hash on another chain is a different event.
        let mut other = event("0xaaa", "run-3");
        other.chain_id = 1;
        assert!(matches!(l.begin_event(&other).unwrap(), BeginEvent::Started(_)));
    }

    #[test]
    fn daily_cap_counts_reservations_until_released_and_survives_reopen() {
        let (l, path) = ledger("daily");
        let day = day_key(1_800_000_000);
        let cap = U256::from(100u64);
        let e1 = started(&l, "0x1", "run-1");
        l.reserve_attempt(e1, "run-1", "0xw1", 1, U256::from(40u64), U256::from(20u64),
                          &day, 1_800_000_000, cap, 5, 5, 8453, None)
            .unwrap();
        // 60 reserved; another 60 would exceed 100.
        let e2 = started(&l, "0x2", "run-1");
        assert!(l
            .reserve_attempt(e2, "run-1", "0xw2", 1, U256::from(40u64), U256::from(20u64),
                             &day, 1_800_000_000, cap, 5, 5, 8453, None)
            .unwrap_err()
            .contains("daily spending cap"));
        // A new day has fresh headroom.
        l.reserve_attempt(e2, "run-1", "0xw2", 1, U256::from(40u64), U256::from(20u64),
                          "2027-01-16", 1_800_086_400, cap, 5, 5, 8453, None)
            .unwrap();
        // Release (never broadcast) returns today's headroom.
        l.release_attempt(e1, "0xw1");
        assert_eq!(l.spent_on(&day, 8453).unwrap(), U256::ZERO);
        let e3 = started(&l, "0x3", "run-1");
        l.reserve_attempt(e3, "run-1", "0xw1", 1, U256::from(90u64), U256::from(10u64),
                          &day, 1_800_000_100, cap, 5, 5, 8453, None)
            .unwrap();
        drop(l);
        // Restart: the day's spending is still counted.
        let l = CopyLedger::open(&path).unwrap();
        assert_eq!(l.spent_on(&day, 8453).unwrap(), cap);
    }

    #[test]
    fn broadcast_and_unknown_keep_counting_released_does_not() {
        let (l, _) = ledger("states");
        let day = day_key(1_800_000_000);
        let cap = U256::from(1_000u64);
        for (i, tx) in ["0xa", "0xb", "0xc"].iter().enumerate() {
            let e = started(&l, tx, "run-1");
            l.reserve_attempt(e, "run-1", &format!("0xw{i}"), 1, U256::from(10u64),
                              U256::from(5u64), &day, 1_800_000_000, cap, 5, 5, 8453, None)
                .unwrap();
            match i {
                0 => {
                    l.mark_broadcast(e, "0xw0", "0xhash", 3);
                    l.settle_attempt(e, "0xw0", "reverted", Some(21_000), None);
                }
                1 => l.settle_attempt(e, "0xw1", "unknown", None, None),
                _ => l.release_attempt(e, "0xw2"),
            }
        }
        assert_eq!(l.spent_on(&day, 8453).unwrap(), U256::from(30u64));
        // A released attempt cannot later be settled back into counting.
        let events = l.recent_events(10).unwrap();
        assert_eq!(events.len(), 3);
    }

    #[test]
    fn run_nft_limits_are_durable_and_per_wallet() {
        let (l, path) = ledger("runlimits");
        let day = day_key(1_800_000_000);
        let cap = U256::from(1_000_000u64);
        let e1 = started(&l, "0x1", "run-1");
        l.reserve_attempt(e1, "run-1", "0xw1", 2, U256::ZERO, U256::from(1u64),
                          &day, 1_800_000_000, cap, 2, 3, 8453, None)
            .unwrap();
        // Per-wallet cap (2) reached for w1.
        let e2 = started(&l, "0x2", "run-1");
        assert!(l
            .reserve_attempt(e2, "run-1", "0xw1", 1, U256::ZERO, U256::from(1u64),
                             &day, 1_800_000_000, cap, 2, 3, 8453, None)
            .unwrap_err()
            .contains("per-wallet"));
        // w2 may take the last slot of the total cap (3).
        l.reserve_attempt(e2, "run-1", "0xw2", 1, U256::ZERO, U256::from(1u64),
                          &day, 1_800_000_000, cap, 2, 3, 8453, None)
            .unwrap();
        let e3 = started(&l, "0x3", "run-1");
        assert!(l
            .reserve_attempt(e3, "run-1", "0xw3", 1, U256::ZERO, U256::from(1u64),
                             &day, 1_800_000_000, cap, 2, 3, 8453, None)
            .unwrap_err()
            .contains("total NFT limit"));
        drop(l);
        let l = CopyLedger::open(&path).unwrap();
        assert_eq!(l.run_nfts("run-1", None).unwrap(), 3);
        assert_eq!(l.run_nfts("run-1", Some("0xw1")).unwrap(), 2);
        assert_eq!(l.run_nfts("run-2", None).unwrap(), 0);
    }

    #[test]
    fn concurrent_reservations_cannot_both_pass_the_daily_cap() {
        let (l, _) = ledger("race");
        let day = day_key(1_800_000_000);
        let cap = U256::from(100u64);
        let mut handles = vec![];
        for i in 0..8 {
            let l = l.clone();
            let day = day.clone();
            handles.push(std::thread::spawn(move || {
                let tx = format!("0x{i}");
                let e = started(&l, &tx, "run-1");
                l.reserve_attempt(e, "run-1", &format!("0xw{i}"), 1, U256::from(60u64),
                                  U256::ZERO, &day, 1_800_000_000, cap, 100, 100, 8453, None)
                    .is_ok()
            }));
        }
        let ok = handles.into_iter().map(|h| h.join().unwrap()).filter(|b| *b).count();
        assert_eq!(ok, 1, "only one 60-of-100 reservation may pass");
        assert_eq!(l.spent_on(&day, 8453).unwrap(), U256::from(60u64));
    }

    /// Phase 5: daily caps are per chain; per-event cap is atomic.
    #[test]
    fn daily_cap_is_per_chain_and_event_cap_enforced() {
        let (l, _) = ledger("perchain");
        let day = day_key(1_800_000_000);
        let cap = U256::from(100u64);
        // Base (8453) event spends 60 of its 100 cap.
        let e1 = started(&l, "0x1", "run-1");
        l.reserve_attempt(e1, "run-1", "0xw1", 1, U256::from(40u64), U256::from(20u64),
                          &day, 1_800_000_000, cap, 5, 5, 8453, None)
            .unwrap();
        // An Ethereum event has its own fresh 100 cap the same day.
        let mut eth = event("0x2", "run-2");
        eth.chain_id = 1;
        eth.chain = "ethereum";
        let e2 = match l.begin_event(&eth).unwrap() {
            BeginEvent::Started(id) => id,
            BeginEvent::Duplicate => panic!("new"),
        };
        l.reserve_attempt(e2, "run-2", "0xw1", 1, U256::from(40u64), U256::from(20u64),
                          &day, 1_800_000_000, cap, 5, 5, 1, None)
            .unwrap();
        assert_eq!(l.spent_on(&day, 8453).unwrap(), U256::from(60u64));
        assert_eq!(l.spent_on(&day, 1).unwrap(), U256::from(60u64));
        // Per-event cap 70: second wallet on e1 would take it to 120.
        let err = l
            .reserve_attempt(e1, "run-1", "0xw2", 1, U256::from(40u64), U256::from(20u64),
                             &day, 1_800_000_000, U256::from(1_000u64), 5, 5, 8453,
                             Some(U256::from(70u64)))
            .unwrap_err();
        assert!(err.contains("per-event spending cap"), "{err}");
    }

    #[test]
    fn corrupt_ledger_fails_closed_instead_of_resetting() {
        let dir = std::env::temp_dir().join(format!("minter-ledger-test-{}-corrupt", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join(FILE_NAME);
        std::fs::write(&path, b"this is not sqlite at all, just text padding........").unwrap();
        let err = CopyLedger::open(&path).err().unwrap();
        assert!(err.contains("safety ledger"), "{err}");
        // The file is untouched for manual inspection.
        assert!(std::fs::read(&path).unwrap().starts_with(b"this is not sqlite"));
    }

    #[test]
    fn dry_attempts_are_history_only() {
        let (l, _) = ledger("dry");
        let mut ev = event("0xdry", "run-1");
        ev.dry_run = true;
        let id = match l.begin_event(&ev).unwrap() {
            BeginEvent::Started(id) => id,
            BeginEvent::Duplicate => panic!(),
        };
        l.record_dry_attempt(id, "0xw1", 1, "dry_run_ok", Some(50_000), None, 1_800_000_000);
        l.finish_event(id, "completed", 1_800_000_001);
        assert_eq!(l.spent_on(&day_key(1_800_000_000), 8453).unwrap(), U256::ZERO);
        assert_eq!(l.run_nfts("run-1", None).unwrap(), 0);
        let events = l.recent_events(5).unwrap();
        assert_eq!(events[0].results[0].status, "dry_run_ok");
    }

    #[test]
    fn rpc_usage_survives_reopen_and_never_decreases() {
        let (l, path) = ledger("rpc-usage");
        assert_eq!(l.rpc_usage_get("2027-01-02", "p1").unwrap(), (0, 0));
        l.rpc_usage_put("2027-01-02", "p1", 10, 500, 1_798_848_000).unwrap();
        l.rpc_usage_put("2027-01-02", "p1", 5, 100, 1_798_848_001).unwrap();
        drop(l);
        let l = CopyLedger::open(&path).unwrap();
        assert_eq!(l.rpc_usage_get("2027-01-02", "p1").unwrap(), (10, 500));
        assert_eq!(l.rpc_usage_get("2027-01-02", "p2").unwrap(), (0, 0));
        let v: i64 = l
            .conn
            .lock()
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(v, 3);
    }
}
