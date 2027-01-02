//! Phase 7b: RPC usage meter for the Copy Mint monitor.
//!
//! Counts the RPC traffic each network profile's detection makes — HTTP
//! calls by method and WebSocket requests/notifications — and turns it into
//! an **estimated** compute-unit (CU) figure using a small static table
//! modelled on Alchemy's published per-method costs. Providers bill
//! differently (Alchemy, Infura credits, QuickNode API credits, Chainstack
//! request units), so the CU numbers are a planning estimate, not an
//! invoice. Call counts are exact for what the monitor sends.
//!
//! What is counted: the always-on detection traffic (chain check, block
//! number, block and receipt fetches, pending-tx fetches, WebSocket
//! subscription requests and every pushed notification). Calls made inside
//! an actual copy attempt (simulation, gas estimate, broadcast) are not
//! counted: they happen only when a mint is copied, and they run through
//! the shared strategy engine.
//!
//! Counters live in memory (totals since start, rolling last hour, today
//! in UTC — reset at UTC midnight). Today's totals are also saved in the
//! safety ledger so a restart does not zero the day; see
//! `CopyLedger::rpc_usage_*`.

use std::collections::{BTreeMap, VecDeque};

use parking_lot::Mutex;
use serde::Serialize;

use crate::copy_ledger::day_key;
use crate::copy_ws::FeedMeter;
use crate::state::now_unix;

/// Estimated compute units per call (Alchemy-style table). Unknown
/// methods count 20. Values are an estimate for planning only.
pub fn cu_for(method: &str) -> u64 {
    match method.strip_prefix("ws:").unwrap_or(method) {
        "eth_chainId" => 0,
        "eth_blockNumber" => 10,
        "eth_getBlockByNumber" => 20,
        "eth_getTransactionByHash" => 20,
        "eth_getTransactionReceipt" => 20,
        "eth_call" => 26,
        "eth_estimateGas" => 20,
        "eth_sendRawTransaction" => 40,
        "eth_subscribe" => 10,
        _ => 20,
    }
}

/// Estimated CU per pushed subscription notification. Alchemy bills
/// subscriptions by bandwidth (about 0.04 CU per byte); a typical
/// notification is around 1 KB, so we count a flat 40 per event.
pub const NOTIFICATION_CU: u64 = 40;
/// Method key used for pushed notifications in `byMethod`.
pub const NOTIFICATION_KEY: &str = "ws:notification";

const SECONDS_PER_MONTH: u64 = 30 * 86_400;
const HOUR: u64 = 3_600;

#[derive(Clone, Debug, Default, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct MethodUsage {
    pub calls: u64,
    pub est_cu: u64,
}

/// Snapshot exposed in `ProfileStatus.rpcUsage`.
#[derive(Clone, Debug, Default, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct RpcUsage {
    /// UTC day the "today" figures belong to (YYYY-MM-DD).
    pub day: String,
    pub calls_today: u64,
    pub est_cu_today: u64,
    pub calls_last_hour: u64,
    pub est_cu_last_hour: u64,
    /// Current rate (over the last hour, or since the meter started if
    /// less than an hour ago) extrapolated to 30 days. 0 until there is at
    /// least a minute of data.
    pub projected_monthly_cu: u64,
    pub calls_total: u64,
    pub est_cu_total: u64,
    /// Today's calls by method (this process only; a restart restores the
    /// day's totals but not the per-method split).
    pub by_method: BTreeMap<String, MethodUsage>,
}

#[derive(Default)]
struct Inner {
    day: String,
    calls_today: u64,
    cu_today: u64,
    by_method: BTreeMap<String, MethodUsage>,
    calls_total: u64,
    cu_total: u64,
    /// One bucket per minute: (minute index, calls, cu); last 60 minutes.
    minutes: VecDeque<(u64, u64, u64)>,
    started_at: u64,
    /// Today's persisted totals were merged in (or there were none).
    seeded: bool,
}

impl Inner {
    fn roll(&mut self, now: u64) {
        let today = day_key(now);
        if self.day != today {
            self.day = today;
            self.calls_today = 0;
            self.cu_today = 0;
            self.by_method.clear();
        }
        let minute = now / 60;
        while self
            .minutes
            .front()
            .is_some_and(|(m, _, _)| *m + 60 <= minute)
        {
            self.minutes.pop_front();
        }
    }

    fn add(&mut self, key: &str, cu: u64, now: u64) {
        if self.started_at == 0 {
            self.started_at = now;
        }
        self.roll(now);
        self.calls_today += 1;
        self.cu_today += cu;
        self.calls_total += 1;
        self.cu_total += cu;
        let m = self.by_method.entry(key.to_string()).or_default();
        m.calls += 1;
        m.est_cu += cu;
        let minute = now / 60;
        match self.minutes.back_mut() {
            Some((m, calls, c)) if *m == minute => {
                *calls += 1;
                *c += cu;
            }
            _ => self.minutes.push_back((minute, 1, cu)),
        }
    }
}

/// Per-profile meter. Cheap to share (`Arc<RpcMeter>`); all methods take
/// `&self` and a short internal lock, never another application lock.
#[derive(Default)]
pub struct RpcMeter {
    inner: Mutex<Inner>,
}

impl RpcMeter {
    pub fn record(&self, method: &str) {
        self.record_at(method, now_unix());
    }

    pub fn record_at(&self, method: &str, now: u64) {
        self.inner.lock().add(method, cu_for(method), now);
    }

    pub fn record_notification_at(&self, now: u64) {
        self.inner.lock().add(NOTIFICATION_KEY, NOTIFICATION_CU, now);
    }

    /// Today's (UTC) estimated CU, after applying any day rollover.
    pub fn cu_today(&self) -> u64 {
        self.cu_today_at(now_unix())
    }

    pub fn cu_today_at(&self, now: u64) -> u64 {
        let mut inner = self.inner.lock();
        inner.roll(now);
        inner.cu_today
    }

    pub fn is_seeded(&self) -> bool {
        self.inner.lock().seeded
    }

    /// Merge today's persisted totals (from before a restart) once. Values
    /// for another day are ignored.
    pub fn seed(&self, day: &str, calls: u64, cu: u64, now: u64) {
        let mut inner = self.inner.lock();
        if inner.seeded {
            return;
        }
        inner.roll(now);
        if inner.day == day {
            inner.calls_today += calls;
            inner.cu_today += cu;
        }
        inner.seeded = true;
    }

    /// (day, calls today, CU today) for persistence. None until seeded, so
    /// an unseeded meter never overwrites a larger saved total.
    pub fn today_for_persist(&self, now: u64) -> Option<(String, u64, u64)> {
        let mut inner = self.inner.lock();
        if !inner.seeded {
            return None;
        }
        inner.roll(now);
        Some((inner.day.clone(), inner.calls_today, inner.cu_today))
    }

    pub fn snapshot(&self) -> RpcUsage {
        self.snapshot_at(now_unix())
    }

    pub fn snapshot_at(&self, now: u64) -> RpcUsage {
        let mut inner = self.inner.lock();
        inner.roll(now);
        let (calls_hour, cu_hour) = inner
            .minutes
            .iter()
            .fold((0, 0), |(a, b), (_, calls, cu)| (a + calls, b + cu));
        let elapsed = if inner.started_at == 0 {
            0
        } else {
            now.saturating_sub(inner.started_at)
        };
        let projected_monthly_cu = if elapsed < 60 {
            0
        } else {
            let window = elapsed.min(HOUR);
            cu_hour.saturating_mul(SECONDS_PER_MONTH) / window
        };
        RpcUsage {
            day: inner.day.clone(),
            calls_today: inner.calls_today,
            est_cu_today: inner.cu_today,
            calls_last_hour: calls_hour,
            est_cu_last_hour: cu_hour,
            projected_monthly_cu,
            calls_total: inner.calls_total,
            est_cu_total: inner.cu_total,
            by_method: inner.by_method.clone(),
        }
    }
}

impl FeedMeter for RpcMeter {
    fn record(&self, method: &str) {
        RpcMeter::record(self, method);
    }

    fn record_notification(&self, _bytes: usize) {
        self.record_notification_at(now_unix());
    }
}

/// Parse the optional per-profile daily CU budget. Empty = off.
pub fn parse_budget(raw: &str) -> Option<u64> {
    let raw = raw.trim().replace(['_', ','], "");
    if raw.is_empty() {
        return None;
    }
    raw.parse::<u64>().ok().filter(|n| *n > 0)
}

#[cfg(test)]
mod tests {
    use super::*;

    const DAY1: u64 = 1_798_761_600; // 2027-01-01 00:00:00 UTC

    #[test]
    fn cu_table_estimates() {
        assert_eq!(cu_for("eth_chainId"), 0);
        assert_eq!(cu_for("eth_blockNumber"), 10);
        assert_eq!(cu_for("eth_getBlockByNumber"), 20);
        assert_eq!(cu_for("eth_getTransactionByHash"), 20);
        assert_eq!(cu_for("eth_getTransactionReceipt"), 20);
        assert_eq!(cu_for("eth_call"), 26);
        assert_eq!(cu_for("eth_estimateGas"), 20);
        assert_eq!(cu_for("eth_sendRawTransaction"), 40);
        assert_eq!(cu_for("ws:eth_chainId"), 0);
        assert_eq!(cu_for("something_new"), 20);
    }

    #[test]
    fn counts_today_last_hour_and_projection() {
        let m = RpcMeter::default();
        m.seed(&day_key(DAY1), 0, 0, DAY1);
        // 10 block fetches + 5 notifications in the first 10 minutes.
        for i in 0..10 {
            m.record_at("eth_getBlockByNumber", DAY1 + 60 * i);
        }
        for i in 0..5 {
            m.record_notification_at(DAY1 + 60 * i);
        }
        let s = m.snapshot_at(DAY1 + 600);
        assert_eq!(s.calls_today, 15);
        assert_eq!(s.est_cu_today, 10 * 20 + 5 * 40);
        assert_eq!(s.calls_last_hour, 15);
        assert_eq!(s.est_cu_last_hour, 400);
        // 400 CU in 600 s -> 400 * 2_592_000 / 600 = 1_728_000 per month.
        assert_eq!(s.projected_monthly_cu, 1_728_000);
        assert_eq!(s.by_method["eth_getBlockByNumber"].calls, 10);
        assert_eq!(s.by_method[NOTIFICATION_KEY].est_cu, 200);
        // Two hours later the hour window is empty; today keeps counting.
        let s = m.snapshot_at(DAY1 + 3 * 3600);
        assert_eq!(s.calls_last_hour, 0);
        assert_eq!(s.calls_today, 15);
        assert_eq!(s.projected_monthly_cu, 0);
    }

    #[test]
    fn day_rollover_resets_today_but_not_totals() {
        let m = RpcMeter::default();
        m.record_at("eth_blockNumber", DAY1 + 86_000);
        m.record_at("eth_blockNumber", DAY1 + 86_300);
        assert_eq!(m.cu_today_at(DAY1 + 86_399), 20);
        // Past UTC midnight.
        assert_eq!(m.cu_today_at(DAY1 + 86_400), 0);
        m.record_at("eth_getBlockByNumber", DAY1 + 86_401);
        let s = m.snapshot_at(DAY1 + 86_402);
        assert_eq!(s.day, "2027-01-02");
        assert_eq!(s.calls_today, 1);
        assert_eq!(s.est_cu_today, 20);
        assert_eq!(s.calls_total, 3);
        assert_eq!(s.est_cu_total, 40);
        assert!(!s.by_method.contains_key("eth_blockNumber"));
    }

    #[test]
    fn seed_restores_same_day_only_and_gates_persistence() {
        let m = RpcMeter::default();
        m.record_at("eth_blockNumber", DAY1 + 10);
        assert_eq!(m.today_for_persist(DAY1 + 10), None, "unseeded never persists");
        m.seed("2027-01-01", 100, 5_000, DAY1 + 20);
        assert_eq!(
            m.today_for_persist(DAY1 + 20),
            Some(("2027-01-01".into(), 101, 5_010))
        );
        // Second seed is ignored.
        m.seed("2027-01-01", 100, 5_000, DAY1 + 30);
        assert_eq!(m.cu_today_at(DAY1 + 30), 5_010);
        // A stale day's row is ignored.
        let m = RpcMeter::default();
        m.seed("2026-12-31", 100, 5_000, DAY1 + 20);
        assert_eq!(m.cu_today_at(DAY1 + 20), 0);
        assert!(m.is_seeded());
    }

    #[test]
    fn budget_parsing() {
        assert_eq!(parse_budget(""), None);
        assert_eq!(parse_budget("  "), None);
        assert_eq!(parse_budget("0"), None);
        assert_eq!(parse_budget("1000000"), Some(1_000_000));
        assert_eq!(parse_budget("1_000_000"), Some(1_000_000));
        assert_eq!(parse_budget("1,000,000"), Some(1_000_000));
        assert_eq!(parse_budget("abc"), None);
    }
}
