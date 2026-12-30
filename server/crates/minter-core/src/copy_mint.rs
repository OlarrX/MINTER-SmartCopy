use alloy_primitives::{Address, B256, Bytes, U256};
use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::abi::KNOWN_MINT_SELECTORS;
use crate::api::{Session, SweepResultRow};
use crate::rpc::RpcClient;
use crate::strategy::{
    self, IntentProvenance, OpenCondition, RpcTransport, SimulationPolicy, TxIntent, TxStrategy,
};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub struct Config {
    pub chain: String,
    pub watch: Vec<Address>,
    pub wallets: Vec<Address>,
    pub allow: Vec<Address>,
    pub deny: Vec<Address>,
    pub max_value: String,
    /// Persistent daily spending cap for live Copy Mint, in the chain's
    /// native currency (mint value + worst-case gas fee). Empty = not set:
    /// live mode then refuses to start (fail closed, Phase 2). Dry runs do
    /// not spend and do not need it.
    #[serde(default)]
    pub daily_spend_cap: String,
    pub per_wallet_cap: u32,
    pub total_cap: u32,
    pub cooldown_sec: u64,
    pub dry_run: bool,
    /// Phase 4 detection: "poll" (HTTP polling, safest), "newHeads"
    /// (WebSocket new-block subscription + immediate block fetch) or
    /// "pending" (WebSocket pending-transaction subscription; only where a
    /// public mempool genuinely exists — Ethereum/Polygon. Sequencer
    /// chains like Base/Arbitrum/Optimism have no public pending pool, so
    /// requesting it there is refused instead of silently pretending).
    #[serde(default = "default_detection")]
    pub detection: String,
    /// Blocks to wait behind the tip before copying a confirmed mint.
    /// 2 = original safe default; 0 = copy from the latest block (fastest
    /// on sequencer chains, small reorg risk); ignored for pending mode.
    #[serde(default = "default_confirmation_depth")]
    pub confirmation_depth: u64,
    /// Optional WebSocket endpoint (wss://…). Empty = derive from the
    /// chain's HTTPS RPC URLs.
    #[serde(default)]
    pub ws_url: String,
}

fn default_detection() -> String {
    "poll".into()
}

fn default_confirmation_depth() -> u64 {
    2
}

/// Chains with a genuinely public pending-transaction pool where a
/// `newPendingTransactions` subscription can see other wallets' mints
/// before inclusion. Everything else (OP-stack/Base, Arbitrum, Monad, …)
/// is sequencer-ordered: earliest honest detection is newHeads.
pub fn pending_supported(chain_id: u64) -> bool {
    matches!(chain_id, 1 | 137)
}

impl Default for Config {
    fn default() -> Self {
        Self {
            chain: "ethereum".into(),
            watch: vec![],
            wallets: vec![],
            allow: vec![],
            deny: vec![],
            max_value: "0".into(),
            daily_spend_cap: String::new(),
            per_wallet_cap: 1,
            total_cap: 5,
            cooldown_sec: 15,
            dry_run: true,
            detection: default_detection(),
            confirmation_depth: default_confirmation_depth(),
            ws_url: String::new(),
        }
    }
}

impl Config {
    pub fn chain_id(&self) -> Result<u64> {
        crate::types::chain_id_map()
            .get(self.chain.as_str())
            .copied()
            .ok_or_else(|| anyhow::anyhow!("Unknown copy mint network"))
    }

    pub fn validate(&mut self) -> Result<()> {
        self.chain = self.chain.trim().to_ascii_lowercase();
        self.chain_id()?;
        for list in [
            &mut self.watch,
            &mut self.wallets,
            &mut self.allow,
            &mut self.deny,
        ] {
            if list.len() > 128 || list.contains(&Address::ZERO) {
                bail!("Address lists must contain at most 128 nonzero addresses");
            }
            list.sort_unstable();
            list.dedup();
        }
        if self.watch.iter().any(|a| self.wallets.contains(a)) {
            bail!("Watched wallets must not also be copy wallets");
        }
        if !(1..=100).contains(&self.total_cap)
            || !(1..=self.total_cap).contains(&self.per_wallet_cap)
            || !(1..=3600).contains(&self.cooldown_sec)
        {
            bail!("Invalid copy mint limits (total 1–100, per wallet 1–total, cooldown 1–3600s)");
        }
        self.max_value = self.max_value.trim().to_string();
        if self.max_value.len() > 80 {
            bail!("Invalid maximum call value");
        }
        crate::amount::eth_to_wei(&self.max_value)?;
        self.daily_spend_cap = self.daily_spend_cap.trim().to_string();
        if self.daily_spend_cap.len() > 80 {
            bail!("Invalid daily spending cap");
        }
        if !self.daily_spend_cap.is_empty()
            && crate::amount::eth_to_wei(&self.daily_spend_cap)?.is_zero()
        {
            bail!("Daily spending cap must be greater than zero (or empty while configuring)");
        }
        self.detection = self.detection.trim().to_ascii_lowercase();
        match self.detection.as_str() {
            "poll" | "newheads" => {}
            "pending" => {
                if !pending_supported(self.chain_id()?) {
                    bail!(
                        "Pending-transaction detection is not available on this network: \
                         it has no public mempool (transactions are ordered by a sequencer). \
                         Use newHeads detection instead."
                    );
                }
            }
            _ => bail!("Detection must be poll, newHeads or pending"),
        }
        if self.confirmation_depth > 12 {
            bail!("Confirmation depth must be between 0 and 12 blocks");
        }
        self.ws_url = self.ws_url.trim().to_string();
        if !self.ws_url.is_empty()
            && !(self.ws_url.starts_with("wss://") || self.ws_url.starts_with("ws://"))
        {
            bail!("WebSocket URL must start with wss:// (or ws:// for local testing)");
        }
        if self.ws_url.len() > 512 {
            bail!("WebSocket URL is too long");
        }
        Ok(())
    }
}

#[derive(Clone)]
pub struct Candidate {
    pub hash: B256,
    pub contract: Address,
    pub source: Address,
    pub source_nonce: Option<u64>,
    input: Bytes,
    pub value: U256,
    pub signature: &'static str,
    pub quantity: u32,
    recipient_arg: bool,
}

fn field<'a>(obj: &'a Value, key: &str) -> Option<&'a str> {
    obj.get(key)?.as_str()
}

impl Candidate {
    pub fn from_transaction(tx: &Value, cfg: &Config) -> Option<Self> {
        let source: Address = field(tx, "from")?.parse().ok()?;
        let contract: Address = field(tx, "to")?.parse().ok()?;
        if !cfg.watch.contains(&source)
            || cfg.wallets.contains(&source)
            || contract == Address::ZERO
            || cfg.deny.contains(&contract)
            || ((!cfg.allow.is_empty() || !cfg.dry_run) && !cfg.allow.contains(&contract))
        {
            return None;
        }
        let value = U256::from_str_radix(field(tx, "value")?.strip_prefix("0x")?, 16).ok()?;
        if value > crate::amount::eth_to_wei(&cfg.max_value).ok()? {
            return None;
        }
        let raw = field(tx, "input")?;
        if raw.len() > 138 {
            return None;
        }
        let input: Bytes = raw.parse().ok()?;
        let selector = input.get(..4)?;
        let (_, signature) = KNOWN_MINT_SELECTORS.iter().find(|(s, _)| *s == selector)?;
        let (recipient_arg, quantity) = match (*signature, input.len()) {
            ("mint()", 4) => (false, 1),
            ("mint(uint256)" | "publicMint(uint256)", 36) => (
                false,
                u32::try_from(U256::from_be_slice(&input[4..36])).ok()?,
            ),
            ("mint(address)", 36) | ("mint(address,uint256)", 68) => {
                if input[4..16] != [0; 12] || input[16..36] != source.as_slice()[..] {
                    return None;
                }
                let quantity = if input.len() == 68 {
                    u32::try_from(U256::from_be_slice(&input[36..68])).ok()?
                } else {
                    1
                };
                (true, quantity)
            }
            _ => return None,
        };
        if quantity == 0 || quantity > cfg.per_wallet_cap {
            return None;
        }
        Some(Self {
            hash: field(tx, "hash")?.parse().ok()?,
            contract,
            source,
            source_nonce: field(tx, "nonce")
                .and_then(|n| n.strip_prefix("0x"))
                .and_then(|n| u64::from_str_radix(n, 16).ok()),
            input,
            value,
            signature,
            quantity,
            recipient_arg,
        })
    }

    pub fn confirms_mint(&self, receipt: &Value, block_hash: &str) -> bool {
        field(receipt, "status") == Some("0x1")
            && field(receipt, "transactionHash").and_then(|s| s.parse().ok()) == Some(self.hash)
            && field(receipt, "blockHash") == Some(block_hash)
            && crate::forward::collect_mint_ids(receipt, &self.source, Some(&self.contract)).len()
                == self.quantity as usize
    }

    fn intent(&self, chain_id: u64, from: Address) -> TxIntent {
        let mut data = self.input.to_vec();
        if self.recipient_arg {
            data[16..36].copy_from_slice(from.as_slice());
        }
        TxIntent {
            chain_id,
            from,
            to: self.contract,
            value: self.value,
            data: data.into(),
            quantity: self.quantity,
            open_condition: OpenCondition::None,
            provenance: IntentProvenance {
                adapter: "copy-mint".into(),
                source: format!("{:?}", self.hash),
                built_at_ms: std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as u64,
            },
        }
    }
}

pub async fn execute(
    session: &Session,
    rpc: &RpcClient,
    cfg: &Config,
    candidate: &Candidate,
    wallet_indices: &[usize],
    run_id: &str,
    cancel: Option<std::sync::Arc<std::sync::atomic::AtomicBool>>,
    persistent_budget: Option<std::sync::Arc<dyn crate::strategy::PersistentBudget>>,
) -> Result<Vec<SweepResultRow>> {
    if !session.is_unlocked() {
        bail!("Vault is locked");
    }
    let signers: Vec<_> = wallet_indices
        .iter()
        .filter_map(|&i| cfg.wallets.get(i))
        .filter_map(|address| session.signers.iter().find(|s| s.address() == *address))
        .cloned()
        .collect();
    if signers.is_empty() || signers.len() != wallet_indices.len() {
        bail!("Selected wallets not found in vault");
    }
    let chain_id = cfg.chain_id()?;
    if rpc.chain_id().await? != chain_id {
        bail!("RPC chain differs from the selected network");
    }
    let intents: Vec<_> = signers
        .iter()
        .map(|s| candidate.intent(chain_id, s.address()))
        .collect();
    let rows = if cfg.dry_run {
        strategy::dry_run_intents(&RpcTransport::new(rpc), &intents).await
    } else {
        let mut caps = session.settings.strategy_execution.base_caps()?;
        caps.max_attempts_per_wallet = 1;
        strategy::run_strategy_rpc_with_budget(
            rpc,
            &signers,
            run_id,
            "copy-mint",
            TxStrategy::Standard,
            caps,
            SimulationPolicy::Required { max_age_ms: 0 },
            intents,
            cancel,
            session.notify_hub(),
            persistent_budget,
        )
        .await?
    };
    Ok(rows.into_iter().map(SweepResultRow::from).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pending_detection_refused_on_sequencer_chains() {
        let mut cfg = Config {
            chain: "base".into(),
            detection: "pending".into(),
            ..Config::default()
        };
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("no public mempool"), "{err}");
        cfg.chain = "arbitrum".into();
        assert!(cfg.validate().is_err());
        cfg.chain = "ethereum".into();
        assert!(cfg.validate().is_ok());
        cfg.chain = "polygon".into();
        assert!(cfg.validate().is_ok());
        // newHeads is honest everywhere.
        cfg.chain = "base".into();
        cfg.detection = "newHeads".into();
        assert!(cfg.validate().is_ok());
        assert_eq!(cfg.detection, "newheads");
        cfg.detection = "magic".into();
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn depth_and_ws_url_validated() {
        let mut cfg = Config::default();
        assert_eq!(cfg.confirmation_depth, 2);
        cfg.confirmation_depth = 0;
        assert!(cfg.validate().is_ok());
        cfg.confirmation_depth = 13;
        assert!(cfg.validate().is_err());
        cfg.confirmation_depth = 2;
        cfg.ws_url = "https://example.com".into();
        assert!(cfg.validate().is_err());
        cfg.ws_url = "wss://example.com/ws".into();
        assert!(cfg.validate().is_ok());
    }
}
