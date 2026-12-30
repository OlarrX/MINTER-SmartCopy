# MINTER-SmartCopy

A complete, standalone, enhanced edition of **MINTER** — the open-source
NFT minting bot by [Anda4ka](https://github.com/Anda4ka/MINTER).

This repository contains the **entire original project** (desktop and
Linux server editions, UI, dependencies, configuration and all existing
functionality) with our Smart Copy enhancements integrated into it. It is
independently clonable and usable; you do not need the original
repository or any other project to build or run it.

- Original project: https://github.com/Anda4ka/MINTER (all credit for the
  original MINTER goes to its author)
- This enhanced edition: https://github.com/OlarrX/MINTER-SmartCopy
- Base commit: `ee529fb` ("Update Rust dependencies to resolve security
  advisories", 2026-12-29). The complete upstream Git history is
  preserved in this repository.

## What we are building

**Smart Copy Rules** on top of MINTER's native Copy Mint: follow selected
external wallets and copy their qualifying mints with your own wallets,
under strict financial and safety rules (allowlist, price/gas/daily caps,
simulation before signing, duplicate protection, emergency stop), as
fast as each chain honestly allows.

Priority: a reliable, safe and genuinely fast Copy Mint system — not
simply adding features to the dashboard.

## Status (2026-12-30)

All six planned phases are implemented, tested and committed on `main`:

- **Phase 0** — development setup on a separate branch from `ee529fb`.
- **Phase 1 — STOP ALL** (`cd8e8bc`, `4ed551d`): genuine global emergency
  halt with backend enforcement. Blocks new money operations, cancels
  Copy Mint / Raw Mint before signing or broadcast, persists across
  restarts (`halt.json`, corrupt file fails closed), requires typing
  `REARM` to resume. Already-broadcast transactions cannot be recalled.
- **Phase 2 — Persistent safety ledger** (`59bcb18`, `806fe54`,
  `ec6cc85`): SQLite `safety-ledger.db` beside the session config.
  Daily spending cap (reserved pre-sign including worst-case gas,
  released only if provably never broadcast), durable per-run and
  per-wallet NFT limits, durable duplicate protection, durable execution
  history. Restarting the server or Copy Mint cannot reset limits.
  Live Copy Mint refuses to start without a daily cap or with an
  unreadable ledger (fail closed, never silently reset).
- **Phase 3 — Concurrent wallet execution** (`00b4f2e`): all wallets
  prepare, simulate, reserve, sign and broadcast concurrently (bounded
  at 32); receipts are waited on independently. Wallet 2 no longer
  waits for wallet 1 to mine. Budget reservations are atomic.
- **Phase 4 — Faster detection** (`5c18a85`): detection modes `poll`
  (~2s HTTP), `newHeads` (WebSocket new-block subscription, fastest
  honest detection on sequencer chains like Base/Arbitrum) and
  `pending` (Fast Copy via `newPendingTransactions`, refused at config
  validation on chains without a public mempool). WS endpoint chain id
  is verified before subscribing; reconnect with backoff; HTTP polling
  always runs as fallback. Configurable confirmation depth 0–12.
  Pending attempts require an allowlist even in dry run and pass the
  identical simulation/ledger/STOP ALL checks; replaced source mints
  are deduped by watched-wallet nonce. Detection block/timestamp are
  persisted for delay visibility.
- **Phase 5 — Smart Copy Rules** (`f2aef07`): up to 8 simultaneous
  network profiles, each with its own watched wallets (labels +
  enable/disable), rules and durable run allowance. Caps: max price
  per NFT, max gas fee per wallet, max total spend per event (atomic
  in the ledger), max wallets per event, per-chain daily cap. Modes:
  Dry Run, Manual Approval (180s expiry, approve/reject in dashboard,
  rules re-checked at execution), Automatic, Fast Copy. Mobile
  dashboard with profile switcher and approval banner (EN/RU).
- **Phase 6 — Validation**: full Rust workspace green (503 core + 179
  server + 23 + 7, 1 pre-existing ignored), Node UI tests 20/20, live
  server smoke test (profiles, pending-on-Base refusal, STOP ALL /
  REARM, approval guards) with no real wallets or funds.

Known limitations, honestly stated:

- Copy Mint still only reconstructs the five simple public mint shapes
  (`mint()`, `mint(uint256)`, `publicMint(uint256)`, `mint(address)`,
  `mint(address,uint256)`). SeaDrop/Thirdweb/proof/signature mints are
  rejected, never guessed.
- Pending/Fast Copy cannot see private-orderflow transactions, and a
  source mint that is replaced or reverts after our copies broadcast
  cannot recall them. That is the inherent Fast Copy risk.
- Daily cap counts worst-case gas, so it can be consumed faster than
  actual spend on high-gas days. It can never be exceeded by a fee
  surprise.
- Cooldown timing is in-memory only; all money/NFT/duplicate limits
  are durable.
- Not yet deployed to a VPS and never run with real funds. Next steps
  are deployment, dry-run measurement against real RPC/WebSocket
  providers, then burner-wallet live tests with tiny caps.

## Safety rules (non-negotiable)

- Burner wallets only. Never use main wallets with real holdings.
- Never share seed phrases or private keys with anyone, including in
  chat, screenshots, logs or Git.
- Dry-run before live execution. Live Copy Mint requires an allowlist,
  a daily spending cap and typing `LIVE`.
- Keep the dashboard private (SSH tunnel or Tailscale); never expose it
  directly to the public internet.
- A successful build is not proof the software is safe for live funds.
- No automatic live minting, signing or fund movement without the
  operator's explicit approval.

## Repository layout

- `desktop/` — original Windows desktop edition (Tauri).
- `server/` — Linux server edition (headless, browser dashboard). This
  is where Smart Copy development happens.
  - `server/crates/minter-core/` — core engine (strategy, Copy Mint,
    Raw Mint, autodetect, vault, RPC).
  - `server/src/` — server binary, HTTP dispatch, Copy Mint monitor,
    STOP ALL (`halt.rs`), safety ledger (`copy_ledger.rs`).
  - `server/ui/` — dashboard (HTML/JS/CSS).
- `README.md` — original project readme (build/run instructions).

## Continuing development

Clone this repository and start from `main`. Work in small, logical
commits; run the test suite after each stage:

```bash
cd server
cargo test --workspace
```

Keep original MINTER functionality working, reuse the existing strategy
engine / RPC / nonce / SQLite infrastructure instead of rewriting, and
explain important architectural problems before making risky changes.
