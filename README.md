# Survivor-bot

Dhan-integrated NSE intraday/options trading engine and supporting verification tooling.

> **Informational Only:** This README describes repository structure and provenance verification. It does not grant trading authorization, live-arming approval, or deployment sign-off.

## Runtime Overview

- **Core engine ([`app/survivor_engine.py`](app/survivor_engine.py)):** Exposes CLI actions (`status`, `premarket`, `tick`, `reconcile`, `flatten`, `eod-alerts`, `simulate-coma-test`). Per-invocation broker capabilities are enforced by [`app/cloud_guard.py`](app/cloud_guard.py) (`RolePolicy` and `ReadOnlyBroker`), which defaults to read-only (`READ_ONLY`) unless explicitly authorized for the requested role.
- **Standalone read-only probe ([`app/cloud_probe.py`](app/cloud_probe.py)):** Checks outbound IPv4 and, with `--broker`, performs read-only Dhan checks using cached tokens only (no token renewal and no order writes).
- **Market calendar ([`app/exchange_calendar.json`](app/exchange_calendar.json)):** NSE session hours and holiday schedule consumed during preflight validation.
- **Scripts:** Thin host wrappers ([`scripts/survivor_premarket.sh`](scripts/survivor_premarket.sh), [`scripts/survivor_tick.sh`](scripts/survivor_tick.sh), [`scripts/survivor_reconcile.sh`](scripts/survivor_reconcile.sh), [`scripts/survivor_eod.sh`](scripts/survivor_eod.sh), [`scripts/survivor_probe.sh`](scripts/survivor_probe.sh)) and a read-only kanban board mirror ([`scripts/survivor_board_mirror.py`](scripts/survivor_board_mirror.py)).
- **Test suite:** Automated unit, safety, preflight, exit, and CLI tests live under `tests/` (including [`tests/entry_protection_acceptance.md`](tests/entry_protection_acceptance.md), [`tests/exit_invalidation_cases.md`](tests/exit_invalidation_cases.md), [`tests/test_cloud_probe_cli.py`](tests/test_cloud_probe_cli.py), and [`tests/test_stop_amend_ratchet.py`](tests/test_stop_amend_ratchet.py)).

## Deployed Python Modules (10)

The active Survivor runtime consists of these 10 Python modules in `app/`:

| Module | Role |
| --- | --- |
| [`app/cloud_guard.py`](app/cloud_guard.py) | Per-invocation `RolePolicy`, `READ_ONLY` default, and `ReadOnlyBroker` method allowlist. |
| [`app/cloud_probe.py`](app/cloud_probe.py) | Standalone read-only network and cache-only broker/feed probe. |
| [`app/dhan_broker.py`](app/dhan_broker.py) | Dhan token cache management (`DhanTokenManager`), flock renewal, and `.env` loader. |
| [`app/entry_protection.py`](app/entry_protection.py) | Entry settlement and initial protective-stop coordination under the exit-ledger lock. |
| [`app/eod_ownership.py`](app/eod_ownership.py) | Scheduled EOD liquidation ownership, incident persistence, and alert retries. |
| [`app/exit_accounting.py`](app/exit_accounting.py) | Pure trade identity, closure proof accounting, and daily counter reset helpers. |
| [`app/market_preflight.py`](app/market_preflight.py) | Exchange calendar, candle/bar freshness, quote timestamp, and expiry validation. |
| [`app/strategy_signals.py`](app/strategy_signals.py) | Pure technical indicators, index/equity signal scoring, option momentum, and survival tiers. |
| [`app/survivor_engine.py`](app/survivor_engine.py) | Main Survivor trading engine, state/reconcile/flatten/tick orchestration, and CLI. |
| [`app/verified_exit.py`](app/verified_exit.py) | Execution proof and persistent coordination for position-reducing orders. |

> **Legacy Cleanup:** The 11 non-deployed legacy modules (`backtester.py`, `config.py`, `data_fetcher.py`, `live_trader.py`, `risk_manager.py`, `run_backtest.py`, `signals.py`, `telegram_reporter.py`, `trade_logger.py`, `warrior_config.py`, `warrior_scanner.py`) and unused `DhanBroker` class were removed from `app/` on `optimized_main` (preserved in git history). Reproducible Phase 2 benchmarks live in [`tools/bench_phase2.py`](tools/bench_phase2.py).

## Source Baseline (`b0989ec`) & Provenance Verification

Commit `b0989ec` (`b0989ec3af2c79898678c9022e336e1980d2af1c`) is the last deployed-code/source baseline on `main`. Subsequent docs-only commit `6c848d6` (`6c848d6b440ff7d970b11202495097708f673f95`) added this root `README.md` without modifying runtime code (check `git rev-parse HEAD` for the live `main` tip rather than assuming `6c848d6` remains current). Notable `main` commits on top of the certified export baseline `6b884c0` include:

- `56e6f19` — Merge of prior `main` history onto certified export `6b884c0`.
- `84105a0` — Backup of [`app/exchange_calendar.json`](app/exchange_calendar.json) and `scripts/survivor_*.sh` wrappers.
- `d11d4b2` — Dhan `DD/MM/YYYY` quote timestamp parsing as IST, cause-tagged quote-failure logging, and [`tests/test_stop_amend_ratchet.py`](tests/test_stop_amend_ratchet.py).
- `b0989ec` — Addition of read-only [`scripts/survivor_board_mirror.py`](scripts/survivor_board_mirror.py) (last deployed-code/source baseline).
- `6c848d6` — Docs-only commit adding the root `README.md` (no code changes).

> **Deployment Status:** A commit being present on `main` (including code fixes such as `d11d4b2`) is **not** evidence that it is deployed to a runtime host. Never assume a change is live without explicit host-level verification.

To verify local checkout provenance and compare source bytes against a target runtime directory or recorded provenance:

```sh
git rev-parse HEAD
git log -n 5 --oneline
sha256sum \
  app/cloud_guard.py \
  app/cloud_probe.py \
  app/dhan_broker.py \
  app/entry_protection.py \
  app/eod_ownership.py \
  app/market_preflight.py \
  app/survivor_engine.py \
  app/verified_exit.py
```

## Secrets, Runtime State, and Logs

Runtime `.env` files, broker credentials, Dhan token caches, trading state files, journals, exit ledgers, EOD stores, lock files, and runtime logs must **never** be committed to this repository or packaged into source archives.

## Historical Release & Parity Evidence

Release-parity tooling and historical audit records from the prior release-gate cycle live under `release/`:

- [`release/README.md`](release/README.md) — **Historical release/parity evidence** and offline scratch-rollback gate documentation.
- [`release/source-provenance.json`](release/source-provenance.json) — Historical per-scope SHA-256 provenance manifest (pinned to the earlier candidate `6c22302`).
- [`release/source-review-diagnostic.md`](release/source-review-diagnostic.md) — Historical source-review diagnostic output.
- [`release/operator-regressions.md`](release/operator-regressions.md) — Historical focused checkout regression record.
