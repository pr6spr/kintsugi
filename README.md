# Solana Catalyst Revival Scanner (`solana-catalyst-scanner`)

Sub-\$20k market cap Solana token revival scanner built for **Jupiter Developer API** + **Birdeye Lite REST API** + **PumpPortal Free WebSocket**.

## Quick Start

1. Add your Birdeye Lite key to `.env`:
   ```bash
   nano /data/home/pro/solana-catalyst-scanner/.env
   # Set BIRDEYE_API_KEY=...
   ```
2. Run tests:
   ```bash
   cd /data/home/pro/solana-catalyst-scanner
   .venv/bin/pytest -v
   ```
3. Dry-run smoke check (no Telegram pings):
   ```bash
   .venv/bin/python -m src.main --dry-run --duration-sec 60
   ```
4. Start persistent `tmux` session with auto-restart watchdog:
   ```bash
   bash scripts/run_tmux.sh
   ```
