# scalp_guardian

Binance USDT-M futures bot:

- Tracks **multiple open positions** (one-way mode).
- For each symbol with an open position:
  - Maintains a local order book.
  - Scans unilateral range (default **1%**) for the **largest wall** (bid for LONG, ask for SHORT).
  - Tracks the wall volume and **closes the position** with a **MARKET reduce-only** order when wall volume falls below threshold (default **20%**) or disappears.
  - Optionally places a **stop-loss 1 tick behind the wall** (config toggle).
- Sends Telegram alerts for key events and connectivity issues.

## Quick start

1) Create venv & install deps:

```bash
python3 -m venv .venv
. .venv/bin/activate
pip install -r requirements.txt
```

2) Edit config:

```bash
# edit config.yaml directly
```

3) Put secrets into environment (recommended: create local `.env` from `env.example`):

```bash
cp env.example .env
```

Then edit `.env` and set your keys.

Alternatively, export secrets in shell:

```bash
export BINANCE_API_KEY="..."
export BINANCE_API_SECRET="..."
export TELEGRAM_BOT_TOKEN="..."      # optional for now
export TELEGRAM_CHAT_ID="..."        # optional for now
```

4) Run:

```bash
./start.sh
```

