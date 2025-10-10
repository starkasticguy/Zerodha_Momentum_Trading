# Zerodha_Momentum_Trading (refactored)

## What’s inside
- Auth server (Flask) with /kite/login, /kite/callback, /kite/status
- Ingest ~2 years of BANKNIFTY daily data into SQLite
- OOP Backtesting layer using Backtesting.py
  - Strategies: RSI, Bollinger Mean Reversion, RSI+BB Combo
  - Backtester wrapper + metrics (CAGR, Sharpe, Max Drawdown)
  - Runner script to generate interactive HTML charts in ./reports

## Install
```bash
python3 -m pip install -r requirements.txt
# or
python3 -m pip install kiteconnect Flask pandas backtesting
```

## Configure
Edit `config.py`:
```py
API_KEY = "YOUR_API_KEY"
API_SECRET = "YOUR_API_SECRET"
REDIRECT_URL = "http://127.0.0.1:8750/kite/callback"
```

## Ingest (one-time or whenever you want fresh data)
Use your existing way or, for reference, the provided main.py:
```bash
python3 main.py
```
This will: start auth server, complete login, ingest 2y BANKNIFTY data, run backtests, and save charts under `./reports`.

## Backtests standalone
If you already have data in DB:
```bash
python3 run_backtests.py
```

Reports will be saved to `./reports`:
- rsi.html
- bbands.html
- combo.html

## Notes
- Token is stored at an absolute `tokens.json` (see `config.py`).
- DB file is `market.db` by default (see `config.py`).
- You can import and run any chunk of functionality in isolation (ingest, backtest, etc.).
