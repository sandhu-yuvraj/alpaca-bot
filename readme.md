# Alpaca Paper-Trading Bot (`v3.0-Render`)

Autonomous Python paper-trading bot and 15-minute historical backtester for **27 liquid US equities and ETFs** via Alpaca. Built around a 5-factor momentum scorer, concentrated **3-slot 2:1 swing exits**, race-free order execution, and 24/7 deployment on Render Free Tier.

> **Disclaimer:** Strictly for **paper trading and research** (`paper=True` is hardcoded). Nothing in this repository is financial advice.

---

## Strategy Overview (`v3.0-Render`)

- **Universe:** 27 liquid US stocks & ETFs (Long & Short, 15-minute IEX bars) — no crypto, no sparse currency ETFs (`UUP`, `FXE`, `FXY` removed after 6-month backtesting).
  - *Core equities & ETFs:* `NVDA`, `AAPL`, `MSFT`, `AMZN`, `GOOGL`, `META`, `TSLA`, `AMD`, `AVGO`, `NFLX`, `PLTR`, `COIN`, `MSTR`, `SOFI`, `UBER`, `JPM`, `BAC`, `V`, `WMT`, `COST`, `LLY`, `XOM`, `SPY`, `QQQ`, `IWM`, `SMH`, `GLD`
- **Capital Allocation:** `MAX_OPEN_POSITIONS = 3` (~32.7% equity per slot, `EQUITY_USAGE_PCT = 0.98`).
- **5-Factor Scorer:** Ranks all vacant symbols on `EMA9`/`EMA21` trend normalized by `ATR14`, fresh crossover bonus, `RVOL20`, `RSI14` sweet-spot, and 20-bar `VWAP` (+ price vs. `EMA9` confirmation).
  - Entry floors: `MIN_SIGNAL_SCORE = 3.80`, `MIN_RELATIVE_VOLUME = 0.50`.
- **2:1 Swing Exits & Overnight Hold:**
  - Resting server-side **GTC limit take-profit at `+2.00%`** (`$0` commission)
  - Real-time **`-1.00%` stop-loss** (`33.3%` breakeven win rate)
  - Retains all open US stock positions overnight (`CLOSE_ALL_ON_START = False`, no end-of-day forced sells).
- **Anti-Churn Smart Slot Rotation:** Swaps out a weak/faded position only when a new candidate scores `>= 4.60` and beats the weakest holding by `>= 1.50` (minimum 15m hold, max 1 rotation every 15m).
- **Race-Free Execution:** Polls Alpaca until canceled GTC orders release `held_for_orders` before submitting market closes, and locks closed symbols for 15s to prevent duplicate/partial-fill stop-loss races.
- **Clean Logging:** Inline realized/estimated P&L brackets (`(+$XX.XX)` / `(-$XX.XX)`) on `FILLED EXIT`, `STOP_LOSS_HIT`, and `ROTATE_OUT`.

---

## 6-Month Backtest Highlights

Simulated on **15-minute regular-hours IEX bars** (`Jun 29 – Dec 22, 2026`, `$100,000` starting equity, `2.0 bps` half-spread slippage on market orders, conservative intra-bar SL-before-TP fills, and overnight gap handling):

| Version / Variant | Trades | Return | Win Rate | Profit Factor | Max DD |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `v2.8` (4-slot, 30 symbols, Score >= 3.50) | 335 | +6.94% | 35.8% | 1.11 | 5.29% |
| **`v3.0` (3-slot, 27 symbols, Score >= 3.80)** | **369** | **+21.42%** | **39.3%** | **1.23** | **7.06%** |

- **Avg win / Avg loss:** `+$783.66` / `-$411.66` (median hold: `20.2h`)
- **Side balance:** Longs `+$3,989.09` (193 trades), Shorts `+$17,428.63` (176 trades)
- **Overnight edge:** `TAKE_PROFIT_GAP` (`+$35,256.05`) vs. `STOP_LOSS_GAP` (`-$26,668.36`) = **`+$8,587.69` net**
- **Breadth:** 22 of 27 symbols finished positive.

---

## Repository Structure

```text
alpaca-bot/
├── alpaca_paper_bot.py   # Live 24/7 paper-trading bot (v3.0-Render) + HTTP health server
├── backtester.py         # Historical 15m backtester benchmarking v2.9 & v3.0 variants
├── requirements.txt      # Dependencies (alpaca-py, pandas, python-dotenv)
└── README.md
```

---

## Local Setup

1. **Install dependencies**
   ```bash
   pip install alpaca-py pandas python-dotenv
   ```

2. **Create a `.env` file** (keep `.env` in `.gitignore` — never commit keys to GitHub)
   ```env
   ALPACA_API_KEY=your_paper_api_key
   ALPACA_SECRET_KEY=your_paper_secret_key
   ```

3. **Run the bot locally (optional)**
   ```bash
   python alpaca_paper_bot.py
   ```

---

## Running the Backtester

`backtester.py` downloads 15-minute regular-hours IEX bars for the 27-stock universe, caches them locally to `backtest_bars_cache.pkl`, benchmarks `v2.9 Baseline` against 7 `v3.0` candidate variants with `H1/H2` split-half checks, and exports the top variant's trade log to `backtest_trades.csv`.

```bash
# Default: 180 calendar days (reuses local cache if present)
python backtester.py

# Force a fresh bar download from Alpaca
python backtester.py --days 180 --refresh

# Test harsher spread/slippage (in basis points; default is 2.0)
python backtester.py --slippage 3.0

# Run a shorter 90-day lookback
python backtester.py --days 90
```

> You do **not** need to commit `backtest_bars_cache.pkl` or `backtest_trades.csv` to Render.

---

## Render Free Tier Deployment

The bot runs a lightweight HTTP health endpoint on `$PORT` so Render Free Tier can keep it alive continuously with external pings.

1. **Connect GitHub repo** (`sandhu-yuvraj/alpaca-bot`) in Render as a new **Web Service** (Python runtime).
2. **Build & Start commands**
   - Build Command: `pip install -r requirements.txt`
   - Start Command: `python alpaca_paper_bot.py`
3. **Environment Variables** (set in Render Dashboard → *Environment*)
   - `ALPACA_API_KEY` — your Alpaca paper API key
   - `ALPACA_SECRET_KEY` — your Alpaca paper secret key
4. **Keep-Alive Pings**
   - Point a free monitor such as [cron-job.org](https://www.google.com/search?q=https%3A%2F%2Fcron-job.org) at your Render service URL every **5–10 minutes** so the free instance doesn't spin down.
   - Note: Render ignores GitHub auto-deploy webhooks while a service is suspended; resume it and trigger **Manual Deploy → Deploy latest commit** if needed.

---

## Key Safety & Configuration Defaults

| Parameter | Value | Purpose |
| :--- | :--- | :--- |
| `paper` | `True` | Hardcoded paper-trading mode |
| `CLOSE_ALL_ON_START` | `False` | Preserves existing positions across restarts |
| `MAX_OPEN_POSITIONS` | `3` | Concentrated top-3 slots (~32.7% equity each) |
| `EQUITY_EXIT_TARGET` | `200000.0` | Automated account profit-target stop |
| `STOCK_INSTANT_PROFIT_PCT` | `0.0200` | `+2.00%` resting GTC limit take-profit |
| `STOCK_STOP_LOSS_PCT` | `0.0100` | `-1.00%` real-time stop-loss |
| `MIN_SIGNAL_SCORE` | `3.80` | Minimum 5-factor entry conviction |
| `MIN_RELATIVE_VOLUME` | `0.50` | Minimum 20-bar relative volume |
| `ROTATION_MIN_CANDIDATE_SCORE` | `4.60` | Minimum score to rotate out an active slot |
