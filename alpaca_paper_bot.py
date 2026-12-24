"""
Autonomous Alpaca Paper Trading Bot (v3.0-Render — Backtested 3-Slot High-Conviction Swing +2.00% TP / -1.00% SL | 27 Liquid US Stocks)
- Strictly PAPER trading only (paper=True hardcoded).
- NO crypto trading (zero new crypto entries; one-time flush of legacy crypto at US open if loss < $10,000).
- Keeps existing open positions across restarts (CLOSE_ALL_ON_START = False) and RETAINS ALL
  open US stock positions overnight (no pre-close drain, no end-of-day forced sells).
- 3 concentrated US stock/ETF slots (~32.7% of equity each), Long & Short, scored & ranked across 27 liquid US symbols (dropped sparse-IEX currency ETFs UUP/FXE/FXY)
  by 5 factors (EMA trend/ATR, crossover, RVOL, RSI, VWAP).
- Backtested 2:1 Swing Exits: Resting server-side GTC LIMIT take-profit at +2.00% ($0 commission)
  paired with real-time -1.00% stop-loss (2.0:1 reward-to-risk; 33.3% breakeven win rate).
- Race-Free Close Lock: Polls Alpaca until canceled GTC orders fully unlock `held_for_orders` before
  submitting market close, and locks the symbol for 15s post-close to prevent double-print/re-order races.
- Anti-Churn Smart Slot Rotation: Swaps 1 weak/faded holding only when a top setup scores >= 4.60
  and beats it by >= 1.50 (after 15m hold, max 1 swap per 15m).
- Inline (+/-) P&L brackets on FILLED EXIT, STOP_LOSS_HIT, and ROTATE_OUT.
- Built-in lightweight HTTP health server on $PORT for Render Free Tier + cron-job.org.
"""

import csv
import http.server
import os
import signal
import threading
import time
from datetime import datetime, timedelta, timezone

import pandas as pd
from dotenv import load_dotenv
from alpaca.data.enums import DataFeed
from alpaca.data.historical import StockHistoricalDataClient
from alpaca.data.live.stock import StockDataStream
from alpaca.data.requests import StockBarsRequest
from alpaca.data.timeframe import TimeFrame, TimeFrameUnit
from alpaca.trading.client import TradingClient
from alpaca.trading.enums import OrderSide, QueryOrderStatus, TimeInForce
from alpaca.trading.requests import (
    GetOrdersRequest,
    LimitOrderRequest,
    MarketOrderRequest,
)

# ==============================================================================
# CONFIGURATION
# ==============================================================================
DRY_RUN = False
CLOSE_ALL_ON_START = False  # Keeps open positions across restarts

STOCK_SYMBOLS = [
    "NVDA",
    "AAPL",
    "MSFT",
    "AMZN",
    "GOOGL",
    "META",
    "TSLA",
    "AMD",
    "AVGO",
    "NFLX",
    "PLTR",
    "COIN",
    "MSTR",
    "SOFI",
    "UBER",
    "JPM",
    "BAC",
    "V",
    "WMT",
    "COST",
    "LLY",
    "XOM",
    "SPY",
    "QQQ",
    "IWM",
    "SMH",
    "GLD",
]

MAX_OPEN_POSITIONS = (
    3  # 3 concentrated US stock slots (~32.7% each; 6m backtest: +21.42%, PF 1.23)
)
EQUITY_USAGE_PCT = 0.98
EQUITY_EXIT_TARGET = 200000.0

# Backtested 2:1 Swing exits (6-month IEX backtest: +21.42%, 39.3% WR, PF 1.23, MaxDD 7.06%)
STOCK_INSTANT_PROFIT_PCT = (
    0.0200  # +2.00% resting GTC limit take-profit (~+$650 per $32.7k slot)
)
STOCK_STOP_LOSS_PCT = (
    0.0100  # -1.00% real-time stop-loss (~-$327 max risk per $32.7k slot)
)
LEGACY_CRYPTO_EXIT_PCT = (
    0.0055  # Only for any already-held legacy crypto before US open
)
MAX_LEGACY_CRYPTO_LOSS_USD = (
    10000.0  # Flush any legacy crypto at US open ONLY if loss < $10,000
)

# Scorer thresholds (ranks all 27 symbols descending, filters out dead chop)
MIN_SIGNAL_SCORE = 3.80
MIN_RELATIVE_VOLUME = 0.50

# Anti-Churn Smart Slot Rotation
ROTATION_MIN_CANDIDATE_SCORE = (
    4.60  # New stock must be ultra high-conviction (above 3.80 entry floor)
)
ROTATION_SCORE_MARGIN = 1.50  # Must beat weakest held slot by at least +1.50
ROTATION_MIN_HOLD_SECONDS = 900  # Don't rotate out a swing position opened <15m ago
ROTATION_COOLDOWN_SECONDS = 900  # At most 1 rotation swap every 15 minutes

COOLDOWN_SECONDS = 20  # Brief 20s cooldown per symbol after closing
STATUS_PRINT_SECONDS = 120  # Print Equity/PnL every 2 minutes
LOG_FILE = "bot_trades.csv"

# ==============================================================================
# CLIENTS & STATE
# ==============================================================================
load_dotenv()
API_KEY = os.getenv("ALPACA_API_KEY")
SECRET_KEY = os.getenv("ALPACA_SECRET_KEY")
if not API_KEY or not SECRET_KEY:
    raise RuntimeError(
        "Missing ALPACA_API_KEY or ALPACA_SECRET_KEY environment variables"
    )

trading_client = TradingClient(API_KEY, SECRET_KEY, paper=True)
stock_data_client = StockHistoricalDataClient(API_KEY, SECRET_KEY)

_bars_cache: dict[str, pd.DataFrame] = {}  # 15m OHLCV bars per symbol
_live_prices: dict[str, float] = {}  # Updated instantly by stock WebSocket (lock-free)
_last_trade_time: dict[str, datetime] = {}
_position_opened_at: dict[str, float] = {}  # Track hold duration for rotation guard
_positions_map: dict[str, dict] = {}
_pending_entry_syms: set[str] = set()  # Open orders NOT yet filled as positions
_exit_order_syms: set[str] = (
    set()
)  # Held positions that already have a resting limit exit
_held_skip_flush: set[str] = set()  # Legacy crypto skipped because loss >= cap
_closing_until: dict[
    str, float
] = {}  # Lock preventing limit re-placement & SL double-fires
_last_rotation_ts: float = 0.0

_account_equity: float = 0.0
_account_cash: float = 0.0
_account_bp: float = 0.0
_market_open: bool = False
_current_phase: str = "STARTING"
_latest_status: str = "Starting..."


def _handle_sigint(signum, frame):
    print("\nBot stopped by user.", flush=True)
    os._exit(0)


signal.signal(signal.SIGINT, _handle_sigint)


# Lightweight HTTP server required by Render Free Tier Web Services
class _HealthHandler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        body = f"OK | {_latest_status}\n".encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format, *args):
        return


def start_health_server() -> None:
    port = int(os.getenv("PORT", "10000"))
    server = http.server.ThreadingHTTPServer(("0.0.0.0", port), _HealthHandler)
    print(f"Health server listening on port {port}", flush=True)
    server.serve_forever()


def normalize_symbol(sym: str) -> str:
    return sym.replace("/", "").upper()


def fmt_pl(pl_usd: float) -> str:
    return f"+${pl_usd:,.2f}" if pl_usd >= 0 else f"-${abs(pl_usd):,.2f}"


def is_closing_locked(norm: str) -> bool:
    return time.time() < _closing_until.get(norm, 0.0)


def get_closed_exit_price(symbol: str, fallback_px: float) -> float:
    """Fetch the actual filled_avg_price of the most recent closed order for accurate FILLED EXIT P&L."""
    try:
        recent = trading_client.get_orders(
            GetOrdersRequest(status=QueryOrderStatus.CLOSED, symbols=[symbol], limit=5)
        )
        for o in recent:
            if getattr(o, "filled_avg_price", None):
                px = float(o.filled_avg_price)
                if px > 0:
                    return px
    except Exception:
        pass
    return fallback_px


def format_limit_price(price: float, is_crypto: bool) -> float:
    if not is_crypto:
        return round(price, 2)
    if price >= 100.0:
        return round(price, 2)
    if price >= 10.0:
        return round(price, 3)
    if price >= 1.0:
        return round(price, 4)
    return round(price, 5)


def to_crypto_order_symbol(sym: str) -> str:
    if "/" in sym:
        return sym
    for quote in ("USDC", "USDT", "USD", "BTC"):
        if sym.endswith(quote) and len(sym) > len(quote):
            return f"{sym[: -len(quote)]}/{quote}"
    return sym


def log_trade(
    action: str, symbol: str, qty: float, price: float, note: str = ""
) -> None:
    file_exists = os.path.isfile(LOG_FILE)
    with open(LOG_FILE, "a", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        if not file_exists:
            writer.writerow(
                ["timestamp_utc", "mode", "action", "symbol", "qty", "price", "note"]
            )
        writer.writerow(
            [
                datetime.now(timezone.utc).isoformat(timespec="seconds"),
                "DRY_RUN" if DRY_RUN else "PAPER",
                action,
                symbol,
                round(qty, 6),
                round(price, 5),
                note,
            ]
        )


def in_cooldown(norm_sym: str) -> bool:
    last_dt = _last_trade_time.get(norm_sym)
    return last_dt is not None and (datetime.now(timezone.utc) - last_dt) < timedelta(
        seconds=COOLDOWN_SECONDS
    )


def close_all_existing_positions() -> None:
    if DRY_RUN:
        print("  [DRY_RUN] Skipping close_all_positions.", flush=True)
        return
    try:
        positions = trading_client.get_all_positions()
        open_orders = trading_client.get_orders(
            GetOrdersRequest(status=QueryOrderStatus.OPEN)
        )
        if positions or open_orders:
            trading_client.close_all_positions(cancel_orders=True)
            print(
                f"  CLOSED ALL: {len(positions)} position(s), {len(open_orders)} order(s) cancelled.",
                flush=True,
            )
            log_trade(
                "STARTUP_CLOSE_ALL",
                "ALL",
                len(positions),
                0.0,
                f"orders={len(open_orders)}",
            )
            time.sleep(2.5)
    except Exception as exc:
        print(f"  [WARN] Startup close_all failed: {exc}", flush=True)


def seed_historical_bars() -> None:
    end = datetime.now(timezone.utc)
    try:
        req = StockBarsRequest(
            symbol_or_symbols=STOCK_SYMBOLS,
            timeframe=TimeFrame(15, TimeFrameUnit.Minute),
            start=end - timedelta(days=5),
            end=end,
            feed=DataFeed.IEX,
        )
        raw = stock_data_client.get_stock_bars(req).df
        if raw is not None and not raw.empty and isinstance(raw.index, pd.MultiIndex):
            for sym in raw.index.get_level_values(0).unique():
                df = (
                    raw.xs(sym, level=0)
                    .sort_index()[["high", "low", "close", "volume"]]
                    .astype(float)
                )
                if not df.empty:
                    _bars_cache[sym] = df.tail(60)
                    _live_prices.setdefault(sym, float(df["close"].iloc[-1]))
    except Exception as exc:
        print(f"  [WARN] Stock seed failed: {exc}", flush=True)


def wait_until_orders_cleared(norm: str, timeout_s: float = 6.0) -> bool:
    """Poll Alpaca until all open orders for `norm` are canceled so `held_for_orders` drops to 0."""
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        try:
            open_orders = trading_client.get_orders(
                GetOrdersRequest(status=QueryOrderStatus.OPEN)
            )
            still_open = [o for o in open_orders if normalize_symbol(o.symbol) == norm]
            if not still_open:
                return True
        except Exception:
            pass
        time.sleep(0.4)
    return False


def cancel_orders_and_close_symbol(
    norm: str, held: dict, reason: str, trigger_price: float, extra_note: str = ""
) -> bool:
    """Lock symbol, cancel resting GTC orders, wait until unlocked, then close cleanly at market."""
    if is_closing_locked(norm):
        return False

    # Lock immediately so sync_account_state never re-places GTC limits or double-fires SL
    _closing_until[norm] = time.time() + 20.0

    entry = held["avg_entry"]
    qty = held["qty"]
    is_short = held["is_short"]
    est_pl = (
        (entry - trigger_price) * qty if is_short else (trigger_price - entry) * qty
    )

    if DRY_RUN:
        print(
            f"  [DRY_RUN] {reason}: would close {held['symbol']} @ ${trigger_price:.2f} ({fmt_pl(est_pl)})",
            flush=True,
        )
        return False

    try:
        open_orders = trading_client.get_orders(
            GetOrdersRequest(status=QueryOrderStatus.OPEN)
        )
        cancelled = 0
        for o in open_orders:
            if normalize_symbol(o.symbol) == norm:
                try:
                    trading_client.cancel_order_by_id(o.id)
                    cancelled += 1
                except Exception as exc:
                    print(
                        f"  [WARN] Cancel order for {o.symbol} failed: {exc}",
                        flush=True,
                    )

        if cancelled:
            wait_until_orders_cleared(norm, timeout_s=6.0)

        trading_client.close_position(held["symbol"])
        suffix = f" | {extra_note}" if extra_note else ""
        print(
            f"  {reason}: CLOSED {held['symbol']} @ ${trigger_price:.2f} ({fmt_pl(est_pl)}){suffix}",
            flush=True,
        )
        log_trade(
            reason,
            held["symbol"],
            qty,
            trigger_price,
            f"entry={entry:.4f} est_pl={est_pl:.2f} {extra_note}".strip(),
        )
        _exit_order_syms.discard(norm)
        _positions_map.pop(norm, None)
        _position_opened_at.pop(norm, None)
        _last_trade_time[norm] = datetime.now(timezone.utc)
        # Keep 15s post-close lock so settling partial fills never trigger a duplicate SL log
        _closing_until[norm] = time.time() + 15.0
        return True
    except Exception as exc:
        print(f"  [WARN] {reason} close {held['symbol']} failed: {exc}", flush=True)
        _closing_until[norm] = time.time() + 10.0
        return False


def check_stock_stop_losses() -> None:
    """Real-time -0.35% stop-loss monitor using live WebSocket + synced prices during market hours."""
    if not _market_open or STOCK_STOP_LOSS_PCT <= 0:
        return

    for norm, held in list(_positions_map.items()):
        if held["is_crypto"] or is_closing_locked(norm):
            continue
        entry = held["avg_entry"]
        if entry <= 0:
            continue

        live_px = _live_prices.get(held["symbol"], held["current_price"])
        if live_px <= 0:
            continue

        if held["is_short"]:
            stop_px = entry * (1.0 + STOCK_STOP_LOSS_PCT)
            breached = live_px >= stop_px
        else:
            stop_px = entry * (1.0 - STOCK_STOP_LOSS_PCT)
            breached = live_px <= stop_px

        if breached:
            cancel_orders_and_close_symbol(norm, held, "STOP_LOSS_HIT", live_px)


def flush_legacy_crypto() -> None:
    """One-time cleanup: when US market is open, close any legacy crypto ONLY if loss < $10,000."""
    if not _market_open:
        return
    for norm, held in list(_positions_map.items()):
        if not held["is_crypto"] or is_closing_locked(norm):
            continue

        pl_usd = held["unrealized_pl"]
        loss_usd = max(0.0, -pl_usd)
        if loss_usd >= MAX_LEGACY_CRYPTO_LOSS_USD:
            if norm not in _held_skip_flush:
                print(
                    f"  KEPT {held['symbol']} (LEGACY_CRYPTO): loss ${loss_usd:,.2f} >= ${MAX_LEGACY_CRYPTO_LOSS_USD:,.2f} cap.",
                    flush=True,
                )
                _held_skip_flush.add(norm)
            continue

        _held_skip_flush.discard(norm)
        cancel_orders_and_close_symbol(
            norm, held, "LEGACY_CRYPTO_FLUSH", held["current_price"]
        )


def ensure_limit_exit_orders() -> None:
    """Place a resting server-side GTC LIMIT SELL (or BUY-to-cover) order for every open position missing one."""
    for norm, held in _positions_map.items():
        if norm in _exit_order_syms or is_closing_locked(norm):
            continue
        qty = held["qty"]
        entry = held["avg_entry"]
        is_crypto = held["is_crypto"]
        is_short = held["is_short"]
        if qty <= 0 or entry <= 0:
            continue
        if not is_crypto and not _market_open:
            continue

        order_sym = (
            to_crypto_order_symbol(held["symbol"]) if is_crypto else held["symbol"]
        )
        pct = LEGACY_CRYPTO_EXIT_PCT if is_crypto else STOCK_INSTANT_PROFIT_PCT
        if is_short:
            raw_target = (
                min(entry * (1.0 - pct), entry - 0.01)
                if not is_crypto
                else entry * (1.0 - pct)
            )
        else:
            raw_target = (
                max(entry * (1.0 + pct), entry + 0.01)
                if not is_crypto
                else entry * (1.0 + pct)
            )
        limit_px = format_limit_price(raw_target, is_crypto=is_crypto)
        side = OrderSide.BUY if is_short else OrderSide.SELL
        verb = "LIMIT_COVER" if is_short else "LIMIT_SELL"

        if DRY_RUN:
            print(f"  [DRY_RUN] {verb} {qty:.5f} {order_sym} @ ${limit_px}", flush=True)
            _exit_order_syms.add(norm)
            continue

        try:
            trading_client.submit_order(
                order_data=LimitOrderRequest(
                    symbol=order_sym,
                    qty=qty,
                    side=side,
                    time_in_force=TimeInForce.GTC,
                    limit_price=limit_px,
                )
            )
            _exit_order_syms.add(norm)
            sl_note = (
                f" | SL -{STOCK_STOP_LOSS_PCT * 100:.2f}%" if not is_crypto else ""
            )
            print(
                f"  {verb} SET: {qty:.5f} {order_sym} @ ${limit_px} (+{pct * 100:.2f}%{sl_note})",
                flush=True,
            )
            log_trade(
                verb,
                order_sym,
                qty,
                limit_px,
                f"entry={entry:.5f} target_pct={pct} sl_pct={STOCK_STOP_LOSS_PCT}",
            )
        except Exception as exc:
            print(f"  [WARN] {verb} failed for {order_sym}: {exc}", flush=True)


def sync_account_state(print_status: bool = False) -> bool:
    global _account_equity, _account_cash, _account_bp, _market_open, _current_phase
    global _positions_map, _pending_entry_syms, _exit_order_syms, _latest_status
    try:
        account = trading_client.get_account()
        _account_equity = float(account.equity)
        _account_cash = float(account.cash)
        _account_bp = float(account.buying_power)

        clock = trading_client.get_clock()
        _market_open = bool(clock.is_open)

        prev_phase = _current_phase
        _current_phase = "US_STOCKS_OPEN" if _market_open else "MARKET_CLOSED"
        if prev_phase != _current_phase and prev_phase != "STARTING":
            _held_skip_flush.clear()
            print(f"  PHASE SWITCH: {prev_phase} -> {_current_phase}", flush=True)

        positions = trading_client.get_all_positions()
        open_orders = trading_client.get_orders(
            GetOrdersRequest(status=QueryOrderStatus.OPEN)
        )

        now_ts = time.time()
        prev_held = set(_positions_map.keys())
        new_map: dict[str, dict] = {}
        for p in positions:
            norm = normalize_symbol(p.symbol)
            qty_val = float(p.qty)
            new_map[norm] = {
                "symbol": p.symbol,
                "qty": abs(qty_val),
                "is_short": qty_val < 0,
                "avg_entry": float(p.avg_entry_price),
                "current_price": float(p.current_price or 0.0),
                "unrealized_pl": float(p.unrealized_pl or 0.0),
                "is_crypto": (str(p.asset_class).lower().endswith("crypto")),
            }
            if norm not in _position_opened_at:
                _position_opened_at[norm] = 0.0 if prev_phase == "STARTING" else now_ts

        for closed_norm in prev_held - set(new_map.keys()):
            prev_pos = _positions_map[closed_norm]
            closed_sym = prev_pos["symbol"]
            fallback_px = _live_prices.get(closed_sym, prev_pos["current_price"])
            exit_px = get_closed_exit_price(closed_sym, fallback_px)
            entry_px = prev_pos["avg_entry"]
            qty = prev_pos["qty"]
            realized_pl = (
                (entry_px - exit_px) * qty
                if prev_pos["is_short"]
                else (exit_px - entry_px) * qty
            )
            print(
                f"  FILLED EXIT: {closed_sym} closed @ ${exit_px:.2f} ({fmt_pl(realized_pl)})",
                flush=True,
            )
            log_trade(
                "EXIT_FILLED",
                closed_sym,
                qty,
                exit_px,
                f"entry={entry_px:.4f} pl_usd={realized_pl:.2f}",
            )
            _last_trade_time[closed_norm] = datetime.now(timezone.utc)
            _position_opened_at.pop(closed_norm, None)
            _held_skip_flush.discard(closed_norm)

        _positions_map = new_map
        open_order_syms = {normalize_symbol(o.symbol) for o in open_orders}
        _exit_order_syms = open_order_syms & set(_positions_map.keys())
        _pending_entry_syms = open_order_syms - set(_positions_map.keys())

        flush_legacy_crypto()
        check_stock_stop_losses()
        ensure_limit_exit_orders()

        now_str = datetime.now(timezone.utc).strftime("%H:%M:%S UTC")
        pnl = _account_equity - 100000.0
        sign = "+" if pnl >= 0 else ""
        held_str = ", ".join(p["symbol"] for p in _positions_map.values()) or "None"
        _latest_status = (
            f"[{now_str}] Phase={_current_phase} | Equity=${_account_equity:,.2f} | PnL={sign}${pnl:,.2f} | "
            f"Open={len(_positions_map)} ({held_str}) | LimitExits={len(_exit_order_syms)}"
        )

        if print_status:
            print(_latest_status, flush=True)

        if _account_equity >= EQUITY_EXIT_TARGET:
            print(
                f"  [TARGET HIT] Equity=${_account_equity:,.2f} >= ${EQUITY_EXIT_TARGET:,.2f}! Closing all.",
                flush=True,
            )
            log_trade(
                "FULL_EXIT_TARGET", "ALL", 0, _account_equity, "Equity target reached"
            )
            if not DRY_RUN:
                trading_client.close_all_positions(cancel_orders=True)
            return False
        return True
    except Exception as exc:
        print(f"  [WARN] Account sync error: {exc}", flush=True)
        return True


def score_stock_signal(
    df: pd.DataFrame, live_price: float
) -> tuple[str, float, float, float] | None:
    """
    5-factor stock scorer across all 30 US symbols:
      1. EMA(9) vs EMA(21) trend strength normalized by ATR(14)
      2. Fresh crossover bonus
      3. Relative Volume (RVOL vs 20-bar average)
      4. RSI(14) sweet-spot alignment
      5. Rolling 20-bar VWAP + EMA9 price alignment
    Returns (direction, score, rvol, rsi) or None if disqualified.
    """
    if len(df) < 25 or live_price <= 0:
        return None

    closes = pd.concat([df["close"], pd.Series([live_price])], ignore_index=True)
    ema9 = closes.ewm(span=9, adjust=False).mean()
    ema21 = closes.ewm(span=21, adjust=False).mean()

    delta = closes.diff()
    gain = delta.clip(lower=0).rolling(window=14).mean()
    loss = (-delta.clip(upper=0)).rolling(window=14).mean()
    rs = gain / loss.replace(0, float("nan"))
    rsi_val = (100.0 - (100.0 / (1.0 + rs))).iloc[-1]
    rsi = float(rsi_val) if pd.notna(rsi_val) else 50.0

    highs = df["high"]
    lows = df["low"]
    prev_close = df["close"].shift(1)
    tr = pd.concat(
        [(highs - lows), (highs - prev_close).abs(), (lows - prev_close).abs()], axis=1
    ).max(axis=1)
    atr_val = tr.rolling(window=14).mean().iloc[-1]
    atr = float(atr_val) if pd.notna(atr_val) and atr_val > 0 else (live_price * 0.005)

    vol_series = df["volume"].tail(20)
    avg_vol = float(vol_series.mean())
    latest_vol = float(vol_series.iloc[-1])
    rvol = (latest_vol / avg_vol) if avg_vol > 0 else 1.0
    if rvol < MIN_RELATIVE_VOLUME:
        return None

    recent = df.tail(20)
    typical = (recent["high"] + recent["low"] + recent["close"]) / 3.0
    vol_sum = float(recent["volume"].sum())
    vwap = (
        float((typical * recent["volume"]).sum() / vol_sum)
        if vol_sum > 0
        else live_price
    )

    e9_prev, e9_curr = float(ema9.iloc[-2]), float(ema9.iloc[-1])
    e21_prev, e21_curr = float(ema21.iloc[-2]), float(ema21.iloc[-1])

    direction = None
    fresh_cross = False

    if (e9_prev <= e21_prev) and (e9_curr > e21_curr) and (rsi <= 72.0):
        direction = "BUY"
        fresh_cross = True
    elif (e9_curr > e21_curr) and (42.0 <= rsi <= 70.0):
        direction = "BUY"
    elif (e9_prev >= e21_prev) and (e9_curr < e21_curr) and (rsi >= 28.0):
        direction = "SELL"
        fresh_cross = True
    elif (e9_curr < e21_curr) and (30.0 <= rsi <= 58.0):
        direction = "SELL"

    if direction is None:
        return None

    trend_score = min(2.0, abs(e9_curr - e21_curr) / atr)
    cross_bonus = 1.5 if fresh_cross else 0.0
    vol_score = min(1.5, max(0.0, rvol * 0.65))

    ideal_rsi = 56.0 if direction == "BUY" else 44.0
    rsi_score = max(0.0, 1.0 - abs(rsi - ideal_rsi) / 18.0)

    vwap_aligned = (live_price > vwap) if direction == "BUY" else (live_price < vwap)
    vwap_bonus = 0.6 if vwap_aligned else 0.0

    price_aligned = (
        (live_price > e9_curr) if direction == "BUY" else (live_price < e9_curr)
    )
    price_bonus = 0.4 if price_aligned else 0.0

    total_score = round(
        trend_score + cross_bonus + vol_score + rsi_score + vwap_bonus + price_bonus, 2
    )
    if total_score < MIN_SIGNAL_SCORE:
        return None
    return (direction, total_score, round(rvol, 2), round(rsi, 1))


def score_held_position(held: dict) -> float:
    """Return current signal score for a held US stock (0.0 if trend faded or flipped against us)."""
    sym = held["symbol"]
    df = _bars_cache.get(sym)
    live_px = _live_prices.get(sym, held["current_price"])
    if df is None or live_px <= 0:
        return 0.0
    scored = score_stock_signal(df, live_px)
    if scored is None:
        return 0.0
    direction, score, _, _ = scored
    expected_dir = "SELL" if held["is_short"] else "BUY"
    return score if direction == expected_dir else 0.0


def compute_equal_slot_dollars(is_short: bool) -> float:
    target_slot = (_account_equity * EQUITY_USAGE_PCT) / MAX_OPEN_POSITIONS
    available = (_account_bp * 0.98) if is_short else (_account_cash * 0.98)
    return min(target_slot, available)


def submit_stock_entry(
    symbol: str, direction: str, price: float, score: float, rvol: float, rsi: float
) -> None:
    global _account_cash, _account_bp
    norm = normalize_symbol(symbol)
    is_short = direction == "SELL"
    dollars = compute_equal_slot_dollars(is_short=is_short)
    qty = int(dollars // price)
    if qty < 1:
        return

    spent = qty * price
    side = OrderSide.SELL if is_short else OrderSide.BUY
    verb = "SHORTED" if is_short else "BOUGHT"
    print(
        f"  {verb} {qty} {symbol} (${spent:,.2f}) | Score={score:.2f} RVOL={rvol:.2f}x RSI={rsi:.1f}",
        flush=True,
    )
    log_trade(
        f"STOCK_{verb}",
        symbol,
        qty,
        price,
        f"score={score:.2f} rvol={rvol:.2f} rsi={rsi:.1f} notional={spent:.2f}",
    )
    _pending_entry_syms.add(norm)
    _last_trade_time[norm] = datetime.now(timezone.utc)
    if not is_short:
        _account_cash = max(0.0, _account_cash - spent)
    _account_bp = max(0.0, _account_bp - spent)
    if not DRY_RUN:
        try:
            trading_client.submit_order(
                order_data=MarketOrderRequest(
                    symbol=symbol,
                    qty=qty,
                    side=side,
                    time_in_force=TimeInForce.DAY,
                )
            )
        except Exception as exc:
            print(f"  [WARN] {verb} {symbol} failed: {exc}", flush=True)
            _pending_entry_syms.discard(norm)


def rank_and_enter_best_stocks() -> None:
    """
    Score all 30 US stocks, rank descending:
      - If slots are vacant, fill them with the highest-scoring setups.
      - If all 4 slots are full, rotate out 1 weak/faded holding when a much stronger stock appears.
    """
    global _last_rotation_ts
    if not _market_open:
        return

    snapshot = dict(_live_prices)
    candidates: list[tuple[float, str, str, float, float, float]] = []

    for symbol, price in snapshot.items():
        norm = normalize_symbol(symbol)
        if (
            norm in _positions_map
            or norm in _pending_entry_syms
            or in_cooldown(norm)
            or is_closing_locked(norm)
        ):
            continue
        df = _bars_cache.get(symbol)
        if df is None:
            continue

        scored = score_stock_signal(df, price)
        if scored is not None:
            direction, score, rvol, rsi = scored
            candidates.append((score, symbol, direction, price, rvol, rsi))

    if not candidates:
        return

    candidates.sort(key=lambda x: x[0], reverse=True)
    open_slots = MAX_OPEN_POSITIONS - (len(_positions_map) + len(_pending_entry_syms))

    # Case 1: Fill vacant slots immediately
    if open_slots > 0:
        for score, symbol, direction, price, rvol, rsi in candidates[:open_slots]:
            submit_stock_entry(symbol, direction, price, score, rvol, rsi)
        return

    # Case 2: All 4 slots full -> check if #1 candidate warrants rotating out 1 weak/faded holding
    now_ts = time.time()
    if _pending_entry_syms or (now_ts - _last_rotation_ts) < ROTATION_COOLDOWN_SECONDS:
        return

    best_score, best_sym, best_dir, best_px, best_rvol, best_rsi = candidates[0]
    if best_score < ROTATION_MIN_CANDIDATE_SCORE:
        return

    weakest = None  # (held_score, unrealized_pl, norm, held)
    for norm, held in _positions_map.items():
        if held["is_crypto"] or is_closing_locked(norm):
            continue
        opened_ts = _position_opened_at.get(norm, now_ts)
        if (now_ts - opened_ts) < ROTATION_MIN_HOLD_SECONDS:
            continue
        h_score = score_held_position(held)
        key = (h_score, held["unrealized_pl"], norm, held)
        if weakest is None or (h_score, held["unrealized_pl"]) < (
            weakest[0],
            weakest[1],
        ):
            weakest = key

    if weakest is None:
        return

    weak_score, _, weak_norm, weak_held = weakest
    if (best_score - weak_score) < ROTATION_SCORE_MARGIN:
        return

    weak_px = _live_prices.get(weak_held["symbol"], weak_held["current_price"])
    note = f"swap_to={best_sym}({best_score:.2f} vs {weak_score:.2f})"
    if cancel_orders_and_close_symbol(
        weak_norm, weak_held, "ROTATE_OUT", weak_px, extra_note=note
    ):
        _last_rotation_ts = now_ts
        time.sleep(2.0)
        sync_account_state(print_status=False)
        submit_stock_entry(best_sym, best_dir, best_px, best_score, best_rvol, best_rsi)


def start_stock_stream() -> None:
    try:
        stream = StockDataStream(API_KEY, SECRET_KEY, feed=DataFeed.IEX)

        async def on_stock_trade(data):
            _live_prices[data.symbol] = float(data.price)

        stream.subscribe_trades(on_stock_trade, *STOCK_SYMBOLS)
        stream.run()
    except Exception as exc:
        print(f"  [WARN] Stock stream error: {exc}", flush=True)


if __name__ == "__main__":
    print(
        "Starting Alpaca Paper Bot v3.0-Render (3-Slot Swing +2.00% TP / -1.00% SL | Score>=3.80 | 27 Symbols)...",
        flush=True,
    )
    threading.Thread(target=start_health_server, daemon=True).start()

    if CLOSE_ALL_ON_START:
        close_all_existing_positions()
    seed_historical_bars()
    sync_account_state(print_status=True)

    threading.Thread(target=start_stock_stream, daemon=True).start()

    last_sync = time.time()
    last_print = time.time()
    last_bars = time.time()
    last_scan = 0.0

    while True:
        time.sleep(0.25)
        now = time.time()

        # Real-time stop-loss check on live WebSocket prices every 0.25s
        check_stock_stop_losses()

        # Score & rank all 30 stocks once per second (fills vacant slots or rotates weak slot)
        if now - last_scan >= 1.0:
            rank_and_enter_best_stocks()
            last_scan = now

        if now - last_bars >= 300:
            seed_historical_bars()
            last_bars = now
        if now - last_sync >= 3:
            should_print = now - last_print >= STATUS_PRINT_SECONDS
            if not sync_account_state(print_status=should_print):
                break
            last_sync = now
            if should_print:
                last_print = now
