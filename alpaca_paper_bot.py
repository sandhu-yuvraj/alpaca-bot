"""
Autonomous Alpaca Paper Trading Bot (v20-Render — Automated 4-Phase Rotation | GTC Limits)
- Strictly PAPER trading only (paper=True hardcoded).
- Keeps existing open positions across restarts (CLOSE_ALL_ON_START = False).
- 4 total equal slots (~24.5% of equity each), market entries, resting GTC LIMIT exits, no SL.
- Automated 4-phase schedule using Alpaca's live market clock (handles DST & holidays):
    1. CRYPTO_4         (Market closed, >2h to open): All 4 slots trade crypto.
    2. PRE_OPEN_DRAIN   (Last 2h before US open):    No new crypto; exits stay vacant for US stocks.
    3. US_STOCKS_4      (US market open, >30m left): Immediately sell any leftover crypto ONLY if
                                                     loss < $10,000; all 4 slots trade US stocks.
    4. PRE_CLOSE_ROTATE (Last 30m before US close):  No new US stocks; vacated slots fill with crypto.
       (Final 60s before close / after close: immediately close any leftover US stock ONLY if loss < $5,000.)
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
from alpaca.data.historical import CryptoHistoricalDataClient, StockHistoricalDataClient
from alpaca.data.live.crypto import CryptoDataStream
from alpaca.data.live.stock import StockDataStream
from alpaca.data.requests import CryptoBarsRequest, StockBarsRequest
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
    "UUP",
    "FXE",
    "FXY",
]
CRYPTO_SYMBOLS = [
    "BTC/USD",
    "SOL/USD",
    "ETH/USD",
    "DOGE/USD",
    "XRP/USD",
    "AVAX/USD",
]

MAX_OPEN_POSITIONS = 4  # 4 total equal slots (~24.5% of equity each)
EQUITY_USAGE_PCT = 0.98
EQUITY_EXIT_TARGET = 200000.0

# Resting GTC LIMIT exit profit targets above avg_entry (no ongoing stop-loss)
STOCK_INSTANT_PROFIT_PCT = 0.0005  # +0.05% limit sell/cover on US stocks ($0 fee)
CRYPTO_INSTANT_PROFIT_PCT = (
    0.0055  # +0.55% limit sell on crypto (maker exit, no spread hit)
)

# Phase rotation windows & max acceptable loss caps for forced transition closes
PRE_OPEN_DRAIN_MINUTES = 120  # Stop new crypto 2 hours before US open
PRE_CLOSE_ROTATE_MINUTES = (
    30  # Stop new US stocks & rotate into crypto 30m before US close
)
FINAL_STOCK_FLUSH_SECONDS = 60  # Attempt closing leftover stocks in final 60s before close (while book is liquid)
MAX_CRYPTO_OPEN_LOSS_USD = (
    10000.0  # Sell leftover crypto at US open ONLY if loss < $10,000
)
MAX_STOCK_CLOSE_PROFIT_SHARE = (
    0.5  # Sell leftover US stock at close ONLY if loss < 0.5 * daily net profit
)

COOLDOWN_SECONDS = 30  # Brief 30s cooldown per symbol after closing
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
crypto_data_client = CryptoHistoricalDataClient()

_closes_cache: dict[str, list[float]] = {}
_live_prices: dict[str, float] = {}  # Updated instantly by WebSockets (lock-free)
_last_checked_price: dict[str, float] = {}
_last_trade_time: dict[str, datetime] = {}
_positions_map: dict[str, dict] = {}
_pending_entry_syms: set[str] = set()  # Open orders NOT yet filled as positions
_exit_order_syms: set[str] = (
    set()
)  # Held positions that already have a resting limit exit
_held_skip_flush: set[str] = (
    set()
)  # Symbols skipped because loss >= cap (avoid warning spam)
_flush_retry_after: dict[
    str, float
] = {}  # Backoff timer if a close request fails (e.g. after-hours)

_account_equity: float = 0.0
_account_cash: float = 0.0
_account_bp: float = 0.0
_daily_net_profit: float = 0.0
_market_open: bool = False
_current_phase: str = "STARTING"
_secs_to_open: float = 999999.0
_secs_to_close: float = 999999.0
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


def determine_phase(is_open: bool, secs_to_open: float, secs_to_close: float) -> str:
    if is_open:
        if 0 <= secs_to_close <= PRE_CLOSE_ROTATE_MINUTES * 60:
            return "PRE_CLOSE_ROTATE"
        return "US_STOCKS_4"
    if 0 <= secs_to_open <= PRE_OPEN_DRAIN_MINUTES * 60:
        return "PRE_OPEN_DRAIN"
    return "CRYPTO_4"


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


def seed_historical_closes() -> None:
    end = datetime.now(timezone.utc)

    # US Stocks: 15-minute bars (last 5 days)
    if STOCK_SYMBOLS:
        try:
            req = StockBarsRequest(
                symbol_or_symbols=STOCK_SYMBOLS,
                timeframe=TimeFrame(15, TimeFrameUnit.Minute),
                start=end - timedelta(days=5),
                end=end,
                feed=DataFeed.IEX,
            )
            raw = stock_data_client.get_stock_bars(req).df
            if (
                raw is not None
                and not raw.empty
                and isinstance(raw.index, pd.MultiIndex)
            ):
                for sym in raw.index.get_level_values(0).unique():
                    closes = (
                        raw.xs(sym, level=0)
                        .sort_index()["close"]
                        .astype(float)
                        .tolist()
                    )
                    if closes:
                        _closes_cache[sym] = closes[-60:]
                        _live_prices.setdefault(sym, closes[-1])
        except Exception as exc:
            print(f"  [WARN] Stock seed failed: {exc}", flush=True)

    # Crypto: 5-minute bars (last 2 days)
    for sym in CRYPTO_SYMBOLS:
        try:
            req = CryptoBarsRequest(
                symbol_or_symbols=sym,
                timeframe=TimeFrame(5, TimeFrameUnit.Minute),
                start=end - timedelta(days=2),
                end=end,
            )
            raw = crypto_data_client.get_crypto_bars(req).df
            if raw is not None and not raw.empty:
                df = (
                    raw.xs(sym, level=0)
                    if isinstance(raw.index, pd.MultiIndex)
                    else raw
                )
                closes = df.sort_index()["close"].astype(float).tolist()
                if closes:
                    _closes_cache[sym] = closes[-60:]
                    _live_prices.setdefault(sym, closes[-1])
        except Exception as exc:
            print(f"  [WARN] Crypto seed failed for {sym}: {exc}", flush=True)


def force_close_with_loss_cap(
    norm: str, held: dict, open_orders: list, max_loss_usd: float, reason: str
) -> None:
    """Cancel resting GTC orders and immediately close position ONLY if unrealized loss < max_loss_usd."""
    now_ts = time.time()
    if now_ts < _flush_retry_after.get(norm, 0.0):
        return

    pl_usd = held["unrealized_pl"]  # negative when losing
    loss_usd = max(0.0, -pl_usd)

    if loss_usd >= max_loss_usd:
        if norm not in _held_skip_flush:
            print(
                f"  KEPT {held['symbol']} ({reason}): loss ${loss_usd:,.2f} >= ${max_loss_usd:,.2f} cap.",
                flush=True,
            )
            _held_skip_flush.add(norm)
        return

    _held_skip_flush.discard(norm)
    if DRY_RUN:
        print(
            f"  [DRY_RUN] {reason}: would close {held['symbol']} (PnL=${pl_usd:+,.2f})",
            flush=True,
        )
        return

    # Cancel resting GTC limit exit order(s) for this symbol so qty is unlocked
    cancelled = 0
    for o in open_orders:
        if normalize_symbol(o.symbol) == norm:
            try:
                trading_client.cancel_order_by_id(o.id)
                cancelled += 1
            except Exception as exc:
                print(f"  [WARN] Cancel order for {o.symbol} failed: {exc}", flush=True)
    if cancelled:
        time.sleep(1.5)

    try:
        trading_client.close_position(held["symbol"])
        print(f"  {reason}: CLOSED {held['symbol']} (PnL=${pl_usd:+,.2f})", flush=True)
        log_trade(
            reason,
            held["symbol"],
            held["qty"],
            held["current_price"],
            f"pl_usd={pl_usd:.2f}",
        )
        _exit_order_syms.discard(norm)
        _positions_map.pop(norm, None)
        _last_trade_time[norm] = datetime.now(timezone.utc)
    except Exception as exc:
        print(f"  [WARN] {reason} close {held['symbol']} failed: {exc}", flush=True)
        _flush_retry_after[norm] = now_ts + 60.0


def handle_phase_flushes(open_orders: list) -> None:
    """Enforce transition flushes when US market opens (crypto) or closes (stocks)."""
    # Rule 3: US market open -> immediately sell any leftover crypto ONLY if loss < $10,000
    if _market_open:
        for norm, held in list(_positions_map.items()):
            if held["is_crypto"]:
                force_close_with_loss_cap(
                    norm,
                    held,
                    open_orders,
                    MAX_CRYPTO_OPEN_LOSS_USD,
                    "OPEN_CRYPTO_FLUSH",
                )

    # Rule 4b: Final 60s before US close OR after US close -> sell leftover US stocks ONLY if loss < 0.5 * daily net profit
    if (not _market_open) or (0 <= _secs_to_close <= FINAL_STOCK_FLUSH_SECONDS):
        max_stock_loss = max(0.0, MAX_STOCK_CLOSE_PROFIT_SHARE * _daily_net_profit)
        for norm, held in list(_positions_map.items()):
            if not held["is_crypto"]:
                force_close_with_loss_cap(
                    norm, held, open_orders, max_stock_loss, "CLOSE_STOCK_FLUSH"
                )


def ensure_limit_exit_orders() -> None:
    """Place a resting server-side GTC LIMIT SELL (or BUY-to-cover) order for every open position missing one."""
    for norm, held in _positions_map.items():
        if norm in _exit_order_syms:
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
        pct = CRYPTO_INSTANT_PROFIT_PCT if is_crypto else STOCK_INSTANT_PROFIT_PCT
        raw_target = entry * (1.0 - pct) if is_short else entry * (1.0 + pct)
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
            print(
                f"  {verb} SET: {qty:.5f} {order_sym} @ ${limit_px} (+{pct * 100:.2f}%)",
                flush=True,
            )
            log_trade(
                verb, order_sym, qty, limit_px, f"entry={entry:.5f} target_pct={pct}"
            )
        except Exception as exc:
            print(f"  [WARN] {verb} failed for {order_sym}: {exc}", flush=True)


def sync_account_state(print_status: bool = False) -> bool:
    global _account_equity, _account_cash, _account_bp, _daily_net_profit, _market_open
    global _current_phase, _secs_to_open, _secs_to_close
    global _positions_map, _pending_entry_syms, _exit_order_syms, _latest_status
    try:
        account = trading_client.get_account()
        _account_equity = float(account.equity)
        _account_cash = float(account.cash)
        _account_bp = float(account.buying_power)
        _daily_net_profit = _account_equity - float(account.last_equity)

        clock = trading_client.get_clock()
        _market_open = bool(clock.is_open)
        now_utc = clock.timestamp
        _secs_to_open = (clock.next_open - now_utc).total_seconds()
        _secs_to_close = (clock.next_close - now_utc).total_seconds()

        prev_phase = _current_phase
        _current_phase = determine_phase(_market_open, _secs_to_open, _secs_to_close)
        if prev_phase != _current_phase and prev_phase != "STARTING":
            _held_skip_flush.clear()
            print(f"  PHASE SWITCH: {prev_phase} -> {_current_phase}", flush=True)

        positions = trading_client.get_all_positions()
        open_orders = trading_client.get_orders(
            GetOrdersRequest(status=QueryOrderStatus.OPEN)
        )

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

        for closed_norm in prev_held - set(new_map.keys()):
            closed_sym = _positions_map[closed_norm]["symbol"]
            print(f"  FILLED EXIT: {closed_sym} limit order executed.", flush=True)
            log_trade(
                "LIMIT_EXIT_FILLED",
                closed_sym,
                _positions_map[closed_norm]["qty"],
                0.0,
                "",
            )
            _last_trade_time[closed_norm] = datetime.now(timezone.utc)
            _held_skip_flush.discard(closed_norm)

        _positions_map = new_map
        open_order_syms = {normalize_symbol(o.symbol) for o in open_orders}
        _exit_order_syms = open_order_syms & set(_positions_map.keys())
        _pending_entry_syms = open_order_syms - set(_positions_map.keys())

        # Execute any transition closes first, then protect remaining positions with GTC limits
        handle_phase_flushes(open_orders)
        ensure_limit_exit_orders()

        now_str = datetime.now(timezone.utc).strftime("%H:%M:%S UTC")
        pnl = _account_equity - 100000.0
        sign = "+" if pnl >= 0 else ""
        held_str = ", ".join(p["symbol"] for p in _positions_map.values()) or "None"
        crypto_cnt = sum(1 for p in _positions_map.values() if p["is_crypto"])
        stock_cnt = len(_positions_map) - crypto_cnt
        _latest_status = (
            f"[{now_str}] Phase={_current_phase} | Equity=${_account_equity:,.2f} | PnL={sign}${pnl:,.2f} | "
            f"Open={len(_positions_map)} ({crypto_cnt}C/{stock_cnt}S: {held_str}) | LimitExits={len(_exit_order_syms)}"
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


def evaluate_tick_signal(
    closes: list[float], live_price: float, is_crypto: bool
) -> str | None:
    if len(closes) < 25:
        return None
    series = pd.Series(closes + [live_price], dtype=float)
    ema9 = series.ewm(span=9, adjust=False).mean()
    ema21 = series.ewm(span=21, adjust=False).mean()

    delta = series.diff()
    gain = delta.clip(lower=0).rolling(window=14).mean()
    loss = (-delta.clip(upper=0)).rolling(window=14).mean()
    rs = gain / loss.replace(0, float("nan"))
    rsi_val = (100.0 - (100.0 / (1.0 + rs))).iloc[-1]
    rsi = float(rsi_val) if pd.notna(rsi_val) else 50.0

    e9_prev, e9_curr = float(ema9.iloc[-2]), float(ema9.iloc[-1])
    e21_prev, e21_curr = float(ema21.iloc[-2]), float(ema21.iloc[-1])

    if is_crypto:
        if (e9_prev <= e21_prev) and (e9_curr > e21_curr) and (rsi <= 72.0):
            return "BUY"
        if (e9_curr > e21_curr) and (live_price >= e9_curr) and (40.0 <= rsi <= 72.0):
            return "BUY"
        if (rsi <= 35.0) and (live_price > closes[-1]):
            return "BUY"
        return None

    if ((e9_prev <= e21_prev) and (e9_curr > e21_curr) and (45.0 <= rsi <= 68.0)) or (
        (e9_curr > e21_curr) and (live_price > e9_curr) and (50.0 <= rsi <= 65.0)
    ):
        return "BUY"

    if ((e9_prev >= e21_prev) and (e9_curr < e21_curr) and (32.0 <= rsi <= 55.0)) or (
        (e9_curr < e21_curr) and (live_price < e9_curr) and (35.0 <= rsi <= 50.0)
    ):
        return "SELL"
    return None


def compute_equal_slot_dollars(is_short: bool) -> float:
    target_slot = (_account_equity * EQUITY_USAGE_PCT) / MAX_OPEN_POSITIONS
    available = (_account_bp * 0.98) if is_short else (_account_cash * 0.98)
    return min(target_slot, available)


def process_changed_prices() -> None:
    global _account_cash, _account_bp
    snapshot = dict(_live_prices)

    # Phase decides which asset class is allowed to OPEN new positions right now
    allow_crypto_entries = _current_phase in ("CRYPTO_4", "PRE_CLOSE_ROTATE")
    allow_stock_entries = (_current_phase == "US_STOCKS_4") and _market_open
    if not allow_crypto_entries and not allow_stock_entries:
        return

    ordered_symbols = sorted(
        snapshot.keys(), key=lambda s: (0 if s == "BTC/USD" else 1, s)
    )

    for symbol in ordered_symbols:
        price = snapshot[symbol]
        if _last_checked_price.get(symbol) == price:
            continue
        _last_checked_price[symbol] = price

        is_crypto = "/" in symbol
        if is_crypto and not allow_crypto_entries:
            continue
        if not is_crypto and not allow_stock_entries:
            continue

        norm = normalize_symbol(symbol)
        if norm in _positions_map or norm in _pending_entry_syms or in_cooldown(norm):
            continue
        if len(_positions_map) + len(_pending_entry_syms) >= MAX_OPEN_POSITIONS:
            continue

        closes = _closes_cache.get(symbol)
        if not closes:
            continue

        signal_dir = evaluate_tick_signal(closes, price, is_crypto=is_crypto)
        if signal_dir is None:
            continue

        if is_crypto:
            dollars = round(compute_equal_slot_dollars(is_short=False), 2)
            if dollars < 100.0:
                continue
            est_qty = dollars / price
            print(f"  BOUGHT {est_qty:.5f} {symbol} (${dollars:,.2f})", flush=True)
            log_trade(
                "CRYPTO_BUY",
                symbol,
                est_qty,
                price,
                f"phase={_current_phase} notional={dollars}",
            )
            _pending_entry_syms.add(norm)
            _last_trade_time[norm] = datetime.now(timezone.utc)
            _account_cash = max(0.0, _account_cash - dollars)
            if not DRY_RUN:
                try:
                    trading_client.submit_order(
                        order_data=MarketOrderRequest(
                            symbol=symbol,
                            notional=dollars,
                            side=OrderSide.BUY,
                            time_in_force=TimeInForce.GTC,
                        )
                    )
                except Exception as exc:
                    print(f"  [WARN] Buy {symbol} failed: {exc}", flush=True)
                    _pending_entry_syms.discard(norm)
        else:
            is_short = signal_dir == "SELL"
            dollars = compute_equal_slot_dollars(is_short=is_short)
            qty = int(dollars // price)
            if qty < 1:
                continue
            spent = qty * price
            side = OrderSide.SELL if is_short else OrderSide.BUY
            verb = "SHORTED" if is_short else "BOUGHT"
            print(f"  {verb} {qty} {symbol} (${spent:,.2f})", flush=True)
            log_trade(
                f"STOCK_{verb}",
                symbol,
                qty,
                price,
                f"phase={_current_phase} notional={spent:.2f}",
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


def start_stock_stream() -> None:
    try:
        stream = StockDataStream(API_KEY, SECRET_KEY, feed=DataFeed.IEX)

        async def on_stock_trade(data):
            _live_prices[data.symbol] = float(data.price)

        stream.subscribe_trades(on_stock_trade, *STOCK_SYMBOLS)
        stream.run()
    except Exception as exc:
        print(f"  [WARN] Stock stream error: {exc}", flush=True)


def start_crypto_stream() -> None:
    try:
        stream = CryptoDataStream(API_KEY, SECRET_KEY)

        async def on_crypto_trade(data):
            _live_prices[data.symbol] = float(data.price)

        async def on_crypto_quote(data):
            bid = float(data.bid_price or 0.0)
            ask = float(data.ask_price or 0.0)
            if bid > 0 and ask > 0:
                _live_prices[data.symbol] = (bid + ask) / 2.0
            elif ask > 0:
                _live_prices[data.symbol] = ask

        stream.subscribe_trades(on_crypto_trade, *CRYPTO_SYMBOLS)
        stream.subscribe_quotes(on_crypto_quote, *CRYPTO_SYMBOLS)
        stream.run()
    except Exception as exc:
        print(f"  [WARN] Crypto stream error: {exc}", flush=True)


if __name__ == "__main__":
    print(
        "Starting Alpaca Paper Bot v20-Render (4-Phase Rotation | GTC Limits)...",
        flush=True,
    )
    threading.Thread(target=start_health_server, daemon=True).start()

    if CLOSE_ALL_ON_START:
        close_all_existing_positions()
    seed_historical_closes()
    sync_account_state(print_status=True)

    if STOCK_SYMBOLS:
        threading.Thread(target=start_stock_stream, daemon=True).start()
    if CRYPTO_SYMBOLS:
        threading.Thread(target=start_crypto_stream, daemon=True).start()

    last_sync = time.time()
    last_print = time.time()
    last_bars = time.time()

    while True:
        time.sleep(0.25)
        process_changed_prices()

        now = time.time()
        if now - last_bars >= 300:
            seed_historical_closes()
            last_bars = now
        if now - last_sync >= 3:
            should_print = now - last_print >= STATUS_PRINT_SECONDS
            if not sync_account_state(print_status=should_print):
                break
            last_sync = now
            if should_print:
                last_print = now
