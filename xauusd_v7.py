#!/usr/bin/env python3
"""
XAUUSD V7.0 — Triple-Edge Portfolio Bot (V5.2 CATCH-UP EDITION)
================================================================
Signal-only bot — dirancang untuk GitHub Actions (tanpa VPS).

V5.2 vs V5.1:
  [+] CATCH-UP ENGINE: setiap run memproses SEMUA bar tertutup sejak
      watermark terakhir → tidak ada sinyal terlewat meski job delay 30+ menit.
  [+] WATERMARK persistence di SQLite (last_bar_{sym}_{tf}) — self-healing.
  [+] Per-bar news blackout (pakai bar_ts, bukan now) — akurat untuk historical.
  [+] Anti rate-limit: jitter backoff Yahoo + throttle Telegram 1 msg/detik.
  [+] Stale signal warning (>1 jam) pada pesan catch-up.
  [+] MAX_CATCHUP_BARS cap (safety, default 500 bar).
  [+] --once implies catch-up. --live-once untuk old single-bar behavior.
  [+] --reset-watermark flag terpisah dari --reset-strategy-cache.
  [+] All V5.1 forensik hardening tetap (validation gates, EUR basis 3%,
      breakout buffer, RANGE TP cap, close-guard, broker warning, dll).

Run:
    python3 xauusd_v7.py                    # continuous single-bar (VPS)
    python3 xauusd_v7.py --once             # single catch-up cycle (GH Actions)
    python3 xauusd_v7.py --live-once        # single cycle, single-bar
    python3 xauusd_v7.py --validate-only    # validate only, NO signals
    python3 xauusd_v7.py --force-revalidate
    python3 xauusd_v7.py --reset-strategy-cache
    python3 xauusd_v7.py --reset-watermark

Requirements: pip install requests pandas numpy matplotlib
"""

from __future__ import annotations
import html, json, logging, math, os, random, signal, sqlite3, sys, time, traceback
from dataclasses import dataclass, field
from datetime import datetime, timezone, timedelta
from decimal import Decimal, ROUND_DOWN, ROUND_HALF_UP
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import requests

EPS = 1e-10
STRATEGY_LOGIC_VERSION = "v5.2.0-catchup-edition"

GLOBAL_CONFIG: Dict[str, Any] = {
    "db_path": os.getenv("DB_PATH", "trading_signals.db"),
    "chart_path": os.getenv("CHART_PATH", "backtest_performance.png"),
    "data_dir": os.getenv("DATA_DIR", "data"),
    "account_type": os.getenv("ACCOUNT_TYPE", "CENT").strip().upper(),
    "account_balance_usd": float(os.getenv("ACCOUNT_BALANCE_USD", "28.24")),
    "risk_per_trade_pct": float(os.getenv("RISK_PER_TRADE_PCT", "1.5")),
    "max_actual_risk_pct": float(os.getenv("MAX_ACTUAL_RISK_PCT", "3.0")),
    "max_margin_usage_pct": float(os.getenv("MAX_MARGIN_USAGE_PCT", "40.0")),
    "max_daily_signals_total": int(os.getenv("MAX_DAILY_SIGNALS_TOTAL", "6")),
    "http_timeout_sec": float(os.getenv("HTTP_TIMEOUT_SEC", "15.0")),
    "outage_alert_cooldown_min": int(os.getenv("OUTAGE_ALERT_COOLDOWN_MIN", "45")),
    "is_split_ratio": 0.60,
    # Validation gates (V5.1 forensik)
    "min_is_trades": int(os.getenv("MIN_IS_TRADES", "10")),
    "min_is_pf": float(os.getenv("MIN_IS_PF", "1.10")),
    "min_is_e": float(os.getenv("MIN_IS_E", "0.05")),
    "min_oos_trades": int(os.getenv("MIN_OOS_TRADES", "6")),
    "min_oos_pf": float(os.getenv("MIN_OOS_PF", "1.15")),
    "min_oos_e": float(os.getenv("MIN_OOS_E", "0.05")),
    "min_fold_trades": int(os.getenv("MIN_FOLD_TRADES", "3")),
    "min_fold_e": float(os.getenv("MIN_FOLD_E", "0.00")),
    "max_fold_neg_r": float(os.getenv("MAX_FOLD_NEG_R", "-0.30")),
    "n_walk_forward_folds": int(os.getenv("N_WF_FOLDS", "3")),
    "validation_ttl_hours": int(os.getenv("VALIDATION_TTL_HOURS", "12")),
    "raw_ohlcv_ttl_hours": int(os.getenv("RAW_OHLCV_TTL_HOURS", "12")),
    "eurusd_ttl_hours": int(os.getenv("EURUSD_CACHE_TTL_HOURS", "4")),
    "enforce_oos_gate": os.getenv("ENFORCE_OOS_GATE", "true").lower() == "true",
    "enable_news_blackout": os.getenv("ENABLE_NEWS_BLACKOUT", "true").lower() == "true",
    "force_revalidate": os.getenv("FORCE_REVALIDATE", "false").lower() == "true",
    "news_before_min": 30, "news_after_min": 45,
    "max_bt_bars": 4000,
    "emit_signals": os.getenv("EMIT_SIGNALS", "true").lower() == "true",
    # Safety
    "max_sl_pct_of_price": float(os.getenv("MAX_SL_PCT", "1.5")),
    "min_tp1_rr": float(os.getenv("MIN_TP1_RR", "0.5")),
    "close_guard_min": int(os.getenv("CLOSE_GUARD_MIN", "60")),
    "eur_basis_tol_pct": float(os.getenv("EUR_BASIS_TOL_PCT", "0.03")),
    # Catch-up (V5.2)
    "max_catchup_bars": int(os.getenv("MAX_CATCHUP_BARS", "500")),
    "max_catchup_hours": int(os.getenv("MAX_CATCHUP_HOURS", "24")),
    "stale_signal_warn_min": int(os.getenv("STALE_SIGNAL_WARN_MIN", "60")),
    "telegram_throttle_sec": float(os.getenv("TELEGRAM_THROTTLE_SEC", "1.0")),
}

_IS_CENT = GLOBAL_CONFIG["account_type"] == "CENT"
_CENT_SCALE = 0.01 if _IS_CENT else 1.0

SYMBOLS_CONFIG: Dict[str, Dict[str, Any]] = {
    "XAUUSD": {
        "market_type": "METALS_5D", "currencies": ("USD",),
        "digits": 2, "tick_size": 0.01,
        "tick_value_usd": float(os.getenv("TICK_VAL_XAUUSD", str(1.0 * _CENT_SCALE))),
        "contract_size_usd_units": float(os.getenv("CONTRACT_UNITS_XAUUSD", str(100.0 * _CENT_SCALE))),
        "leverage": float(os.getenv("LEV_METALS", "200.0")),
        "lot_min": 0.01, "lot_step": 0.01, "lot_max": 50.00,
        "spread_points": int(os.getenv("SPREAD_PTS_XAUUSD", "42")),
        "slippage_points": int(os.getenv("SLIPPAGE_PTS_XAUUSD", "15")),
        "min_stop_ticks": 250, "max_spread_to_sl_ratio": 0.18,
        "max_single_bar_jump_pct": 0.05,
        "yahoo_symbol": "GC=F", "swissquote_pair": ("XAU", "USD"),
    },
}

EURUSD_CFG = {"digits": 5, "tick_size": 0.00001,
              "max_single_bar_jump_pct": 0.03, "yahoo_symbol": "EURUSD=X"}

MODE_CONFIG: Dict[str, Dict[str, Any]] = {
    "SCALP": {
        "label": "SCALP", "primary_tf": "M15", "context_tf": "H1", "macro_tf": "H4",
        "killzone": [(7, 0, 10, 0), (13, 0, 16, 0), (19, 0, 21, 0)],
        "tp_weights": (0.40, 0.35, 0.25),
        "max_sl_atr_mult": 2.5,
        "entry_zone_atr_mult": 0.08, "entry_zone_max_pct": 0.0005,
        "max_hold_bars": 24, "cooldown_bars": 2,
        "cooldown_minutes": 60, "anti_flip_flop_minutes": 120,
        "tp_multipliers": (1.0, 2.0, 3.0),
    },
    "SWING": {
        "label": "SWING", "primary_tf": "H1", "context_tf": "H4", "macro_tf": None,
        "killzone": [(7, 0, 20, 0)],
        "tp_weights": (0.30, 0.35, 0.35),
        "max_sl_atr_mult": 2.5,
        "entry_zone_atr_mult": 0.12, "entry_zone_max_pct": 0.0010,
        "max_hold_bars": 48, "cooldown_bars": 2,
        "cooldown_minutes": 240, "anti_flip_flop_minutes": 480,
        "tp_multipliers": (1.5, 3.0, 5.0),
    },
}

STRATEGIES_CONFIG: Dict[str, Dict[str, Any]] = {
    "TREND": {
        "label": "TREND_CONTINUATION",
        "params": ["sl_mult", "tp1_rr"],
        "grid": {"sl_mult": [1.3, 1.5, 1.7], "tp1_rr": [0.9, 1.0, 1.2]},
        "regime_gate": "TREND",
        "default": {"sl_mult": 1.5, "tp1_rr": 1.0},
    },
    "RANGE": {
        "label": "RANGE_MEAN_REVERSION",
        "params": ["bb_std", "tp1_rr"],
        "grid": {"bb_std": [1.5, 2.0, 2.2], "tp1_rr": [0.8, 1.0, 1.2]},
        "regime_gate": "RANGE",
        "default": {"bb_std": 2.0, "tp1_rr": 1.0},
    },
    "BREAKOUT": {
        "label": "VOLATILITY_BREAKOUT",
        "params": ["breakout_buffer", "tp1_rr"],
        "grid": {"breakout_buffer": [0.15, 0.25, 0.35], "tp1_rr": [1.5, 2.0, 2.5]},
        "regime_gate": "COMPRESSION",
        "default": {"breakout_buffer": 0.20, "tp1_rr": 2.0},
    },
}

TIMEFRAME_SECONDS = {"M5": 300, "M15": 900, "H1": 3600, "H4": 14400}
MIN_BARS_REQUIRED = {"M5": 400, "M15": 320, "H1": 220, "H4": 120}
MAX_STALE_MULTIPLIER = 4.0
MAX_WEEKEND_STALE_SEC = 64.0 * 3600.0

logging.basicConfig(level=logging.INFO,
                     format="%(asctime)s | %(levelname)s | %(message)s",
                     datefmt="%Y-%m-%d %H:%M:%S UTC")
logging.Formatter.converter = time.gmtime
logger = logging.getLogger("quant_signal_bot")


@dataclass
class AuditEntry:
    timestamp_utc: str; category: str; symbol: str; mode: str
    timeframe: str; status: str; reason: str
    details: Dict[str, Any] = field(default_factory=dict)


class ForensicAuditor:
    def __init__(self) -> None:
        self.entries: List[AuditEntry] = []

    def log(self, category: str, symbol: str, mode: str, timeframe: str,
            status: str, reason: str, details: Optional[Dict[str, Any]] = None) -> None:
        e = AuditEntry(utc_now().strftime("%Y-%m-%dT%H:%M:%SZ"),
                       category, symbol, mode, timeframe, status, reason, details or {})
        self.entries.append(e)
        logger.info("FORENSIC_AUDIT | %s",
                    json.dumps({"ts": e.timestamp_utc, "cat": e.category, "sym": e.symbol,
                                "mode": e.mode, "tf": e.timeframe, "status": e.status,
                                "reason": e.reason, "details": e.details},
                               ensure_ascii=False, default=str))


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def is_market_open(market_type: str, now_dt: Optional[datetime] = None) -> Tuple[bool, str]:
    if market_type == "CRYPTO_24_7":
        return True, "OPEN_24_7"
    dt = now_dt or utc_now()
    wd, hm = dt.weekday(), (dt.hour, dt.minute)
    if wd == 5: return False, "WEEKEND_SAT"
    if wd == 4 and hm >= (21, 55): return False, "WEEKEND_FRI"
    if wd == 6 and hm < (22, 5): return False, "WEEKEND_SUN"
    if market_type == "METALS_5D" and wd in (0, 1, 2, 3) and ((21, 55) <= hm <= (23, 5)):
        return False, "CME_MAINTENANCE"
    return True, "OPEN"


def is_near_close(market_type: str, now_dt: Optional[datetime] = None,
                   guard_min: int = 60) -> Tuple[bool, str]:
    dt = now_dt or utc_now()
    wd, hm = dt.weekday(), (dt.hour * 60 + dt.minute)
    if market_type == "CRYPTO_24_7":
        return False, "OK"
    friday_close_min = 21 * 60 + 55
    if wd == 4 and 0 <= (friday_close_min - hm) <= guard_min:
        return True, f"PRE_CLOSE({friday_close_min - hm}m)"
    return False, "OK"


def in_killzone(dt_utc: datetime, windows: List[Tuple[int, int, int, int]]) -> bool:
    hm = (dt_utc.hour, dt_utc.minute)
    for (h1, m1, h2, m2) in windows:
        if (h1, m1) <= hm <= (h2, m2):
            return True
    return False


def round_to_tick(price: float, tick_size: float, digits: int) -> float:
    if not math.isfinite(price) or tick_size <= 0:
        raise ValueError(f"Invalid: price={price}, tick={tick_size}")
    d_price = Decimal(f"{price:.10f}")
    d_tick = Decimal(f"{tick_size:.10f}".rstrip("0").rstrip(".") or "1")
    ticks = (d_price / d_tick).quantize(Decimal("1"), rounding=ROUND_HALF_UP)
    fmt = Decimal("1." + ("0" * digits)) if digits > 0 else Decimal("1")
    return float((ticks * d_tick).quantize(fmt, rounding=ROUND_HALF_UP))


def format_price(price: float, digits: int) -> str:
    return f"{int(round(price))}" if digits <= 0 else f"{price:.{digits}f}"


def quantize_lot(raw_lot: float, lot_min: float, lot_step: float, lot_max: float) -> float:
    if not math.isfinite(raw_lot) or raw_lot <= 0:
        return 0.0
    d_lot = Decimal(str(raw_lot)); d_step = Decimal(str(lot_step))
    steps = (d_lot / d_step).to_integral_value(rounding=ROUND_DOWN)
    if steps * d_step < Decimal(str(lot_min)):
        return 0.0
    clamped = min(lot_max, float(steps * d_step))
    return float(Decimal(str(clamped)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))


def compute_discrete_tp_weights(lot: float, ideal: Tuple[float, float, float]) -> Tuple[float, float, float]:
    if lot <= 0.015: return (0.0, 1.0, 0.0)
    if lot <= 0.025: return (0.50, 0.50, 0.0)
    steps = max(3, int(round(Decimal(str(lot)) / Decimal("0.01"))))
    s1 = max(1, int(math.floor(steps * ideal[0])))
    s2 = max(1, int(math.floor(steps * ideal[1])))
    if s1 + s2 >= steps: s2 = max(1, steps - s1 - 1)
    s3 = max(1, steps - s1 - s2)
    t = float(s1 + s2 + s3)
    return (s1 / t, s2 / t, s3 / t)


def calculate_lot_and_risk(entry: float, sl: float, sym_cfg: Dict[str, Any],
                             balance: float, risk_pct: float
                             ) -> Tuple[float, float, float, float, bool, str]:
    tick_size = float(sym_cfg["tick_size"])
    tick_val = float(sym_cfg["tick_value_usd"])
    contract = float(sym_cfg["contract_size_usd_units"])
    lev = max(float(sym_cfg.get("leverage", 100.0)), 1.0)
    stop_dist = abs(entry - sl)
    if stop_dist <= EPS or tick_size <= EPS or tick_val <= EPS:
        return 0.0, 0.0, 0.0, 0.0, False, "INVALID"
    max_sl_dist = entry * float(GLOBAL_CONFIG["max_sl_pct_of_price"]) / 100.0
    if stop_dist > max_sl_dist:
        return 0.0, 0.0, 0.0, 0.0, False, f"SL_TOO_FAR({stop_dist:.2f}>{max_sl_dist:.2f})"
    risk_per_lot = (stop_dist / tick_size) * tick_val
    target_risk = max(0.0, balance * (risk_pct / 100.0))
    lot = quantize_lot(target_risk / max(risk_per_lot, EPS),
                        float(sym_cfg["lot_min"]), float(sym_cfg["lot_step"]),
                        float(sym_cfg["lot_max"]))
    if lot <= 0:
        return 0.0, 0.0, 0.0, 0.0, False, "LOT_BELOW_MIN"
    actual_risk = lot * risk_per_lot
    actual_pct = (actual_risk / max(balance, EPS)) * 100.0
    margin = (lot * contract * entry) / lev
    margin_pct = (margin / max(balance, EPS)) * 100.0
    if actual_pct > float(GLOBAL_CONFIG["max_actual_risk_pct"]):
        return lot, round(actual_risk, 3), round(actual_pct, 2), round(margin, 3), False, \
               f"RISK_CAP({actual_pct:.2f}%)"
    if margin_pct > float(GLOBAL_CONFIG["max_margin_usage_pct"]):
        return lot, round(actual_risk, 3), round(actual_pct, 2), round(margin, 3), False, \
               f"MARGIN_HIGH({margin_pct:.1f}%)"
    return lot, round(actual_risk, 3), round(actual_pct, 2), round(margin, 3), True, "OK"


def validate_price_order(direction: str, entry: float, sl: float,
                          tp1: float, tp2: float, tp3: float, min_stop: float,
                          min_tp1_rr: float = 0.5) -> Tuple[bool, str]:
    vals = [entry, sl, tp1, tp2, tp3]
    if any(not math.isfinite(v) or v <= 0 for v in vals):
        return False, "NON_FINITE"
    tol = min_stop * 1e-6
    if direction == "BUY":
        if not (sl < entry < tp1 < tp2 < tp3): return False, "ORDER"
        if (entry - sl) < min_stop - tol: return False, "SL_TIGHT"
        risk = entry - sl
        if (tp1 - entry) / max(risk, EPS) < min_tp1_rr: return False, "TP1_TOO_CLOSE"
    elif direction == "SELL":
        if not (sl > entry > tp1 > tp2 > tp3): return False, "ORDER"
        if (sl - entry) < min_stop - tol: return False, "SL_TIGHT"
        risk = sl - entry
        if (entry - tp1) / max(risk, EPS) < min_tp1_rr: return False, "TP1_TOO_CLOSE"
    else:
        return False, f"DIR:{direction}"
    return True, "OK"


class SignalDatabase:
    def __init__(self, db_path: str) -> None:
        parent = Path(db_path).parent
        if str(parent) not in ("", "."):
            parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(db_path, timeout=30.0)
        self.conn.row_factory = sqlite3.Row
        cur = self.conn.cursor()
        cur.execute("PRAGMA journal_mode=WAL;")
        cur.execute("""CREATE TABLE IF NOT EXISTS signals (
            id INTEGER PRIMARY KEY AUTOINCREMENT, timestamp_utc TEXT, symbol TEXT,
            mode TEXT, strategy TEXT, direction TEXT, entry REAL, entry_min REAL,
            entry_max REAL, sl REAL, tp1 REAL, tp2 REAL, tp3 REAL, lot REAL,
            regime TEXT, oos_pf REAL, status TEXT DEFAULT 'SENT', created_at TEXT);""")
        cur.execute("""CREATE TABLE IF NOT EXISTS cooldowns (
            symbol TEXT, mode TEXT, strategy TEXT, last_signal_utc TEXT,
            last_direction TEXT, consecutive INTEGER DEFAULT 1,
            PRIMARY KEY (symbol, mode, strategy));""")
        cur.execute("CREATE TABLE IF NOT EXISTS bot_state (key TEXT PRIMARY KEY, value TEXT, updated_at TEXT);")
        cur.execute("""CREATE TABLE IF NOT EXISTS audit_logs (
            id INTEGER PRIMARY KEY AUTOINCREMENT, timestamp_utc TEXT, category TEXT,
            symbol TEXT, mode TEXT, timeframe TEXT, status TEXT, reason TEXT, details_json TEXT);""")
        self.conn.commit()

    def get_state(self, key: str, default: Optional[str] = None) -> Optional[str]:
        r = self.conn.execute("SELECT value FROM bot_state WHERE key=?", (key,)).fetchone()
        return str(r["value"]) if r else default

    def set_state(self, key: str, value: str) -> None:
        self.conn.execute(
            "INSERT INTO bot_state (key,value,updated_at) VALUES (?,?,?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at",
            (key, value, utc_now().strftime("%Y-%m-%dT%H:%M:%SZ")))
        self.conn.commit()

    def delete_state_prefix(self, prefix: str) -> int:
        cur = self.conn.execute("DELETE FROM bot_state WHERE key LIKE ?", (f"{prefix}%",))
        self.conn.commit()
        return cur.rowcount

    def count_today(self) -> int:
        r = self.conn.execute("SELECT COUNT(*) AS c FROM signals WHERE created_at LIKE ?",
                               (f"{utc_now().strftime('%Y-%m-%d')}%",)).fetchone()
        return int(r["c"]) if r else 0

    def get_cooldown(self, sym: str, mode: str, strat: str) -> Optional[sqlite3.Row]:
        return self.conn.execute(
            "SELECT * FROM cooldowns WHERE symbol=? AND mode=? AND strategy=?",
            (sym, mode, strat)).fetchone()

    def check_cooldown(self, sym: str, mode: str, strat: str, direction: str,
                       cd_min: int, ff_min: int) -> Tuple[bool, str]:
        row = self.get_cooldown(sym, mode, strat)
        if not row: return True, "OK"
        try:
            last = datetime.fromisoformat(str(row["last_signal_utc"]).replace("Z", "+00:00"))
        except ValueError:
            return True, "OK"
        elapsed = (utc_now() - last).total_seconds() / 60.0
        if elapsed < cd_min:
            return False, f"CD({int(math.ceil(cd_min - elapsed))}m)"
        if str(row["last_direction"]) != direction and elapsed < ff_min:
            return False, f"FF({int(math.ceil(ff_min - elapsed))}m)"
        return True, "OK"

    def record(self, sig: Dict[str, Any]) -> None:
        now = utc_now().strftime("%Y-%m-%dT%H:%M:%SZ")
        self.conn.execute(
            "INSERT INTO signals (timestamp_utc,symbol,mode,strategy,direction,"
            "entry,entry_min,entry_max,sl,tp1,tp2,tp3,lot,regime,oos_pf,status,created_at) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (sig["timestamp_utc"], sig["symbol"], sig["mode"], sig["strategy"],
             sig["direction"], sig["entry"], sig["entry_min"], sig["entry_max"],
             sig["sl"], sig["tp1"], sig["tp2"], sig["tp3"], sig["lot"],
             sig["regime"], sig["oos_pf"], "SENT", now))
        prev = self.get_cooldown(sig["symbol"], sig["mode"], sig["strategy"])
        consec = int(prev["consecutive"]) + 1 if (
            prev and prev["last_direction"] == sig["direction"]) else 1
        self.conn.execute(
            "INSERT INTO cooldowns (symbol,mode,strategy,last_signal_utc,last_direction,consecutive) "
            "VALUES (?,?,?,?,?,?) ON CONFLICT(symbol,mode,strategy) DO UPDATE SET "
            "last_signal_utc=excluded.last_signal_utc, last_direction=excluded.last_direction, "
            "consecutive=excluded.consecutive",
            (sig["symbol"], sig["mode"], sig["strategy"], now, sig["direction"], consec))
        self.conn.commit()

    def last_signal(self, sym: str) -> Optional[sqlite3.Row]:
        return self.conn.execute("SELECT * FROM signals WHERE symbol=? ORDER BY id DESC LIMIT 1",
                                  (sym,)).fetchone()

    def save_audit(self, entries: List[AuditEntry]) -> None:
        if not entries: return
        rows = [(e.timestamp_utc, e.category, e.symbol, e.mode, e.timeframe,
                 e.status, e.reason, json.dumps(e.details, ensure_ascii=False, default=str))
                for e in entries]
        self.conn.executemany(
            "INSERT INTO audit_logs (timestamp_utc,category,symbol,mode,timeframe,status,reason,details_json) "
            "VALUES (?,?,?,?,?,?,?,?)", rows)
        self.conn.execute("DELETE FROM audit_logs WHERE id NOT IN "
                          "(SELECT id FROM audit_logs ORDER BY id DESC LIMIT 2500)")
        self.conn.commit()

    def close(self) -> None:
        self.conn.close()


# =====================================================================
# CATCH-UP STATE (V5.2)
# =====================================================================
def get_last_processed_bar(db: SignalDatabase, sym: str, tf: str) -> Optional[int]:
    """Return ns epoch of last processed bar, or None if never processed."""
    raw = db.get_state(f"last_bar_{sym}_{tf}")
    if not raw: return None
    try:
        return int(raw)
    except (ValueError, TypeError):
        return None


def set_last_processed_bar(db: SignalDatabase, sym: str, tf: str, ts_ns: int) -> None:
    try:
        db.set_state(f"last_bar_{sym}_{tf}", str(int(ts_ns)))
    except sqlite3.Error as exc:
        logger.warning("Watermark save failed %s/%s: %s", sym, tf, exc)


def advance_watermark(db: SignalDatabase, sym: str, tf: str, idx: int,
                       p_df: pd.DataFrame) -> None:
    """Advance watermark to timestamp of bar at `idx`."""
    try:
        ts_ns = int(p_df["timestamp"].iloc[idx].value)
        set_last_processed_bar(db, sym, tf, ts_ns)
    except (IndexError, AttributeError, ValueError) as exc:
        logger.warning("advance_watermark fail idx=%d: %s", idx, exc)


def get_catchup_bar_indices(db: SignalDatabase, sym: str, tf: str,
                              p_df: pd.DataFrame) -> List[int]:
    """
    Return indices of bars to process in catch-up mode.
    - Start: first bar after watermark (or last max_catchup_hours if first run)
    - End: last closed bar (inclusive)
    - Capped at max_catchup_bars
    """
    if p_df is None or len(p_df) < 60: return []
    try:
        closed_idx = get_closed_idx(p_df, tf)
    except Exception:
        return []
    closed_end_exclusive = closed_idx + 1
    if closed_end_exclusive <= 60: return []

    ts_arr = p_df["timestamp"].astype("int64").to_numpy()
    last_ns = get_last_processed_bar(db, sym, tf)

    if last_ns is None:
        cutoff_ns = int((utc_now() - timedelta(hours=int(GLOBAL_CONFIG["max_catchup_hours"]))).timestamp() * 1e9)
        start_idx = int(np.searchsorted(ts_arr, cutoff_ns, side="left"))
        start_idx = max(start_idx, 60)
    else:
        start_idx = int(np.searchsorted(ts_arr, last_ns, side="right"))
        start_idx = max(start_idx, 60)

    if start_idx >= closed_end_exclusive: return []
    indices = list(range(start_idx, closed_end_exclusive))

    cap = int(GLOBAL_CONFIG["max_catchup_bars"])
    if len(indices) > cap:
        logger.warning("CATCHUP %s/%s: %d bars capped to %d", sym, tf, len(indices), cap)
        indices = indices[-cap:]
    return indices


# =====================================================================
# HTTP helpers (V5.2 jitter)
# =====================================================================
def _http_json(url: str, params: Optional[Dict] = None, timeout: float = 15.0) -> Optional[Any]:
    backoff = 1.0
    for attempt in range(3):
        try:
            r = requests.get(url, params=params, timeout=timeout,
                              headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                                                     "AppleWebKit/537.36 (KHTML, like Gecko) "
                                                     "Chrome/120.0.0.0 Safari/537.36"})
            if r.status_code == 200: return r.json()
            if r.status_code in (429, 500, 502, 503, 504):
                jitter = random.uniform(0.0, 1.0)
                time.sleep(backoff + jitter)
                backoff *= 2.0
                continue
            return None
        except (requests.RequestException, ValueError):
            jitter = random.uniform(0.0, 1.0)
            time.sleep(backoff + jitter)
            backoff *= 2.0
    return None


def fetch_news(db: SignalDatabase, auditor: ForensicAuditor) -> List[Dict]:
    if not GLOBAL_CONFIG["enable_news_blackout"]: return []
    ca, cj = db.get_state("ff_ts"), db.get_state("ff_json")
    if ca and cj:
        try:
            if (utc_now() - datetime.fromisoformat(ca.replace("Z", "+00:00"))
                ).total_seconds() < 4 * 3600:
                return json.loads(cj)
        except ValueError: pass
    raw = _http_json("https://nfs.faireconomy.media/ff_calendar_thisweek.json", timeout=10.0)
    if isinstance(raw, list):
        filtered = []
        for ev in raw:
            if (str(ev.get("impact", "")).strip().lower() == "high"
                    and str(ev.get("country", "")).strip() == "USD"):
                try:
                    dt = datetime.fromisoformat(str(ev.get("date", "")).strip()).astimezone(timezone.utc)
                    filtered.append({"title": str(ev.get("title", "Event")),
                                     "country": "USD",
                                     "utc": dt.strftime("%Y-%m-%dT%H:%M:%SZ")})
                except ValueError: continue
        db.set_state("ff_json", json.dumps(filtered))
        db.set_state("ff_ts", utc_now().strftime("%Y-%m-%dT%H:%M:%SZ"))
        return filtered
    return json.loads(cj) if cj else []


def check_news(currencies: Tuple[str, ...], events: List[Dict]) -> Tuple[bool, str]:
    return check_news_at(utc_now(), currencies, events)


def check_news_at(ref_dt: datetime, currencies: Tuple[str, ...],
                   events: List[Dict]) -> Tuple[bool, str]:
    """V5.2: check news window at a specific time (bar_ts for catch-up)."""
    if not events: return False, "OK"
    bef = GLOBAL_CONFIG["news_before_min"] * 60.0
    aft = GLOBAL_CONFIG["news_after_min"] * 60.0
    for ev in events:
        if ev.get("country") not in currencies: continue
        try:
            dt = datetime.fromisoformat(str(ev["utc"]).replace("Z", "+00:00"))
        except ValueError: continue
        d = (ref_dt - dt).total_seconds()
        if -bef <= d <= aft:
            return True, f"NEWS({ev['country']} {ev['title']})"
    return False, "OK"


def _yahoo(symbol: str, tf: str, timeout: float) -> Optional[pd.DataFrame]:
    m = {"M5": ("5m", "1mo"), "M15": ("15m", "60d"),
         "H1": ("1h", "6mo"), "H4": ("1h", "1y")}
    iv, rng = m[tf]
    data = None
    for host in ("query1.finance.yahoo.com", "query2.finance.yahoo.com"):
        data = _http_json(f"https://{host}/v8/finance/chart/{symbol}",
                           params={"interval": iv, "range": rng}, timeout=timeout)
        if data: break
    if not data: return None
    try:
        res = data["chart"]["result"][0]
        q = res["indicators"]["quote"][0]
        df = pd.DataFrame({"timestamp": pd.to_datetime(res["timestamp"], unit="s", utc=True),
                           "open": q["open"], "high": q["high"], "low": q["low"],
                           "close": q["close"],
                           "volume": q.get("volume", [0] * len(res["timestamp"]))}
                          ).dropna(subset=["timestamp", "open", "high", "low", "close"])
        if tf == "H4":
            df = (df.set_index("timestamp").resample("4h", label="left", closed="left")
                  .agg({"open": "first", "high": "max", "low": "min",
                        "close": "last", "volume": "sum"})
                  .dropna(subset=["open", "high", "low", "close"]).reset_index())
        return df
    except (KeyError, IndexError, TypeError): return None


def _swiss(base: str, quote: str, timeout: float) -> Optional[Tuple[float, float]]:
    data = _http_json(f"https://forex-data-feed.swissquote.com/public-quotes/bboquotes/instrument/{base}/{quote}",
                       timeout=timeout)
    if not isinstance(data, list) or not data: return None
    cands = []
    for it in data:
        for p in it.get("spreadProfilePrices") or []:
            prof = str(p.get("spreadProfile", "")).lower()
            bid, ask = p.get("bid"), p.get("ask")
            if isinstance(bid, (int, float)) and isinstance(ask, (int, float)) and bid > 0 and ask >= bid:
                cands.append((prof, float(bid), float(ask)))
    if not cands: return None
    for prof, b, a in cands:
        if "standard" in prof: return b, a
    cands.sort(key=lambda x: x[2] - x[1])
    return cands[len(cands) // 2][1], cands[len(cands) // 2][2]


def sanitize(raw: pd.DataFrame, sym: str, tf: str, cfg: Dict,
              market_open: bool, auditor: ForensicAuditor,
              basis: float = 0.0, delay: float = 0.0) -> Tuple[Optional[pd.DataFrame], str]:
    if raw is None or raw.empty: return None, "EMPTY"
    df = raw.copy()
    df.columns = [str(c).strip().lower() for c in df.columns]
    if "timestamp" not in df.columns:
        for c in ("time", "datetime", "date", "epoch"):
            if c in df.columns:
                if c == "epoch" or pd.api.types.is_numeric_dtype(df[c]):
                    n = pd.to_numeric(df[c], errors="coerce")
                    u = "ms" if n.dropna().median() > 1e11 else "s"
                    df["timestamp"] = pd.to_datetime(n, unit=u, utc=True, errors="coerce")
                else:
                    df["timestamp"] = pd.to_datetime(df[c], utc=True, errors="coerce")
                break
    else:
        df["timestamp"] = pd.to_datetime(df["timestamp"], utc=True, errors="coerce")
    if "timestamp" not in df.columns: return None, "NO_TS"
    for c in ("open", "high", "low", "close"):
        if c not in df.columns: return None, f"NO_{c.upper()}"
        df[c] = pd.to_numeric(df[c], errors="coerce")
    df["volume"] = pd.to_numeric(df.get("volume", df.get("tick_volume", np.nan)), errors="coerce")
    df = df.replace([np.inf, -np.inf], np.nan)
    df = df.dropna(subset=["timestamp", "open", "high", "low", "close"])
    df = df[(df["open"] > 0) & (df["high"] > 0) & (df["low"] > 0) & (df["close"] > 0)]
    df = df.drop_duplicates(subset=["timestamp"], keep="last").sort_values("timestamp").reset_index(drop=True)
    if len(df) < MIN_BARS_REQUIRED[tf]: return None, f"FEW({len(df)})"
    if abs(basis) > EPS:
        for c in ("open", "high", "low", "close"): df[c] = df[c] + basis
    df["high"] = np.maximum(df["high"], np.maximum(df["open"], df["close"]))
    df["low"] = np.minimum(df["low"], np.minimum(df["open"], df["close"]))
    tick = float(cfg["tick_size"])
    if df["volume"].isna().all() or (df["volume"].fillna(0) <= 0).all():
        br = (df["high"] - df["low"]).abs()
        mr = max(float(br.median()), tick)
        df["volume"] = ((br / mr) * 150.0 + 50.0).round(2)
    else:
        mv = float(df["volume"].dropna().median()) if not df["volume"].dropna().empty else 100.0
        df["volume"] = df["volume"].fillna(max(mv, 1.0)).clip(lower=1.0)
    tf_sec = TIMEFRAME_SECONDS[tf]
    age = (utc_now() - df["timestamp"].iloc[-1].to_pydatetime()).total_seconds()
    max_age = (tf_sec * MAX_STALE_MULTIPLIER + 180.0 + delay) if market_open else MAX_WEEKEND_STALE_SEC
    if age > max_age: return None, f"STALE({int(age)}s)"
    return df, "OK"


def fetch_tfs(sym: str, tfs: List[str], cfg: Dict, market_open: bool,
               auditor: ForensicAuditor) -> Tuple[Dict[str, pd.DataFrame], Dict[str, str]]:
    timeout = float(GLOBAL_CONFIG["http_timeout_sec"])
    frames, sources = {}, {}
    bbo = _swiss(*cfg["swissquote_pair"], timeout=10.0) if "swissquote_pair" in cfg else None
    for tf in tfs:
        reasons, loaded = [], None
        raw = _yahoo(cfg["yahoo_symbol"], tf, timeout)
        if raw is None:
            reasons.append("YAHOO_FAIL")
        else:
            basis, delay = 0.0, 720.0
            abort = False
            if bbo is not None and not raw.empty:
                mid = (bbo[0] + bbo[1]) * 0.5
                cc = pd.to_numeric(raw["close"], errors="coerce").dropna()
                if not cc.empty:
                    last_close = float(cc.iloc[-1])
                    diff = mid - last_close
                    tol_abs = max(5.0, last_close * float(GLOBAL_CONFIG["eur_basis_tol_pct"]))
                    if abs(diff) <= tol_abs:
                        basis = diff
                    else:
                        reasons.append(f"BASIS({diff:+.2f}>{tol_abs:.2f})"); abort = True
            elif bbo is None and market_open:
                reasons.append("NO_BBO"); abort = True
            if not abort:
                clean, r = sanitize(raw, sym, tf, cfg, market_open, auditor,
                                     basis=basis, delay=delay)
                if clean is not None:
                    loaded = clean
                    sources[tf] = "YAHOO_ADJ"
                else: reasons.append(f"YAHOO:{r}")
        if loaded is None:
            auditor.log("DATA", sym, "ALL", tf, "OUTAGE", "; ".join(reasons))
            continue
        frames[tf] = loaded
    return frames, sources


def _cache_raw(db: SignalDatabase, sym: str, tf: str, df: pd.DataFrame) -> None:
    if df is None or df.empty: return
    try:
        payload = {"ts": utc_now().strftime("%Y-%m-%dT%H:%M:%SZ"),
                   "rows": df[["timestamp", "open", "high", "low", "close", "volume"]]
                            .assign(timestamp=lambda x: x["timestamp"].astype(str)).to_dict("records")}
        db.set_state(f"raw_{sym}_{tf}", json.dumps(payload, default=str))
    except Exception: pass


def _load_raw(db: SignalDatabase, sym: str, tf: str, ttl: float = 12.0) -> Optional[pd.DataFrame]:
    raw = db.get_state(f"raw_{sym}_{tf}")
    if not raw: return None
    try:
        p = json.loads(raw)
        ts = datetime.fromisoformat(str(p["ts"]).replace("Z", "+00:00"))
        if (utc_now() - ts).total_seconds() / 3600.0 > ttl: return None
        df = pd.DataFrame(p["rows"])
        df["timestamp"] = pd.to_datetime(df["timestamp"], utc=True, errors="coerce")
        for c in ("open", "high", "low", "close", "volume"):
            df[c] = pd.to_numeric(df[c], errors="coerce")
        df = df.dropna(subset=["timestamp", "open", "high", "low", "close"]
                       ).sort_values("timestamp").reset_index(drop=True)
        return df if not df.empty else None
    except (json.JSONDecodeError, KeyError, ValueError, TypeError): return None


def fetch_eur(db: SignalDatabase, auditor: ForensicAuditor) -> Optional[pd.DataFrame]:
    cached = _load_raw(db, "EURUSD", "H4", ttl=float(GLOBAL_CONFIG["eurusd_ttl_hours"]))
    if cached is not None: return compute_indicators(cached, float(EURUSD_CFG["tick_size"]))
    raw = _yahoo(EURUSD_CFG["yahoo_symbol"], "H4", timeout=15.0)
    if raw is None or raw.empty: return None
    clean, _ = sanitize(raw, "EURUSD", "H4", EURUSD_CFG, market_open=True,
                          auditor=auditor, delay=720.0)
    if clean is None: return None
    _cache_raw(db, "EURUSD", "H4", clean)
    return compute_indicators(clean, float(EURUSD_CFG["tick_size"]))


def compute_indicators(df: pd.DataFrame, tick_size: float) -> pd.DataFrame:
    out = df.copy()
    c, h, l, o, v = out["close"], out["high"], out["low"], out["open"], out["volume"]
    min_atr = max(tick_size * 0.5, EPS)
    out["ema9"] = c.ewm(span=9, adjust=False).mean()
    out["ema20"] = c.ewm(span=20, adjust=False).mean()
    out["ema21"] = c.ewm(span=21, adjust=False).mean()
    out["ema50"] = c.ewm(span=50, adjust=False).mean()
    pc = c.shift(1)
    tr = pd.concat([h - l, (h - pc).abs(), (l - pc).abs()], axis=1).max(axis=1)
    out["atr14"] = tr.ewm(alpha=1/14, adjust=False).mean().clip(lower=min_atr)
    out["atr_rank"] = out["atr14"].rolling(100, min_periods=20).rank(pct=True).fillna(0.5)
    up, dn = h.diff(), -l.diff()
    pdm = pd.Series(np.where((up > dn) & (up > 0), up, 0.0), index=out.index)
    ndm = pd.Series(np.where((dn > up) & (dn > 0), dn, 0.0), index=out.index)
    trs = tr.ewm(alpha=1/14, adjust=False).mean().clip(lower=min_atr)
    out["plus_di"] = 100.0 * (pdm.ewm(alpha=1/14, adjust=False).mean() / trs)
    out["minus_di"] = 100.0 * (ndm.ewm(alpha=1/14, adjust=False).mean() / trs)
    dx = 100.0 * ((out["plus_di"] - out["minus_di"]).abs() / (out["plus_di"] + out["minus_di"] + EPS))
    out["adx14"] = dx.ewm(alpha=1/14, adjust=False).mean().fillna(15.0)
    d = c.diff()
    g = d.clip(lower=0).ewm(alpha=1/14, adjust=False).mean()
    ls = (-d.clip(upper=0)).ewm(alpha=1/14, adjust=False).mean()
    out["rsi14"] = 100.0 - (100.0 / (1.0 + g / (ls + EPS)))
    rm, rs = c.rolling(20, min_periods=10).mean(), c.rolling(20, min_periods=10).std(ddof=0)
    out["zscore20"] = ((c - rm) / (rs + EPS)).fillna(0)
    sma20 = c.rolling(20, min_periods=10).mean()
    std20 = c.rolling(20, min_periods=10).std(ddof=0)
    out["bb_mid"] = sma20
    out["bb_upper_2"] = sma20 + 2.0 * std20
    out["bb_lower_2"] = sma20 - 2.0 * std20
    out["bb_upper_3"] = sma20 + 3.0 * std20
    out["bb_lower_3"] = sma20 - 3.0 * std20
    out["bb_width"] = (out["bb_upper_2"] - out["bb_lower_2"]) / (sma20 + EPS)
    out["bb_width_rank"] = out["bb_width"].rolling(100, min_periods=20).rank(pct=True).fillna(0.5)
    bar_range = (h - l).abs()
    out["nr7"] = (bar_range == bar_range.rolling(7, min_periods=7).min()).astype(int)
    out["range_7"] = bar_range.rolling(7, min_periods=7).sum()
    out["range_7_rank"] = out["range_7"].rolling(50, min_periods=20).rank(pct=True).fillna(0.5)
    out["high_7_prior"] = h.rolling(7, min_periods=7).max().shift(1)
    out["low_7_prior"] = l.rolling(7, min_periods=7).min().shift(1)
    out["high_20_prior"] = h.rolling(20, min_periods=20).max().shift(1)
    out["low_20_prior"] = l.rolling(20, min_periods=20).min().shift(1)
    vm, vs = v.rolling(20, min_periods=10).mean(), v.rolling(20, min_periods=10).std(ddof=0)
    out["vol_z"] = ((v - vm) / (vs + EPS)).fillna(0)
    tp = (h + l + c) / 3.0
    out["rvwap24"] = ((tp * v).rolling(24, min_periods=5).sum()
                       / (v.rolling(24, min_periods=5).sum() + EPS)).fillna(c)
    out["vwap_dist_atr"] = (c - out["rvwap24"]) / (out["atr14"] + EPS)
    nm = (c - c.shift(20)).abs()
    pl = c.diff().abs().rolling(20, min_periods=10).sum()
    out["er20"] = (nm / (pl + EPS)).clip(0, 1).fillna(0.3)
    vals = np.log(np.maximum(c.to_numpy(dtype=np.float64), EPS))
    n = len(vals); ts_arr = np.zeros(n)
    if n >= 20:
        win = 20
        x = np.arange(win, dtype=np.float64); xm = x - x.mean(); sxx = float(np.sum(xm * xm))
        windows = np.lib.stride_tricks.sliding_window_view(vals, win)
        ym = windows - windows.mean(axis=1, keepdims=True)
        slope = np.sum(ym * xm[None, :], axis=1) / sxx
        intercept = windows.mean(axis=1) - slope * x.mean()
        resid = windows - (slope[:, None] * x[None, :] + intercept[:, None])
        rss = np.sum(resid * resid, axis=1)
        se = np.sqrt(np.maximum(rss / max(win - 2, 1), 0.0) / sxx)
        ts_arr[win - 1:] = slope / (se + EPS)
    out["slope_tstat20"] = pd.Series(ts_arr, index=out.index).replace([np.inf, -np.inf], 0).fillna(0)
    out["candle_range"] = (h - l).clip(lower=min_atr)
    out["candle_body"] = (c - o).abs()
    out["upper_wick"] = (h - np.maximum(o, c)).clip(lower=0)
    out["lower_wick"] = (np.minimum(o, c) - l).clip(lower=0)
    out["body_ratio"] = out["candle_body"] / out["candle_range"]
    out["low_3"] = l.rolling(3, min_periods=1).min()
    out["high_3"] = h.rolling(3, min_periods=1).max()
    out["ema50_slope_5"] = (out["ema50"] - out["ema50"].shift(5)) / (out["atr14"] + EPS)
    return out


def classify_regime(row: pd.Series) -> str:
    adx = float(row["adx14"])
    er = float(row["er20"])
    atr_rank = float(row["atr_rank"])
    bb_width_rank = float(row.get("bb_width_rank", 0.5))
    range_7_rank = float(row.get("range_7_rank", 0.5))
    if (atr_rank <= 0.45 and bb_width_rank <= 0.45 and range_7_rank <= 0.45):
        return "COMPRESSION"
    if adx >= 20.0 and er >= 0.25:
        return "TREND"
    if adx <= 22.0 and er <= 0.30 and bb_width_rank <= 0.75:
        return "RANGE"
    return "NONE"


def _htf_bias(df: Optional[pd.DataFrame], primary_ts: pd.Timestamp, p_tf: str, htf: str) -> str:
    if df is None or df.empty: return "RANGE"
    ts_ns = df["timestamp"].astype("int64").to_numpy()
    cutoff = primary_ts.value + (TIMEFRAME_SECONDS[p_tf] - TIMEFRAME_SECONDS[htf]) * 1_000_000_000
    idx = int(np.searchsorted(ts_ns, cutoff, side="right")) - 1
    if idx < 30: return "RANGE"
    r = df.iloc[idx]
    e21 = float(r["ema21"]) if "ema21" in r else float(r["ema20"])
    e50 = float(r["ema50"])
    close, atr = float(r["close"]), float(r["atr14"])
    tstat = float(r["slope_tstat20"])
    sep = (e21 - e50) / max(atr, EPS)
    if (sep > 0.15 and close > e50) or (tstat >= 2.0 and close > e21): return "BULL"
    if (sep < -0.15 and close < e50) or (tstat <= -2.0 and close < e21): return "BEAR"
    return "RANGE"


def _eur_bias(df: Optional[pd.DataFrame], ts: pd.Timestamp) -> str:
    if df is None or df.empty: return "RANGE"
    ts_ns = df["timestamp"].astype("int64").to_numpy()
    idx = int(np.searchsorted(ts_ns, ts.value, side="right")) - 1
    if idx < 30: return "RANGE"
    r = df.iloc[idx]
    e20, e50 = float(r["ema20"]), float(r["ema50"])
    close, atr = float(r["close"]), float(r["atr14"])
    tstat = float(r["slope_tstat20"])
    sep = (e20 - e50) / max(atr, EPS)
    if (sep > 0.15 and close > e50) or (tstat >= 2.0 and close > e20): return "BULL"
    if (sep < -0.15 and close < e50) or (tstat <= -2.0 and close < e20): return "BEAR"
    return "RANGE"


def get_closed_idx(df: pd.DataFrame, tf: str) -> int:
    if len(df) < 3: return len(df) - 1
    last = df["timestamp"].iloc[-1].to_pydatetime()
    return len(df) - 2 if (utc_now() - last).total_seconds() < TIMEFRAME_SECONDS[tf] - 5 else len(df) - 1


def _sig_a_trend(p_df: pd.DataFrame, c_df: pd.DataFrame, m_df: Optional[pd.DataFrame],
                  eur_df: Optional[pd.DataFrame], idx: int, sym_cfg: Dict,
                  mode_cfg: Dict, params: Dict[str, Any]) -> Dict[str, Any]:
    row = p_df.iloc[idx]
    bar_ts = row["timestamp"]
    if not in_killzone(bar_ts.to_pydatetime(), mode_cfg["killzone"]):
        return {"decision": "NO_SIGNAL", "reason": "KILLZONE"}
    regime = classify_regime(row)
    if regime != "TREND":
        return {"decision": "NO_SIGNAL", "reason": f"REGIME_{regime}"}

    adx = float(row["adx14"])
    er = float(row["er20"])
    ema50_slope = float(row["ema50_slope_5"])
    close = float(row["close"])
    ema50 = float(row["ema50"])
    ema20 = float(row["ema20"])
    atr = float(row["atr14"])
    o = float(row["open"])

    if ema50_slope > 0.15 and close > ema50:
        direction = "BUY"
    elif ema50_slope < -0.15 and close < ema50:
        direction = "SELL"
    else:
        return {"decision": "NO_SIGNAL", "reason": "NO_SLOPE"}

    pb_dist = (close - ema20) / atr
    if direction == "BUY":
        if not (-3.5 <= pb_dist <= 1.5):
            return {"decision": "NO_SIGNAL", "reason": f"NO_PB({pb_dist:+.2f})"}
    else:
        if not (-1.5 <= pb_dist <= 3.5):
            return {"decision": "NO_SIGNAL", "reason": f"NO_PB({pb_dist:+.2f})"}

    body = abs(close - o) / max(float(row["high"]) - float(row["low"]), EPS)
    if direction == "BUY":
        if not (close > o and body >= 0.05):
            return {"decision": "NO_SIGNAL", "reason": "NO_MOM"}
    else:
        if not (close < o and body >= 0.05):
            return {"decision": "NO_SIGNAL", "reason": "NO_MOM"}

    p_tf = mode_cfg["primary_tf"]
    ctx_bias = _htf_bias(c_df, bar_ts, p_tf, mode_cfg["context_tf"])
    if (direction == "BUY" and ctx_bias == "BEAR") or (direction == "SELL" and ctx_bias == "BULL"):
        return {"decision": "NO_SIGNAL", "reason": f"CTX({ctx_bias})"}
    if m_df is not None and mode_cfg["macro_tf"]:
        mac_bias = _htf_bias(m_df, bar_ts, p_tf, mode_cfg["macro_tf"])
        if (direction == "BUY" and mac_bias == "BEAR") or (direction == "SELL" and mac_bias == "BULL"):
            return {"decision": "NO_SIGNAL", "reason": f"MAC({mac_bias})"}

    eur_bias = _eur_bias(eur_df, bar_ts)
    if (direction == "BUY" and eur_bias == "BEAR") or (direction == "SELL" and eur_bias == "BULL"):
        return {"decision": "NO_SIGNAL", "reason": f"EUR({eur_bias})"}

    sl_mult = float(params["sl_mult"]); tp1_rr = float(params["tp1_rr"])
    tp_mult = mode_cfg["tp_multipliers"]
    tick = float(sym_cfg["tick_size"]); digits = int(sym_cfg["digits"])
    spread = float(sym_cfg["spread_points"]) * tick
    slip = float(sym_cfg["slippage_points"]) * tick
    min_stop = max(float(sym_cfg["min_stop_ticks"]) * tick, spread * 2.5)

    entry = round_to_tick(close, tick, digits)
    if direction == "BUY":
        low_3 = float(row["low_3"])
        sl_struct = low_3 - 0.2 * atr
        sl_atr = entry - sl_mult * atr
        sl = max(sl_struct, sl_atr)
        sl = max(sl, entry - mode_cfg["max_sl_atr_mult"] * atr)
    else:
        high_3 = float(row["high_3"])
        sl_struct = high_3 + 0.2 * atr
        sl_atr = entry + sl_mult * atr
        sl = min(sl_struct, sl_atr)
        sl = min(sl, entry + mode_cfg["max_sl_atr_mult"] * atr)

    risk = abs(entry - sl)
    if risk < min_stop: return {"decision": "NO_SIGNAL", "reason": "SL_TIGHT"}
    if spread / risk > float(sym_cfg["max_spread_to_sl_ratio"]):
        return {"decision": "NO_SIGNAL", "reason": "SPREAD"}
    sl = round_to_tick(sl, tick, digits)
    tp_rrs = (tp1_rr, tp_mult[1], tp_mult[2])
    if direction == "BUY":
        tp1 = round_to_tick(entry + risk * tp_rrs[0], tick, digits)
        tp2 = round_to_tick(entry + risk * tp_rrs[1], tick, digits)
        tp3 = round_to_tick(entry + risk * tp_rrs[2], tick, digits)
    else:
        tp1 = round_to_tick(entry - risk * tp_rrs[0], tick, digits)
        tp2 = round_to_tick(entry - risk * tp_rrs[1], tick, digits)
        tp3 = round_to_tick(entry - risk * tp_rrs[2], tick, digits)

    ok, r = validate_price_order(direction, entry, sl, tp1, tp2, tp3, min_stop,
                                  min_tp1_rr=float(GLOBAL_CONFIG["min_tp1_rr"]))
    if not ok: return {"decision": "NO_SIGNAL", "reason": f"ORDER({r})"}

    zone = max(min(atr * mode_cfg["entry_zone_atr_mult"],
                    entry * mode_cfg["entry_zone_max_pct"]), tick * 10.0)
    lot, risk_usd, risk_pct, margin, ok_risk, rr = calculate_lot_and_risk(
        entry, sl, sym_cfg, GLOBAL_CONFIG["account_balance_usd"],
        GLOBAL_CONFIG["risk_per_trade_pct"])
    if not ok_risk: return {"decision": "NO_SIGNAL", "reason": rr}

    return {"decision": direction, "direction": direction, "strategy": "TREND",
            "entry": entry, "entry_min": round_to_tick(entry - zone, tick, digits),
            "entry_max": round_to_tick(entry + zone, tick, digits),
            "sl": sl, "tp1": tp1, "tp2": tp2, "tp3": tp3,
            "tp_weights": compute_discrete_tp_weights(lot, mode_cfg["tp_weights"]),
            "lot": lot, "risk_usd": risk_usd, "risk_pct": risk_pct,
            "margin_usd": margin, "regime": "TREND",
            "adx": round(adx, 1), "er": round(er, 2), "slope": round(ema50_slope, 2),
            "ctx_bias": ctx_bias, "eur_bias": eur_bias,
            "spread": round(spread, digits), "slippage": round(slip, digits),
            "bar_ts_utc": bar_ts.strftime("%Y-%m-%dT%H:%M:%SZ")}


def _sig_b_range(p_df: pd.DataFrame, c_df: pd.DataFrame, m_df: Optional[pd.DataFrame],
                  eur_df: Optional[pd.DataFrame], idx: int, sym_cfg: Dict,
                  mode_cfg: Dict, params: Dict[str, Any]) -> Dict[str, Any]:
    row = p_df.iloc[idx]
    bar_ts = row["timestamp"]
    if not in_killzone(bar_ts.to_pydatetime(), mode_cfg["killzone"]):
        return {"decision": "NO_SIGNAL", "reason": "KILLZONE"}
    regime = classify_regime(row)
    if regime != "RANGE":
        return {"decision": "NO_SIGNAL", "reason": f"REGIME_{regime}"}

    adx = float(row["adx14"])
    er = float(row["er20"])
    close = float(row["close"])
    atr = float(row["atr14"])
    bb_std = float(params["bb_std"])
    sma20 = float(row["bb_mid"])
    std = max((float(row["bb_upper_2"]) - sma20) / 2.0, EPS)
    upper = sma20 + bb_std * std
    lower = sma20 - bb_std * std
    z = float(row["zscore20"])

    p_tf = mode_cfg["primary_tf"]
    ctx_bias = _htf_bias(c_df, bar_ts, p_tf, mode_cfg["context_tf"])

    if close <= lower + 0.3 * atr and z <= -1.5:
        direction = "BUY"
    elif close >= upper - 0.3 * atr and z >= 1.5:
        direction = "SELL"
    else:
        return {"decision": "NO_SIGNAL", "reason": f"NO_EXTREME(z={z:+.2f})"}

    if direction == "BUY" and ctx_bias == "BEAR":
        return {"decision": "NO_SIGNAL", "reason": "CTX_BEAR"}
    if direction == "SELL" and ctx_bias == "BULL":
        return {"decision": "NO_SIGNAL", "reason": "CTX_BULL"}

    o = float(row["open"]); lo = float(row["low"]); hi = float(row["high"])
    if direction == "BUY":
        if not (close > o or (min(o, close) - lo) / max(hi - lo, EPS) >= 0.4):
            return {"decision": "NO_SIGNAL", "reason": "NO_REJECT"}
    else:
        if not (close < o or (hi - max(o, close)) / max(hi - lo, EPS) >= 0.4):
            return {"decision": "NO_SIGNAL", "reason": "NO_REJECT"}

    tick = float(sym_cfg["tick_size"]); digits = int(sym_cfg["digits"])
    spread = float(sym_cfg["spread_points"]) * tick
    slip = float(sym_cfg["slippage_points"]) * tick
    min_stop = max(float(sym_cfg["min_stop_ticks"]) * tick, spread * 2.5)

    entry = round_to_tick(close, tick, digits)
    tp1_rr = float(params["tp1_rr"]) * 1.5

    if direction == "BUY":
        sl = min(lower - 0.3 * atr, float(row["low_3"]) - 0.2 * atr)
        target = sma20
        risk_dist = entry - sl
        if risk_dist <= 0: return {"decision": "NO_SIGNAL", "reason": "BAD_SL"}
        max_reward = min(max(target - entry, risk_dist * tp1_rr), 3.0 * atr)
        tp_reward = max(max_reward, risk_dist * float(GLOBAL_CONFIG["min_tp1_rr"]))
        tp1 = round_to_tick(entry + tp_reward, tick, digits)
        tp2 = round_to_tick(entry + tp_reward * 1.6, tick, digits)
        tp3 = round_to_tick(entry + tp_reward * 2.2, tick, digits)
    else:
        sl = max(upper + 0.3 * atr, float(row["high_3"]) + 0.2 * atr)
        target = sma20
        risk_dist = sl - entry
        if risk_dist <= 0: return {"decision": "NO_SIGNAL", "reason": "BAD_SL"}
        max_reward = min(max(entry - target, risk_dist * tp1_rr), 3.0 * atr)
        tp_reward = max(max_reward, risk_dist * float(GLOBAL_CONFIG["min_tp1_rr"]))
        tp1 = round_to_tick(entry - tp_reward, tick, digits)
        tp2 = round_to_tick(entry - tp_reward * 1.6, tick, digits)
        tp3 = round_to_tick(entry - tp_reward * 2.2, tick, digits)

    if abs(entry - sl) < min_stop: return {"decision": "NO_SIGNAL", "reason": "SL_TIGHT"}
    if spread / max(abs(entry - sl), EPS) > float(sym_cfg["max_spread_to_sl_ratio"]):
        return {"decision": "NO_SIGNAL", "reason": "SPREAD"}
    sl = round_to_tick(sl, tick, digits)
    ok, r = validate_price_order(direction, entry, sl, tp1, tp2, tp3, min_stop,
                                  min_tp1_rr=float(GLOBAL_CONFIG["min_tp1_rr"]))
    if not ok: return {"decision": "NO_SIGNAL", "reason": f"ORDER({r})"}

    zone = max(min(atr * mode_cfg["entry_zone_atr_mult"],
                    entry * mode_cfg["entry_zone_max_pct"]), tick * 10.0)
    lot, risk_usd, risk_pct, margin, ok_risk, rr = calculate_lot_and_risk(
        entry, sl, sym_cfg, GLOBAL_CONFIG["account_balance_usd"],
        GLOBAL_CONFIG["risk_per_trade_pct"])
    if not ok_risk: return {"decision": "NO_SIGNAL", "reason": rr}

    eur_bias = _eur_bias(eur_df, bar_ts)
    return {"decision": direction, "direction": direction, "strategy": "RANGE",
            "entry": entry, "entry_min": round_to_tick(entry - zone, tick, digits),
            "entry_max": round_to_tick(entry + zone, tick, digits),
            "sl": sl, "tp1": tp1, "tp2": tp2, "tp3": tp3,
            "tp_weights": compute_discrete_tp_weights(lot, mode_cfg["tp_weights"]),
            "lot": lot, "risk_usd": risk_usd, "risk_pct": risk_pct,
            "margin_usd": margin, "regime": "RANGE",
            "adx": round(adx, 1), "er": round(er, 2), "zscore": round(z, 2),
            "ctx_bias": ctx_bias, "eur_bias": eur_bias,
            "spread": round(spread, digits), "slippage": round(slip, digits),
            "bar_ts_utc": bar_ts.strftime("%Y-%m-%dT%H:%M:%SZ")}


def _sig_c_breakout(p_df: pd.DataFrame, c_df: pd.DataFrame, m_df: Optional[pd.DataFrame],
                     eur_df: Optional[pd.DataFrame], idx: int, sym_cfg: Dict,
                     mode_cfg: Dict, params: Dict[str, Any]) -> Dict[str, Any]:
    row = p_df.iloc[idx]
    bar_ts = row["timestamp"]
    if not in_killzone(bar_ts.to_pydatetime(), mode_cfg["killzone"]):
        return {"decision": "NO_SIGNAL", "reason": "KILLZONE"}
    regime = classify_regime(row)
    if regime != "COMPRESSION":
        return {"decision": "NO_SIGNAL", "reason": f"REGIME_{regime}"}

    close = float(row["close"])
    atr = float(row["atr14"])
    high_prior = float(row["high_20_prior"])
    low_prior = float(row["low_20_prior"])
    vol_z = float(row["vol_z"])
    buf = float(params["breakout_buffer"]) * atr
    tp1_rr = float(params["tp1_rr"])

    if close > high_prior + buf and vol_z >= 0.0:
        direction = "BUY"
    elif close < low_prior - buf and vol_z >= 0.0:
        direction = "SELL"
    else:
        return {"decision": "NO_SIGNAL", "reason": f"NO_BREAKOUT(vol_z={vol_z:+.2f})"}

    p_tf = mode_cfg["primary_tf"]
    ctx_bias = _htf_bias(c_df, bar_ts, p_tf, mode_cfg["context_tf"])
    if direction == "BUY" and ctx_bias == "BEAR":
        return {"decision": "NO_SIGNAL", "reason": "CTX_BEAR"}
    if direction == "SELL" and ctx_bias == "BULL":
        return {"decision": "NO_SIGNAL", "reason": "CTX_BULL"}
    eur_bias = _eur_bias(eur_df, bar_ts)
    if (direction == "BUY" and eur_bias == "BEAR") or (direction == "SELL" and eur_bias == "BULL"):
        return {"decision": "NO_SIGNAL", "reason": f"EUR({eur_bias})"}

    tick = float(sym_cfg["tick_size"]); digits = int(sym_cfg["digits"])
    spread = float(sym_cfg["spread_points"]) * tick
    slip = float(sym_cfg["slippage_points"]) * tick
    min_stop = max(float(sym_cfg["min_stop_ticks"]) * tick, spread * 2.5)

    entry = round_to_tick(close, tick, digits)
    if direction == "BUY":
        sl = low_prior - 0.3 * atr
        risk_dist = entry - sl
        range_h = high_prior - low_prior
        tp_reward = max(range_h * tp1_rr, risk_dist * 1.5)
        tp1 = round_to_tick(entry + tp_reward, tick, digits)
        tp2 = round_to_tick(entry + tp_reward * 1.6, tick, digits)
        tp3 = round_to_tick(entry + tp_reward * 2.2, tick, digits)
    else:
        sl = high_prior + 0.3 * atr
        risk_dist = sl - entry
        range_h = high_prior - low_prior
        tp_reward = max(range_h * tp1_rr, risk_dist * 1.5)
        tp1 = round_to_tick(entry - tp_reward, tick, digits)
        tp2 = round_to_tick(entry - tp_reward * 1.6, tick, digits)
        tp3 = round_to_tick(entry - tp_reward * 2.2, tick, digits)

    if abs(entry - sl) < min_stop: return {"decision": "NO_SIGNAL", "reason": "SL_TIGHT"}
    if spread / max(abs(entry - sl), EPS) > float(sym_cfg["max_spread_to_sl_ratio"]):
        return {"decision": "NO_SIGNAL", "reason": "SPREAD"}
    sl = round_to_tick(sl, tick, digits)
    ok, r = validate_price_order(direction, entry, sl, tp1, tp2, tp3, min_stop,
                                  min_tp1_rr=float(GLOBAL_CONFIG["min_tp1_rr"]))
    if not ok: return {"decision": "NO_SIGNAL", "reason": f"ORDER({r})"}

    zone = max(min(atr * mode_cfg["entry_zone_atr_mult"],
                    entry * mode_cfg["entry_zone_max_pct"]), tick * 10.0)
    lot, risk_usd, risk_pct, margin, ok_risk, rr = calculate_lot_and_risk(
        entry, sl, sym_cfg, GLOBAL_CONFIG["account_balance_usd"],
        GLOBAL_CONFIG["risk_per_trade_pct"])
    if not ok_risk: return {"decision": "NO_SIGNAL", "reason": rr}

    return {"decision": direction, "direction": direction, "strategy": "BREAKOUT",
            "entry": entry, "entry_min": round_to_tick(entry - zone, tick, digits),
            "entry_max": round_to_tick(entry + zone, tick, digits),
            "sl": sl, "tp1": tp1, "tp2": tp2, "tp3": tp3,
            "tp_weights": compute_discrete_tp_weights(lot, mode_cfg["tp_weights"]),
            "lot": lot, "risk_usd": risk_usd, "risk_pct": risk_pct,
            "margin_usd": margin, "regime": "COMPRESSION",
            "vol_z": round(vol_z, 2), "ctx_bias": ctx_bias, "eur_bias": eur_bias,
            "spread": round(spread, digits), "slippage": round(slip, digits),
            "bar_ts_utc": bar_ts.strftime("%Y-%m-%dT%H:%M:%SZ")}


def evaluate_strategy(strategy: str, p_df: pd.DataFrame, c_df: pd.DataFrame,
                       m_df: Optional[pd.DataFrame], eur_df: Optional[pd.DataFrame],
                       idx: int, sym_cfg: Dict, mode_cfg: Dict,
                       params: Dict[str, Any]) -> Dict[str, Any]:
    if strategy == "TREND":
        return _sig_a_trend(p_df, c_df, m_df, eur_df, idx, sym_cfg, mode_cfg, params)
    if strategy == "RANGE":
        return _sig_b_range(p_df, c_df, m_df, eur_df, idx, sym_cfg, mode_cfg, params)
    if strategy == "BREAKOUT":
        return _sig_c_breakout(p_df, c_df, m_df, eur_df, idx, sym_cfg, mode_cfg, params)
    return {"decision": "NO_SIGNAL", "reason": "UNKNOWN_STRATEGY"}


def evaluate_portfolio(p_df: pd.DataFrame, c_df: pd.DataFrame, m_df: Optional[pd.DataFrame],
                        eur_df: Optional[pd.DataFrame], idx: int, sym_cfg: Dict,
                        mode_cfg: Dict,
                        strategy_params: Dict[str, Dict[str, Any]],
                        healthy_strategies: List[str]) -> Dict[str, Any]:
    if not healthy_strategies:
        return {"decision": "NO_SIGNAL", "reason": "NO_HEALTHY_STRATEGY"}
    signals = []
    for strat in healthy_strategies:
        params = strategy_params.get(strat, {})
        sig = evaluate_strategy(strat, p_df, c_df, m_df, eur_df, idx, sym_cfg, mode_cfg, params)
        if sig["decision"] in ("BUY", "SELL"):
            signals.append(sig)
    if not signals:
        return {"decision": "NO_SIGNAL", "reason": "NO_STRATEGY_SIGNAL"}
    directions = set(s["direction"] for s in signals)
    if len(directions) > 1:
        return {"decision": "NO_SIGNAL", "reason": "CONFLICT"}
    priority = {"TREND": 3, "BREAKOUT": 2, "RANGE": 1}
    signals.sort(key=lambda s: priority.get(s["strategy"], 0), reverse=True)
    best = signals[0]
    best["confirmed_by"] = [s["strategy"] for s in signals]
    return best


def simulate(p_df: pd.DataFrame, c_df: pd.DataFrame, m_df: Optional[pd.DataFrame],
              eur_df: Optional[pd.DataFrame], start: int, end: int,
              sym_cfg: Dict, mode_cfg: Dict, strategy: str, params: Dict[str, Any],
              rejections: Optional[Dict[str, int]] = None) -> Dict[str, Any]:
    tick = float(sym_cfg["tick_size"])
    spread = float(sym_cfg["spread_points"]) * tick
    slip = float(sym_cfg["slippage_points"]) * tick
    cost_half = (spread * 0.5) + slip

    equity, eq_curve, trade_rs = 1.0, [1.0], []
    peak, max_dd = 1.0, 0.0
    i = max(start, 60)
    cooldown_bars = int(mode_cfg["cooldown_bars"])
    max_hold = int(mode_cfg["max_hold_bars"])

    while i < end - 2:
        row = p_df.iloc[i]
        bar_ts = row["timestamp"]
        if not in_killzone(bar_ts.to_pydatetime(), mode_cfg["killzone"]):
            i += 1; continue
        sig = evaluate_strategy(strategy, p_df, c_df, m_df, eur_df, i, sym_cfg, mode_cfg, params)
        if sig["decision"] not in ("BUY", "SELL"):
            if rejections is not None:
                key = str(sig.get("reason", "OTHER")).split("(")[0]
                rejections[key] = rejections.get(key, 0) + 1
            i += 1; continue
        direction = sig["direction"]
        next_open = float(p_df["open"].iloc[i + 1])
        if not (sig["entry_min"] <= next_open <= sig["entry_max"]):
            if rejections is not None:
                rejections["FILL_MISS"] = rejections.get("FILL_MISS", 0) + 1
            i += 1; continue
        fill = next_open + cost_half if direction == "BUY" else next_open - cost_half
        sl = float(sig["sl"])
        tp1, tp2, tp3 = float(sig["tp1"]), float(sig["tp2"]), float(sig["tp3"])
        risk = abs(fill - sl)
        if risk <= EPS: i += 1; continue
        max_sl_dist = fill * float(GLOBAL_CONFIG["max_sl_pct_of_price"]) / 100.0
        if risk > max_sl_dist:
            if rejections is not None:
                rejections["SL_TOO_FAR_AT_FILL"] = rejections.get("SL_TOO_FAR_AT_FILL", 0) + 1
            i += 1; continue

        tp_weights = sig["tp_weights"]
        single = sig["lot"] <= 0.015
        rem_w = 1.0; realized = 0.0; hit1, hit2 = False, False
        active_sl = sl
        exit_bar = min(end - 1, i + max_hold)
        be_trigger = fill + risk if direction == "BUY" else fill - risk

        for j in range(i + 1, min(end, i + max_hold + 1)):
            h = float(p_df["high"].iloc[j]); l = float(p_df["low"].iloc[j])
            c = float(p_df["close"].iloc[j])
            if single:
                if direction == "BUY":
                    if l <= active_sl:
                        realized = (active_sl - cost_half - fill) / risk; exit_bar = j; break
                    if h >= tp2:
                        realized = (tp2 - cost_half - fill) / risk; exit_bar = j; break
                    if h >= tp1: active_sl = max(active_sl, fill + cost_half)
                    elif h >= be_trigger: active_sl = max(active_sl, fill)
                else:
                    if h >= active_sl:
                        realized = (fill - (active_sl + cost_half)) / risk; exit_bar = j; break
                    if l <= tp2:
                        realized = (fill - (tp2 + cost_half)) / risk; exit_bar = j; break
                    if l <= tp1: active_sl = min(active_sl, fill - cost_half)
                    elif l <= be_trigger: active_sl = min(active_sl, fill)
                if j == min(end - 1, i + max_hold):
                    realized = ((c - cost_half - fill) / risk if direction == "BUY"
                                 else (fill - (c + cost_half)) / risk)
                    exit_bar = j
                continue
            if direction == "BUY":
                if l <= active_sl:
                    realized += rem_w * (((active_sl - cost_half) - fill) / risk)
                    rem_w = 0; exit_bar = j; break
                if not hit1 and h >= tp1:
                    hit1 = True; w1 = tp_weights[0]
                    if w1 > 0: realized += w1 * (((tp1 - cost_half) - fill) / risk); rem_w -= w1
                    active_sl = max(active_sl, fill + cost_half)
                if not hit2 and h >= tp2 and rem_w > EPS:
                    hit2 = True; w2 = min(rem_w, tp_weights[1])
                    if w2 > 0: realized += w2 * (((tp2 - cost_half) - fill) / risk); rem_w -= w2
                    active_sl = max(active_sl, tp1)
                    if rem_w <= EPS: exit_bar = j; break
                if h >= tp3 and rem_w > EPS:
                    realized += rem_w * (((tp3 - cost_half) - fill) / risk)
                    rem_w = 0; exit_bar = j; break
                if j == min(end - 1, i + max_hold) and rem_w > EPS:
                    realized += rem_w * (((c - cost_half) - fill) / risk)
                    rem_w = 0; exit_bar = j
            else:
                if h >= active_sl:
                    realized += rem_w * ((fill - (active_sl + cost_half)) / risk)
                    rem_w = 0; exit_bar = j; break
                if not hit1 and l <= tp1:
                    hit1 = True; w1 = tp_weights[0]
                    if w1 > 0: realized += w1 * ((fill - (tp1 + cost_half)) / risk); rem_w -= w1
                    active_sl = min(active_sl, fill - cost_half)
                if not hit2 and l <= tp2 and rem_w > EPS:
                    hit2 = True; w2 = min(rem_w, tp_weights[1])
                    if w2 > 0: realized += w2 * ((fill - (tp2 + cost_half)) / risk); rem_w -= w2
                    active_sl = min(active_sl, tp1)
                    if rem_w <= EPS: exit_bar = j; break
                if l <= tp3 and rem_w > EPS:
                    realized += rem_w * ((fill - (tp3 + cost_half)) / risk)
                    rem_w = 0; exit_bar = j; break
                if j == min(end - 1, i + max_hold) and rem_w > EPS:
                    realized += rem_w * ((fill - (c + cost_half)) / risk)
                    rem_w = 0; exit_bar = j

        rf = float(sig["risk_pct"]) / 100.0
        equity *= max(0.05, 1.0 + realized * rf)
        eq_curve.append(equity); trade_rs.append(realized)
        peak = max(peak, equity)
        max_dd = max(max_dd, (peak - equity) / max(peak, EPS))
        i = exit_bar + cooldown_bars

    trades = len(trade_rs)
    wins = sum(1 for r in trade_rs if r > 0)
    gw = sum(r for r in trade_rs if r > 0)
    gl = abs(sum(r for r in trade_rs if r < 0))
    pf = gw / gl if gl > EPS else (3.0 if gw > 0 else 0.0)
    exp = float(np.mean(trade_rs)) if trades > 0 else 0.0
    std = float(np.std(trade_rs, ddof=1)) if trades > 1 else 0.0
    t = (exp / (std / math.sqrt(trades) + EPS)) if trades > 1 else 0.0
    wr = (wins / trades) * 100.0 if trades > 0 else 0.0

    return {"trades": trades, "wins": wins, "win_rate_pct": round(wr, 1),
            "profit_factor": round(pf, 2), "expectancy_r": round(exp, 3),
            "t_stat_r": round(t, 2),
            "max_drawdown_pct": round(max_dd * 100.0, 2),
            "net_return_pct": round((equity - 1.0) * 100.0, 2),
            "equity_curve": eq_curve}


def _fold_ok(fr: Dict[str, Any], min_fold: int, max_neg: float,
              min_fold_e: float) -> Tuple[bool, str]:
    tr = int(fr.get("trades", 0)); e = float(fr.get("expectancy_r", 0.0))
    if tr == 0: return True, "EMPTY"
    if tr < min_fold: return True, f"SKIP({tr})"
    if e <= max_neg: return False, f"COLLAPSE({e:+.2f})"
    if e < min_fold_e: return False, f"WEAK_E({e:+.2f}<{min_fold_e:+.2f})"
    return True, "OK"


def optimize_strategy(strategy: str, p_df: pd.DataFrame, c_df: pd.DataFrame,
                       m_df: Optional[pd.DataFrame], eur_df: Optional[pd.DataFrame],
                       sym_cfg: Dict, mode_cfg: Dict, auditor: ForensicAuditor,
                       symbol: str, mode: str) -> Dict[str, Any]:
    cfg = STRATEGIES_CONFIG[strategy]
    max_bars = int(GLOBAL_CONFIG["max_bt_bars"])
    bt = p_df.tail(max_bars).reset_index(drop=True) if len(p_df) > max_bars else p_df
    n = len(bt)
    split = max(100, int(n * GLOBAL_CONFIG["is_split_ratio"]))
    split = min(split, n - 40)
    min_tr = int(GLOBAL_CONFIG["min_is_trades"])

    def _score(res: Dict[str, Any]) -> float:
        penalty = (0.0 if res["trades"] >= min_tr
                   else (min_tr - res["trades"]) * 5.0)
        return (res["expectancy_r"] * 25.0 + res["t_stat_r"] * 3.5
                + min(res["profit_factor"], 3.5) * 8.0
                + res["net_return_pct"] * 0.30
                - res["max_drawdown_pct"] * 1.8 - penalty)

    best = dict(cfg["default"])
    best_is = simulate(bt, c_df, m_df, eur_df, 60, split, sym_cfg, mode_cfg,
                        strategy, best)
    best_is["_obj"] = _score(best_is)

    grid = cfg["grid"]; param_keys = cfg["params"]
    rejections: Dict[str, int] = {}
    for k1 in grid[param_keys[0]]:
        for k2 in grid[param_keys[1]]:
            p = {param_keys[0]: k1, param_keys[1]: k2}
            res = simulate(bt, c_df, m_df, eur_df, 60, split, sym_cfg, mode_cfg,
                            strategy, p, rejections=rejections)
            res["_obj"] = _score(res)
            if res["_obj"] > best_is["_obj"]:
                best_is = res; best = p

    oos = simulate(bt, c_df, m_df, eur_df, split, n, sym_cfg, mode_cfg,
                    strategy, best, rejections=rejections)

    n_folds = int(GLOBAL_CONFIG["n_walk_forward_folds"])
    oos_range = n - split
    fold_size = max(20, oos_range // n_folds)
    folds = []
    fold_start = split
    for k in range(n_folds):
        fold_end = split + fold_size * (k + 1) if k < n_folds - 1 else n
        if fold_end <= fold_start: break
        fr = simulate(bt, c_df, m_df, eur_df, fold_start, fold_end, sym_cfg,
                       mode_cfg, strategy, best)
        folds.append(fr); fold_start = fold_end

    min_oos_tr = int(GLOBAL_CONFIG["min_oos_trades"])
    min_fold = int(GLOBAL_CONFIG["min_fold_trades"])
    max_neg = float(GLOBAL_CONFIG["max_fold_neg_r"])
    min_fold_e = float(GLOBAL_CONFIG["min_fold_e"])
    fold_results = [_fold_ok(f, min_fold, max_neg, min_fold_e) for f in folds]
    folds_ok = all(ok for ok, _ in fold_results)

    is_ok = (best_is["trades"] >= int(GLOBAL_CONFIG["min_is_trades"])
             and best_is["profit_factor"] >= float(GLOBAL_CONFIG["min_is_pf"])
             and best_is["expectancy_r"] >= float(GLOBAL_CONFIG["min_is_e"]))
    oos_ok = (oos["trades"] >= min_oos_tr
              and oos["profit_factor"] >= float(GLOBAL_CONFIG["min_oos_pf"])
              and oos["expectancy_r"] >= float(GLOBAL_CONFIG["min_oos_e"]))
    healthy = is_ok and oos_ok and folds_ok

    failures = []
    if best_is["trades"] < int(GLOBAL_CONFIG["min_is_trades"]):
        failures.append(f"IS_TRADES({best_is['trades']})")
    if best_is["profit_factor"] < float(GLOBAL_CONFIG["min_is_pf"]):
        failures.append(f"IS_PF({best_is['profit_factor']:.2f})")
    if best_is["expectancy_r"] < float(GLOBAL_CONFIG["min_is_e"]):
        failures.append(f"IS_E({best_is['expectancy_r']:+.3f})")
    if oos["trades"] < min_oos_tr: failures.append(f"OOS_TRADES({oos['trades']})")
    if oos["profit_factor"] < float(GLOBAL_CONFIG["min_oos_pf"]):
        failures.append(f"OOS_PF({oos['profit_factor']:.2f})")
    if oos["expectancy_r"] < float(GLOBAL_CONFIG["min_oos_e"]):
        failures.append(f"OOS_E({oos['expectancy_r']:+.3f})")
    for k, (ok, tag) in enumerate(fold_results):
        if not ok: failures.append(f"F{k+1}({tag})")

    status = "HEALTHY" if healthy else "UNPROVEN"
    gate = "PASS" if not failures else " | ".join(failures)

    auditor.log("STRATEGY_VALIDATION", symbol, f"{mode}:{strategy}",
                mode_cfg["primary_tf"], status,
                f"IS={best_is['trades']}t(PF:{best_is['profit_factor']:.2f},E:{best_is['expectancy_r']:+.3f}) | "
                f"OOS={oos['trades']}t(PF:{oos['profit_factor']:.2f},E:{oos['expectancy_r']:+.3f}R) | "
                f"folds={len(folds)} | gate={gate}",
                {"params": best,
                 "is": {k: v for k, v in best_is.items() if k not in ("equity_curve", "_obj")},
                 "oos": {k: v for k, v in oos.items() if k != "equity_curve"},
                 "folds": [{k: v for k, v in f.items() if k != "equity_curve"} for f in folds],
                 "rejections": dict(sorted(rejections.items(), key=lambda x: -x[1])[:6])})

    return {"strategy": strategy, "mode": mode, "params": best,
            "is": best_is, "oos": oos, "folds": folds,
            "healthy": healthy, "gate_reason": gate}


def render_chart(results: List[Dict[str, Any]], path: str) -> None:
    n = max(len(results), 1); rows = max(1, math.ceil(n / 2))
    fig, axes = plt.subplots(rows, 2, figsize=(13, 3.6 * rows), dpi=130)
    fig.patch.set_facecolor("#0d1117")
    flat = np.atleast_1d(axes).flatten()
    for idx, ax in enumerate(flat):
        ax.set_facecolor("#161b22"); ax.tick_params(colors="#c9d1d9", labelsize=8)
        for sp in ax.spines.values(): sp.set_color("#30363d")
        if idx >= len(results):
            ax.set_visible(False); continue
        r = results[idx]
        is_eq, oos_eq = r["is"]["equity_curve"], r["oos"]["equity_curve"]
        scale = is_eq[-1] if is_eq else 1.0
        comb = list(is_eq) + [scale * x for x in oos_eq[1:]]
        if not comb:
            ax.set_visible(False); continue
        xs = list(range(len(comb))); sx = max(0, len(is_eq) - 1)
        ax.plot(xs[:sx+1], comb[:sx+1], color="#58a6ff", lw=1.8, label="IS")
        if len(comb) > sx + 1:
            ax.plot(xs[sx:], comb[sx:], color="#3fb950", lw=2.0, label="OOS")
        ax.axvline(sx, color="#f0883e", ls="--", lw=1.0, alpha=0.85)
        ax.axhline(1.0, color="#8b949e", ls=":", lw=0.9, alpha=0.6)
        oos, i_s = r["oos"], r["is"]
        gate = "[OK]" if r["healthy"] else "[--]"
        ax.set_title(f"{gate} {r['strategy']} | {r['mode']} — "
                     f"IS PF:{i_s['profit_factor']:.2f}({i_s['trades']}t) "
                     f"OOS PF:{oos['profit_factor']:.2f} E:{oos['expectancy_r']:+.2f}R({oos['trades']}t)",
                     color="#f0f6fc", fontsize=8.5, fontweight="bold", pad=8)
        ax.set_xlabel("Trades", color="#8b949e", fontsize=8)
        ax.set_ylabel("Equity", color="#8b949e", fontsize=8)
        ax.grid(color="#21262d", lw=0.6)
        ax.legend(loc="upper left", fontsize=7.5, facecolor="#0d1117",
                  edgecolor="#30363d", labelcolor="#c9d1d9")
    fig.suptitle(f"XAUUSD V7.0 (V5.2) Triple-Edge | {utc_now().strftime('%Y-%m-%d %H:%M UTC')}",
                 color="#f0f6fc", fontsize=11, fontweight="bold", y=0.99)
    plt.tight_layout(rect=[0, 0, 1, 0.96])
    fig.savefig(path, facecolor=fig.get_facecolor()); plt.close(fig)


def _esc(v: Any) -> str: return html.escape(str(v), quote=False)


def _tg(method: str, payload: Optional[Dict] = None, files: Optional[Dict] = None,
        timeout: float = 12.0) -> Optional[Dict]:
    token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    if not token: return None
    url = f"https://api.telegram.org/bot{token}/{method}"
    backoff = 1.0
    for _ in range(4):
        try:
            if files:
                r = requests.post(url, data=payload, files=files, timeout=timeout)
            else:
                r = requests.post(url, json=payload or {}, timeout=timeout)
            if r.status_code == 200:
                try:
                    d = r.json()
                    return d if d.get("ok") else None
                except ValueError:
                    return None
            if r.status_code == 429:
                try:
                    ra = float(r.json().get("parameters", {}).get("retry_after", backoff))
                except (ValueError, TypeError):
                    ra = backoff
                time.sleep(min(ra + 0.5, 15.0))
                backoff *= 2.0
                continue
            if r.status_code >= 500:
                time.sleep(backoff); backoff *= 2.0; continue
            return None
        except requests.RequestException:
            time.sleep(backoff); backoff *= 2.0
    return None


def tg_send(text: str, chat_id: Optional[str] = None) -> bool:
    chat = (chat_id or os.getenv("TELEGRAM_CHAT_ID", "")).strip()
    if not chat: return False
    return _tg("sendMessage", {"chat_id": chat, "text": text,
                                "parse_mode": "HTML",
                                "disable_web_page_preview": True}) is not None


def tg_send_photo(path: str, caption: str = "") -> bool:
    chat = os.getenv("TELEGRAM_CHAT_ID", "").strip()
    if not chat or not Path(path).exists(): return False
    try:
        with open(path, "rb") as f:
            return _tg("sendPhoto",
                       {"chat_id": chat, "caption": caption, "parse_mode": "HTML"},
                       files={"photo": f}, timeout=25.0) is not None
    except OSError:
        return False


def dc_send(text: str) -> None:
    url = os.getenv("DISCORD_WEBHOOK_URL", "").strip()
    if not url: return
    clean = (html.unescape(text).replace("<b>", "**").replace("</b>", "**")
             .replace("<code>", "`").replace("</code>", "`"))
    for _ in range(3):
        try:
            r = requests.post(url, json={"content": clean}, timeout=10.0)
            if r.status_code in (200, 204): return
            if r.status_code == 429 or r.status_code >= 500:
                time.sleep(2.0); continue
            return
        except requests.RequestException: time.sleep(2.0)


def fmt_signal(sig: Dict, digits: int) -> str:
    e = format_price(sig["entry"], digits)
    emin = format_price(sig["entry_min"], digits)
    emax = format_price(sig["entry_max"], digits)
    sl = format_price(sig["sl"], digits)
    tp1 = format_price(sig["tp1"], digits)
    tp2 = format_price(sig["tp2"], digits)
    tp3 = format_price(sig["tp3"], digits)
    risk = abs(sig["entry"] - sig["sl"])
    one_r = format_price(sig["entry"] + risk if sig["direction"] == "BUY"
                          else sig["entry"] - risk, digits)
    lot = float(sig["lot"])
    strat_icon = {"TREND": "📈", "RANGE": "🔄", "BREAKOUT": "🚀"}.get(sig["strategy"], "🎯")
    confirmed = sig.get("confirmed_by", [sig["strategy"]])
    confirm_str = " + ".join(confirmed) if len(confirmed) > 1 else confirmed[0]

    if lot <= 0.015:
        exec_plan = ("🎯 <b>EKSEKUSI 0.01 LOT</b>\n"
                     f"  • CLOSE 100% di <b>TP2</b> ({tp2})\n"
                     f"  • Trail: +1.00R @ {one_r} → SL → BE\n"
                     f"  • Trail: TP1 @ {tp1} → SL → BE ({e})")
    else:
        w1, w2, w3 = sig["tp_weights"]
        exec_plan = (f"🎯 <b>EKSEKUSI {lot:.2f} LOT (SPLIT)</b>\n"
                     f"  • TP1: {tp1} → close {w1*100:.0f}% | SL→BE\n"
                     f"  • TP2: {tp2} → close {w2*100:.0f}% | SL→TP1\n"
                     f"  • TP3: {tp3} → close {w3*100:.0f}% (runner)")

    lines = []
    # V5.2: stale warning
    bar_ts_utc = sig.get("bar_ts_utc")
    if bar_ts_utc:
        try:
            bt = datetime.fromisoformat(bar_ts_utc.replace("Z", "+00:00"))
            age_min = (utc_now() - bt).total_seconds() / 60.0
            if age_min > GLOBAL_CONFIG["stale_signal_warn_min"]:
                lines.append(f"⚠️ <b>CATCH-UP SIGNAL</b> — bar dari {age_min:.0f} menit lalu")
                lines.append("")
        except ValueError: pass

    lines.extend([f"{strat_icon} <b>XAUUSD {sig['mode']}</b> | <b>{sig['direction']}</b>",
                  "━━━━━━━━━━━━━━━━━━━━━━━━",
                  f"⏰ Signal: {utc_now().strftime('%H:%M UTC')} | Bar: {bar_ts_utc or '—'}",
                  f"🎯 Strategy: <b>{confirm_str}</b> | Regime: <b>{sig['regime']}</b>"])

    if sig["strategy"] == "TREND":
        lines.append(f"📊 ADX {sig.get('adx', 0):.1f} | ER {sig.get('er', 0):.2f} | "
                     f"Slope {sig.get('slope', 0):+.2f}")
    elif sig["strategy"] == "RANGE":
        lines.append(f"📊 ADX {sig.get('adx', 0):.1f} | Z {sig.get('zscore', 0):+.2f}")
    elif sig["strategy"] == "BREAKOUT":
        lines.append(f"📊 Vol-Z {sig.get('vol_z', 0):+.2f}")

    lines.extend([f"🌐 EURUSD: {sig.get('eur_bias', '—')} | CTX: {sig.get('ctx_bias', '—')}",
                  f"📈 OOS PF: {float(sig['oos_pf']):.2f}",
                  "",
                  f"💹 ENTRY ZONE: {emin} — {emax}",
                  f"🎯 FILL: {e}",
                  f"🛡️ SL: {sl} (Risk: ${float(sig['risk_usd']):.2f} / {float(sig['risk_pct']):.2f}%)",
                  f"🎯 TP1: {tp1} | TP2: {tp2} | TP3: {tp3}",
                  "",
                  exec_plan,
                  "",
                  f"📦 Lot: <b>{lot:.2f}</b> | Margin: ${float(sig['margin_usd']):.2f}"])
    return "\n".join(lines)


def fmt_check(db: SignalDatabase) -> str:
    L = [f"📊 <b>BOT V7.0 (V5.2)</b> | {utc_now().strftime('%Y-%m-%d %H:%M UTC')}",
         "━━━━━━━━━━━━━━━━━━━━━━━━",
         f"💵 ${GLOBAL_CONFIG['account_balance_usd']:.2f} | "
         f"📈 Today: {db.count_today()}/{GLOBAL_CONFIG['max_daily_signals_total']}",
         f"📡 Emit: {'ON' if GLOBAL_CONFIG['emit_signals'] else 'VALIDATE-ONLY'}", ""]

    # Watermark info (V5.2)
    L.append("<b>🚩 Catch-up Watermarks</b>")
    for sym in SYMBOLS_CONFIG:
        for tf in ("M15", "H1"):
            ts_ns = get_last_processed_bar(db, sym, tf)
            if ts_ns:
                dt = datetime.fromtimestamp(ts_ns / 1e9, tz=timezone.utc)
                age_min = (utc_now() - dt).total_seconds() / 60.0
                L.append(f"  • {sym}/{tf}: {dt.strftime('%m-%d %H:%M')} UTC ({age_min:.0f}m lalu)")
            else:
                L.append(f"  • {sym}/{tf}: <i>belum diproses</i>")
    L.append("")

    eur = _load_raw(db, "EURUSD", "H4", ttl=24.0)
    if eur is not None and not eur.empty:
        eur_df = compute_indicators(eur, float(EURUSD_CFG["tick_size"]))
        L.append(f"🌐 EURUSD: {_eur_bias(eur_df, eur_df['timestamp'].iloc[-1])}")
        L.append("")

    L.append("<b>🔬 Strategy Validation</b>")
    any_v = False
    for strat_key in ["TREND", "RANGE", "BREAKOUT"]:
        for mode in MODE_CONFIG:
            vj = db.get_state(f"strat_{strat_key}_{mode}_{STRATEGY_LOGIC_VERSION}")
            if not vj: continue
            try:
                v = json.loads(vj)
                icon = "✅" if v.get("healthy") else "❌"
                is_m, oos = v.get("is", {}), v.get("oos", {})
                L.append(f"  {icon} <b>{strat_key}</b> {mode} — "
                         f"IS:{is_m.get('profit_factor', 0):.2f}({is_m.get('trades', 0)}t) "
                         f"OOS:{oos.get('profit_factor', 0):.2f}({oos.get('trades', 0)}t,"
                         f"E:{oos.get('expectancy_r', 0):+.2f}R)")
                if not v.get("healthy") and v.get("gate_reason"):
                    L.append(f"     <i>🚫 {_esc(str(v['gate_reason'])[:90])}</i>")
                any_v = True
            except (json.JSONDecodeError, KeyError, TypeError): continue
    if not any_v: L.append("  <i>Belum ada cache.</i>")
    L.append("")

    L.append("<b>📍 Last Signal</b>")
    for sym in SYMBOLS_CONFIG:
        last = db.last_signal(sym)
        if last:
            try:
                px = format_price(float(last["entry"]),
                                   int(SYMBOLS_CONFIG[sym]["digits"]))
                L.append(f"  • {sym}: <b>{last['direction']}</b> @ {px} "
                         f"({last['mode']}:{last.get('strategy', '?')})")
            except (ValueError, TypeError): pass
        else:
            L.append(f"  • {sym}: <i>belum ada</i>")
    return "\n".join(L)


def poll_tg(db: SignalDatabase, auditor: ForensicAuditor) -> None:
    if not os.getenv("TELEGRAM_BOT_TOKEN", "").strip(): return
    last = db.get_state("tg_id")
    payload: Dict = {"timeout": 0, "allowed_updates": ["message"]}
    if last:
        try: payload["offset"] = int(last) + 1
        except ValueError: pass
    data = _tg("getUpdates", payload, timeout=8.0)
    if not data or not data.get("ok"): return
    for upd in data.get("result", []) or []:
        try: uid = int(upd.get("update_id", 0))
        except (TypeError, ValueError): continue
        msg = upd.get("message") or {}
        text = str(msg.get("text") or "").strip().lower()
        chat = str((msg.get("chat") or {}).get("id", "")).strip()
        try:
            if text in ("/check", "/status"):
                if chat: tg_send(fmt_check(db), chat_id=chat)
            elif text == "/start":
                if chat:
                    tg_send("🤖 <b>XAUUSD V7.0 (V5.2 Catch-Up)</b>\n"
                            "Trend + Range + Breakout portfolio\n\n"
                            "/check  — status portfolio\n"
                            "/chart  — chart equity backtest\n"
                            "/help   — daftar perintah", chat_id=chat)
            elif text == "/help":
                if chat:
                    tg_send("📖 <b>Perintah</b>\n"
                            "/check /status — status lengkap\n"
                            "/chart          — chart backtest\n"
                            "/reset          — reset cache strategy\n"
                            "/reset_watermark — reset watermark catch-up\n"
                            "/start /help    — bantuan", chat_id=chat)
            elif text == "/chart":
                if chat and Path(GLOBAL_CONFIG["chart_path"]).exists():
                    tg_send_photo(GLOBAL_CONFIG["chart_path"],
                                   f"📈 XAUUSD V7.0 (V5.2) — "
                                   f"{utc_now().strftime('%Y-%m-%d %H:%M UTC')}")
                elif chat:
                    tg_send("⚠️ Chart belum tersedia.", chat_id=chat)
            elif text == "/reset":
                n = db.delete_state_prefix("strat_")
                tg_send(f"♻️ Cache strategi di-reset ({n} key). "
                        f"Validasi ulang pada cycle berikutnya.", chat_id=chat)
            elif text == "/reset_watermark":
                n = db.delete_state_prefix("last_bar_")
                tg_send(f"♻️ Watermark di-reset ({n} key). "
                        f"Catch-up akan reprocess dari lookback.", chat_id=chat)
        except Exception as exc:
            logger.exception("poll_tg handler: %s", exc)
        if uid > 0: db.set_state("tg_id", str(uid))


def load_or_validate(sym: str, mode: str, strat: str,
                      v_p: pd.DataFrame, v_c: pd.DataFrame, v_m: Optional[pd.DataFrame],
                      eur: Optional[pd.DataFrame], sym_cfg: Dict, mode_cfg: Dict,
                      db: SignalDatabase, auditor: ForensicAuditor
                      ) -> Tuple[Dict[str, Any], Optional[Dict[str, Any]]]:
    ttl = int(GLOBAL_CONFIG["validation_ttl_hours"])
    key = f"strat_{strat}_{mode}_{STRATEGY_LOGIC_VERSION}"
    ts_key = f"strat_{strat}_{mode}_{STRATEGY_LOGIC_VERSION}_ts"
    force = GLOBAL_CONFIG["force_revalidate"]
    if not force:
        cts = db.get_state(ts_key); cj = db.get_state(key)
        if cts and cj:
            try:
                if (utc_now() - datetime.fromisoformat(cts.replace("Z", "+00:00"))
                    ).total_seconds() / 3600.0 < ttl:
                    return json.loads(cj), None
            except (ValueError, json.JSONDecodeError): pass
    else:
        logger.info("FORCE_REVALIDATE: skip cache for %s/%s/%s", sym, mode, strat)
    try:
        live = optimize_strategy(strat, v_p, v_c, v_m, eur, sym_cfg, mode_cfg,
                                   auditor, sym, mode)
    except Exception as exc:
        logger.exception("opt %s/%s fail: %s", sym, mode, exc)
        return {"strategy": strat, "mode": mode,
                "params": dict(STRATEGIES_CONFIG[strat]["default"]),
                "is": {"trades": 0, "profit_factor": 0.0},
                "oos": {"trades": 0, "profit_factor": 0.0, "expectancy_r": 0.0},
                "healthy": False,
                "gate_reason": f"EXC: {str(exc)[:100]}"}, None

    summary = {"strategy": live["strategy"], "mode": live["mode"],
               "params": live["params"],
               "is": {k: v for k, v in live["is"].items()
                      if k not in ("equity_curve", "_obj")},
               "oos": {k: v for k, v in live["oos"].items() if k != "equity_curve"},
               "healthy": bool(live["healthy"]),
               "gate_reason": live["gate_reason"],
               "version": STRATEGY_LOGIC_VERSION}
    try:
        db.set_state(key, json.dumps(summary, default=str))
        db.set_state(ts_key, utc_now().strftime("%Y-%m-%dT%H:%M:%SZ"))
    except (sqlite3.Error, TypeError): pass
    return summary, live


# =====================================================================
# RUN MODE — dengan catch-up support (V5.2)
# =====================================================================
def run_mode(sym: str, mode: str, sym_cfg: Dict, mode_cfg: Dict,
              frames: Dict[str, pd.DataFrame], eur: Optional[pd.DataFrame],
              db: SignalDatabase, auditor: ForensicAuditor,
              events: List[Dict], fresh: List[Dict],
              catchup: bool = False) -> Optional[Dict]:
    p_tf, c_tf, m_tf = mode_cfg["primary_tf"], mode_cfg["context_tf"], mode_cfg["macro_tf"]
    required = [p_tf, c_tf] + ([m_tf] if m_tf else [])
    for tf in required:
        if tf not in frames:
            auditor.log("CYCLE", sym, mode, tf, "SKIP", f"TF_MISSING({tf})")
            return None

    ts = float(sym_cfg["tick_size"])
    raw_ttl = float(GLOBAL_CONFIG["raw_ohlcv_ttl_hours"])

    def load_cache(tf):
        c = _load_raw(db, sym, tf, ttl=raw_ttl)
        if c is None:
            c = frames[tf].copy()
            _cache_raw(db, sym, tf, c)
        return c

    # Validation uses cached (potentially older) data — saves backtest time
    v_p = compute_indicators(load_cache(p_tf), ts)
    v_c = compute_indicators(load_cache(c_tf), ts)
    v_m = compute_indicators(load_cache(m_tf), ts) if m_tf else None
    # Live evaluation uses FRESH data
    p_df = compute_indicators(frames[p_tf], ts)
    c_df = compute_indicators(frames[c_tf], ts)
    m_df = compute_indicators(frames[m_tf], ts) if m_tf else None

    strategy_summaries: Dict[str, Dict[str, Any]] = {}
    strategy_params: Dict[str, Dict[str, Any]] = {}
    healthy_strategies: List[str] = []

    for strat in ["TREND", "RANGE", "BREAKOUT"]:
        val, live = load_or_validate(sym, mode, strat, v_p, v_c, v_m, eur,
                                        sym_cfg, mode_cfg, db, auditor)
        strategy_summaries[strat] = val
        strategy_params[strat] = val.get("params",
                                          dict(STRATEGIES_CONFIG[strat]["default"]))
        if live is not None: fresh.append(live)
        if val.get("healthy", False):
            healthy_strategies.append(strat)

    if GLOBAL_CONFIG["enforce_oos_gate"] is False:
        healthy_strategies = ["TREND", "RANGE", "BREAKOUT"]
        auditor.log("GATE", sym, mode, p_tf, "BYPASS", "enforce_oos_gate=False")
    elif not healthy_strategies:
        auditor.log("GATE", sym, mode, p_tf, "BLOCK_ALL", "0/3 strategies healthy",
                    {"strategies": {k: v.get("gate_reason", "")
                                    for k, v in strategy_summaries.items()}})
        return None
    else:
        auditor.log("GATE", sym, mode, p_tf, "OK",
                    f"{len(healthy_strategies)}/3 healthy: {healthy_strategies}")

    # Determine bars to process
    if catchup:
        bar_indices = get_catchup_bar_indices(db, sym, p_tf, p_df)
        if not bar_indices:
            auditor.log("CATCHUP", sym, mode, p_tf, "NO_NEW_BARS",
                        f"watermark up-to-date (last={get_last_processed_bar(db, sym, p_tf)})")
            return None
        auditor.log("CATCHUP", sym, mode, p_tf, "PROCESSING",
                    f"{len(bar_indices)} bars: idx {bar_indices[0]}..{bar_indices[-1]}")
    else:
        try: idx = get_closed_idx(p_df, p_tf)
        except Exception: return None
        if idx < 60: return None
        bar_indices = [idx]

    last_emitted_sig: Optional[Dict] = None
    emitted_count = 0

    for idx in bar_indices:
        bar_ts_py = p_df["timestamp"].iloc[idx].to_pydatetime()

        # Evaluate
        sig = evaluate_portfolio(p_df, c_df, m_df, eur, idx, sym_cfg, mode_cfg,
                                  strategy_params, healthy_strategies)

        if sig["decision"] not in ("BUY", "SELL"):
            auditor.log("EVAL", sym, mode, p_tf, "NO_SIGNAL",
                        f"bar={bar_ts_py.strftime('%m-%d %H:%M')} | {sig.get('reason','—')}")
            if catchup: advance_watermark(db, sym, p_tf, idx, p_df)
            continue

        direction = sig["direction"]

        # Close-guard: LIVE only (skip in catchup — historical bars are informative)
        if not catchup:
            near_close, nc_reason = is_near_close(sym_cfg["market_type"],
                                                    guard_min=int(GLOBAL_CONFIG["close_guard_min"]))
            if near_close:
                auditor.log("CLOSE_GUARD", sym, mode, p_tf, "BLOCK", nc_reason)
                return None
                # NOTE: don't advance watermark — retry next cycle when closer to signal window

        # News blackout: per-bar (uses bar_ts, so historical accuracy preserved)
        black, black_r = check_news_at(bar_ts_py, sym_cfg["currencies"], events)
        if black:
            auditor.log("NEWS", sym, mode, p_tf, "BLOCK",
                        f"{black_r} @ bar {bar_ts_py.strftime('%m-%d %H:%M')}")
            if catchup: advance_watermark(db, sym, p_tf, idx, p_df)
            continue

        # Daily limit
        if db.count_today() >= GLOBAL_CONFIG["max_daily_signals_total"]:
            auditor.log("DAILY", sym, mode, p_tf, "BLOCK", "MAX_DAILY")
            # Don't advance watermark — retry after midnight
            return last_emitted_sig

        # Cooldown
        strat_name = sig["strategy"]
        ok, cd = db.check_cooldown(sym, mode, strat_name, direction,
                                    int(mode_cfg["cooldown_minutes"]),
                                    int(mode_cfg["anti_flip_flop_minutes"]))
        if not ok:
            auditor.log("COOLDOWN", sym, mode, p_tf, "BLOCK",
                        f"{cd} @ bar {bar_ts_py.strftime('%m-%d %H:%M')}")
            if catchup: advance_watermark(db, sym, p_tf, idx, p_df)
            continue

        # Enrich signal
        sig["symbol"] = sym
        sig["mode"] = mode
        sig["timestamp_utc"] = utc_now().strftime("%Y-%m-%dT%H:%M:%SZ")
        sig["oos_pf"] = float(strategy_summaries.get(strat_name, {})
                              .get("oos", {}).get("profit_factor", 0.0))

        if not GLOBAL_CONFIG["emit_signals"]:
            auditor.log("EMIT", sym, mode, p_tf, "SKIP",
                        f"emit_disabled | {strat_name}:{direction} @ bar {bar_ts_py.strftime('%m-%d %H:%M')}")
            if catchup: advance_watermark(db, sym, p_tf, idx, p_df)
            continue

        # Record + notify
        try:
            db.record(sig)
        except sqlite3.Error as exc:
            auditor.log("DB", sym, mode, p_tf, "ERROR", str(exc)[:100])
            if catchup: advance_watermark(db, sym, p_tf, idx, p_df)
            continue

        auditor.log("SIGNAL_EMITTED", sym, mode, p_tf, "SENT",
                    f"{strat_name}:{direction} @ {sig['entry']} | bar {bar_ts_py.strftime('%m-%d %H:%M')}",
                    {"strategy": strat_name, "confirmed_by": sig.get("confirmed_by", []),
                     "entry": sig["entry"], "sl": sig["sl"], "lot": sig["lot"],
                     "risk_pct": sig["risk_pct"], "regime": sig["regime"],
                     "bar_ts": sig.get("bar_ts_utc")})

        # Notify (with throttle for catch-up)
        try:
            text = fmt_signal(sig, int(sym_cfg["digits"]))
            tg_send(text); dc_send(text)
            emitted_count += 1
            # Throttle only if multiple signals in one run
            if catchup and emitted_count > 1:
                time.sleep(float(GLOBAL_CONFIG["telegram_throttle_sec"]))
        except Exception as exc:
            logger.exception("notify: %s", exc)

        last_emitted_sig = sig
        if catchup: advance_watermark(db, sym, p_tf, idx, p_df)

    if catchup and bar_indices:
        logger.info("CATCHUP %s/%s: done — %d signals emitted from %d bars",
                    sym, mode, emitted_count, len(bar_indices))

    return last_emitted_sig


def _needed_tfs() -> List[str]:
    s = set()
    for cfg in MODE_CONFIG.values():
        s.add(cfg["primary_tf"]); s.add(cfg["context_tf"])
        if cfg["macro_tf"]: s.add(cfg["macro_tf"])
    return sorted(s)


def run_cycle(db: SignalDatabase, auditor: ForensicAuditor, catchup: bool = False) -> None:
    start = time.time()
    logger.info("=== CYCLE START === (version=%s) emit=%s catchup=%s",
                STRATEGY_LOGIC_VERSION, GLOBAL_CONFIG["emit_signals"], catchup)
    events = fetch_news(db, auditor)
    try: poll_tg(db, auditor)
    except Exception as exc: logger.exception("poll: %s", exc)

    eur: Optional[pd.DataFrame] = None
    try:
        eur = fetch_eur(db, auditor)
        if eur is not None and not eur.empty:
            logger.info("EURUSD bias: %s", _eur_bias(eur, eur["timestamp"].iloc[-1]))
    except Exception as exc: logger.warning("EUR: %s", exc)

    fresh: List[Dict] = []
    for sym, cfg in SYMBOLS_CONFIG.items():
        open_m, r = is_market_open(cfg["market_type"])
        if not open_m:
            auditor.log("MARKET", sym, "ALL", "ALL", "CLOSED", r)
            continue
        try:
            frames, sources = fetch_tfs(sym, _needed_tfs(), cfg, open_m, auditor)
        except Exception as exc:
            logger.exception("fetch %s: %s", sym, exc); continue
        if not frames:
            auditor.log("DATA", sym, "ALL", "ALL", "NO_FRAMES")
            continue
        auditor.log("DATA", sym, "ALL", "ALL", "OK", f"sources={sources}",
                    {"frames": {k: len(v) for k, v in frames.items()}})
        for mode, m_cfg in MODE_CONFIG.items():
            try:
                run_mode(sym, mode, cfg, m_cfg, frames, eur, db,
                          auditor, events, fresh, catchup=catchup)
            except Exception as exc:
                logger.exception("mode %s/%s: %s", sym, mode, exc)

    if fresh:
        try:
            render_chart(fresh, GLOBAL_CONFIG["chart_path"])
            logger.info("Chart: %s (%d)", GLOBAL_CONFIG["chart_path"], len(fresh))
        except Exception as exc: logger.warning("chart: %s", exc)

    try:
        if auditor.entries:
            db.save_audit(auditor.entries); auditor.entries.clear()
    except sqlite3.Error: pass
    logger.info("=== CYCLE END (%.1fs) ===", time.time() - start)


def _verify_broker_config(cfg: Dict[str, Any], sym_cfg: Dict[str, Any]) -> None:
    tick_val = float(sym_cfg["tick_value_usd"])
    contract = float(sym_cfg["contract_size_usd_units"])
    lev = float(sym_cfg["leverage"])
    balance = float(cfg["account_balance_usd"])
    est_price = 2000.0
    margin_min = (0.01 * contract * est_price) / max(lev, 1.0)
    margin_pct = (margin_min / max(balance, EPS)) * 100.0
    logger.info("Broker check: tick_val=%.4f contract=%.2f lev=%.0f "
                "→ margin 0.01 lot ≈ $%.4f (%.2f%% balance)",
                tick_val, contract, lev, margin_min, margin_pct)
    if margin_pct > 40.0:
        logger.warning("⚠️  BROKER CONFIG: margin 0.01 lot = %.2f%% balance (>40%%). "
                       "VERIFIKASI tick_value_usd & contract_size_usd_units untuk broker Anda!",
                       margin_pct)
    if contract < 0.5 or contract > 500.0:
        logger.warning("⚠️  contract_size_usd_units=%.2f tidak lazim. "
                       "Standar XAUUSD = 100 oz. Verifikasi!", contract)


def main() -> None:
    import argparse
    ap = argparse.ArgumentParser(
        description="XAUUSD V7.0 Triple-Edge Portfolio Bot (V5.2 Catch-Up)")
    ap.add_argument("--once", action="store_true",
                    help="Satu siklus catch-up (proses semua bar tertutup) lalu keluar")
    ap.add_argument("--live-once", action="store_true",
                    help="Satu siklus single-bar (VPS behavior) lalu keluar")
    ap.add_argument("--catchup", action="store_true",
                    help="Force catch-up mode (implied by --once)")
    ap.add_argument("--validate-only", action="store_true",
                    help="Hanya validasi strategy (TIDAK emit signal)")
    ap.add_argument("--force-revalidate", action="store_true",
                    help="Abaikan cache validasi strategy")
    ap.add_argument("--reset-strategy-cache", action="store_true",
                    help="Hapus semua cache validasi strategy di DB lalu keluar")
    ap.add_argument("--reset-watermark", action="store_true",
                    help="Hapus semua watermark catch-up di DB lalu keluar")
    args = ap.parse_args()

    if args.validate_only:
        GLOBAL_CONFIG["emit_signals"] = False
        logger.info("VALIDATE-ONLY mode: emit_signals=False")

    # Determine catch-up mode
    catchup = False
    if args.catchup or args.once or os.getenv("CATCHUP", "false").lower() == "true":
        catchup = True
    if args.live_once:
        catchup = False
    if args.validate_only:
        catchup = False   # validation doesn't process bars

    logger.info("╔══════════════════════════════════════════════════════════╗")
    logger.info("║  XAUUSD V7.0 — TRIPLE-EDGE (V5.2 CATCH-UP EDITION)       ║")
    logger.info("║  Trend + Range + Breakout Portfolio | Signal-Only       ║")
    logger.info("╚══════════════════════════════════════════════════════════╝")
    logger.info("Account : %s | Balance: $%.2f | Risk/trade: %.2f%%",
                GLOBAL_CONFIG["account_type"],
                GLOBAL_CONFIG["account_balance_usd"],
                GLOBAL_CONFIG["risk_per_trade_pct"])
    logger.info("DB      : %s | Chart: %s",
                GLOBAL_CONFIG["db_path"], GLOBAL_CONFIG["chart_path"])
    logger.info("News    : %s | OOS gate: %s | Emit: %s | Catchup: %s",
                GLOBAL_CONFIG["enable_news_blackout"],
                GLOBAL_CONFIG["enforce_oos_gate"],
                GLOBAL_CONFIG["emit_signals"], catchup)
    logger.info("StrategyLogicVersion: %s", STRATEGY_LOGIC_VERSION)
    if catchup:
        logger.info("Catch-up: max %d bars | max %dh lookback",
                    GLOBAL_CONFIG["max_catchup_bars"],
                    GLOBAL_CONFIG["max_catchup_hours"])
    logger.info("Gates: IS(≥%dt PF≥%.2f E≥%.2f) OOS(≥%dt PF≥%.2f E≥%.2f) fold(≥%dt E≥%.2f)",
                GLOBAL_CONFIG["min_is_trades"], GLOBAL_CONFIG["min_is_pf"],
                GLOBAL_CONFIG["min_is_e"], GLOBAL_CONFIG["min_oos_trades"],
                GLOBAL_CONFIG["min_oos_pf"], GLOBAL_CONFIG["min_oos_e"],
                GLOBAL_CONFIG["min_fold_trades"], GLOBAL_CONFIG["min_fold_e"])

    for _sym, _cfg in SYMBOLS_CONFIG.items():
        _verify_broker_config(GLOBAL_CONFIG, _cfg)

    if not os.getenv("TELEGRAM_BOT_TOKEN") and not os.getenv("DISCORD_WEBHOOK_URL"):
        logger.warning("⚠️  Tidak ada channel notifikasi — signal hanya masuk DB")

    try:
        db = SignalDatabase(GLOBAL_CONFIG["db_path"])
    except sqlite3.Error as exc:
        logger.critical("DB init failed: %s", exc)
        sys.exit(1)

    if args.reset_strategy_cache:
        n = db.delete_state_prefix("strat_")
        logger.info("✅ Strategy cache reset: %d keys dihapus", n)
        db.close(); return

    if args.reset_watermark:
        n = db.delete_state_prefix("last_bar_")
        logger.info("✅ Watermark reset: %d keys dihapus", n)
        db.close(); return

    if args.force_revalidate:
        GLOBAL_CONFIG["force_revalidate"] = True
        n = db.delete_state_prefix("strat_")
        logger.info("🔁 Force revalidate — %d cache strategy lama dihapus", n)

    auditor = ForensicAuditor()
    shutdown = {"flag": False}

    def _on_signal(signum, _frame):
        logger.info("Signal %d — shutdown graceful dimulai...", signum)
        shutdown["flag"] = True

    try:
        signal.signal(signal.SIGINT, _on_signal)
        signal.signal(signal.SIGTERM, _on_signal)
    except (ValueError, OSError):
        logger.warning("Signal handler tidak bisa dipasang (bukan main thread)")

    cycle_sec = int(os.getenv("CYCLE_SECONDS", "60"))
    err_backoff = int(os.getenv("ERROR_BACKOFF_SEC", "30"))
    run_once = (args.once or args.live_once or args.validate_only
                or os.getenv("RUN_ONCE", "false").lower() == "true")

    try:
        while not shutdown["flag"]:
            t0 = time.time()
            try:
                run_cycle(db, auditor, catchup=catchup)
            except Exception as exc:
                logger.exception("Cycle crashed: %s", exc)
                try:
                    if auditor.entries:
                        db.save_audit(auditor.entries); auditor.entries.clear()
                except sqlite3.Error:
                    pass
                if run_once:
                    return
                end_sleep = time.time() + err_backoff
                while time.time() < end_sleep and not shutdown["flag"]:
                    time.sleep(min(1.0, max(0.0, end_sleep - time.time())))
                continue

            if run_once:
                logger.info("Single-cycle selesai — keluar")
                return

            elapsed = time.time() - t0
            sleep_for = max(1.0, cycle_sec - elapsed)
            logger.debug("Cycle %.1fs — tidur %.1fs", elapsed, sleep_for)
            end_sleep = time.time() + sleep_for
            while time.time() < end_sleep and not shutdown["flag"]:
                time.sleep(min(1.0, max(0.0, end_sleep - time.time())))

    except KeyboardInterrupt:
        logger.info("KeyboardInterrupt")
    except Exception:
        logger.exception("Fatal error di main loop")
        raise
    finally:
        logger.info("Flushing audit...")
        try:
            if auditor.entries:
                db.save_audit(auditor.entries); auditor.entries.clear()
        except sqlite3.Error:
            pass
        try:
            db.close()
        except sqlite3.Error:
            pass
        logger.info("Shutdown complete.")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        logger.info("Interrupted")
    except Exception:
        logger.exception("Fatal")
        sys.exit(1)
