#!/usr/bin/env python3
"""
XAUUSD V8.1-HARDENED — Institutional Triple-Edge Portfolio Architecture
Strategies:
  A. TREND_CONTINUATION   (EMA/DI/Slope structural pullback + rejection)
  B. RANGE_MEAN_REVERSION (Bollinger/Z-score excursion wick + RSI rejection)
  C. VOLATILITY_BREAKOUT  (Prior-squeeze history + 10-bar box expansion)

Hardening vs V8.1 (V8.2):
  - Killzone DST-aware: jendela sesi didefinisikan di America/New_York
    (tidak lagi bergeser 1 jam saat daylight saving, sesi NY AM utuh)
  - ALLOW_MIN_LOT_BREACH: akun kecil tidak lagi memblokir 100% sinyal
    karena lantai lot broker; lot minimum tetap dipakai + margin cap
  - Parser env anti-crash (RISK_PER_TRADE_PCT dsb. salah format tetap aman)
  - Cache kalender berita fallback dibatasi 24 jam (blackout tetap efektif)

Hardening vs V8.0:
  - Basis kalibrasi BBO dibatasi ketat (MAX_BASIS_ABS, default $5, bukan $150)
  - Fallback UNCALIBRATED saat BBO mati (tidak blind total); REQUIRE_BBO utk strict
  - Volume sintetis tidak dipercaya utk filter breakout (ekspansi harga lebih ketat)
  - Spike filter winsorize (clamp), bukan drop -> box breakout tidak bolong
  - Gate statistik diperketat: OOS >= 20 trades, PF >= 1.20, fold >= 8 trades
  - Lot sinkron equity riil via Telegram /eq (anti saldo beku)
  - Runner trail setelah TP2 (kunci tp2 - 0.5R), bukan stagnan di TP1
  - Timestamp tz-aware pandas 1.x/2.x safe (_ts_ns)

Requirements:
    pip install requests pandas numpy matplotlib

Run:
    python3 bot.py                       # continuous daemon loop
    python3 bot.py --once                # single cycle (cron / GitHub Actions)
    python3 bot.py --validate-only       # backtest + chart + audit only (no signals)
    python3 bot.py --force-revalidate    # clear strategy cache & re-optimize
    python3 bot.py --reset-strategy-cache
    python3 bot.py --self-test           # offline synthetic verification
"""

from __future__ import annotations

import argparse
import html
import json
import logging
import math
import os
import signal
import sqlite3
import sys
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal, ROUND_DOWN, ROUND_HALF_UP
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import requests

EPS = 1e-10
NY_TZ = ZoneInfo("America/New_York")
STRATEGY_LOGIC_VERSION = "v8.2-2026-12-16-killzone-et"


def _env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        return int(float(raw.strip()))
    except ValueError:
        logging.getLogger("quant_signal_bot").warning("ENV %s=%r tidak valid, pakai default %s", name, raw, default)
        return default


def _env_float(name: str, default: float) -> float:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        return float(raw.strip().replace(",", "."))
    except ValueError:
        logging.getLogger("quant_signal_bot").warning("ENV %s=%r tidak valid, pakai default %s", name, raw, default)
        return default


GLOBAL_CONFIG: Dict[str, Any] = {
    "db_path": os.getenv("DB_PATH", "data/trading_signals.db"),
    "chart_path": os.getenv("CHART_PATH", "data/backtest_performance.png"),
    "account_type": (os.getenv("ACCOUNT_TYPE") or "CENT").strip().upper(),
    "account_balance_usd": _env_float("ACCOUNT_BALANCE_USD", 100.0),
    "risk_per_trade_pct": _env_float("RISK_PER_TRADE_PCT", 1.5),
    "max_actual_risk_pct": _env_float("MAX_ACTUAL_RISK_PCT", 3.0),
    "max_margin_usage_pct": _env_float("MAX_MARGIN_USAGE_PCT", 40.0),
    "max_daily_signals_total": _env_int("MAX_DAILY_SIGNALS_TOTAL", 6),
    "symbol_conflict_minutes": _env_int("SYMBOL_CONFLICT_MINUTES", 60),
    "http_timeout_sec": _env_float("HTTP_TIMEOUT_SEC", 12.0),
    "outage_alert_cooldown_min": _env_int("OUTAGE_ALERT_COOLDOWN_MIN", 45),
    "bbo_fallback_ttl_min": _env_int("BBO_FALLBACK_TTL_MIN", 30),
    "is_split_ratio": _env_float("IS_SPLIT_RATIO", 0.60),
    "min_is_trades": _env_int("MIN_IS_TRADES", 15),
    "min_is_pf": _env_float("MIN_IS_PF", 1.05),
    "min_oos_trades": _env_int("MIN_OOS_TRADES", 20),
    "min_oos_pf": _env_float("MIN_OOS_PF", 1.20),
    "min_oos_e": _env_float("MIN_OOS_E", 0.04),
    "min_fold_trades": _env_int("MIN_FOLD_TRADES", 8),
    "max_fold_neg_r": _env_float("MAX_FOLD_NEG_R", -0.35),
    "validation_ttl_hours": _env_int("VALIDATION_TTL_HOURS", 12),
    "raw_ohlcv_ttl_hours": _env_int("RAW_OHLCV_TTL_HOURS", 12),
    "eurusd_ttl_hours": _env_int("EURUSD_CACHE_TTL_HOURS", 4),
    "enforce_oos_gate": _env_bool("ENFORCE_OOS_GATE", True),
    "enable_news_blackout": _env_bool("ENABLE_NEWS_BLACKOUT", True),
    "strict_eurusd_filter": _env_bool("STRICT_EURUSD_FILTER", False),
    "allow_min_lot_breach": _env_bool("ALLOW_MIN_LOT_BREACH", False),
    "enable_catchup": _env_bool("ENABLE_CATCHUP", True),
    "catchup_max_bars": max(0, _env_int("CATCHUP_MAX_BARS", 1)),
    "force_revalidate": _env_bool("FORCE_REVALIDATE", False),
    "news_before_min": 30,
    "news_after_min": 45,
    "max_bt_bars": _env_int("MAX_BT_BARS", 4000),
    "max_basis_abs": _env_float("MAX_BASIS_ABS", 5.0),
    "require_bbo": _env_bool("REQUIRE_BBO", False),
}

_IS_CENT = GLOBAL_CONFIG["account_type"] == "CENT"
_CENT_SCALE = 0.01 if _IS_CENT else 1.0
GLOBAL_CONFIG["account_balance_base"] = float(GLOBAL_CONFIG["account_balance_usd"])

SYMBOLS_CONFIG: Dict[str, Dict[str, Any]] = {
    "XAUUSD": {
        "market_type": "METALS_5D", "currencies": ("USD",),
        "digits": 2, "tick_size": 0.01,
        "tick_value_usd": _env_float("TICK_VAL_XAUUSD", 1.0 * _CENT_SCALE),
        "contract_size_usd_units": _env_float("CONTRACT_UNITS_XAUUSD", 100.0 * _CENT_SCALE),
        "leverage": _env_float("LEV_METALS", 200.0),
        "lot_min": 0.01, "lot_step": 0.01, "lot_max": 50.00,
        "spread_points": _env_int("SPREAD_PTS_XAUUSD", 42),
        "slippage_points": _env_int("SLIPPAGE_PTS_XAUUSD", 15),
        "min_stop_ticks": 250, "max_spread_to_sl_ratio": 0.18,
        "max_single_bar_jump_pct": 0.05,
        "yahoo_symbol": "GC=F", "swissquote_pair": ("XAU", "USD"),
    },
}

EURUSD_CFG: Dict[str, Any] = {
    "digits": 5, "tick_size": 0.00001,
    "max_single_bar_jump_pct": 0.03, "yahoo_symbol": "EURUSD=X",
}

MODE_CONFIG: Dict[str, Dict[str, Any]] = {
    "SCALP": {
        "label": "SCALP", "primary_tf": "M15", "context_tf": "H1", "macro_tf": "H4",
        # Waktu ET (New York): London KZ 02:00-06:00, NY AM 07:30-12:00, PM 13:30-15:45.
        "killzone": [(2, 0, 6, 0), (7, 30, 12, 0), (13, 30, 15, 45)],
        "tp_weights": (0.40, 0.35, 0.25), "max_sl_atr_mult": 2.4,
        "entry_zone_atr_mult": 0.25, "entry_zone_max_pct": 0.0035,
        "max_hold_bars": 28, "cooldown_bars": 2,
        "cooldown_minutes": 60, "anti_flip_flop_minutes": 120,
        "tp_multipliers": (1.2, 2.2, 3.4),
    },
    "SWING": {
        "label": "SWING", "primary_tf": "H1", "context_tf": "H4", "macro_tf": None,
        # Waktu ET (New York): sesi London-NY gabungan.
        "killzone": [(1, 0, 15, 30)],
        "tp_weights": (0.35, 0.35, 0.30), "max_sl_atr_mult": 2.5,
        "entry_zone_atr_mult": 0.28, "entry_zone_max_pct": 0.0055,
        "max_hold_bars": 48, "cooldown_bars": 2,
        "cooldown_minutes": 240, "anti_flip_flop_minutes": 480,
        "tp_multipliers": (1.4, 2.6, 4.2),
    },
}

STRATEGIES_CONFIG: Dict[str, Dict[str, Any]] = {
    "TREND": {
        "label": "TREND_CONTINUATION", "params": ["sl_mult", "tp1_rr"],
        "grid": {"sl_mult": [1.2, 1.5, 1.8], "tp1_rr": [1.1, 1.3, 1.6]},
        "regime_gate": "TREND", "default": {"sl_mult": 1.5, "tp1_rr": 1.3},
    },
    "RANGE": {
        "label": "RANGE_MEAN_REVERSION", "params": ["bb_std", "tp1_rr"],
        "grid": {"bb_std": [1.6, 1.8, 2.0, 2.2], "tp1_rr": [1.0, 1.2, 1.4]},
        "regime_gate": "RANGE", "default": {"bb_std": 1.8, "tp1_rr": 1.2},
    },
    "BREAKOUT": {
        "label": "VOLATILITY_BREAKOUT", "params": ["breakout_buffer", "tp1_rr"],
        "grid": {"breakout_buffer": [0.05, 0.12, 0.20], "tp1_rr": [1.3, 1.7, 2.1]},
        "regime_gate": "COMPRESSION", "default": {"breakout_buffer": 0.10, "tp1_rr": 1.7},
    },
}

TIMEFRAME_SECONDS = {"M5": 300, "M15": 900, "H1": 3600, "H4": 14400}
MIN_BARS_REQUIRED = {"M5": 400, "M15": 320, "H1": 220, "H4": 120}
MAX_STALE_MULTIPLIER = 4.0
MAX_WEEKEND_STALE_SEC = 64.0 * 3600.0

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S UTC",
)
logging.Formatter.converter = time.gmtime
logger = logging.getLogger("quant_signal_bot")


@dataclass
class AuditEntry:
    timestamp_utc: str
    category: str
    symbol: str
    mode: str
    timeframe: str
    status: str
    reason: str
    details: Dict[str, Any] = field(default_factory=dict)


class ForensicAuditor:
    def __init__(self) -> None:
        self.entries: List[AuditEntry] = []

    def log(
        self, category: str, symbol: str, mode: str, timeframe: str,
        status: str, reason: str = "", details: Optional[Dict[str, Any]] = None,
    ) -> None:
        e = AuditEntry(
            utc_now().strftime("%Y-%m-%dT%H:%M:%SZ"), category, symbol, mode,
            timeframe, status, reason, details or {},
        )
        self.entries.append(e)
        logger.info(
            "FORENSIC_AUDIT | %s",
            json.dumps(
                {
                    "ts": e.timestamp_utc, "cat": e.category, "sym": e.symbol,
                    "mode": e.mode, "tf": e.timeframe, "status": e.status,
                    "reason": e.reason, "details": e.details,
                },
                ensure_ascii=False, default=str,
            ),
        )


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _ts_ns(series: pd.Series) -> np.ndarray:
    """Timestamps tz-aware -> int64 nanoseconds (pandas 1.x & 2.x safe)."""
    s = pd.to_datetime(series, utc=True, errors="coerce")
    return s.dt.tz_convert(None).astype("int64").to_numpy()


def is_market_open(market_type: str, now_dt: Optional[datetime] = None) -> Tuple[bool, str]:
    """DST-aware CME Globex Metals schedule in America/New_York."""
    if market_type == "CRYPTO_24_7":
        return True, "OPEN_24_7"
    dt_utc = now_dt or utc_now()
    if dt_utc.tzinfo is None:
        dt_utc = dt_utc.replace(tzinfo=timezone.utc)
    dt_et = dt_utc.astimezone(NY_TZ)
    wd, hm = dt_et.weekday(), (dt_et.hour, dt_et.minute)
    if wd == 5:
        return False, "WEEKEND_SAT_ET"
    if wd == 4 and hm >= (16, 55):
        return False, "WEEKEND_FRI_ET"
    if wd == 6 and hm < (18, 5):
        return False, "WEEKEND_SUN_ET"
    if market_type == "METALS_5D" and wd in (0, 1, 2, 3) and ((16, 55) <= hm <= (18, 5)):
        return False, "CME_DAILY_MAINT_ET"
    return True, "OPEN"


def in_killzone(dt_utc: datetime, windows: List[Tuple[int, int, int, int]]) -> bool:
    """Killzone didefinisikan dalam America/New_York (DST-aware, sesi riil London/NY)."""
    if dt_utc.tzinfo is None:
        dt_utc = dt_utc.replace(tzinfo=timezone.utc)
    hm = (dt_utc.astimezone(NY_TZ).hour, dt_utc.astimezone(NY_TZ).minute)
    return any((h1, m1) <= hm <= (h2, m2) for h1, m1, h2, m2 in windows)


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
        return lot_min
    d_lot = Decimal(str(raw_lot))
    d_step = Decimal(f"{lot_step:.8f}".rstrip("0").rstrip(".") or "0.01")
    steps = (d_lot / d_step).to_integral_value(rounding=ROUND_DOWN)
    clamped = max(Decimal(str(lot_min)), min(Decimal(str(lot_max)), steps * d_step))
    return float(clamped.quantize(d_step, rounding=ROUND_HALF_UP))


def compute_discrete_tp_weights(lot: float, ideal: Tuple[float, float, float]) -> Tuple[float, float, float]:
    if lot <= 0.015:
        return (0.0, 1.0, 0.0)
    if lot <= 0.025:
        return (0.50, 0.50, 0.0)
    steps = max(3, int(round(Decimal(str(lot)) / Decimal("0.01"))))
    s1 = max(1, int(math.floor(steps * ideal[0])))
    s2 = max(1, int(math.floor(steps * ideal[1])))
    if s1 + s2 >= steps:
        s2 = max(1, steps - s1 - 1)
    s3 = max(1, steps - s1 - s2)
    t = float(s1 + s2 + s3)
    return (s1 / t, s2 / t, s3 / t)


def calculate_lot_and_risk(
    entry: float, sl: float, sym_cfg: Dict[str, Any], balance: float, risk_pct: float,
) -> Tuple[float, float, float, float, bool, str]:
    tick_size = float(sym_cfg["tick_size"])
    tick_val = float(sym_cfg["tick_value_usd"])
    contract = float(sym_cfg["contract_size_usd_units"])
    lev = max(float(sym_cfg.get("leverage", 100.0)), 1.0)
    stop_dist = abs(entry - sl)
    if stop_dist <= EPS or tick_size <= EPS or tick_val <= EPS or balance <= EPS:
        return float(sym_cfg["lot_min"]), 0.0, 0.0, 0.0, False, "INVALID"
    risk_per_lot = (stop_dist / tick_size) * tick_val
    target_risk = max(0.0, balance * (risk_pct / 100.0))
    lot = quantize_lot(
        target_risk / max(risk_per_lot, EPS),
        float(sym_cfg["lot_min"]), float(sym_cfg["lot_step"]), float(sym_cfg["lot_max"]),
    )
    actual_risk = lot * risk_per_lot
    actual_pct = (actual_risk / max(balance, EPS)) * 100.0
    margin = (lot * contract * entry) / lev
    margin_pct = (margin / max(balance, EPS)) * 100.0
    if actual_pct > float(GLOBAL_CONFIG["max_actual_risk_pct"]):
        # Lot sudah di lantai lot_min: tidak bisa dikecilkan lagi. Jika
        # ALLOW_MIN_LOT_BREACH aktif, sinyal tetap dilepas dengan lot minimum
        # (margin cap tetap berlaku) daripada memblokir semua sinyal di akun kecil.
        if (
            GLOBAL_CONFIG.get("allow_min_lot_breach")
            and lot <= float(sym_cfg["lot_min"]) + 1e-9
            and margin_pct <= float(GLOBAL_CONFIG["max_margin_usage_pct"])
        ):
            return lot, round(actual_risk, 3), round(actual_pct, 2), round(margin, 3), True, "OK_MIN_LOT"
        return lot, round(actual_risk, 3), round(actual_pct, 2), round(margin, 3), False, f"RISK_CAP({actual_pct:.2f}%)"
    if margin_pct > float(GLOBAL_CONFIG["max_margin_usage_pct"]):
        return lot, round(actual_risk, 3), round(actual_pct, 2), round(margin, 3), False, f"MARGIN_HIGH({margin_pct:.1f}%)"
    return lot, round(actual_risk, 3), round(actual_pct, 2), round(margin, 3), True, "OK"


def validate_price_order(
    direction: str, entry: float, sl: float, tp1: float, tp2: float, tp3: float, min_stop: float,
) -> Tuple[bool, str]:
    vals = [entry, sl, tp1, tp2, tp3]
    if any(not math.isfinite(v) or v <= 0 for v in vals):
        return False, "NON_FINITE"
    tol = min_stop * 1e-6
    if direction == "BUY":
        if not (sl < entry < tp1 < tp2 < tp3):
            return False, "ORDER"
        if (entry - sl) < min_stop - tol:
            return False, "SL_TIGHT"
    elif direction == "SELL":
        if not (sl > entry > tp1 > tp2 > tp3):
            return False, "ORDER"
        if (sl - entry) < min_stop - tol:
            return False, "SL_TIGHT"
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
        cur.execute(
            """CREATE TABLE IF NOT EXISTS signals (
            id INTEGER PRIMARY KEY AUTOINCREMENT, timestamp_utc TEXT, symbol TEXT,
            mode TEXT, strategy TEXT, direction TEXT, entry REAL, entry_min REAL,
            entry_max REAL, sl REAL, tp1 REAL, tp2 REAL, tp3 REAL, lot REAL,
            regime TEXT, oos_pf REAL, status TEXT DEFAULT 'SENT', created_at TEXT,
            bar_timestamp TEXT);"""
        )
        cols = {str(r["name"]) for r in cur.execute("PRAGMA table_info(signals);").fetchall()}
        if "bar_timestamp" not in cols:
            cur.execute("ALTER TABLE signals ADD COLUMN bar_timestamp TEXT;")
        cur.execute(
            """CREATE TABLE IF NOT EXISTS cooldowns (
            symbol TEXT, mode TEXT, strategy TEXT, last_signal_utc TEXT,
            last_direction TEXT, consecutive INTEGER DEFAULT 1,
            PRIMARY KEY (symbol, mode, strategy));"""
        )
        cur.execute("CREATE TABLE IF NOT EXISTS bot_state (key TEXT PRIMARY KEY, value TEXT, updated_at TEXT);")
        cur.execute(
            """CREATE TABLE IF NOT EXISTS audit_logs (
            id INTEGER PRIMARY KEY AUTOINCREMENT, timestamp_utc TEXT, category TEXT,
            symbol TEXT, mode TEXT, timeframe TEXT, status TEXT, reason TEXT, details_json TEXT);"""
        )
        self.conn.commit()

    def get_state(self, key: str, default: Optional[str] = None) -> Optional[str]:
        r = self.conn.execute("SELECT value FROM bot_state WHERE key=?", (key,)).fetchone()
        return str(r["value"]) if r else default

    def set_state(self, key: str, value: str) -> None:
        self.conn.execute(
            "INSERT INTO bot_state (key,value,updated_at) VALUES (?,?,?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at",
            (key, value, utc_now().strftime("%Y-%m-%dT%H:%M:%SZ")),
        )
        self.conn.commit()

    def delete_state_prefix(self, prefix: str) -> int:
        cur = self.conn.execute("DELETE FROM bot_state WHERE key LIKE ?", (f"{prefix}%",))
        self.conn.commit()
        return cur.rowcount

    def count_today(self) -> int:
        r = self.conn.execute(
            "SELECT COUNT(*) AS c FROM signals WHERE created_at LIKE ?",
            (f"{utc_now().strftime('%Y-%m-%d')}%",),
        ).fetchone()
        return int(r["c"]) if r else 0

    def has_bar_signal(self, sym: str, mode: str, bar_ts_iso: str) -> bool:
        r = self.conn.execute(
            "SELECT 1 FROM signals WHERE symbol=? AND mode=? AND bar_timestamp=? LIMIT 1",
            (sym, mode, bar_ts_iso),
        ).fetchone()
        return r is not None

    def get_cooldown(self, sym: str, mode: str, strat: str) -> Optional[sqlite3.Row]:
        return self.conn.execute(
            "SELECT * FROM cooldowns WHERE symbol=? AND mode=? AND strategy=?", (sym, mode, strat)
        ).fetchone()

    def check_cooldown(
        self, sym: str, mode: str, strat: str, direction: str, cd_min: int, ff_min: int
    ) -> Tuple[bool, str]:
        row = self.get_cooldown(sym, mode, strat)
        if not row:
            return True, "OK"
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

    def check_symbol_conflict(self, sym: str, mode: str, direction: str, conflict_min: int) -> Tuple[bool, str]:
        if conflict_min <= 0:
            return True, "OK"
        row = self.conn.execute(
            "SELECT mode, direction, created_at FROM signals WHERE symbol=? AND mode!=? ORDER BY id DESC LIMIT 1",
            (sym, mode),
        ).fetchone()
        if not row:
            return True, "OK"
        try:
            last = datetime.fromisoformat(str(row["created_at"]).replace("Z", "+00:00"))
        except ValueError:
            return True, "OK"
        elapsed = (utc_now() - last).total_seconds() / 60.0
        if elapsed < conflict_min and str(row["direction"]) != direction:
            return False, f"XMODE_CONFLICT({row['mode']}:{row['direction']} {int(elapsed)}m ago)"
        return True, "OK"

    def record(self, sig: Dict[str, Any]) -> None:
        now = utc_now().strftime("%Y-%m-%dT%H:%M:%SZ")
        self.conn.execute(
            "INSERT INTO signals (timestamp_utc,symbol,mode,strategy,direction,"
            "entry,entry_min,entry_max,sl,tp1,tp2,tp3,lot,regime,oos_pf,status,created_at,bar_timestamp) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                sig["timestamp_utc"], sig["symbol"], sig["mode"], sig["strategy"], sig["direction"],
                sig["entry"], sig["entry_min"], sig["entry_max"], sig["sl"], sig["tp1"], sig["tp2"],
                sig["tp3"], sig["lot"], sig["regime"], sig["oos_pf"], "SENT", now,
                sig.get("bar_timestamp", ""),
            ),
        )
        prev = self.get_cooldown(sig["symbol"], sig["mode"], sig["strategy"])
        consec = int(prev["consecutive"]) + 1 if (prev and prev["last_direction"] == sig["direction"]) else 1
        self.conn.execute(
            "INSERT INTO cooldowns (symbol,mode,strategy,last_signal_utc,last_direction,consecutive) "
            "VALUES (?,?,?,?,?,?) ON CONFLICT(symbol,mode,strategy) DO UPDATE SET "
            "last_signal_utc=excluded.last_signal_utc, last_direction=excluded.last_direction, "
            "consecutive=excluded.consecutive",
            (sig["symbol"], sig["mode"], sig["strategy"], now, sig["direction"], consec),
        )
        self.conn.commit()

    def last_signal(self, sym: str) -> Optional[sqlite3.Row]:
        return self.conn.execute("SELECT * FROM signals WHERE symbol=? ORDER BY id DESC LIMIT 1", (sym,)).fetchone()

    def save_audit(self, entries: List[AuditEntry]) -> None:
        if not entries:
            return
        rows = [
            (e.timestamp_utc, e.category, e.symbol, e.mode, e.timeframe, e.status, e.reason,
             json.dumps(e.details, ensure_ascii=False, default=str))
            for e in entries
        ]
        self.conn.executemany(
            "INSERT INTO audit_logs (timestamp_utc,category,symbol,mode,timeframe,status,reason,details_json) "
            "VALUES (?,?,?,?,?,?,?,?)", rows,
        )
        self.conn.execute("DELETE FROM audit_logs WHERE id NOT IN (SELECT id FROM audit_logs ORDER BY id DESC LIMIT 2500)")
        self.conn.commit()

    def close(self) -> None:
        try:
            self.conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
        except sqlite3.Error:
            pass
        self.conn.close()


def _http_json(url: str, params: Optional[Dict] = None, timeout: float = 12.0) -> Optional[Any]:
    backoff = 1.0
    for _ in range(3):
        try:
            r = requests.get(url, params=params, timeout=timeout, headers={"User-Agent": "Mozilla/5.0 QuantBot/8.2"})
            if r.status_code == 200:
                return r.json()
            if r.status_code in (429, 500, 502, 503, 504):
                time.sleep(backoff)
                backoff *= 2.0
                continue
            return None
        except (requests.RequestException, ValueError):
            time.sleep(backoff)
            backoff *= 2.0
    return None


def fetch_news(db: SignalDatabase, auditor: ForensicAuditor) -> List[Dict]:
    if not GLOBAL_CONFIG["enable_news_blackout"]:
        return []
    ca, cj = db.get_state("ff_ts"), db.get_state("ff_json")
    if ca and cj:
        try:
            if (utc_now() - datetime.fromisoformat(ca.replace("Z", "+00:00"))).total_seconds() < 4 * 3600:
                return json.loads(cj)
        except (ValueError, json.JSONDecodeError):
            pass
    raw = _http_json("https://nfs.faireconomy.media/ff_calendar_thisweek.json", timeout=8.0)
    if isinstance(raw, list):
        filtered = []
        for ev in raw:
            if str(ev.get("impact", "")).strip() == "High" and str(ev.get("country", "")).strip() == "USD":
                try:
                    dt = datetime.fromisoformat(str(ev.get("date", "")).strip()).astimezone(timezone.utc)
                    filtered.append({
                        "title": str(ev.get("title", "Event")),
                        "country": "USD", "utc": dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    })
                except ValueError:
                    continue
        db.set_state("ff_json", json.dumps(filtered))
        db.set_state("ff_ts", utc_now().strftime("%Y-%m-%dT%H:%M:%SZ"))
        return filtered
    auditor.log("NEWS", "ALL", "ALL", "ALL", "WARN", "FF_FETCH_FAIL_USING_CACHE")
    # Cache cadangan hanya dipakai bila masih relatif segar (<= 24 jam);
    # cache lebih tua tidak lagi merepresentasikan event minggu ini.
    if ca and cj:
        try:
            if (utc_now() - datetime.fromisoformat(ca.replace("Z", "+00:00"))).total_seconds() <= 24 * 3600:
                return json.loads(cj)
        except (ValueError, json.JSONDecodeError):
            pass
    return []


def check_news(currencies: Tuple[str, ...], events: List[Dict]) -> Tuple[bool, str]:
    if not events:
        return False, "OK"
    now = utc_now()
    bef, aft = GLOBAL_CONFIG["news_before_min"] * 60.0, GLOBAL_CONFIG["news_after_min"] * 60.0
    for ev in events:
        if ev.get("country") not in currencies:
            continue
        try:
            dt = datetime.fromisoformat(str(ev["utc"]).replace("Z", "+00:00"))
        except ValueError:
            continue
        if -bef <= (now - dt).total_seconds() <= aft:
            return True, f"NEWS({ev['country']} {ev['title']})"
    return False, "OK"


def _yahoo(symbol: str, tf: str, timeout: float) -> Optional[pd.DataFrame]:
    m = {"M5": ("5m", "1mo"), "M15": ("15m", "60d"), "H1": ("1h", "6mo"), "H4": ("1h", "1y")}
    iv, rng = m[tf]
    data = None
    for host in ("query1.finance.yahoo.com", "query2.finance.yahoo.com"):
        data = _http_json(
            f"https://{host}/v8/finance/chart/{symbol}",
            params={"interval": iv, "range": rng}, timeout=timeout,
        )
        if data:
            break
    if not data:
        return None
    try:
        res = data["chart"]["result"][0]
        q = res["indicators"]["quote"][0]
        ts = res["timestamp"]
        df = pd.DataFrame({
            "timestamp": pd.to_datetime(ts, unit="s", utc=True),
            "open": q["open"], "high": q["high"], "low": q["low"], "close": q["close"],
            "volume": q.get("volume", [0] * len(ts)),
        }).dropna(subset=["timestamp", "open", "high", "low", "close"])
        if tf == "H4":
            df = (
                df.set_index("timestamp")
                .resample("4h", label="left", closed="left")
                .agg({"open": "first", "high": "max", "low": "min", "close": "last", "volume": "sum"})
                .dropna(subset=["open", "high", "low", "close"])
                .reset_index()
            )
        return df
    except (KeyError, IndexError, TypeError):
        return None


def _swiss(base: str, quote: str, timeout: float) -> Optional[Tuple[float, float]]:
    data = _http_json(
        f"https://forex-data-feed.swissquote.com/public-quotes/bboquotes/instrument/{base}/{quote}",
        timeout=timeout,
    )
    if not isinstance(data, list) or not data:
        return None
    cands = []
    for it in data:
        for p in it.get("spreadProfilePrices") or []:
            prof = str(p.get("spreadProfile", "")).lower()
            bid, ask = p.get("bid"), p.get("ask")
            if isinstance(bid, (int, float)) and isinstance(ask, (int, float)) and bid > 0 and ask >= bid:
                cands.append((prof, float(bid), float(ask)))
    if not cands:
        return None
    for prof, b, a in cands:
        if "standard" in prof:
            return b, a
    cands.sort(key=lambda x: x[2] - x[1])
    mid_idx = len(cands) // 2
    return cands[mid_idx][1], cands[mid_idx][2]


def sanitize(
    raw: pd.DataFrame, sym: str, tf: str, cfg: Dict[str, Any],
    market_open: bool, auditor: ForensicAuditor, basis: float = 0.0, delay: float = 0.0,
) -> Tuple[Optional[pd.DataFrame], str]:
    if raw is None or raw.empty:
        return None, "EMPTY"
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
    if "timestamp" not in df.columns:
        return None, "NO_TS"

    for c in ("open", "high", "low", "close"):
        if c not in df.columns:
            return None, f"NO_{c.upper()}"
        df[c] = pd.to_numeric(df[c], errors="coerce")
    vol_src = df["volume"] if "volume" in df.columns else df.get("tick_volume", np.nan)
    df["volume"] = pd.to_numeric(vol_src, errors="coerce")
    df = df.replace([np.inf, -np.inf], np.nan).dropna(subset=["timestamp", "open", "high", "low", "close"])
    df = df[(df["open"] > 0) & (df["high"] > 0) & (df["low"] > 0) & (df["close"] > 0)]
    df = df.drop_duplicates(subset=["timestamp"], keep="last").sort_values("timestamp").reset_index(drop=True)

    max_jump = float(cfg.get("max_single_bar_jump_pct", 0.05))
    if len(df) >= 10 and max_jump > 0:
        med5 = df["close"].rolling(5, center=True, min_periods=3).median()
        bad = ((df["close"] - med5).abs() / med5.clip(lower=EPS)) > max_jump
        if bool(bad.any()):
            # Winsorize (clamp) alih-alih drop: mencegah lubang bar yang
            # merusak high_10_prior/low_10_prior box breakout.
            scale = (med5 * (1.0 + max_jump * np.sign(df["close"] - med5))) / df["close"].clip(lower=EPS)
            for c in ("open", "high", "low", "close"):
                df.loc[bad, c] = df.loc[bad, c] * scale[bad]
            auditor.log("DATA", sym, "ALL", tf, "SPIKE_CLAMPED", f"clamped={int(bad.sum())}")

    if len(df) < MIN_BARS_REQUIRED[tf]:
        return None, f"FEW({len(df)})"

    if abs(basis) > EPS:
        for c in ("open", "high", "low", "close"):
            df[c] = df[c] + basis
    df["high"] = np.maximum(df["high"], np.maximum(df["open"], df["close"]))
    df["low"] = np.minimum(df["low"], np.minimum(df["open"], df["close"]))

    tick = float(cfg["tick_size"])
    br = (df["high"] - df["low"]).abs()
    mr = max(float(br.median()), tick)
    pos_vol = df["volume"].where(df["volume"] > 0)
    if float(pos_vol.isna().mean()) >= 0.35:
        df["volume"] = ((br / mr) * 150.0 + 50.0).round(2)
        df["vol_is_synth"] = True
    else:
        mv = float(pos_vol.median()) if not pos_vol.dropna().empty else 100.0
        synth = np.maximum(1.0, mv * (br / mr))
        df["volume"] = np.where(df["volume"].notna() & (df["volume"] > 0), df["volume"], synth)
        df["vol_is_synth"] = (df["volume"] <= 0) | df["volume"].isna()

    tf_sec = TIMEFRAME_SECONDS[tf]
    age = (utc_now() - df["timestamp"].iloc[-1].to_pydatetime()).total_seconds()
    max_age = (tf_sec * MAX_STALE_MULTIPLIER + 180.0 + delay) if market_open else MAX_WEEKEND_STALE_SEC
    if age > max_age:
        return None, f"STALE({int(age)}s)"
    return df, "OK"


def _get_bbo_with_fallback(
    db: SignalDatabase, sym: str, pair: Tuple[str, str],
) -> Tuple[Optional[Tuple[float, float]], Optional[float], str]:
    live_bbo = _swiss(*pair, timeout=8.0)
    if live_bbo is not None:
        return live_bbo, None, "LIVE_BBO"
    cached_raw = db.get_state(f"bbo_cache_{sym}")
    if cached_raw:
        try:
            c = json.loads(cached_raw)
            ts = datetime.fromisoformat(str(c["ts"]).replace("Z", "+00:00"))
            age_min = (utc_now() - ts).total_seconds() / 60.0
            if age_min <= float(GLOBAL_CONFIG["bbo_fallback_ttl_min"]):
                return (float(c["bid"]), float(c["ask"])), float(c["basis"]), f"CACHED_BBO({int(age_min)}m)"
        except (json.JSONDecodeError, KeyError, ValueError, TypeError):
            pass
    return None, None, "NO_BBO"


def fetch_tfs(
    db: SignalDatabase, sym: str, tfs: List[str], cfg: Dict[str, Any],
    market_open: bool, auditor: ForensicAuditor,
) -> Tuple[Dict[str, pd.DataFrame], Dict[str, str], Optional[Tuple[float, float]]]:
    timeout = float(GLOBAL_CONFIG["http_timeout_sec"])
    frames, sources = {}, {}
    bbo, cached_basis, bbo_tag = (
        _get_bbo_with_fallback(db, sym, cfg["swissquote_pair"])
        if "swissquote_pair" in cfg else (None, None, "NONE")
    )
    saved_basis = False

    for tf in tfs:
        reasons, loaded = [], None
        raw = _yahoo(cfg["yahoo_symbol"], tf, timeout)
        if raw is None:
            reasons.append("YAHOO_FAIL")
        else:
            basis, delay, abort = 0.0, 720.0, False
            if bbo is not None and not raw.empty:
                if bbo_tag == "LIVE_BBO":
                    mid = (bbo[0] + bbo[1]) * 0.5
                    cc = pd.to_numeric(raw["close"], errors="coerce").dropna()
                    if not cc.empty:
                        diff = mid - float(cc.iloc[-1])
                        if abs(diff) <= float(GLOBAL_CONFIG["max_basis_abs"]):
                            basis = diff
                            if not saved_basis:
                                db.set_state(
                                    f"bbo_cache_{sym}",
                                    json.dumps({
                                        "ts": utc_now().strftime("%Y-%m-%dT%H:%M:%SZ"),
                                        "bid": bbo[0], "ask": bbo[1], "basis": diff,
                                    }),
                                )
                                saved_basis = True
                        else:
                            reasons.append(f"BASIS({diff:+.1f})")
                            abort = True
                elif cached_basis is not None:
                    basis = cached_basis
            elif bbo is None and market_open:
                if GLOBAL_CONFIG["require_bbo"]:
                    reasons.append("NO_BBO")
                    abort = True
                else:
                    # Fallback: Yahoo tanpa kalibrasi BBO (harga murni proxy).
                    # Sinyal tetap dihitung, tapi ditandai UNCALIBRATED di audit.
                    basis = 0.0
                    auditor.log(
                        "DATA", sym, "ALL", tf, "UNCALIBRATED",
                        "BBO unavailable - using raw Yahoo (basis=0)",
                    )

            if not abort:
                clean, r = sanitize(raw, sym, tf, cfg, market_open, auditor, basis=basis, delay=delay)
                if clean is not None:
                    loaded = clean
                    sources[tf] = "YAHOO_ADJ" if bbo_tag == "LIVE_BBO" else f"YAHOO_{bbo_tag}"
                else:
                    reasons.append(f"YAHOO:{r}")

        if loaded is None:
            auditor.log("DATA", sym, "ALL", tf, "OUTAGE", "; ".join(reasons))
            continue
        frames[tf] = loaded

    return frames, sources, bbo


def _cache_raw(db: SignalDatabase, sym: str, tf: str, df: pd.DataFrame) -> None:
    if df is None or df.empty:
        return
    try:
        sub = df.tail(600)[["timestamp", "open", "high", "low", "close", "volume"]].copy()
        sub["timestamp"] = sub["timestamp"].astype(str)
        db.set_state(
            f"raw_{sym}_{tf}",
            json.dumps({"ts": utc_now().strftime("%Y-%m-%dT%H:%M:%SZ"), "rows": sub.to_dict("records")}, default=str),
        )
    except Exception:
        pass


def _load_raw(db: SignalDatabase, sym: str, tf: str, ttl: float = 12.0) -> Optional[pd.DataFrame]:
    raw = db.get_state(f"raw_{sym}_{tf}")
    if not raw:
        return None
    try:
        p = json.loads(raw)
        ts = datetime.fromisoformat(str(p["ts"]).replace("Z", "+00:00"))
        if (utc_now() - ts).total_seconds() / 3600.0 > ttl:
            return None
        df = pd.DataFrame(p["rows"])
        df["timestamp"] = pd.to_datetime(df["timestamp"], utc=True, errors="coerce")
        for c in ("open", "high", "low", "close", "volume"):
            df[c] = pd.to_numeric(df[c], errors="coerce")
        df = df.dropna(subset=["timestamp", "open", "high", "low", "close"]).sort_values("timestamp").reset_index(drop=True)
        return df if not df.empty else None
    except (json.JSONDecodeError, KeyError, ValueError, TypeError):
        return None


def fetch_eur(db: SignalDatabase, auditor: ForensicAuditor) -> Optional[pd.DataFrame]:
    cached = _load_raw(db, "EURUSD", "H4", ttl=float(GLOBAL_CONFIG["eurusd_ttl_hours"]))
    if cached is not None and len(cached) >= MIN_BARS_REQUIRED["H4"]:
        return compute_indicators(cached, float(EURUSD_CFG["tick_size"]))
    raw = _yahoo(EURUSD_CFG["yahoo_symbol"], "H4", timeout=float(GLOBAL_CONFIG["http_timeout_sec"]))
    if raw is None or raw.empty:
        return compute_indicators(cached, float(EURUSD_CFG["tick_size"])) if cached is not None else None
    clean, _ = sanitize(raw, "EURUSD", "H4", EURUSD_CFG, market_open=True, auditor=auditor, delay=720.0)
    if clean is None:
        return compute_indicators(cached, float(EURUSD_CFG["tick_size"])) if cached is not None else None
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
    out["atr14"] = tr.ewm(alpha=1 / 14, adjust=False).mean().clip(lower=min_atr)
    out["atr_rank"] = out["atr14"].rolling(100, min_periods=20).rank(pct=True).fillna(0.5)

    up, dn = h.diff(), -l.diff()
    pdm = pd.Series(np.where((up > dn) & (up > 0), up, 0.0), index=out.index)
    ndm = pd.Series(np.where((dn > up) & (dn > 0), dn, 0.0), index=out.index)
    trs = tr.ewm(alpha=1 / 14, adjust=False).mean().clip(lower=min_atr)
    out["plus_di"] = 100.0 * (pdm.ewm(alpha=1 / 14, adjust=False).mean() / trs)
    out["minus_di"] = 100.0 * (ndm.ewm(alpha=1 / 14, adjust=False).mean() / trs)
    dx = 100.0 * ((out["plus_di"] - out["minus_di"]).abs() / (out["plus_di"] + out["minus_di"] + EPS))
    out["adx14"] = dx.ewm(alpha=1 / 14, adjust=False).mean().fillna(15.0)

    d = c.diff()
    g = d.clip(lower=0).ewm(alpha=1 / 14, adjust=False).mean()
    ls = (-d.clip(upper=0)).ewm(alpha=1 / 14, adjust=False).mean()
    out["rsi14"] = (100.0 - (100.0 / (1.0 + g / (ls + EPS)))).fillna(50.0)

    sma20 = c.rolling(20, min_periods=10).mean()
    std20 = c.rolling(20, min_periods=10).std(ddof=0).fillna(min_atr)
    out["bb_mid"] = sma20.fillna(c)
    out["bb_std_val"] = std20.clip(lower=min_atr)
    out["zscore20"] = ((c - out["bb_mid"]) / (out["bb_std_val"] + EPS)).fillna(0.0)
    out["bb_width"] = (4.0 * out["bb_std_val"]) / (out["bb_mid"] + EPS)
    out["bb_width_rank"] = out["bb_width"].rolling(100, min_periods=20).rank(pct=True).fillna(0.5)

    bar_range = (h - l).abs()
    out["range_7"] = bar_range.rolling(7, min_periods=7).sum()
    out["range_7_rank"] = out["range_7"].rolling(50, min_periods=20).rank(pct=True).fillna(0.5)
    out["high_7_prior"] = h.rolling(7, min_periods=7).max().shift(1).fillna(h)
    out["low_7_prior"] = l.rolling(7, min_periods=7).min().shift(1).fillna(l)
    out["high_10_prior"] = h.rolling(10, min_periods=10).max().shift(1).fillna(h)
    out["low_10_prior"] = l.rolling(10, min_periods=10).min().shift(1).fillna(l)

    vm, vs = v.rolling(20, min_periods=10).mean(), v.rolling(20, min_periods=10).std(ddof=0)
    out["vol_z"] = ((v - vm) / (vs + EPS)).fillna(0.0)
    if "vol_is_synth" in out.columns:
        out["vol_synth"] = out["vol_is_synth"].astype(bool).fillna(True)
    else:
        out["vol_synth"] = False

    nm = (c - c.shift(20)).abs()
    pl = c.diff().abs().rolling(20, min_periods=10).sum()
    out["er20"] = (nm / (pl + EPS)).clip(0, 1).fillna(0.3)

    vals = np.log(np.maximum(c.to_numpy(dtype=np.float64), EPS))
    ts_arr = np.zeros(len(vals))
    if len(vals) >= 20:
        win = 20
        x = np.arange(win, dtype=np.float64)
        xm = x - x.mean()
        sxx = float(np.sum(xm * xm))
        windows = np.lib.stride_tricks.sliding_window_view(vals, win)
        ym = windows - windows.mean(axis=1, keepdims=True)
        slope = np.sum(ym * xm[None, :], axis=1) / sxx
        intercept = windows.mean(axis=1) - slope * x.mean()
        resid = windows - (slope[:, None] * x[None, :] + intercept[:, None])
        se = np.sqrt(np.maximum(np.sum(resid * resid, axis=1) / max(win - 2, 1), 0.0) / sxx)
        ts_arr[win - 1 :] = slope / (se + EPS)
    out["slope_tstat20"] = pd.Series(ts_arr, index=out.index).replace([np.inf, -np.inf], 0).fillna(0.0)

    out["candle_range"] = (h - l).clip(lower=min_atr)
    out["candle_body"] = (c - o).abs()
    out["upper_wick"] = (h - np.maximum(o, c)).clip(lower=0.0)
    out["lower_wick"] = (np.minimum(o, c) - l).clip(lower=0.0)
    out["body_ratio"] = out["candle_body"] / out["candle_range"]
    out["low_3"] = l.rolling(3, min_periods=1).min()
    out["high_3"] = h.rolling(3, min_periods=1).max()
    out["ema50_slope_5"] = ((out["ema50"] - out["ema50"].shift(5)) / (out["atr14"] + EPS)).fillna(0.0)
    return out


def classify_regime_scalars(
    adx: float, er: float, atr_rank: float, bb_width_rank: float, range_7_rank: float, slope_tstat: float,
) -> str:
    """Mutually exclusive regime: TREND -> RANGE -> COMPRESSION -> NONE."""
    if (adx >= 20.0 and er >= 0.22) or (abs(slope_tstat) >= 2.2 and adx >= 16.0 and er >= 0.20):
        return "TREND"
    if adx <= 24.0 and er <= 0.30 and bb_width_rank <= 0.80:
        return "RANGE"
    if (atr_rank <= 0.45 and bb_width_rank <= 0.50) or (range_7_rank <= 0.40 and bb_width_rank <= 0.50):
        return "COMPRESSION"
    return "NONE"


def _htf_bias_at(df: Optional[pd.DataFrame], cutoff_ns: int) -> str:
    if df is None or df.empty:
        return "RANGE"
    ts_ns = _ts_ns(df["timestamp"])
    idx = int(np.searchsorted(ts_ns, cutoff_ns, side="right")) - 1
    if idx < 30:
        return "RANGE"
    r = df.iloc[idx]
    e21 = float(r["ema21"]) if "ema21" in r else float(r["ema20"])
    e50 = float(r["ema50"])
    close, atr, tstat = float(r["close"]), float(r["atr14"]), float(r["slope_tstat20"])
    sep = (e21 - e50) / max(atr, EPS)
    if (sep > 0.15 and close > e50) or (tstat >= 2.0 and close > e21):
        return "BULL"
    if (sep < -0.15 and close < e50) or (tstat <= -2.0 and close < e21):
        return "BEAR"
    return "RANGE"


def _eur_bias(df: Optional[pd.DataFrame], primary_ts: pd.Timestamp, p_tf: str = "H4") -> str:
    cutoff_ns = primary_ts.value + (TIMEFRAME_SECONDS[p_tf] - TIMEFRAME_SECONDS["H4"]) * 1_000_000_000
    return _htf_bias_at(df, cutoff_ns)


def get_closed_idx(df: pd.DataFrame, tf: str) -> int:
    if len(df) < 3:
        return len(df) - 1
    last = df["timestamp"].iloc[-1].to_pydatetime()
    return len(df) - 2 if (utc_now() - last).total_seconds() < TIMEFRAME_SECONDS[tf] - 5 else len(df) - 1


@dataclass
class SimData:
    n: int
    ts_ns: np.ndarray
    ts_dt: List[datetime]
    open: np.ndarray
    high: np.ndarray
    low: np.ndarray
    close: np.ndarray
    atr14: np.ndarray
    adx14: np.ndarray
    er20: np.ndarray
    ema9: np.ndarray
    ema20: np.ndarray
    ema50: np.ndarray
    ema50_slope_5: np.ndarray
    plus_di: np.ndarray
    minus_di: np.ndarray
    rsi14: np.ndarray
    zscore20: np.ndarray
    bb_mid: np.ndarray
    bb_std_val: np.ndarray
    bb_width_rank: np.ndarray
    atr_rank: np.ndarray
    range_7_rank: np.ndarray
    high_7_prior: np.ndarray
    low_7_prior: np.ndarray
    high_10_prior: np.ndarray
    low_10_prior: np.ndarray
    vol_z: np.ndarray
    vol_synth: np.ndarray
    slope_tstat20: np.ndarray
    low_3: np.ndarray
    high_3: np.ndarray
    candle_range: np.ndarray
    body_ratio: np.ndarray
    upper_wick: np.ndarray
    lower_wick: np.ndarray
    in_kz: np.ndarray
    regime: List[str]
    squeeze_prior: np.ndarray
    ctx_bias: List[str]
    mac_bias: List[str]
    eur_bias: List[str]


def build_sim_data(
    p_df: pd.DataFrame, c_df: pd.DataFrame, m_df: Optional[pd.DataFrame],
    eur_df: Optional[pd.DataFrame], mode_cfg: Dict[str, Any],
) -> SimData:
    n = len(p_df)
    ts_series = p_df["timestamp"]
    ts_ns = _ts_ns(ts_series)
    ts_dt = [ts.to_pydatetime() for ts in ts_series]
    windows = mode_cfg["killzone"]
    in_kz = np.array([in_killzone(dt, windows) for dt in ts_dt], dtype=bool)

    adx_a = p_df["adx14"].to_numpy(dtype=np.float64)
    er_a = p_df["er20"].to_numpy(dtype=np.float64)
    atrr_a = p_df["atr_rank"].to_numpy(dtype=np.float64)
    bbwr_a = p_df["bb_width_rank"].to_numpy(dtype=np.float64)
    r7r_a = p_df["range_7_rank"].to_numpy(dtype=np.float64)
    st_a = p_df["slope_tstat20"].to_numpy(dtype=np.float64)

    regime: List[str] = []
    squeeze_bar = np.zeros(n, dtype=bool)
    for k in range(n):
        reg = classify_regime_scalars(adx_a[k], er_a[k], atrr_a[k], bbwr_a[k], r7r_a[k], st_a[k])
        regime.append(reg)
        squeeze_bar[k] = (
            reg == "COMPRESSION"
            or (atrr_a[k] <= 0.45 and bbwr_a[k] <= 0.50)
            or (r7r_a[k] <= 0.42 and bbwr_a[k] <= 0.50)
        )

    squeeze_prior = np.zeros(n, dtype=bool)
    for k in range(4, n):
        squeeze_prior[k] = int(squeeze_bar[k - 4 : k].sum()) >= 2 or bool(squeeze_bar[k - 1] and bbwr_a[k - 1] <= 0.45)

    p_sec = TIMEFRAME_SECONDS[mode_cfg["primary_tf"]]

    def _precompute_htf(df: Optional[pd.DataFrame], htf: Optional[str]) -> List[str]:
        if df is None or df.empty or not htf:
            return ["RANGE"] * n
        h_ns = _ts_ns(df["timestamp"])
        e21 = (df["ema21"] if "ema21" in df else df["ema20"]).to_numpy(dtype=np.float64)
        e50 = df["ema50"].to_numpy(dtype=np.float64)
        cl = df["close"].to_numpy(dtype=np.float64)
        at = df["atr14"].to_numpy(dtype=np.float64)
        tst = df["slope_tstat20"].to_numpy(dtype=np.float64)
        idxs = np.searchsorted(h_ns, ts_ns + (p_sec - TIMEFRAME_SECONDS[htf]) * 1_000_000_000, side="right") - 1
        out_b: List[str] = []
        for idx in idxs:
            ii = int(idx)
            if ii < 30:
                out_b.append("RANGE")
                continue
            sep = (e21[ii] - e50[ii]) / max(at[ii], EPS)
            if (sep > 0.15 and cl[ii] > e50[ii]) or (tst[ii] >= 2.0 and cl[ii] > e21[ii]):
                out_b.append("BULL")
            elif (sep < -0.15 and cl[ii] < e50[ii]) or (tst[ii] <= -2.0 and cl[ii] < e21[ii]):
                out_b.append("BEAR")
            else:
                out_b.append("RANGE")
        return out_b

    return SimData(
        n=n, ts_ns=ts_ns, ts_dt=ts_dt,
        open=p_df["open"].to_numpy(dtype=np.float64), high=p_df["high"].to_numpy(dtype=np.float64),
        low=p_df["low"].to_numpy(dtype=np.float64), close=p_df["close"].to_numpy(dtype=np.float64),
        atr14=p_df["atr14"].to_numpy(dtype=np.float64), adx14=adx_a, er20=er_a,
        ema9=p_df["ema9"].to_numpy(dtype=np.float64), ema20=p_df["ema20"].to_numpy(dtype=np.float64),
        ema50=p_df["ema50"].to_numpy(dtype=np.float64), ema50_slope_5=p_df["ema50_slope_5"].to_numpy(dtype=np.float64),
        plus_di=p_df["plus_di"].to_numpy(dtype=np.float64), minus_di=p_df["minus_di"].to_numpy(dtype=np.float64),
        rsi14=p_df["rsi14"].to_numpy(dtype=np.float64), zscore20=p_df["zscore20"].to_numpy(dtype=np.float64),
        bb_mid=p_df["bb_mid"].to_numpy(dtype=np.float64), bb_std_val=p_df["bb_std_val"].to_numpy(dtype=np.float64),
        bb_width_rank=bbwr_a, atr_rank=atrr_a, range_7_rank=r7r_a,
        high_7_prior=p_df["high_7_prior"].to_numpy(dtype=np.float64), low_7_prior=p_df["low_7_prior"].to_numpy(dtype=np.float64),
        high_10_prior=p_df["high_10_prior"].to_numpy(dtype=np.float64), low_10_prior=p_df["low_10_prior"].to_numpy(dtype=np.float64),
        vol_z=p_df["vol_z"].to_numpy(dtype=np.float64), slope_tstat20=st_a,
        vol_synth=p_df["vol_synth"].to_numpy(dtype=bool),
        low_3=p_df["low_3"].to_numpy(dtype=np.float64), high_3=p_df["high_3"].to_numpy(dtype=np.float64),
        candle_range=p_df["candle_range"].to_numpy(dtype=np.float64), body_ratio=p_df["body_ratio"].to_numpy(dtype=np.float64),
        upper_wick=p_df["upper_wick"].to_numpy(dtype=np.float64), lower_wick=p_df["lower_wick"].to_numpy(dtype=np.float64),
        in_kz=in_kz, regime=regime, squeeze_prior=squeeze_prior,
        ctx_bias=_precompute_htf(c_df, mode_cfg["context_tf"]),
        mac_bias=_precompute_htf(m_df, mode_cfg["macro_tf"]),
        eur_bias=_precompute_htf(eur_df, "H4"),
    )


def _eur_blocked(direction: str, eur_bias: str) -> bool:
    if not GLOBAL_CONFIG["strict_eurusd_filter"]:
        return False
    return (direction == "BUY" and eur_bias == "BEAR") or (direction == "SELL" and eur_bias == "BULL")


def _sig_a_trend(
    sd: SimData, idx: int, sym_cfg: Dict[str, Any], mode_cfg: Dict[str, Any], params: Dict[str, Any],
) -> Dict[str, Any]:
    if not sd.in_kz[idx]:
        return {"decision": "NO_SIGNAL", "reason": "KILLZONE"}
    reg = sd.regime[idx]
    if reg != "TREND":
        return {"decision": "NO_SIGNAL", "reason": f"REGIME_{reg}"}

    slope, close, o, h, l = sd.ema50_slope_5[idx], sd.close[idx], sd.open[idx], sd.high[idx], sd.low[idx]
    ema9, ema20, ema50, atr = sd.ema9[idx], sd.ema20[idx], sd.ema50[idx], sd.atr14[idx]
    pdi, mdi, z = sd.plus_di[idx], sd.minus_di[idx], sd.zscore20[idx]

    if slope > 0.10 and close > ema50 and ema20 >= ema50 - 0.15 * atr and pdi > mdi:
        direction = "BUY"
    elif slope < -0.10 and close < ema50 and ema20 <= ema50 + 0.15 * atr and mdi > pdi:
        direction = "SELL"
    else:
        return {"decision": "NO_SIGNAL", "reason": "NO_SLOPE"}

    if sd.candle_range[idx] > 2.8 * atr or abs(z) > 2.6:
        return {"decision": "NO_SIGNAL", "reason": "EXHAUSTION"}

    pb_dist = (close - ema20) / atr
    if direction == "BUY":
        touched = (l <= ema20 + 0.35 * atr or l <= ema9 + 0.15 * atr) and close >= ema20 - 0.90 * atr
        if not (touched or (-0.80 <= pb_dist <= 0.95)):
            return {"decision": "NO_SIGNAL", "reason": f"NO_PB({pb_dist:+.2f})"}
    else:
        touched = (h >= ema20 - 0.35 * atr or h >= ema9 - 0.15 * atr) and close <= ema20 + 0.90 * atr
        if not (touched or (-0.95 <= pb_dist <= 0.80)):
            return {"decision": "NO_SIGNAL", "reason": f"NO_PB({pb_dist:+.2f})"}

    br, rng = sd.body_ratio[idx], sd.candle_range[idx]
    if direction == "BUY":
        if not ((close > o and br >= 0.22) or ((sd.lower_wick[idx] / rng) >= 0.35 and close >= l + 0.60 * rng)):
            return {"decision": "NO_SIGNAL", "reason": "NO_MOM"}
    else:
        if not ((close < o and br >= 0.22) or ((sd.upper_wick[idx] / rng) >= 0.35 and close <= h - 0.60 * rng)):
            return {"decision": "NO_SIGNAL", "reason": "NO_MOM"}

    ctx_b, mac_b, eur_b = sd.ctx_bias[idx], sd.mac_bias[idx], sd.eur_bias[idx]
    if (direction == "BUY" and ctx_b == "BEAR") or (direction == "SELL" and ctx_b == "BULL"):
        return {"decision": "NO_SIGNAL", "reason": f"CTX({ctx_b})"}
    if mode_cfg["macro_tf"] and ((direction == "BUY" and mac_b == "BEAR") or (direction == "SELL" and mac_b == "BULL")):
        return {"decision": "NO_SIGNAL", "reason": f"MAC({mac_b})"}
    if _eur_blocked(direction, eur_b):
        return {"decision": "NO_SIGNAL", "reason": f"EUR({eur_b})"}

    sl_mult, tp1_rr = float(params["sl_mult"]), float(params["tp1_rr"])
    tp_mult = mode_cfg["tp_multipliers"]
    tick, digits = float(sym_cfg["tick_size"]), int(sym_cfg["digits"])
    spread, slip = float(sym_cfg["spread_points"]) * tick, float(sym_cfg["slippage_points"]) * tick
    min_stop = max(float(sym_cfg["min_stop_ticks"]) * tick, spread * 2.5)

    entry = round_to_tick(close, tick, digits)
    if direction == "BUY":
        sl = min(max(min(sd.low_3[idx] - 0.25 * atr, entry - sl_mult * atr), entry - mode_cfg["max_sl_atr_mult"] * atr), entry - min_stop)
    else:
        sl = max(min(max(sd.high_3[idx] + 0.25 * atr, entry + sl_mult * atr), entry + mode_cfg["max_sl_atr_mult"] * atr), entry + min_stop)

    sl = round_to_tick(sl, tick, digits)
    risk = abs(entry - sl)
    if risk < min_stop:
        return {"decision": "NO_SIGNAL", "reason": "SL_TIGHT"}
    if risk > mode_cfg["max_sl_atr_mult"] * atr * 1.15:
        return {"decision": "NO_SIGNAL", "reason": "SL_TOO_FAR"}
    if spread / risk > float(sym_cfg["max_spread_to_sl_ratio"]):
        return {"decision": "NO_SIGNAL", "reason": "SPREAD"}

    tp_r2 = max(tp_mult[1], tp1_rr * 1.75)
    tp_r3 = max(tp_mult[2], tp_r2 * 1.50)
    sgn = 1.0 if direction == "BUY" else -1.0
    tp1 = round_to_tick(entry + sgn * risk * tp1_rr, tick, digits)
    tp2 = round_to_tick(entry + sgn * risk * tp_r2, tick, digits)
    tp3 = round_to_tick(entry + sgn * risk * tp_r3, tick, digits)
    ok, r = validate_price_order(direction, entry, sl, tp1, tp2, tp3, min_stop)
    if not ok:
        return {"decision": "NO_SIGNAL", "reason": f"ORDER({r})"}

    zone = max(min(atr * mode_cfg["entry_zone_atr_mult"], entry * mode_cfg["entry_zone_max_pct"]), tick * 15.0)
    lot, risk_usd, risk_pct, margin, ok_risk, rr = calculate_lot_and_risk(
        entry, sl, sym_cfg, GLOBAL_CONFIG["account_balance_usd"], GLOBAL_CONFIG["risk_per_trade_pct"]
    )
    if not ok_risk:
        return {"decision": "NO_SIGNAL", "reason": rr}

    return {
        "decision": direction, "direction": direction, "strategy": "TREND",
        "entry": entry, "entry_min": round_to_tick(entry - zone, tick, digits),
        "entry_max": round_to_tick(entry + zone, tick, digits), "sl": sl,
        "tp1": tp1, "tp2": tp2, "tp3": tp3,
        "tp_weights": compute_discrete_tp_weights(lot, mode_cfg["tp_weights"]),
        "lot": lot, "risk_usd": risk_usd, "risk_pct": risk_pct, "margin_usd": margin,
        "regime": "TREND", "adx": round(sd.adx14[idx], 1), "er": round(sd.er20[idx], 2),
        "slope": round(slope, 2), "ctx_bias": ctx_b, "eur_bias": eur_b,
        "spread": round(spread, digits), "slippage": round(slip, digits),
    }


def _sig_b_range(
    sd: SimData, idx: int, sym_cfg: Dict[str, Any], mode_cfg: Dict[str, Any], params: Dict[str, Any],
) -> Dict[str, Any]:
    if not sd.in_kz[idx]:
        return {"decision": "NO_SIGNAL", "reason": "KILLZONE"}
    reg = sd.regime[idx]
    if reg != "RANGE":
        return {"decision": "NO_SIGNAL", "reason": f"REGIME_{reg}"}

    close, o, h, l, atr = sd.close[idx], sd.open[idx], sd.high[idx], sd.low[idx], sd.atr14[idx]
    bb_std, sma20, std = float(params["bb_std"]), sd.bb_mid[idx], sd.bb_std_val[idx]
    upper, lower = sma20 + bb_std * std, sma20 - bb_std * std
    z, rsi = sd.zscore20[idx], sd.rsi14[idx]
    z_low, z_high = (l - sma20) / max(std, EPS), (h - sma20) / max(std, EPS)

    direction = None
    if (l <= lower + 0.15 * atr and z_low <= -bb_std * 0.90 and close <= sma20 and rsi <= 46.0) or (
        close <= lower + 0.25 * atr and z <= -1.35 and rsi <= 44.0
    ):
        direction = "BUY"
    elif (h >= upper - 0.15 * atr and z_high >= bb_std * 0.90 and close >= sma20 and rsi >= 54.0) or (
        close >= upper - 0.25 * atr and z >= 1.35 and rsi >= 56.0
    ):
        direction = "SELL"
    else:
        return {"decision": "NO_SIGNAL", "reason": f"NO_EXTREME(z={z:+.2f})"}

    ctx_b, eur_b = sd.ctx_bias[idx], sd.eur_bias[idx]
    if direction == "BUY" and ctx_b == "BEAR":
        return {"decision": "NO_SIGNAL", "reason": "CTX_BEAR"}
    if direction == "SELL" and ctx_b == "BULL":
        return {"decision": "NO_SIGNAL", "reason": "CTX_BULL"}
    if _eur_blocked(direction, eur_b):
        return {"decision": "NO_SIGNAL", "reason": f"EUR({eur_b})"}

    rng = sd.candle_range[idx]
    if direction == "BUY":
        if not ((close > o and close >= l + 0.50 * rng) or (sd.lower_wick[idx] / rng) >= 0.35):
            return {"decision": "NO_SIGNAL", "reason": "NO_REJECT"}
    else:
        if not ((close < o and close <= h - 0.50 * rng) or (sd.upper_wick[idx] / rng) >= 0.35):
            return {"decision": "NO_SIGNAL", "reason": "NO_REJECT"}

    tick, digits = float(sym_cfg["tick_size"]), int(sym_cfg["digits"])
    spread, slip = float(sym_cfg["spread_points"]) * tick, float(sym_cfg["slippage_points"]) * tick
    min_stop = max(float(sym_cfg["min_stop_ticks"]) * tick, spread * 2.5)
    entry = round_to_tick(close, tick, digits)
    tp1_rr = float(params["tp1_rr"])

    if direction == "BUY":
        sl_raw = min(l - 0.30 * atr, lower - 0.35 * atr, sd.low_3[idx] - 0.20 * atr)
        sl = min(max(sl_raw, entry - mode_cfg["max_sl_atr_mult"] * atr), entry - min_stop)
        risk_dist = entry - sl
        tp_reward = max(min(max(sma20 - entry, 0.0), risk_dist * 1.6), risk_dist * tp1_rr)
    else:
        sl_raw = max(h + 0.30 * atr, upper + 0.35 * atr, sd.high_3[idx] + 0.20 * atr)
        sl = max(min(sl_raw, entry + mode_cfg["max_sl_atr_mult"] * atr), entry + min_stop)
        risk_dist = sl - entry
        tp_reward = max(min(max(entry - sma20, 0.0), risk_dist * 1.6), risk_dist * tp1_rr)

    if risk_dist < min_stop - 1e-6:
        return {"decision": "NO_SIGNAL", "reason": "SL_TIGHT"}
    if spread / max(risk_dist, EPS) > float(sym_cfg["max_spread_to_sl_ratio"]):
        return {"decision": "NO_SIGNAL", "reason": "SPREAD"}

    sl = round_to_tick(sl, tick, digits)
    sgn = 1.0 if direction == "BUY" else -1.0
    tp1 = round_to_tick(entry + sgn * tp_reward, tick, digits)
    tp2 = round_to_tick(entry + sgn * max(tp_reward * 1.55, risk_dist * 1.8), tick, digits)
    tp3 = round_to_tick(entry + sgn * max(tp_reward * 2.20, risk_dist * 2.7), tick, digits)
    ok, r = validate_price_order(direction, entry, sl, tp1, tp2, tp3, min_stop)
    if not ok:
        return {"decision": "NO_SIGNAL", "reason": f"ORDER({r})"}

    zone = max(min(atr * mode_cfg["entry_zone_atr_mult"], entry * mode_cfg["entry_zone_max_pct"]), tick * 15.0)
    lot, risk_usd, risk_pct, margin, ok_risk, rr = calculate_lot_and_risk(
        entry, sl, sym_cfg, GLOBAL_CONFIG["account_balance_usd"], GLOBAL_CONFIG["risk_per_trade_pct"]
    )
    if not ok_risk:
        return {"decision": "NO_SIGNAL", "reason": rr}

    return {
        "decision": direction, "direction": direction, "strategy": "RANGE",
        "entry": entry, "entry_min": round_to_tick(entry - zone, tick, digits),
        "entry_max": round_to_tick(entry + zone, tick, digits), "sl": sl,
        "tp1": tp1, "tp2": tp2, "tp3": tp3,
        "tp_weights": compute_discrete_tp_weights(lot, mode_cfg["tp_weights"]),
        "lot": lot, "risk_usd": risk_usd, "risk_pct": risk_pct, "margin_usd": margin,
        "regime": "RANGE", "adx": round(sd.adx14[idx], 1), "er": round(sd.er20[idx], 2),
        "zscore": round(z, 2), "ctx_bias": ctx_b, "eur_bias": eur_b,
        "spread": round(spread, digits), "slippage": round(slip, digits),
    }


def _sig_c_breakout(
    sd: SimData, idx: int, sym_cfg: Dict[str, Any], mode_cfg: Dict[str, Any], params: Dict[str, Any],
) -> Dict[str, Any]:
    if not sd.in_kz[idx]:
        return {"decision": "NO_SIGNAL", "reason": "KILLZONE"}
    if not sd.squeeze_prior[idx]:
        return {"decision": "NO_SIGNAL", "reason": f"NO_SQUEEZE({sd.regime[idx]})"}

    close, h, l, atr = sd.close[idx], sd.high[idx], sd.low[idx], sd.atr14[idx]
    high_prior, low_prior = sd.high_10_prior[idx], sd.low_10_prior[idx]
    vol_z, br, rng = sd.vol_z[idx], sd.body_ratio[idx], sd.candle_range[idx]
    vol_synth = bool(sd.vol_synth[idx]) if idx < len(sd.vol_synth) else False
    buf, tp1_rr = float(params["breakout_buffer"]) * atr, float(params["tp1_rr"])

    if vol_synth:
        # Volume sintetis tidak dipercaya: butuh ekspansi harga lebih kuat.
        expansion_ok = rng >= 1.10 * atr
    else:
        expansion_ok = (rng >= 0.85 * atr) or (vol_z >= -0.25)
    direction = None
    if close > high_prior + buf and br >= 0.42 and close >= l + 0.65 * rng and expansion_ok:
        direction = "BUY"
    elif close < low_prior - buf and br >= 0.42 and close <= h - 0.65 * rng and expansion_ok:
        direction = "SELL"
    else:
        return {"decision": "NO_SIGNAL", "reason": f"NO_BREAKOUT(vol_z={vol_z:+.2f})"}

    ctx_b, eur_b = sd.ctx_bias[idx], sd.eur_bias[idx]
    if direction == "BUY" and ctx_b == "BEAR":
        return {"decision": "NO_SIGNAL", "reason": "CTX_BEAR"}
    if direction == "SELL" and ctx_b == "BULL":
        return {"decision": "NO_SIGNAL", "reason": "CTX_BULL"}
    if _eur_blocked(direction, eur_b):
        return {"decision": "NO_SIGNAL", "reason": f"EUR({eur_b})"}

    tick, digits = float(sym_cfg["tick_size"]), int(sym_cfg["digits"])
    spread, slip = float(sym_cfg["spread_points"]) * tick, float(sym_cfg["slippage_points"]) * tick
    min_stop = max(float(sym_cfg["min_stop_ticks"]) * tick, spread * 2.5)
    entry = round_to_tick(close, tick, digits)
    max_sl = mode_cfg["max_sl_atr_mult"] * atr

    if direction == "BUY":
        sl = min(max(max(sd.low_7_prior[idx] - 0.25 * atr, l - 0.35 * atr), entry - max_sl), entry - min_stop)
        risk_dist = entry - sl
    else:
        sl = max(min(min(sd.high_7_prior[idx] + 0.25 * atr, h + 0.35 * atr), entry + max_sl), entry + min_stop)
        risk_dist = sl - entry

    if risk_dist < min_stop:
        return {"decision": "NO_SIGNAL", "reason": "SL_TIGHT"}
    if risk_dist > max_sl * 1.15:
        return {"decision": "NO_SIGNAL", "reason": "SL_TOO_FAR"}
    if spread / max(risk_dist, EPS) > float(sym_cfg["max_spread_to_sl_ratio"]):
        return {"decision": "NO_SIGNAL", "reason": "SPREAD"}

    sl = round_to_tick(sl, tick, digits)
    box_h = max(high_prior - low_prior, atr)
    tp_reward = min(max(box_h * 0.9, risk_dist * tp1_rr), risk_dist * max(tp1_rr, 2.2))
    sgn = 1.0 if direction == "BUY" else -1.0
    tp1 = round_to_tick(entry + sgn * tp_reward, tick, digits)
    tp2 = round_to_tick(entry + sgn * max(tp_reward * 1.65, risk_dist * 2.4), tick, digits)
    tp3 = round_to_tick(entry + sgn * max(tp_reward * 2.40, risk_dist * 3.6), tick, digits)
    ok, r = validate_price_order(direction, entry, sl, tp1, tp2, tp3, min_stop)
    if not ok:
        return {"decision": "NO_SIGNAL", "reason": f"ORDER({r})"}

    zone = max(min(atr * mode_cfg["entry_zone_atr_mult"], entry * mode_cfg["entry_zone_max_pct"]), tick * 15.0)
    lot, risk_usd, risk_pct, margin, ok_risk, rr = calculate_lot_and_risk(
        entry, sl, sym_cfg, GLOBAL_CONFIG["account_balance_usd"], GLOBAL_CONFIG["risk_per_trade_pct"]
    )
    if not ok_risk:
        return {"decision": "NO_SIGNAL", "reason": rr}

    return {
        "decision": direction, "direction": direction, "strategy": "BREAKOUT",
        "entry": entry, "entry_min": round_to_tick(entry - zone, tick, digits),
        "entry_max": round_to_tick(entry + zone, tick, digits), "sl": sl,
        "tp1": tp1, "tp2": tp2, "tp3": tp3,
        "tp_weights": compute_discrete_tp_weights(lot, mode_cfg["tp_weights"]),
        "lot": lot, "risk_usd": risk_usd, "risk_pct": risk_pct, "margin_usd": margin,
        "regime": "COMPRESSION_BREAK", "vol_z": round(vol_z, 2),
        "ctx_bias": ctx_b, "eur_bias": eur_b,
        "spread": round(spread, digits), "slippage": round(slip, digits),
    }


def evaluate_strategy_sd(
    strategy: str, sd: SimData, idx: int, sym_cfg: Dict[str, Any],
    mode_cfg: Dict[str, Any], params: Dict[str, Any],
) -> Dict[str, Any]:
    if strategy == "TREND":
        return _sig_a_trend(sd, idx, sym_cfg, mode_cfg, params)
    if strategy == "RANGE":
        return _sig_b_range(sd, idx, sym_cfg, mode_cfg, params)
    if strategy == "BREAKOUT":
        return _sig_c_breakout(sd, idx, sym_cfg, mode_cfg, params)
    return {"decision": "NO_SIGNAL", "reason": "UNKNOWN_STRATEGY"}


def evaluate_portfolio_sd(
    sd: SimData, idx: int, sym_cfg: Dict[str, Any], mode_cfg: Dict[str, Any],
    strategy_params: Dict[str, Dict[str, Any]], healthy_strategies: List[str],
    strategy_oos_pf: Optional[Dict[str, float]] = None,
) -> Dict[str, Any]:
    if not healthy_strategies:
        return {"decision": "NO_SIGNAL", "reason": "NO_HEALTHY_STRATEGY"}
    signals, reasons = [], []
    for strat in healthy_strategies:
        sig = evaluate_strategy_sd(
            strat, sd, idx, sym_cfg, mode_cfg,
            strategy_params.get(strat, dict(STRATEGIES_CONFIG[strat]["default"])),
        )
        if sig["decision"] in ("BUY", "SELL"):
            signals.append(sig)
        else:
            reasons.append(f"{strat}:{sig.get('reason', '-')}")
    if not signals:
        return {"decision": "NO_SIGNAL", "reason": " | ".join(reasons)}
    if len({s["direction"] for s in signals}) > 1:
        return {"decision": "NO_SIGNAL", "reason": "CONFLICT"}
    priority = {"TREND": 3, "BREAKOUT": 2, "RANGE": 1}
    oos_map = strategy_oos_pf or {}
    signals.sort(key=lambda s: (oos_map.get(s["strategy"], 1.0), priority.get(s["strategy"], 0)), reverse=True)
    best = signals[0]
    best["confirmed_by"] = [s["strategy"] for s in signals]
    return best


def simulate(
    sd: SimData, start: int, end: int, sym_cfg: Dict[str, Any], mode_cfg: Dict[str, Any],
    strategy: str, params: Dict[str, Any], rejections: Optional[Dict[str, int]] = None,
) -> Dict[str, Any]:
    tick, digits = float(sym_cfg["tick_size"]), int(sym_cfg["digits"])
    spread = float(sym_cfg["spread_points"]) * tick
    slip = float(sym_cfg["slippage_points"]) * tick
    cost_half = (spread * 0.5) + slip
    min_stop = max(float(sym_cfg["min_stop_ticks"]) * tick, spread * 2.5)
    balance = float(GLOBAL_CONFIG["account_balance_usd"])
    risk_cfg = float(GLOBAL_CONFIG["risk_per_trade_pct"])

    equity, eq_curve, trade_rs = 1.0, [1.0], []
    peak, max_dd = 1.0, 0.0
    i = max(start, 60)
    cooldown_bars, max_hold = int(mode_cfg["cooldown_bars"]), int(mode_cfg["max_hold_bars"])

    while i < end - 2:
        if not sd.in_kz[i]:
            i += 1
            continue
        sig = evaluate_strategy_sd(strategy, sd, i, sym_cfg, mode_cfg, params)
        if sig["decision"] not in ("BUY", "SELL"):
            if rejections is not None:
                key = str(sig.get("reason", "OTHER")).split("(")[0]
                rejections[key] = rejections.get(key, 0) + 1
            i += 1
            continue

        direction = sig["direction"]
        next_open = float(sd.open[i + 1])
        if not (sig["entry_min"] <= next_open <= sig["entry_max"]):
            if rejections is not None:
                rejections["FILL_MISS"] = rejections.get("FILL_MISS", 0) + 1
            i += 1
            continue

        fill = round_to_tick(next_open + cost_half if direction == "BUY" else next_open - cost_half, tick, digits)
        sl, tp1, tp2, tp3 = float(sig["sl"]), float(sig["tp1"]), float(sig["tp2"]), float(sig["tp3"])
        ok_post, _ = validate_price_order(direction, fill, sl, tp1, tp2, tp3, min_stop * 0.75)
        if not ok_post:
            if rejections is not None:
                rejections["POST_FILL_ORDER"] = rejections.get("POST_FILL_ORDER", 0) + 1
            i += 1
            continue

        risk = abs(fill - sl)
        if risk <= EPS:
            i += 1
            continue
        _, _, post_risk_pct, _, ok_risk, _ = calculate_lot_and_risk(fill, sl, sym_cfg, balance, risk_cfg)
        if not ok_risk:
            if rejections is not None:
                rejections["POST_FILL_RISK"] = rejections.get("POST_FILL_RISK", 0) + 1
            i += 1
            continue

        tp_weights = sig["tp_weights"]
        single = sig["lot"] <= 0.015
        rem_w, realized, hit1, hit2 = 1.0, 0.0, False, False
        active_sl = sl
        end_bar = min(end - 1, i + max_hold)
        exit_bar = end_bar
        be_trigger = fill + risk if direction == "BUY" else fill - risk

        for j in range(i + 1, end_bar + 1):
            o_j, h_j, l_j, c_j = float(sd.open[j]), float(sd.high[j]), float(sd.low[j]), float(sd.close[j])
            if single:
                if direction == "BUY":
                    if l_j <= active_sl:
                        stop_px = min(o_j, active_sl) if o_j <= active_sl else active_sl
                        realized = (stop_px - cost_half - fill) / risk; exit_bar = j; break
                    if h_j >= tp2:
                        realized = (tp2 - cost_half - fill) / risk; exit_bar = j; break
                    if h_j >= tp1:
                        active_sl = max(active_sl, fill + cost_half)
                    elif h_j >= be_trigger:
                        active_sl = max(active_sl, fill - 0.25 * risk)
                else:
                    if h_j >= active_sl:
                        stop_px = max(o_j, active_sl) if o_j >= active_sl else active_sl
                        realized = (fill - (stop_px + cost_half)) / risk; exit_bar = j; break
                    if l_j <= tp2:
                        realized = (fill - (tp2 + cost_half)) / risk; exit_bar = j; break
                    if l_j <= tp1:
                        active_sl = min(active_sl, fill - cost_half)
                    elif l_j <= be_trigger:
                        active_sl = min(active_sl, fill + 0.25 * risk)
                if j == end_bar:
                    realized = (c_j - cost_half - fill) / risk if direction == "BUY" else (fill - (c_j + cost_half)) / risk
                    exit_bar = j
                continue

            if direction == "BUY":
                if l_j <= active_sl:
                    stop_px = min(o_j, active_sl) if o_j <= active_sl else active_sl
                    realized += rem_w * (((stop_px - cost_half) - fill) / risk); rem_w = 0.0; exit_bar = j; break
                if not hit1 and h_j >= tp1:
                    hit1 = True; w1 = tp_weights[0]
                    if w1 > 0: realized += w1 * (((tp1 - cost_half) - fill) / risk); rem_w -= w1
                    active_sl = max(active_sl, fill + cost_half)
                if not hit2 and h_j >= tp2 and rem_w > EPS:
                    hit2 = True; w2 = min(rem_w, tp_weights[1])
                    if w2 > 0: realized += w2 * (((tp2 - cost_half) - fill) / risk); rem_w -= w2
                    # Runner trail: kunci runner di tp1, naik ke tp2 - 0.5R setelah TP2.
                    active_sl = max(active_sl, tp1)
                    if tp2 - 0.5 * risk > active_sl:
                        active_sl = tp2 - 0.5 * risk
                    if rem_w <= EPS: exit_bar = j; break
                if h_j >= tp3 and rem_w > EPS:
                    realized += rem_w * (((tp3 - cost_half) - fill) / risk); rem_w = 0.0; exit_bar = j; break
                if j == end_bar and rem_w > EPS:
                    realized += rem_w * (((c_j - cost_half) - fill) / risk); rem_w = 0.0; exit_bar = j
            else:
                if h_j >= active_sl:
                    stop_px = max(o_j, active_sl) if o_j >= active_sl else active_sl
                    realized += rem_w * ((fill - (stop_px + cost_half)) / risk); rem_w = 0.0; exit_bar = j; break
                if not hit1 and l_j <= tp1:
                    hit1 = True; w1 = tp_weights[0]
                    if w1 > 0: realized += w1 * ((fill - (tp1 + cost_half)) / risk); rem_w -= w1
                    active_sl = min(active_sl, fill - cost_half)
                if not hit2 and l_j <= tp2 and rem_w > EPS:
                    hit2 = True; w2 = min(rem_w, tp_weights[1])
                    if w2 > 0: realized += w2 * ((fill - (tp2 + cost_half)) / risk); rem_w -= w2
                    # Runner trail: kunci runner di tp1, turun ke tp2 + 0.5R setelah TP2.
                    active_sl = min(active_sl, tp1)
                    if tp2 + 0.5 * risk < active_sl:
                        active_sl = tp2 + 0.5 * risk
                    if rem_w <= EPS: exit_bar = j; break
                if l_j <= tp3 and rem_w > EPS:
                    realized += rem_w * ((fill - (tp3 + cost_half)) / risk); rem_w = 0.0; exit_bar = j; break
                if j == end_bar and rem_w > EPS:
                    realized += rem_w * ((fill - (c_j + cost_half)) / risk); rem_w = 0.0; exit_bar = j

        equity *= max(0.05, 1.0 + realized * (post_risk_pct / 100.0))
        eq_curve.append(equity); trade_rs.append(realized)
        peak = max(peak, equity)
        max_dd = max(max_dd, (peak - equity) / max(peak, EPS))
        i = exit_bar + cooldown_bars

    trades = len(trade_rs)
    wins = sum(1 for r in trade_rs if r > 0)
    gw, gl = sum(r for r in trade_rs if r > 0), abs(sum(r for r in trade_rs if r < 0))
    pf = gw / gl if gl > EPS else (3.0 if gw > 0 else 0.0)
    exp = float(np.mean(trade_rs)) if trades > 0 else 0.0
    std = float(np.std(trade_rs, ddof=1)) if trades > 1 else 0.0
    t = (exp / (std / math.sqrt(trades) + EPS)) if trades > 1 else 0.0
    wr = (wins / trades) * 100.0 if trades > 0 else 0.0

    return {
        "trades": trades, "wins": wins, "win_rate_pct": round(wr, 1),
        "profit_factor": round(pf, 2), "expectancy_r": round(exp, 3), "t_stat_r": round(t, 2),
        "max_drawdown_pct": round(max_dd * 100.0, 2), "net_return_pct": round((equity - 1.0) * 100.0, 2),
        "equity_curve": eq_curve,
    }


def evaluate_validation_gate(
    best_is: Dict[str, Any], oos: Dict[str, Any], folds: List[Dict[str, Any]], cfg: Dict[str, Any],
) -> Tuple[bool, str]:
    min_is_tr, min_is_pf = int(cfg["min_is_trades"]), float(cfg["min_is_pf"])
    min_oos_tr, min_oos_pf, min_oos_e = int(cfg["min_oos_trades"]), float(cfg["min_oos_pf"]), float(cfg["min_oos_e"])
    min_fold, max_neg = int(cfg["min_fold_trades"]), float(cfg["max_fold_neg_r"])

    failures: List[str] = []
    if best_is["trades"] < min_is_tr:
        failures.append(f"IS_TRADES({best_is['trades']}<{min_is_tr})")
    if best_is["profit_factor"] < min_is_pf:
        failures.append(f"IS_PF({best_is['profit_factor']:.2f}<{min_is_pf:.2f})")
    if oos["trades"] < min_oos_tr:
        failures.append(f"OOS_TRADES({oos['trades']}<{min_oos_tr})")
    if oos["profit_factor"] < min_oos_pf:
        failures.append(f"OOS_PF({oos['profit_factor']:.2f}<{min_oos_pf:.2f})")
    if oos["expectancy_r"] < min_oos_e:
        failures.append(f"OOS_E({oos['expectancy_r']:+.3f}<{min_oos_e:+.3f})")

    for idx, fr in enumerate(folds, start=1):
        tr, e = int(fr.get("trades", 0)), float(fr.get("expectancy_r", 0.0))
        is_latest = idx == len(folds)
        if tr == 0:
            if is_latest and oos["trades"] >= min_oos_tr:
                failures.append(f"F{idx}(EMPTY_RECENT)")
            continue
        if tr < min_fold:
            continue
        if e <= max_neg:
            failures.append(f"F{idx}(COLLAPSE({e:+.2f}))")
        elif is_latest and e < 0.0:
            failures.append(f"F{idx}(NEG_RECENT({e:+.2f}))")

    return len(failures) == 0, "PASS" if not failures else " | ".join(failures)


def optimize_strategy(
    strategy: str, sd: SimData, sym_cfg: Dict[str, Any], mode_cfg: Dict[str, Any],
    auditor: ForensicAuditor, symbol: str, mode: str,
) -> Dict[str, Any]:
    cfg, n = STRATEGIES_CONFIG[strategy], sd.n
    split = min(max(100, int(n * float(GLOBAL_CONFIG["is_split_ratio"]))), max(101, n - 60))
    oos_len = n - split
    f1_end, f2_end = split + oos_len // 3, split + (2 * oos_len) // 3
    min_tr = int(GLOBAL_CONFIG["min_is_trades"])

    def _score(res: Dict[str, Any]) -> float:
        penalty = 0.0 if res["trades"] >= min_tr else (min_tr - res["trades"]) * 5.0
        return (
            res["expectancy_r"] * 24.0 + max(-3.0, min(res["t_stat_r"], 3.0)) * 3.0
            + min(res["profit_factor"], 3.0) * 7.5 + res["net_return_pct"] * 0.25
            - res["max_drawdown_pct"] * 1.6 - penalty
        )

    grid, param_keys = cfg["grid"], cfg["params"]
    rejections: Dict[str, int] = {}
    best = dict(cfg["default"])
    best_is = simulate(sd, 60, split, sym_cfg, mode_cfg, strategy, best)
    best_is["_obj"] = _score(best_is)

    for k1 in grid[param_keys[0]]:
        for k2 in grid[param_keys[1]]:
            p = {param_keys[0]: k1, param_keys[1]: k2}
            res = simulate(sd, 60, split, sym_cfg, mode_cfg, strategy, p, rejections=rejections)
            res["_obj"] = _score(res)
            if res["_obj"] > best_is["_obj"]:
                best_is, best = res, p

    oos = simulate(sd, split, n, sym_cfg, mode_cfg, strategy, best, rejections=rejections)
    f1 = simulate(sd, split, f1_end, sym_cfg, mode_cfg, strategy, best)
    f2 = simulate(sd, f1_end, f2_end, sym_cfg, mode_cfg, strategy, best)
    f3 = simulate(sd, f2_end, n, sym_cfg, mode_cfg, strategy, best)

    healthy, gate = evaluate_validation_gate(best_is, oos, [f1, f2, f3], GLOBAL_CONFIG)
    strip_ec = lambda d: {k: v for k, v in d.items() if k not in ("equity_curve", "_obj")}
    auditor.log(
        "STRATEGY_VALIDATION", symbol, f"{mode}:{strategy}", mode_cfg["primary_tf"],
        "HEALTHY" if healthy else "UNPROVEN",
        f"IS={best_is['trades']}t(PF:{best_is['profit_factor']:.2f},E:{best_is['expectancy_r']:+.3f}) | "
        f"OOS={oos['trades']}t(PF:{oos['profit_factor']:.2f},E:{oos['expectancy_r']:+.3f}R) | folds=3 | gate={gate}",
        {
            "params": best, "is": strip_ec(best_is), "oos": strip_ec(oos),
            "folds": [strip_ec(f1), strip_ec(f2), strip_ec(f3)],
            "rejections": dict(sorted(rejections.items(), key=lambda x: -x[1])[:6]),
        },
    )
    return {
        "strategy": strategy, "mode": mode, "params": best, "is": best_is,
        "oos": oos, "folds": [f1, f2, f3], "healthy": healthy, "gate_reason": gate,
    }


def render_chart(results: List[Dict[str, Any]], path: str) -> None:
    parent = Path(path).parent
    if str(parent) not in ("", "."):
        parent.mkdir(parents=True, exist_ok=True)
    n = max(len(results), 1)
    rows = max(1, math.ceil(n / 2))
    fig, axes = plt.subplots(rows, 2, figsize=(13, 3.6 * rows), dpi=130)
    fig.patch.set_facecolor("#0d1117")
    for idx, ax in enumerate(np.atleast_1d(axes).flatten()):
        ax.set_facecolor("#161b22")
        ax.tick_params(colors="#c9d1d9", labelsize=8)
        for sp in ax.spines.values():
            sp.set_color("#30363d")
        if idx >= len(results):
            ax.set_visible(False)
            continue
        r = results[idx]
        is_eq, oos_eq = r["is"]["equity_curve"], r["oos"]["equity_curve"]
        scale = is_eq[-1] if is_eq else 1.0
        comb = list(is_eq) + [scale * x for x in oos_eq[1:]]
        xs, sx = list(range(len(comb))), max(0, len(is_eq) - 1)
        ax.plot(xs[: sx + 1], comb[: sx + 1], color="#58a6ff", lw=1.8, label="IS")
        if len(comb) > sx + 1:
            ax.plot(xs[sx:], comb[sx:], color="#3fb950", lw=2.0, label="OOS")
        ax.axvline(sx, color="#f0883e", ls="--", lw=1.0, alpha=0.85)
        ax.axhline(1.0, color="#8b949e", ls=":", lw=0.9, alpha=0.6)
        oos, i_s = r["oos"], r["is"]
        gate = "[OK]" if r["healthy"] else "[--]"
        ax.set_title(
            f"{gate} {r['strategy']} | {r['mode']} — IS PF:{i_s['profit_factor']:.2f}({i_s['trades']}t) "
            f"OOS PF:{oos['profit_factor']:.2f} E:{oos['expectancy_r']:+.2f}R({oos['trades']}t)",
            color="#f0f6fc", fontsize=8.5, fontweight="bold", pad=8,
        )
        ax.set_xlabel("Trades", color="#8b949e", fontsize=8)
        ax.set_ylabel("Equity", color="#8b949e", fontsize=8)
        ax.grid(color="#21262d", lw=0.6)
        ax.legend(loc="upper left", fontsize=7.5, facecolor="#0d1117", edgecolor="#30363d", labelcolor="#c9d1d9")
    fig.suptitle(
        f"XAUUSD V8.2 Triple-Edge | {utc_now().strftime('%Y-%m-%d %H:%M UTC')}",
        color="#f0f6fc", fontsize=11, fontweight="bold", y=0.99,
    )
    plt.tight_layout(rect=[0, 0, 1, 0.96])
    fig.savefig(path, facecolor=fig.get_facecolor())
    plt.close(fig)


def _esc(v: Any) -> str:
    return html.escape(str(v), quote=False)


def _tg(method: str, payload: Optional[Dict] = None, files: Optional[Dict] = None, timeout: float = 12.0) -> Optional[Dict]:
    token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    if not token:
        return None
    url, backoff = f"https://api.telegram.org/bot{token}/{method}", 1.0
    for _ in range(4):
        try:
            r = requests.post(url, data=payload, files=files, timeout=timeout) if files else requests.post(url, json=payload or {}, timeout=timeout)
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
                time.sleep(min(ra + 0.5, 15.0)); backoff *= 2.0; continue
            if r.status_code >= 500:
                time.sleep(backoff); backoff *= 2.0; continue
            return None
        except requests.RequestException:
            time.sleep(backoff); backoff *= 2.0
    return None


def tg_send(text: str, chat_id: Optional[str] = None) -> bool:
    chat = (chat_id or os.getenv("TELEGRAM_CHAT_ID", "")).strip()
    if not chat:
        return False
    return _tg("sendMessage", {"chat_id": chat, "text": text, "parse_mode": "HTML", "disable_web_page_preview": True}) is not None


def tg_send_photo(path: str, caption: str = "", chat_id: Optional[str] = None) -> bool:
    chat = (chat_id or os.getenv("TELEGRAM_CHAT_ID", "")).strip()
    if not chat or not Path(path).exists():
        return False
    try:
        with open(path, "rb") as f:
            return _tg("sendPhoto", {"chat_id": chat, "caption": caption, "parse_mode": "HTML"}, files={"photo": f}, timeout=25.0) is not None
    except OSError:
        return False


def dc_send(text: str) -> None:
    url = os.getenv("DISCORD_WEBHOOK_URL", "").strip()
    if not url:
        return
    clean = (
        html.unescape(text).replace("<b>", "**").replace("</b>", "**")
        .replace("<code>", "`").replace("</code>", "`").replace("<i>", "*").replace("</i>", "*")
    )
    for _ in range(3):
        try:
            r = requests.post(url, json={"content": clean}, timeout=10.0)
            if r.status_code in (200, 204):
                return
            if r.status_code == 429 or r.status_code >= 500:
                time.sleep(2.0); continue
            return
        except requests.RequestException:
            time.sleep(2.0)


def maybe_alert_outage(db: SignalDatabase, title: str, detail: str) -> None:
    cooldown = int(GLOBAL_CONFIG["outage_alert_cooldown_min"])
    last_ts = db.get_state("last_outage_alert_ts")
    if last_ts:
        try:
            if (utc_now() - datetime.fromisoformat(last_ts.replace("Z", "+00:00"))).total_seconds() / 60.0 < cooldown:
                return
        except ValueError:
            pass
    msg = f"⚠️ <b>BOT OUTAGE</b>\n<code>{_esc(title)}</code>\n{_esc(detail[:300])}"
    tg_send(msg); dc_send(msg)
    db.set_state("last_outage_alert_ts", utc_now().strftime("%Y-%m-%dT%H:%M:%SZ"))


def fmt_signal(sig: Dict[str, Any], digits: int) -> str:
    e = format_price(sig["entry"], digits)
    emin, emax = format_price(sig["entry_min"], digits), format_price(sig["entry_max"], digits)
    sl, tp1, tp2, tp3 = format_price(sig["sl"], digits), format_price(sig["tp1"], digits), format_price(sig["tp2"], digits), format_price(sig["tp3"], digits)
    risk = abs(sig["entry"] - sig["sl"])
    one_r = format_price(sig["entry"] + risk if sig["direction"] == "BUY" else sig["entry"] - risk, digits)
    lot = float(sig["lot"])
    strat_icon = {"TREND": "📈", "RANGE": "🔄", "BREAKOUT": "🚀"}.get(sig["strategy"], "🎯")
    confirmed = sig.get("confirmed_by", [sig["strategy"]])
    confirm_str = " + ".join(confirmed) if len(confirmed) > 1 else confirmed[0]

    if lot <= 0.015:
        exec_plan = (
            "🎯 <b>EKSEKUSI 0.01 LOT</b>\n"
            f"  • CLOSE 100% di <b>TP2</b> ({tp2})\n"
            f"  • Trail: +1.00R @ {one_r} → SL → -0.25R\n"
            f"  • Trail: TP1 @ {tp1} → SL → BE ({e})"
        )
    else:
        w1, w2, w3 = sig["tp_weights"]
        exec_plan = (
            f"🎯 <b>EKSEKUSI {lot:.2f} LOT (SPLIT)</b>\n"
            f"  • TP1: {tp1} → close {w1*100:.0f}% | SL→BE\n"
            f"  • TP2: {tp2} → close {w2*100:.0f}% | SL→TP1\n"
            f"  • TP3: {tp3} → close {w3*100:.0f}% (runner)"
        )

    catchup_tag = " | ⚡CATCHUP" if sig.get("is_catchup") else ""
    lines = [
        f"{strat_icon} <b>XAUUSD {sig['mode']}</b> | <b>{sig['direction']}</b>{catchup_tag}",
        "━━━━━━━━━━━━━━━━━━━━━━━━",
        f"⏰ {utc_now().strftime('%H:%M UTC')} | Strategy: <b>{confirm_str}</b>",
        f"🎯 Regime: <b>{sig['regime']}</b>",
    ]
    if sig["strategy"] == "TREND":
        lines.append(f"📊 ADX {sig.get('adx', 0):.1f} | ER {sig.get('er', 0):.2f} | Slope {sig.get('slope', 0):+.2f}")
    elif sig["strategy"] == "RANGE":
        lines.append(f"📊 ADX {sig.get('adx', 0):.1f} | Z {sig.get('zscore', 0):+.2f}")
    elif sig["strategy"] == "BREAKOUT":
        lines.append(f"📊 Vol-Z {sig.get('vol_z', 0):+.2f}")

    lines.extend([
        f"🌐 EURUSD: {sig.get('eur_bias', '—')} | CTX: {sig.get('ctx_bias', '—')}",
        f"📈 OOS PF: {float(sig['oos_pf']):.2f}",
        "",
        f"💹 ENTRY ZONE: {emin} — {emax}",
        f"🎯 REF CLOSE: {e}",
        f"🛡️ SL: {sl} (Risk: ${float(sig['risk_usd']):.2f} / {float(sig['risk_pct']):.2f}%)",
        f"🎯 TP1: {tp1} | TP2: {tp2} | TP3: {tp3}",
        "", exec_plan, "",
        f"📦 Lot: <b>{lot:.2f}</b> | Margin: ${float(sig['margin_usd']):.2f}",
    ])
    return "\n".join(lines)


def fmt_check(db: SignalDatabase) -> str:
    L = [
        f"📊 <b>BOT V8.2 TRIPLE-EDGE</b> | {utc_now().strftime('%Y-%m-%d %H:%M UTC')}",
        "━━━━━━━━━━━━━━━━━━━━━━━━",
        f"💵 ${GLOBAL_CONFIG['account_balance_usd']:.2f} ({GLOBAL_CONFIG['account_type']}) | "
        f"📈 Today: {db.count_today()}/{GLOBAL_CONFIG['max_daily_signals_total']}", "",
    ]
    eur = _load_raw(db, "EURUSD", "H4", ttl=24.0)
    if eur is not None and len(eur) >= 35:
        eur_df = compute_indicators(eur, float(EURUSD_CFG["tick_size"]))
        L.extend([f"🌐 EURUSD: {_eur_bias(eur_df, eur_df['timestamp'].iloc[-1], 'H4')}", ""])

    L.append("<b>🔬 Strategy Validation</b>")
    any_v = False
    for strat_key in ("TREND", "RANGE", "BREAKOUT"):
        for mode in MODE_CONFIG:
            vj = db.get_state(f"strat_{strat_key}_{mode}_{STRATEGY_LOGIC_VERSION}")
            if not vj:
                continue
            try:
                v = json.loads(vj)
                icon = "✅" if v.get("healthy") else "❌"
                is_m, oos = v.get("is", {}), v.get("oos", {})
                L.append(
                    f"  {icon} <b>{strat_key}</b> {mode} — IS:{is_m.get('profit_factor', 0):.2f}({is_m.get('trades', 0)}t) "
                    f"OOS:{oos.get('profit_factor', 0):.2f}({oos.get('trades', 0)}t,E:{oos.get('expectancy_r', 0):+.2f}R)"
                )
                if not v.get("healthy") and v.get("gate_reason"):
                    L.append(f"     <i>🚫 {_esc(str(v['gate_reason'])[:80])}</i>")
                any_v = True
            except (json.JSONDecodeError, KeyError, TypeError):
                continue
    if not any_v:
        L.append("  <i>Belum ada cache.</i>")
    L.extend(["", "<b>📍 Last Signal</b>"])
    for sym, sym_cfg in SYMBOLS_CONFIG.items():
        last = db.last_signal(sym)
        if last:
            try:
                px = format_price(float(last["entry"]), int(sym_cfg["digits"]))
                strat_name = last["strategy"] if "strategy" in last.keys() else "?"
                L.append(f"  • {sym}: <b>{last['direction']}</b> @ {px} ({last['mode']}:{strat_name})")
            except (ValueError, TypeError, KeyError):
                pass
        else:
            L.append(f"  • {sym}: <i>belum ada</i>")
    return "\n".join(L)


def _allowed_tg_chats() -> set[str]:
    chats = {c.strip() for c in os.getenv("TELEGRAM_ALLOWED_CHATS", "").split(",") if c.strip()}
    main_chat = os.getenv("TELEGRAM_CHAT_ID", "").strip()
    if main_chat:
        chats.add(main_chat)
    return chats


def poll_tg(db: SignalDatabase, auditor: ForensicAuditor) -> None:
    if not os.getenv("TELEGRAM_BOT_TOKEN", "").strip():
        return
    last = db.get_state("tg_id")
    payload: Dict[str, Any] = {"timeout": 0, "allowed_updates": ["message"]}
    if last:
        try:
            payload["offset"] = int(last) + 1
        except ValueError:
            pass
    data = _tg("getUpdates", payload, timeout=8.0)
    if not data or not data.get("ok"):
        return
    allowed = _allowed_tg_chats()
    for upd in data.get("result", []) or []:
        try:
            uid = int(upd.get("update_id", 0))
        except (TypeError, ValueError):
            continue
        msg = upd.get("message") or {}
        raw_text = str(msg.get("text") or "").strip().lower()
        cmd = raw_text.split()[0].split("@")[0] if raw_text else ""
        chat = str((msg.get("chat") or {}).get("id", "")).strip()
        if uid > 0:
            db.set_state("tg_id", str(uid))
        if not chat or (allowed and chat not in allowed):
            if cmd:
                auditor.log("TELEGRAM", "ALL", "ALL", "ALL", "UNAUTHORIZED", f"chat={chat} cmd={cmd}")
            continue
        try:
            if cmd in ("/check", "/status"):
                tg_send(fmt_check(db), chat_id=chat)
            elif cmd == "/start":
                tg_send(
                    "🤖 <b>XAUUSD V8.2 Triple-Edge</b>\nTrend + Range + Breakout portfolio\n\n"
                    "/check  — status portfolio\n/chart  — chart equity backtest\n"
                    "/eq 123.45 — set equity riil (lot otomatis ikut)\n"
                    "/reset  — reset strategy cache\n/help   — daftar perintah",
                    chat_id=chat,
                )
            elif cmd == "/help":
                tg_send(
                    "📖 <b>Perintah</b>\n/check /status — status lengkap\n/chart          — kirim chart backtest\n"
                    "/eq 123.45      — set equity riil (sinkron lot)\n"
                    "/reset          — reset cache validasi\n/start /help    — bantuan",
                    chat_id=chat,
                )
            elif cmd == "/chart":
                if Path(GLOBAL_CONFIG["chart_path"]).exists():
                    tg_send_photo(GLOBAL_CONFIG["chart_path"], f"📈 XAUUSD V8.2 — {utc_now().strftime('%Y-%m-%d %H:%M UTC')}", chat_id=chat)
                else:
                    tg_send("⚠️ Chart belum tersedia.", chat_id=chat)
            elif cmd == "/reset":
                n = db.delete_state_prefix("strat_")
                tg_send(f"♻️ Cache strategi di-reset ({n} key). Validasi ulang pada cycle berikutnya.", chat_id=chat)
            elif cmd.startswith("/eq"):
                parts = raw_text.split()
                if len(parts) >= 2:
                    try:
                        eq = float(parts[1].replace(",", ""))
                        if eq > 0:
                            db.set_state("account_equity_usd", f"{eq:.2f}")
                            tg_send(f"✅ Equity riil diset: ${eq:.2f}. Lot dihitung dari nilai terendah (equity vs saldo konfig).", chat_id=chat)
                        else:
                            tg_send("⚠️ Nilai equity harus > 0.", chat_id=chat)
                    except ValueError:
                        tg_send("Format: /eq 123.45", chat_id=chat)
                else:
                    cur = db.get_state("account_equity_usd") or "(belum diset)"
                    tg_send(f"Equity tersinkron: {cur}. Format: /eq 123.45", chat_id=chat)
        except Exception as exc:
            logger.exception("poll_tg handler: %s", exc)


def load_or_validate(
    sym: str, mode: str, strat: str, sd: SimData, sym_cfg: Dict[str, Any],
    mode_cfg: Dict[str, Any], db: SignalDatabase, auditor: ForensicAuditor,
) -> Tuple[Dict[str, Any], Optional[Dict[str, Any]]]:
    ttl = int(GLOBAL_CONFIG["validation_ttl_hours"])
    key = f"strat_{strat}_{mode}_{STRATEGY_LOGIC_VERSION}"
    ts_key = f"strat_{strat}_{mode}_{STRATEGY_LOGIC_VERSION}_ts"

    if not GLOBAL_CONFIG["force_revalidate"]:
        cts, cj = db.get_state(ts_key), db.get_state(key)
        if cts and cj:
            try:
                if (utc_now() - datetime.fromisoformat(cts.replace("Z", "+00:00"))).total_seconds() / 3600.0 < ttl:
                    return json.loads(cj), None
            except (ValueError, json.JSONDecodeError):
                pass
    else:
        logger.info("FORCE_REVALIDATE: skip cache for %s/%s/%s", sym, mode, strat)

    try:
        live = optimize_strategy(strat, sd, sym_cfg, mode_cfg, auditor, sym, mode)
    except Exception as exc:
        logger.exception("opt %s/%s fail: %s", sym, mode, exc)
        return {
            "strategy": strat, "mode": mode, "params": dict(STRATEGIES_CONFIG[strat]["default"]),
            "is": {"trades": 0, "profit_factor": 0.0},
            "oos": {"trades": 0, "profit_factor": 0.0, "expectancy_r": 0.0},
            "healthy": False, "gate_reason": f"EXC: {str(exc)[:100]}",
        }, None

    strip_ec = lambda d: {k: v for k, v in d.items() if k not in ("equity_curve", "_obj")}
    summary = {
        "strategy": live["strategy"], "mode": live["mode"], "params": live["params"],
        "is": strip_ec(live["is"]), "oos": strip_ec(live["oos"]),
        "healthy": bool(live["healthy"]), "gate_reason": live["gate_reason"],
        "version": STRATEGY_LOGIC_VERSION,
    }
    try:
        db.set_state(key, json.dumps(summary, default=str))
        db.set_state(ts_key, utc_now().strftime("%Y-%m-%dT%H:%M:%SZ"))
    except (sqlite3.Error, TypeError):
        pass
    return summary, live


def run_mode(
    sym: str, mode: str, sym_cfg: Dict[str, Any], mode_cfg: Dict[str, Any],
    frames: Dict[str, pd.DataFrame], eur: Optional[pd.DataFrame], bbo: Optional[Tuple[float, float]],
    db: SignalDatabase, auditor: ForensicAuditor, events: List[Dict],
    fresh: List[Dict], emit_signals: bool,
) -> Optional[Dict]:
    p_tf, c_tf, m_tf = mode_cfg["primary_tf"], mode_cfg["context_tf"], mode_cfg["macro_tf"]
    for tf in [p_tf, c_tf] + ([m_tf] if m_tf else []):
        if tf not in frames:
            auditor.log("CYCLE", sym, mode, tf, "SKIP", f"TF_MISSING({tf})")
            return None

    ts = float(sym_cfg["tick_size"])
    p_df = compute_indicators(frames[p_tf], ts)
    c_df = compute_indicators(frames[c_tf], ts)
    m_df = compute_indicators(frames[m_tf], ts) if m_tf else None
    _cache_raw(db, sym, p_tf, p_df); _cache_raw(db, sym, c_tf, c_df)
    if m_tf and m_df is not None:
        _cache_raw(db, sym, m_tf, m_df)

    max_bt = int(GLOBAL_CONFIG["max_bt_bars"])
    bt_p = p_df.tail(max_bt).reset_index(drop=True) if len(p_df) > max_bt else p_df
    sd = build_sim_data(bt_p, c_df, m_df, eur, mode_cfg)

    strategy_summaries, strategy_params, strategy_oos_pf, healthy_strategies = {}, {}, {}, []
    for strat in ("TREND", "RANGE", "BREAKOUT"):
        val, live = load_or_validate(sym, mode, strat, sd, sym_cfg, mode_cfg, db, auditor)
        strategy_summaries[strat] = val
        strategy_params[strat] = val.get("params", dict(STRATEGIES_CONFIG[strat]["default"]))
        strategy_oos_pf[strat] = float(val.get("oos", {}).get("profit_factor", 1.0))
        if live is not None:
            fresh.append(live)
        if val.get("healthy", False):
            healthy_strategies.append(strat)

    if GLOBAL_CONFIG["enforce_oos_gate"] is False:
        healthy_strategies = ["TREND", "RANGE", "BREAKOUT"]
        auditor.log("GATE", sym, mode, p_tf, "BYPASS", "enforce_oos_gate=False")
    elif not healthy_strategies:
        auditor.log(
            "GATE", sym, mode, p_tf, "BLOCK_ALL", "0/3 strategies healthy",
            {"strategies": {k: v.get("gate_reason", "") for k, v in strategy_summaries.items()}},
        )
        return None
    else:
        auditor.log("GATE", sym, mode, p_tf, "OK", f"{len(healthy_strategies)}/3 healthy: {healthy_strategies}")

    try:
        closed_idx = get_closed_idx(bt_p, p_tf)
    except Exception:
        return None
    if closed_idx < 60:
        return None

    lookback = int(GLOBAL_CONFIG["catchup_max_bars"]) if GLOBAL_CONFIG["enable_catchup"] else 0
    candidate_indices = [closed_idx - off for off in range(lookback + 1) if closed_idx - off >= 60]
    live_mid = (bbo[0] + bbo[1]) * 0.5 if bbo is not None else float(bt_p["close"].iloc[-1])

    sig, chosen_bar_iso, is_catchup, last_reason = None, "", False, "—"
    for cand_idx in candidate_indices:
        bar_iso = sd.ts_dt[cand_idx].strftime("%Y-%m-%dT%H:%M:%SZ")
        if db.has_bar_signal(sym, mode, bar_iso):
            last_reason = "ALREADY_EMITTED_BAR"
            continue
        res = evaluate_portfolio_sd(sd, cand_idx, sym_cfg, mode_cfg, strategy_params, healthy_strategies, strategy_oos_pf)
        if res["decision"] not in ("BUY", "SELL"):
            if cand_idx == closed_idx:
                last_reason = str(res.get("reason", "—"))
            continue
        if not (res["entry_min"] <= live_mid <= res["entry_max"]):
            last_reason = f"PRICE_OUT_OF_ZONE({live_mid:.2f})"
            continue
        sig, chosen_bar_iso, is_catchup = res, bar_iso, cand_idx < closed_idx
        break

    if sig is None:
        auditor.log("EVAL", sym, mode, p_tf, "NO_SIGNAL", last_reason)
        return None
    if not emit_signals:
        auditor.log(
            "EVAL", sym, mode, p_tf, "VALIDATE_ONLY_SKIP_EMIT",
            f"{sig['strategy']}:{sig['direction']} @ {sig['entry']} (bar={chosen_bar_iso})",
        )
        return None

    direction = sig["direction"]
    black, black_r = check_news(sym_cfg["currencies"], events)
    if black:
        auditor.log("NEWS", sym, mode, p_tf, "BLOCK", black_r); return None
    if db.count_today() >= GLOBAL_CONFIG["max_daily_signals_total"]:
        auditor.log("DAILY", sym, mode, p_tf, "BLOCK", "MAX_DAILY"); return None
    ok_xm, xm_r = db.check_symbol_conflict(sym, mode, direction, int(GLOBAL_CONFIG["symbol_conflict_minutes"]))
    if not ok_xm:
        auditor.log("CONFLICT", sym, mode, p_tf, "BLOCK", xm_r); return None

    strat_name = sig["strategy"]
    ok, cd = db.check_cooldown(sym, mode, strat_name, direction, int(mode_cfg["cooldown_minutes"]), int(mode_cfg["anti_flip_flop_minutes"]))
    if not ok:
        auditor.log("COOLDOWN", sym, mode, p_tf, "BLOCK", cd); return None

    sig.update({
        "symbol": sym, "mode": mode, "bar_timestamp": chosen_bar_iso, "is_catchup": is_catchup,
        "timestamp_utc": utc_now().strftime("%Y-%m-%dT%H:%M:%SZ"),
        "oos_pf": float(strategy_summaries.get(strat_name, {}).get("oos", {}).get("profit_factor", 0.0)),
    })
    try:
        db.record(sig)
    except sqlite3.Error as exc:
        auditor.log("DB", sym, mode, p_tf, "ERROR", str(exc)[:100])
        return None

    auditor.log(
        "SIGNAL_EMITTED", sym, mode, p_tf, "SENT", f"{strat_name}:{direction} @ {sig['entry']}",
        {
            "strategy": strat_name, "confirmed_by": sig.get("confirmed_by", []),
            "entry": sig["entry"], "sl": sig["sl"], "lot": sig["lot"],
            "risk_pct": sig["risk_pct"], "regime": sig["regime"], "catchup": is_catchup,
        },
    )
    try:
        text = fmt_signal(sig, int(sym_cfg["digits"]))
        tg_send(text); dc_send(text)
    except Exception as exc:
        logger.exception("notify: %s", exc)
    return sig


def _needed_tfs() -> List[str]:
    s = set()
    for cfg in MODE_CONFIG.values():
        s.add(cfg["primary_tf"]); s.add(cfg["context_tf"])
        if cfg["macro_tf"]:
            s.add(cfg["macro_tf"])
    return sorted(s)


def sync_live_balance(db: SignalDatabase) -> float:
    """Lot dihitung dari min(saldo konfig, equity riil via /eq Telegram)."""
    base = float(GLOBAL_CONFIG.get("account_balance_base", GLOBAL_CONFIG["account_balance_usd"]))
    raw = db.get_state("account_equity_usd")
    bal = base
    if raw:
        try:
            eq = float(raw)
            if eq > 0:
                bal = min(base, eq)
        except ValueError:
            pass
    GLOBAL_CONFIG["account_balance_usd"] = bal
    return bal


def run_cycle(db: SignalDatabase, auditor: ForensicAuditor, emit_signals: bool = True) -> None:
    start = time.time()
    sync_live_balance(db)
    logger.info("=== CYCLE START === (version=%s) emit=%s catchup=%s", STRATEGY_LOGIC_VERSION, emit_signals, GLOBAL_CONFIG["enable_catchup"])
    events = fetch_news(db, auditor)
    try:
        poll_tg(db, auditor)
    except Exception as exc:
        logger.exception("poll: %s", exc)

    eur: Optional[pd.DataFrame] = None
    try:
        eur = fetch_eur(db, auditor)
        if eur is not None and len(eur) >= 35:
            logger.info("EURUSD bias: %s", _eur_bias(eur, eur["timestamp"].iloc[-1], "H4"))
    except Exception as exc:
        logger.warning("EUR: %s", exc)

    fresh: List[Dict] = []
    for sym, cfg in SYMBOLS_CONFIG.items():
        open_m, r = is_market_open(cfg["market_type"])
        if not open_m:
            auditor.log("MARKET", sym, "ALL", "ALL", "CLOSED", r)
            continue
        try:
            frames, sources, bbo = fetch_tfs(db, sym, _needed_tfs(), cfg, open_m, auditor)
        except Exception as exc:
            logger.exception("fetch %s: %s", sym, exc)
            maybe_alert_outage(db, f"{sym} FETCH EXCEPTION", str(exc))
            continue
        if not frames:
            auditor.log("DATA", sym, "ALL", "ALL", "NO_FRAMES", "ALL_TFS_FAILED")
            maybe_alert_outage(db, f"{sym} NO_FRAMES", "All timeframes failed to load or calibrate.")
            continue
        auditor.log("DATA", sym, "ALL", "ALL", "OK", f"sources={sources}", {"frames": {k: len(v) for k, v in frames.items()}})
        for mode, m_cfg in MODE_CONFIG.items():
            try:
                run_mode(sym, mode, cfg, m_cfg, frames, eur, bbo, db, auditor, events, fresh, emit_signals)
            except Exception as exc:
                logger.exception("mode %s/%s: %s", sym, mode, exc)

    if fresh:
        try:
            render_chart(fresh, GLOBAL_CONFIG["chart_path"])
            logger.info("Chart: %s (%d)", GLOBAL_CONFIG["chart_path"], len(fresh))
        except Exception as exc:
            logger.warning("chart: %s", exc)

    try:
        if auditor.entries:
            db.save_audit(auditor.entries); auditor.entries.clear()
    except sqlite3.Error:
        pass
    logger.info("=== CYCLE END (%.1fs) ===", time.time() - start)


def run_self_test() -> int:
    rng = np.random.default_rng(42)
    n = 420
    idx = pd.date_range("2026-01-05 00:00:00", periods=n, freq="1h", tz="UTC")
    close = 2650.0 + np.cumsum(rng.normal(0.05, 4.0, size=n))
    open_ = np.roll(close, 1); open_[0] = close[0]
    high = np.maximum(open_, close) + np.abs(rng.normal(2.5, 1.5, size=n))
    low = np.minimum(open_, close) - np.abs(rng.normal(2.5, 1.5, size=n))
    vol = rng.uniform(800.0, 3000.0, size=n)

    p_df = compute_indicators(pd.DataFrame({"timestamp": idx, "open": open_, "high": high, "low": low, "close": close, "volume": vol}), 0.01)
    c_df = p_df.iloc[::4].copy().reset_index(drop=True)
    sd = build_sim_data(p_df, c_df, None, None, MODE_CONFIG["SWING"])
    res = simulate(sd, 60, n, SYMBOLS_CONFIG["XAUUSD"], MODE_CONFIG["SWING"], "RANGE", STRATEGIES_CONFIG["RANGE"]["default"])
    assert calculate_lot_and_risk(2650.0, 2642.0, SYMBOLS_CONFIG["XAUUSD"], 100.0, 1.5)[4]
    assert validate_price_order("BUY", 2650.0, 2642.0, 2658.0, 2666.0, 2674.0, 2.5)[0]
    assert res["equity_curve"][0] == 1.0
    logger.info("SELF_TEST OK | trades=%d PF=%.2f E=%+.3fR", res["trades"], res["profit_factor"], res["expectancy_r"])
    return 0


def main() -> None:
    ap = argparse.ArgumentParser(description="XAUUSD V8.2 Triple-Edge Portfolio Bot")
    ap.add_argument("--once", action="store_true", help="Jalankan satu siklus lalu keluar")
    ap.add_argument("--validate-only", action="store_true", help="Hanya validasi strategy (tanpa emit signal)")
    ap.add_argument("--force-revalidate", action="store_true", help="Abaikan cache validasi (paksa hitung ulang)")
    ap.add_argument("--reset-strategy-cache", action="store_true", help="Hapus cache validasi di DB lalu keluar")
    ap.add_argument("--self-test", action="store_true", help="Uji sintetik offline lalu keluar")
    args = ap.parse_args()

    if args.self_test:
        sys.exit(run_self_test())

    emit_signals = not args.validate_only
    if args.validate_only:
        logger.info("VALIDATE-ONLY mode: emit_signals=False")

    sym_cfg = SYMBOLS_CONFIG["XAUUSD"]
    margin_01 = (0.01 * float(sym_cfg["contract_size_usd_units"]) * 2650.0) / max(float(sym_cfg["leverage"]), 1.0)
    margin_pct = (margin_01 / max(float(GLOBAL_CONFIG["account_balance_usd"]), EPS)) * 100.0

    logger.info("╔══════════════════════════════════════════════════════════╗")
    logger.info("║  XAUUSD V8.2 — INSTITUTIONAL TRIPLE-EDGE PORTFOLIO       ║")
    logger.info("║  Trend Continuation + Range MR + Squeeze Breakout        ║")
    logger.info("╚══════════════════════════════════════════════════════════╝")
    logger.info("Account : %s | Balance: $%.2f | Risk/trade: %.2f%%", GLOBAL_CONFIG["account_type"], GLOBAL_CONFIG["account_balance_usd"], GLOBAL_CONFIG["risk_per_trade_pct"])
    logger.info("DB      : %s | Chart: %s", GLOBAL_CONFIG["db_path"], GLOBAL_CONFIG["chart_path"])
    logger.info("News    : %s | OOS gate: %s | Emit: %s | Catchup: %s", GLOBAL_CONFIG["enable_news_blackout"], GLOBAL_CONFIG["enforce_oos_gate"], emit_signals, GLOBAL_CONFIG["enable_catchup"])
    logger.info("Filters : strict_eur=%s | xmode_conflict=%dm | spread=%dpts | slip=%dpts", GLOBAL_CONFIG["strict_eurusd_filter"], GLOBAL_CONFIG["symbol_conflict_minutes"], sym_cfg["spread_points"], sym_cfg["slippage_points"])
    logger.info("StrategyLogicVersion: %s | FORCE_REVALIDATE: %s", STRATEGY_LOGIC_VERSION, args.force_revalidate or GLOBAL_CONFIG["force_revalidate"])
    logger.info("Broker check: tick_val=%.4f contract=%.2f lev=%.0f → margin 0.01 lot ≈ $%.4f (%.2f%% balance)", sym_cfg["tick_value_usd"], sym_cfg["contract_size_usd_units"], sym_cfg["leverage"], margin_01, margin_pct)

    if emit_signals and not os.getenv("TELEGRAM_BOT_TOKEN") and not os.getenv("DISCORD_WEBHOOK_URL"):
        logger.warning("⚠️ Tidak ada channel notifikasi — signal hanya masuk DB")

    try:
        db = SignalDatabase(GLOBAL_CONFIG["db_path"])
    except sqlite3.Error as exc:
        logger.critical("DB init failed: %s", exc)
        sys.exit(1)

    if args.reset_strategy_cache:
        n = db.delete_state_prefix("strat_")
        logger.info("✅ Strategy cache reset: %d keys dihapus", n)
        db.close()
        return

    if args.force_revalidate:
        GLOBAL_CONFIG["force_revalidate"] = True
        n = db.delete_state_prefix("strat_")
        logger.info("🔁 Force revalidate aktif — %d cache strategy lama dihapus", n)

    auditor = ForensicAuditor()
    shutdown = {"flag": False}

    def _on_signal(signum: int, _frame: Any) -> None:
        logger.info("Signal %d — shutdown graceful dimulai...", signum)
        shutdown["flag"] = True

    try:
        signal.signal(signal.SIGINT, _on_signal)
        signal.signal(signal.SIGTERM, _on_signal)
    except (ValueError, OSError):
        logger.warning("Signal handler tidak bisa dipasang")

    cycle_sec, err_backoff = _env_int("CYCLE_SECONDS", 60), _env_int("ERROR_BACKOFF_SEC", 30)
    run_once = args.once or args.validate_only or _env_bool("RUN_ONCE", False)

    try:
        while not shutdown["flag"]:
            t0 = time.time()
            try:
                run_cycle(db, auditor, emit_signals=emit_signals)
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

            end_sleep = time.time() + max(1.0, cycle_sec - (time.time() - t0))
            while time.time() < end_sleep and not shutdown["flag"]:
                time.sleep(min(1.0, max(0.0, end_sleep - time.time())))
    except KeyboardInterrupt:
        logger.info("KeyboardInterrupt")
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
