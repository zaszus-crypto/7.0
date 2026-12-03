#!/usr/bin/env python3
"""
XAUUSD V7.1 — Triple-Edge Portfolio Architecture (Combat-Hardened)
Strategies: Trend Continuation + Range Mean Reversion + Volatility Breakout
Zero look-ahead bias, DST-aware CME hours, symmetric IS/OOS simulation,
and portfolio-level risk & conflict guards.

Requirements:
    pip install requests pandas numpy matplotlib
Optional:
    pip install python-dotenv

Run:
    python3 xauusd_v7.py                     # continuous loop
    python3 xauusd_v7.py --once              # single cycle
    python3 xauusd_v7.py --validate-only     # validate strategies only (no signals emitted)
    python3 xauusd_v7.py --force-revalidate  # bypass & clear strategy cache
    python3 xauusd_v7.py --reset-strategy-cache
"""

from __future__ import annotations
import argparse, html, json, logging, math, os, signal, sqlite3, sys, time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal, ROUND_DOWN, ROUND_HALF_UP
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Tuple
from zoneinfo import ZoneInfo

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import requests

EPS = 1e-10
NY_TZ = ZoneInfo("America/New_York")

# Naikkan versi ini setiap kali logika strategi/simulasi diubah.
STRATEGY_LOGIC_VERSION = "v7.1-2026-12-03-combat-hardened"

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
    "symbol_conflict_minutes": int(os.getenv("SYMBOL_CONFLICT_MINUTES", "60")),
    "http_timeout_sec": float(os.getenv("HTTP_TIMEOUT_SEC", "12.0")),
    "outage_alert_cooldown_min": int(os.getenv("OUTAGE_ALERT_COOLDOWN_MIN", "45")),
    "basis_cache_ttl_min": int(os.getenv("BASIS_CACHE_TTL_MIN", "60")),
    "is_split_ratio": 0.60,
    "min_is_trades": int(os.getenv("MIN_IS_TRADES", "5")),
    "min_is_pf": float(os.getenv("MIN_IS_PF", "1.05")),
    "min_oos_trades": int(os.getenv("MIN_OOS_TRADES", "3")),
    "min_oos_pf": float(os.getenv("MIN_OOS_PF", "1.10")),
    "min_oos_e": float(os.getenv("MIN_OOS_E", "0.03")),
    "min_fold_trades": int(os.getenv("MIN_FOLD_TRADES", "2")),
    "max_fold_neg_r": float(os.getenv("MAX_FOLD_NEG_R", "-0.50")),
    "validation_ttl_hours": int(os.getenv("VALIDATION_TTL_HOURS", "12")),
    "raw_ohlcv_ttl_hours": int(os.getenv("RAW_OHLCV_TTL_HOURS", "12")),
    "eurusd_ttl_hours": int(os.getenv("EURUSD_CACHE_TTL_HOURS", "4")),
    "strict_eurusd_filter": os.getenv("STRICT_EURUSD_FILTER", "false").lower() == "true",
    "enforce_oos_gate": os.getenv("ENFORCE_OOS_GATE", "true").lower() == "true",
    "enable_news_blackout": os.getenv("ENABLE_NEWS_BLACKOUT", "true").lower() == "true",
    "force_revalidate": os.getenv("FORCE_REVALIDATE", "false").lower() == "true",
    "news_before_min": 30, "news_after_min": 45, "max_bt_bars": 4000,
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
        "max_single_bar_jump_pct": 0.05, "max_basis_abs": 150.0,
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
        "killzone": [(7, 0, 10, 30), (12, 30, 16, 30), (18, 0, 20, 45)],
        "breakout_session": [(1, 0, 20, 45)],
        "tp_weights": (0.40, 0.35, 0.25), "max_sl_atr_mult": 2.5,
        "entry_zone_atr_mult": 0.20, "entry_zone_max_pct": 0.003,
        "max_hold_bars": 24, "cooldown_bars": 2,
        "cooldown_minutes": 60, "anti_flip_flop_minutes": 120,
        "tp_multipliers": (1.0, 2.0, 3.0),
    },
    "SWING": {
        "label": "SWING", "primary_tf": "H1", "context_tf": "H4", "macro_tf": None,
        "killzone": [(7, 0, 20, 0)],
        "breakout_session": [(1, 0, 20, 45)],
        "tp_weights": (0.30, 0.35, 0.35), "max_sl_atr_mult": 2.5,
        "entry_zone_atr_mult": 0.25, "entry_zone_max_pct": 0.005,
        "max_hold_bars": 48, "cooldown_bars": 2,
        "cooldown_minutes": 240, "anti_flip_flop_minutes": 480,
        "tp_multipliers": (1.5, 3.0, 5.0),
    },
}

STRATEGIES_CONFIG: Dict[str, Dict[str, Any]] = {
    "TREND": {
        "label": "TREND_CONTINUATION", "params": ["sl_mult", "tp1_rr"],
        "grid": {"sl_mult": [1.3, 1.5, 1.8], "tp1_rr": [0.9, 1.0, 1.2]},
        "regime_gate": "TREND", "default": {"sl_mult": 1.5, "tp1_rr": 1.0},
    },
    "RANGE": {
        "label": "RANGE_MEAN_REVERSION", "params": ["bb_std", "tp1_rr"],
        "grid": {"bb_std": [1.6, 1.9, 2.2], "tp1_rr": [0.8, 1.0, 1.2]},
        "regime_gate": "RANGE", "default": {"bb_std": 1.9, "tp1_rr": 1.0},
    },
    "BREAKOUT": {
        "label": "VOLATILITY_BREAKOUT", "params": ["breakout_buffer", "tp1_rr"],
        "grid": {"breakout_buffer": [0.05, 0.12, 0.20], "tp1_rr": [1.2, 1.6, 2.0]},
        "regime_gate": "COMPRESSION_EXPANSION", "default": {"breakout_buffer": 0.05, "tp1_rr": 1.6},
    },
}

TIMEFRAME_SECONDS = {"M5": 300, "M15": 900, "H1": 3600, "H4": 14400}
MIN_BARS_REQUIRED = {"M5": 400, "M15": 320, "H1": 220, "H4": 120}
MAX_STALE_MULTIPLIER = 4.0
MAX_WEEKEND_STALE_SEC = 64.0 * 3600.0

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s",
                    datefmt="%Y-%m-%d %H:%M:%S UTC")
logging.Formatter.converter = time.gmtime
logger = logging.getLogger("quant_signal_bot")

_HTTP_SESSION = requests.Session()
_HTTP_SESSION.headers.update({"User-Agent": "Mozilla/5.0 QuantBot/7.1"})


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
    """DST-accurate market schedule using America/New_York (CME Globex 17:00 ET)."""
    if market_type == "CRYPTO_24_7":
        return True, "OPEN_24_7"
    dt_ny = (now_dt or utc_now()).astimezone(timezone.utc).astimezone(NY_TZ)
    wd, hm = dt_ny.weekday(), (dt_ny.hour, dt_ny.minute)
    if wd == 5: return False, "WEEKEND_SAT"
    if wd == 4 and hm >= (16, 55): return False, "WEEKEND_FRI"
    if wd == 6 and hm < (17, 5): return False, "WEEKEND_SUN"
    if market_type == "METALS_5D" and wd in (0, 1, 2, 3) and ((16, 55) <= hm <= (18, 5)):
        return False, "CME_MAINTENANCE"
    return True, "OPEN"


def in_killzone(dt_utc: datetime, windows: List[Tuple[int, int, int, int]]) -> bool:
    if not windows: return True
    hm = (dt_utc.hour, dt_utc.minute)
    return any((h1, m1) <= hm <= (h2, m2) for (h1, m1, h2, m2) in windows)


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
    if not math.isfinite(raw_lot) or raw_lot <= 0 or lot_step <= 0:
        return lot_min
    d_lot = Decimal(str(raw_lot))
    d_step = Decimal(f"{lot_step:.8f}".rstrip("0").rstrip(".") or "0.01")
    steps = (d_lot / d_step).to_integral_value(rounding=ROUND_DOWN)
    clamped = max(Decimal(str(lot_min)), min(Decimal(str(lot_max)), steps * d_step))
    return float(clamped.quantize(d_step, rounding=ROUND_HALF_UP))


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
    if stop_dist <= EPS or tick_size <= EPS or tick_val <= EPS or balance <= EPS:
        return float(sym_cfg["lot_min"]), 0.0, 0.0, 0.0, False, "INVALID"
    risk_per_lot = (stop_dist / tick_size) * tick_val
    target_risk = max(0.0, balance * (risk_pct / 100.0))
    lot = quantize_lot(target_risk / max(risk_per_lot, EPS),
                       float(sym_cfg["lot_min"]), float(sym_cfg["lot_step"]),
                       float(sym_cfg["lot_max"]))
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
                         tp1: float, tp2: float, tp3: float, min_stop: float) -> Tuple[bool, str]:
    vals = [entry, sl, tp1, tp2, tp3]
    if any(not math.isfinite(v) or v <= 0 for v in vals):
        return False, "NON_FINITE"
    tol = min_stop * 1e-6
    if direction == "BUY":
        if not (sl < entry < tp1 < tp2 < tp3): return False, "ORDER"
        if (entry - sl) < min_stop - tol: return False, "SL_TIGHT"
    elif direction == "SELL":
        if not (sl > entry > tp1 > tp2 > tp3): return False, "ORDER"
        if (sl - entry) < min_stop - tol: return False, "SL_TIGHT"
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
        cur.execute("CREATE INDEX IF NOT EXISTS idx_signals_created_at ON signals(created_at);")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_signals_sym_id ON signals(symbol, id DESC);")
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

    def check_symbol_conflict(self, sym: str, direction: str, conflict_min: int) -> Tuple[bool, str]:
        if conflict_min <= 0: return True, "OK"
        row = self.last_signal(sym)
        if not row: return True, "OK"
        try:
            last = datetime.fromisoformat(str(row["created_at"]).replace("Z", "+00:00"))
        except ValueError:
            return True, "OK"
        elapsed = (utc_now() - last).total_seconds() / 60.0
        if str(row["direction"]) != direction and elapsed < conflict_min:
            return False, f"XMODE_CONFLICT({row['mode']}:{row['direction']} {int(math.ceil(conflict_min - elapsed))}m)"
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


def _http_json(url: str, params: Optional[Dict[str, Any]] = None, timeout: float = 12.0) -> Optional[Any]:
    backoff = 1.0
    for _ in range(3):
        try:
            r = _HTTP_SESSION.get(url, params=params, timeout=timeout)
            if r.status_code == 200: return r.json()
            if r.status_code in (429, 500, 502, 503, 504):
                time.sleep(backoff); backoff *= 2.0; continue
            return None
        except (requests.RequestException, ValueError):
            time.sleep(backoff); backoff *= 2.0
    return None


def fetch_news(db: SignalDatabase, auditor: ForensicAuditor) -> List[Dict[str, str]]:
    if not GLOBAL_CONFIG["enable_news_blackout"]: return []
    ca, cj = db.get_state("ff_ts"), db.get_state("ff_json")
    if ca and cj:
        try:
            if (utc_now() - datetime.fromisoformat(ca.replace("Z", "+00:00"))).total_seconds() < 4 * 3600:
                return json.loads(cj)
        except (ValueError, json.JSONDecodeError): pass
    raw = _http_json("https://nfs.faireconomy.media/ff_calendar_thisweek.json", timeout=8.0)
    if isinstance(raw, list):
        filtered: List[Dict[str, str]] = []
        for ev in raw:
            if str(ev.get("impact", "")).strip() == "High" and str(ev.get("country", "")).strip() == "USD":
                try:
                    dt = datetime.fromisoformat(str(ev.get("date", "")).strip()).astimezone(timezone.utc)
                    filtered.append({"title": str(ev.get("title", "Event")), "country": "USD",
                                     "utc": dt.strftime("%Y-%m-%dT%H:%M:%SZ")})
                except ValueError: continue
        db.set_state("ff_json", json.dumps(filtered))
        db.set_state("ff_ts", utc_now().strftime("%Y-%m-%dT%H:%M:%SZ"))
        return filtered
    if cj:
        auditor.log("NEWS", "ALL", "ALL", "ALL", "CACHE_FALLBACK", "FF_FETCH_FAIL")
        try: return json.loads(cj)
        except json.JSONDecodeError: return []
    return []


def check_news(currencies: Tuple[str, ...], events: List[Dict[str, str]]) -> Tuple[bool, str]:
    if not events: return False, "OK"
    now = utc_now()
    bef = GLOBAL_CONFIG["news_before_min"] * 60.0
    aft = GLOBAL_CONFIG["news_after_min"] * 60.0
    for ev in events:
        if ev.get("country") not in currencies: continue
        try: dt = datetime.fromisoformat(str(ev["utc"]).replace("Z", "+00:00"))
        except ValueError: continue
        d = (now - dt).total_seconds()
        if -bef <= d <= aft:
            return True, f"NEWS({ev['country']} {ev['title']})"
    return False, "OK"


def _yahoo(symbol: str, tf: str, timeout: float) -> Optional[pd.DataFrame]:
    m = {"M5": ("5m", "1mo"), "M15": ("15m", "60d"), "H1": ("1h", "6mo"), "H4": ("1h", "1y")}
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
        df = pd.DataFrame({
            "timestamp": pd.to_datetime(res["timestamp"], unit="s", utc=True),
            "open": pd.to_numeric(q["open"], errors="coerce"),
            "high": pd.to_numeric(q["high"], errors="coerce"),
            "low": pd.to_numeric(q["low"], errors="coerce"),
            "close": pd.to_numeric(q["close"], errors="coerce"),
            "volume": pd.to_numeric(q.get("volume", [np.nan] * len(res["timestamp"])), errors="coerce"),
        }).dropna(subset=["timestamp", "open", "high", "low", "close"])
        if tf == "H4":
            df = (df.set_index("timestamp").resample("4h", label="left", closed="left")
                  .agg({"open": "first", "high": "max", "low": "min",
                        "close": "last", "volume": lambda s: s.sum(min_count=1)})
                  .dropna(subset=["open", "high", "low", "close"]).reset_index())
        return df
    except (KeyError, IndexError, TypeError):
        return None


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


def sanitize(raw: pd.DataFrame, sym: str, tf: str, cfg: Dict[str, Any],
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
        for c in ("open", "high", "low", "close"):
            df[c] = df[c] + basis
    df["high"] = np.maximum(df["high"], np.maximum(df["open"], df["close"]))
    df["low"] = np.minimum(df["low"], np.minimum(df["open"], df["close"]))

    max_jump = float(cfg.get("max_single_bar_jump_pct", 0.0))
    tf_sec = TIMEFRAME_SECONDS[tf]
    if max_jump > 0 and len(df) > 2:
        dt_diff = df["timestamp"].diff().dt.total_seconds().fillna(tf_sec)
        pct_jump = (df["close"] - df["close"].shift(1)).abs() / df["close"].shift(1).clip(lower=EPS)
        intra_spikes = (dt_diff <= tf_sec * 2.5) & (pct_jump > max_jump)
        if intra_spikes.any():
            n_sp = int(intra_spikes.sum())
            auditor.log("DATA", sym, "ALL", tf, "SPIKE_REJECT", f"intra_spikes={n_sp}")
            return None, f"SPIKE({n_sp})"

    tick = float(cfg["tick_size"])
    pos_vol = df["volume"].where(df["volume"] > 0)
    if pos_vol.isna().all():
        br = (df["high"] - df["low"]).abs()
        mr = max(float(br.median()), tick)
        df["volume"] = ((br / mr) * 150.0 + 50.0).round(2)
    else:
        mv = float(pos_vol.dropna().median())
        df["volume"] = pos_vol.fillna(max(mv, 1.0)).clip(lower=1.0)

    age = (utc_now() - df["timestamp"].iloc[-1].to_pydatetime()).total_seconds()
    max_age = (tf_sec * MAX_STALE_MULTIPLIER + 180.0 + delay) if market_open else MAX_WEEKEND_STALE_SEC
    if age > max_age: return None, f"STALE({int(age)}s)"
    return df, "OK"


def _resolve_basis(db: SignalDatabase, sym: str, bbo: Optional[Tuple[float, float]],
                   raw_close: Optional[float], max_basis_abs: float,
                   market_open: bool) -> Tuple[Optional[float], str]:
    cache_key = f"basis_{sym}"
    if bbo is not None and raw_close is not None and math.isfinite(raw_close):
        mid = (bbo[0] + bbo[1]) * 0.5
        diff = mid - raw_close
        if abs(diff) <= max_basis_abs:
            try:
                db.set_state(cache_key, json.dumps({"basis": diff, "ts": utc_now().strftime("%Y-%m-%dT%H:%M:%SZ")}))
            except sqlite3.Error:
                pass
            return diff, "LIVE_BBO"
        return None, f"BASIS_OUT_OF_RANGE({diff:+.1f})"
    if not market_open:
        return 0.0, "MARKET_CLOSED"
    cached = db.get_state(cache_key)
    if cached:
        try:
            obj = json.loads(cached)
            ts = datetime.fromisoformat(str(obj["ts"]).replace("Z", "+00:00"))
            age_min = (utc_now() - ts).total_seconds() / 60.0
            if age_min <= float(GLOBAL_CONFIG["basis_cache_ttl_min"]):
                return float(obj["basis"]), f"CACHED_BBO({int(age_min)}m)"
        except (json.JSONDecodeError, KeyError, ValueError, TypeError):
            pass
    return None, "NO_BBO"


def fetch_tfs(db: SignalDatabase, sym: str, tfs: List[str], cfg: Dict[str, Any],
              market_open: bool, auditor: ForensicAuditor) -> Tuple[Dict[str, pd.DataFrame], Dict[str, str]]:
    timeout = float(GLOBAL_CONFIG["http_timeout_sec"])
    frames, sources = {}, {}
    bbo = _swiss(*cfg["swissquote_pair"], timeout=8.0) if "swissquote_pair" in cfg else None
    max_basis = float(cfg.get("max_basis_abs", 150.0))
    for tf in tfs:
        reasons, loaded = [], None
        raw = _yahoo(cfg["yahoo_symbol"], tf, timeout)
        if raw is None or raw.empty:
            reasons.append("YAHOO_FAIL")
        else:
            cc = pd.to_numeric(raw["close"], errors="coerce").dropna()
            last_close = float(cc.iloc[-1]) if not cc.empty else None
            basis, b_src = _resolve_basis(db, sym, bbo, last_close, max_basis, market_open)
            if basis is None:
                reasons.append(b_src)
            else:
                clean, r = sanitize(raw, sym, tf, cfg, market_open, auditor, basis=basis, delay=720.0)
                if clean is not None:
                    loaded = clean
                    sources[tf] = f"YAHOO+{b_src}"
                else:
                    reasons.append(f"YAHOO:{r}")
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
    except Exception:
        pass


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
    except (json.JSONDecodeError, KeyError, ValueError, TypeError):
        return None


def fetch_eur(db: SignalDatabase, auditor: ForensicAuditor) -> Optional[pd.DataFrame]:
    cached = _load_raw(db, "EURUSD", "H4", ttl=float(GLOBAL_CONFIG["eurusd_ttl_hours"]))
    if cached is not None: return compute_indicators(cached, float(EURUSD_CFG["tick_size"]))
    raw = _yahoo(EURUSD_CFG["yahoo_symbol"], "H4", timeout=12.0)
    if raw is None or raw.empty: return None
    clean, _ = sanitize(raw, "EURUSD", "H4", EURUSD_CFG, market_open=True, auditor=auditor, delay=720.0)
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
    out["atr14"] = tr.ewm(alpha=1 / 14, adjust=False).mean().clip(lower=min_atr)
    out["atr_rank"] = out["atr14"].rolling(100, min_periods=20).rank(pct=True).fillna(0.5)

    up, dn = h.diff(), -l.diff()
    pdm = pd.Series(np.where((up > dn) & (up > 0), up, 0.0), index=out.index)
    ndm = pd.Series(np.where((dn > up) & (dn > 0), dn, 0.0), index=out.index)
    trs = out["atr14"]
    out["plus_di"] = 100.0 * (pdm.ewm(alpha=1 / 14, adjust=False).mean() / trs)
    out["minus_di"] = 100.0 * (ndm.ewm(alpha=1 / 14, adjust=False).mean() / trs)
    dx = 100.0 * ((out["plus_di"] - out["minus_di"]).abs() / (out["plus_di"] + out["minus_di"] + EPS))
    out["adx14"] = dx.ewm(alpha=1 / 14, adjust=False).mean().fillna(15.0)

    d = c.diff()
    g = d.clip(lower=0).ewm(alpha=1 / 14, adjust=False).mean()
    ls = (-d.clip(upper=0)).ewm(alpha=1 / 14, adjust=False).mean()
    out["rsi14"] = 100.0 - (100.0 / (1.0 + g / (ls + EPS)))

    sma20 = c.rolling(20, min_periods=10).mean()
    std20 = c.rolling(20, min_periods=10).std(ddof=0)
    out["zscore20"] = ((c - sma20) / (std20 + EPS)).fillna(0)
    out["bb_mid"] = sma20
    out["bb_std20"] = std20.clip(lower=min_atr * 0.25)
    out["bb_upper_2"] = sma20 + 2.0 * std20
    out["bb_lower_2"] = sma20 - 2.0 * std20
    out["bb_width"] = (out["bb_upper_2"] - out["bb_lower_2"]) / (sma20 + EPS)
    out["bb_width_rank"] = out["bb_width"].rolling(100, min_periods=20).rank(pct=True).fillna(0.5)

    bar_range = (h - l).abs()
    out["nr7"] = (bar_range == bar_range.rolling(7, min_periods=7).min()).astype(int)
    out["range_7"] = bar_range.rolling(7, min_periods=7).sum()
    out["range_7_rank"] = out["range_7"].rolling(50, min_periods=20).rank(pct=True).fillna(0.5)
    out["high_20_prior"] = h.rolling(20, min_periods=20).max().shift(1)
    out["low_20_prior"] = l.rolling(20, min_periods=20).min().shift(1)

    # Strictly lagged compression flags (zero breakout-bar leakage)
    out["prev_bb_width_rank_min3"] = out["bb_width_rank"].shift(1).rolling(3, min_periods=1).min().fillna(0.5)
    out["prev_atr_rank_min3"] = out["atr_rank"].shift(1).rolling(3, min_periods=1).min().fillna(0.5)
    out["prev_nr7_any3"] = out["nr7"].shift(1).rolling(3, min_periods=1).max().fillna(0).astype(int)

    vm, vs = v.rolling(20, min_periods=10).mean(), v.rolling(20, min_periods=10).std(ddof=0)
    out["vol_z"] = ((v - vm) / (vs + EPS)).fillna(0)
    tp = (h + l + c) / 3.0
    out["rvwap24"] = ((tp * v).rolling(24, min_periods=5).sum()
                      / (v.rolling(24, min_periods=5).sum() + EPS)).fillna(c)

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


def classify_regime(row: Mapping[str, Any]) -> str:
    adx = float(row["adx14"])
    er = float(row["er20"])
    atr_rank = float(row["atr_rank"])
    bb_width_rank = float(row.get("bb_width_rank", 0.5))
    if adx >= 20.0 and er >= 0.25: return "TREND"
    if adx <= 22.0 and er <= 0.30 and bb_width_rank <= 0.75: return "RANGE"
    if atr_rank <= 0.38 and bb_width_rank <= 0.38: return "COMPRESSION"
    return "NONE"


def is_prior_compressed(row: Mapping[str, Any]) -> bool:
    bb_min = float(row.get("prev_bb_width_rank_min3", 1.0))
    atr_min = float(row.get("prev_atr_rank_min3", 1.0))
    nr7_any = int(row.get("prev_nr7_any3", 0))
    return (bb_min <= 0.45 and atr_min <= 0.48) or (nr7_any == 1 and bb_min <= 0.55)


def _bias_from_row(r: Mapping[str, Any], fast_ema_key: str) -> str:
    e_fast = float(r[fast_ema_key]) if fast_ema_key in r else float(r["ema20"])
    e50 = float(r["ema50"])
    close, atr = float(r["close"]), float(r["atr14"])
    tstat = float(r["slope_tstat20"])
    sep = (e_fast - e50) / max(atr, EPS)
    if (sep > 0.15 and close > e50) or (tstat >= 2.0 and close > e_fast): return "BULL"
    if (sep < -0.15 and close < e50) or (tstat <= -2.0 and close < e_fast): return "BEAR"
    return "RANGE"


def _htf_bias(df: Optional[pd.DataFrame], primary_ts: pd.Timestamp, p_tf: str, htf: str) -> str:
    if df is None or df.empty: return "RANGE"
    ts_ns = df["timestamp"].astype("int64").to_numpy()
    cutoff = primary_ts.value + (TIMEFRAME_SECONDS[p_tf] - TIMEFRAME_SECONDS[htf]) * 1_000_000_000
    idx = int(np.searchsorted(ts_ns, cutoff, side="right")) - 1
    if idx < 30: return "RANGE"
    fast_key = "ema21" if "ema21" in df.columns else "ema20"
    return _bias_from_row(df.iloc[idx], fast_key)


def _eur_bias(df: Optional[pd.DataFrame], primary_ts: pd.Timestamp, p_tf: str = "H4") -> str:
    if df is None or df.empty: return "RANGE"
    ts_ns = df["timestamp"].astype("int64").to_numpy()
    cutoff = primary_ts.value + (TIMEFRAME_SECONDS[p_tf] - TIMEFRAME_SECONDS["H4"]) * 1_000_000_000
    idx = int(np.searchsorted(ts_ns, cutoff, side="right")) - 1
    if idx < 30: return "RANGE"
    return _bias_from_row(df.iloc[idx], "ema20")


def _precompute_bias_array(p_df: pd.DataFrame, htf_df: Optional[pd.DataFrame],
                           p_tf: str, htf: str, fast_ema_key: str) -> List[str]:
    n = len(p_df)
    if htf_df is None or htf_df.empty:
        return ["RANGE"] * n
    p_ns = p_df["timestamp"].astype("int64").to_numpy()
    h_ns = htf_df["timestamp"].astype("int64").to_numpy()
    cutoffs = p_ns + (TIMEFRAME_SECONDS[p_tf] - TIMEFRAME_SECONDS[htf]) * 1_000_000_000
    idxs = np.searchsorted(h_ns, cutoffs, side="right") - 1

    e_fast_col = fast_ema_key if fast_ema_key in htf_df.columns else "ema20"
    e_fast = htf_df[e_fast_col].to_numpy(dtype=np.float64)
    e50 = htf_df["ema50"].to_numpy(dtype=np.float64)
    close = htf_df["close"].to_numpy(dtype=np.float64)
    atr = htf_df["atr14"].to_numpy(dtype=np.float64)
    tstat = htf_df["slope_tstat20"].to_numpy(dtype=np.float64)

    sep = (e_fast - e50) / np.maximum(atr, EPS)
    bull = ((sep > 0.15) & (close > e50)) | ((tstat >= 2.0) & (close > e_fast))
    bear = ((sep < -0.15) & (close < e50)) | ((tstat <= -2.0) & (close < e_fast))

    out: List[str] = ["RANGE"] * n
    for i in range(n):
        j = int(idxs[i])
        if j < 30: continue
        if bull[j]: out[i] = "BULL"
        elif bear[j]: out[i] = "BEAR"
    return out


def get_closed_idx(df: pd.DataFrame, tf: str) -> int:
    if len(df) < 3: return len(df) - 1
    last = df["timestamp"].iloc[-1].to_pydatetime()
    return len(df) - 2 if (utc_now() - last).total_seconds() < TIMEFRAME_SECONDS[tf] - 5 else len(df) - 1


def _finalize_signal_geometry(direction: str, strategy: str, regime: str,
                              entry: float, sl: float, tp1: float, tp2: float, tp3: float,
                              atr: float, sym_cfg: Dict[str, Any], mode_cfg: Dict[str, Any],
                              extra: Dict[str, Any]) -> Dict[str, Any]:
    tick = float(sym_cfg["tick_size"]); digits = int(sym_cfg["digits"])
    spread = float(sym_cfg["spread_points"]) * tick
    slip = float(sym_cfg["slippage_points"]) * tick
    min_stop = max(float(sym_cfg["min_stop_ticks"]) * tick, spread * 2.5)

    entry = round_to_tick(entry, tick, digits)
    sl = round_to_tick(sl, tick, digits)
    tp1 = round_to_tick(tp1, tick, digits)
    tp2 = round_to_tick(tp2, tick, digits)
    tp3 = round_to_tick(tp3, tick, digits)

    risk = abs(entry - sl)
    if risk < min_stop: return {"decision": "NO_SIGNAL", "reason": "SL_TIGHT"}
    if spread / max(risk, EPS) > float(sym_cfg["max_spread_to_sl_ratio"]):
        return {"decision": "NO_SIGNAL", "reason": "SPREAD"}

    ok, r = validate_price_order(direction, entry, sl, tp1, tp2, tp3, min_stop)
    if not ok: return {"decision": "NO_SIGNAL", "reason": f"ORDER({r})"}

    zone = max(min(atr * mode_cfg["entry_zone_atr_mult"], entry * mode_cfg["entry_zone_max_pct"]),
               tick * 10.0)
    lot, risk_usd, risk_pct, margin, ok_risk, rr = calculate_lot_and_risk(
        entry, sl, sym_cfg, GLOBAL_CONFIG["account_balance_usd"], GLOBAL_CONFIG["risk_per_trade_pct"])
    if not ok_risk: return {"decision": "NO_SIGNAL", "reason": rr}

    sig = {
        "decision": direction, "direction": direction, "strategy": strategy,
        "entry": entry, "entry_min": round_to_tick(entry - zone, tick, digits),
        "entry_max": round_to_tick(entry + zone, tick, digits),
        "sl": sl, "tp1": tp1, "tp2": tp2, "tp3": tp3,
        "tp_weights": compute_discrete_tp_weights(lot, mode_cfg["tp_weights"]),
        "lot": lot, "risk_usd": risk_usd, "risk_pct": risk_pct, "margin_usd": margin,
        "regime": regime, "spread": round(spread, digits), "slippage": round(slip, digits),
    }
    sig.update(extra)
    return sig


def _sig_a_trend(row: Mapping[str, Any], ctx_bias: str, mac_bias: Optional[str], eur_bias: str,
                 sym_cfg: Dict[str, Any], mode_cfg: Dict[str, Any], params: Dict[str, Any]) -> Dict[str, Any]:
    if not in_killzone(row["timestamp"].to_pydatetime(), mode_cfg["killzone"]):
        return {"decision": "NO_SIGNAL", "reason": "KILLZONE"}
    regime = classify_regime(row)
    if regime != "TREND": return {"decision": "NO_SIGNAL", "reason": f"REGIME_{regime}"}

    adx, er = float(row["adx14"]), float(row["er20"])
    ema50_slope = float(row["ema50_slope_5"])
    close, o = float(row["close"]), float(row["open"])
    ema50, ema20, ema9, atr = float(row["ema50"]), float(row["ema20"]), float(row["ema9"]), float(row["atr14"])
    low_3, high_3 = float(row["low_3"]), float(row["high_3"])
    pdi, mdi = float(row["plus_di"]), float(row["minus_di"])
    body_ratio, cr = float(row["body_ratio"]), float(row["candle_range"])
    lw, uw = float(row["lower_wick"]), float(row["upper_wick"])

    if ema50_slope > 0.12 and close > ema50 and pdi > mdi: direction = "BUY"
    elif ema50_slope < -0.12 and close < ema50 and mdi > pdi: direction = "SELL"
    else: return {"decision": "NO_SIGNAL", "reason": "NO_TREND_ALIGN"}

    pb_dist = (close - ema20) / atr
    if direction == "BUY":
        if not (low_3 <= ema20 + 0.45 * atr and -0.75 <= pb_dist <= 1.50 and close > ema50 - 0.25 * atr):
            return {"decision": "NO_SIGNAL", "reason": f"NO_PB({pb_dist:+.2f})"}
        if not ((close > o and body_ratio >= 0.22) or (lw / cr >= 0.40 and close > ema9)):
            return {"decision": "NO_SIGNAL", "reason": "NO_MOM"}
    else:
        if not (high_3 >= ema20 - 0.45 * atr and -1.50 <= pb_dist <= 0.75 and close < ema50 + 0.25 * atr):
            return {"decision": "NO_SIGNAL", "reason": f"NO_PB({pb_dist:+.2f})"}
        if not ((close < o and body_ratio >= 0.22) or (uw / cr >= 0.40 and close < ema9)):
            return {"decision": "NO_SIGNAL", "reason": "NO_MOM"}

    if (direction == "BUY" and ctx_bias == "BEAR") or (direction == "SELL" and ctx_bias == "BULL"):
        return {"decision": "NO_SIGNAL", "reason": f"CTX({ctx_bias})"}
    if mac_bias is not None and ((direction == "BUY" and mac_bias == "BEAR") or (direction == "SELL" and mac_bias == "BULL")):
        return {"decision": "NO_SIGNAL", "reason": f"MAC({mac_bias})"}
    if GLOBAL_CONFIG["strict_eurusd_filter"] and ((direction == "BUY" and eur_bias == "BEAR") or (direction == "SELL" and eur_bias == "BULL")):
        return {"decision": "NO_SIGNAL", "reason": f"EUR({eur_bias})"}

    sl_mult, tp1_rr = float(params["sl_mult"]), float(params["tp1_rr"])
    tp_mult = mode_cfg["tp_multipliers"]
    entry = close
    if direction == "BUY":
        sl = max(max(low_3 - 0.25 * atr, entry - sl_mult * atr), entry - mode_cfg["max_sl_atr_mult"] * atr)
        risk = entry - sl
        tp1, tp2, tp3 = entry + risk * tp1_rr, entry + risk * tp_mult[1], entry + risk * tp_mult[2]
    else:
        sl = min(min(high_3 + 0.25 * atr, entry + sl_mult * atr), entry + mode_cfg["max_sl_atr_mult"] * atr)
        risk = sl - entry
        tp1, tp2, tp3 = entry - risk * tp1_rr, entry - risk * tp_mult[1], entry - risk * tp_mult[2]

    return _finalize_signal_geometry(
        direction, "TREND", "TREND", entry, sl, tp1, tp2, tp3, atr, sym_cfg, mode_cfg,
        {"adx": round(adx, 1), "er": round(er, 2), "slope": round(ema50_slope, 2),
         "ctx_bias": ctx_bias, "eur_bias": eur_bias})


def _sig_b_range(row: Mapping[str, Any], ctx_bias: str, eur_bias: str,
                 sym_cfg: Dict[str, Any], mode_cfg: Dict[str, Any], params: Dict[str, Any]) -> Dict[str, Any]:
    if not in_killzone(row["timestamp"].to_pydatetime(), mode_cfg["killzone"]):
        return {"decision": "NO_SIGNAL", "reason": "KILLZONE"}
    regime = classify_regime(row)
    if regime != "RANGE": return {"decision": "NO_SIGNAL", "reason": f"REGIME_{regime}"}

    adx, er = float(row["adx14"]), float(row["er20"])
    close, o, lo, hi = float(row["close"]), float(row["open"]), float(row["low"]), float(row["high"])
    atr, rsi, z = float(row["atr14"]), float(row["rsi14"]), float(row["zscore20"])
    bb_std, sma20 = float(params["bb_std"]), float(row["bb_mid"])
    std = float(row.get("bb_std20", max((float(row["bb_upper_2"]) - sma20) / 2.0, EPS)))
    upper, lower = sma20 + bb_std * std, sma20 - bb_std * std
    cr, lw, uw = float(row["candle_range"]), float(row["lower_wick"]), float(row["upper_wick"])

    direction = None
    if (close <= lower + 0.25 * atr or lo <= lower) and z <= -1.4 and rsi <= 42.0: direction = "BUY"
    elif (close >= upper - 0.25 * atr or hi >= upper) and z >= 1.4 and rsi >= 58.0: direction = "SELL"
    else: return {"decision": "NO_SIGNAL", "reason": f"NO_EXTREME(z={z:+.2f},rsi={rsi:.0f})"}

    if direction == "BUY" and ctx_bias == "BEAR": return {"decision": "NO_SIGNAL", "reason": "CTX_BEAR"}
    if direction == "SELL" and ctx_bias == "BULL": return {"decision": "NO_SIGNAL", "reason": "CTX_BULL"}
    if direction == "BUY" and not (close > o or lw / cr >= 0.38): return {"decision": "NO_SIGNAL", "reason": "NO_REJECT"}
    if direction == "SELL" and not (close < o or uw / cr >= 0.38): return {"decision": "NO_SIGNAL", "reason": "NO_REJECT"}

    tp1_rr, entry = float(params["tp1_rr"]), close
    if direction == "BUY":
        sl = max(min(lower - 0.30 * atr, float(row["low_3"]) - 0.20 * atr), entry - mode_cfg["max_sl_atr_mult"] * atr)
        risk_dist = entry - sl
        if risk_dist <= 0: return {"decision": "NO_SIGNAL", "reason": "BAD_SL"}
        tp1_dist = max(risk_dist * tp1_rr, min(max(sma20 - entry, 0.0), risk_dist * 1.4))
        tp1 = entry + tp1_dist
        tp2 = entry + max(risk_dist * 1.6, tp1_dist * 1.45)
        tp3 = entry + max(risk_dist * 2.2, tp1_dist * 1.90)
    else:
        sl = min(max(upper + 0.30 * atr, float(row["high_3"]) + 0.20 * atr), entry + mode_cfg["max_sl_atr_mult"] * atr)
        risk_dist = sl - entry
        if risk_dist <= 0: return {"decision": "NO_SIGNAL", "reason": "BAD_SL"}
        tp1_dist = max(risk_dist * tp1_rr, min(max(entry - sma20, 0.0), risk_dist * 1.4))
        tp1 = entry - tp1_dist
        tp2 = entry - max(risk_dist * 1.6, tp1_dist * 1.45)
        tp3 = entry - max(risk_dist * 2.2, tp1_dist * 1.90)

    return _finalize_signal_geometry(
        direction, "RANGE", "RANGE", entry, sl, tp1, tp2, tp3, atr, sym_cfg, mode_cfg,
        {"adx": round(adx, 1), "er": round(er, 2), "zscore": round(z, 2),
         "rsi": round(rsi, 1), "ctx_bias": ctx_bias, "eur_bias": eur_bias})


def _sig_c_breakout(row: Mapping[str, Any], ctx_bias: str, eur_bias: str,
                    sym_cfg: Dict[str, Any], mode_cfg: Dict[str, Any], params: Dict[str, Any]) -> Dict[str, Any]:
    if not in_killzone(row["timestamp"].to_pydatetime(), mode_cfg["breakout_session"]):
        return {"decision": "NO_SIGNAL", "reason": "SESSION"}
    if not is_prior_compressed(row):
        return {"decision": "NO_SIGNAL", "reason": "NO_PRIOR_COMPRESSION"}

    high_prior, low_prior = float(row["high_20_prior"]), float(row["low_20_prior"])
    if not (math.isfinite(high_prior) and math.isfinite(low_prior)) or high_prior <= low_prior:
        return {"decision": "NO_SIGNAL", "reason": "BAD_PRIOR_RANGE"}

    close, o, hi, lo = float(row["close"]), float(row["open"]), float(row["high"]), float(row["low"])
    atr, vol_z = float(row["atr14"]), float(row["vol_z"])
    body_ratio, cr = float(row["body_ratio"]), float(row["candle_range"])
    buf, tp1_rr = float(params["breakout_buffer"]) * atr, float(params["tp1_rr"])

    direction = None
    if close > high_prior + buf and close > o and body_ratio >= 0.38 and (close - lo) / cr >= 0.60 and vol_z >= -0.50:
        direction = "BUY"
    elif close < low_prior - buf and close < o and body_ratio >= 0.38 and (hi - close) / cr >= 0.60 and vol_z >= -0.50:
        direction = "SELL"
    else:
        return {"decision": "NO_SIGNAL", "reason": f"NO_BREAKOUT(vol_z={vol_z:+.2f})"}

    if direction == "BUY" and ctx_bias == "BEAR": return {"decision": "NO_SIGNAL", "reason": "CTX_BEAR"}
    if direction == "SELL" and ctx_bias == "BULL": return {"decision": "NO_SIGNAL", "reason": "CTX_BULL"}
    if GLOBAL_CONFIG["strict_eurusd_filter"] and ((direction == "BUY" and eur_bias == "BEAR") or (direction == "SELL" and eur_bias == "BULL")):
        return {"decision": "NO_SIGNAL", "reason": f"EUR({eur_bias})"}

    entry, range_h = close, high_prior - low_prior
    if direction == "BUY":
        sl = max(min(float(row["low_3"]) - 0.30 * atr, high_prior - 0.60 * atr), entry - mode_cfg["max_sl_atr_mult"] * atr)
        risk_dist = entry - sl
        if risk_dist <= 0: return {"decision": "NO_SIGNAL", "reason": "BAD_SL"}
        tp_reward = max(risk_dist * tp1_rr, min(range_h * 0.85, risk_dist * 2.2))
        tp1, tp2, tp3 = entry + tp_reward, entry + tp_reward * 1.6, entry + tp_reward * 2.2
    else:
        sl = min(max(float(row["high_3"]) + 0.30 * atr, low_prior + 0.60 * atr), entry + mode_cfg["max_sl_atr_mult"] * atr)
        risk_dist = sl - entry
        if risk_dist <= 0: return {"decision": "NO_SIGNAL", "reason": "BAD_SL"}
        tp_reward = max(risk_dist * tp1_rr, min(range_h * 0.85, risk_dist * 2.2))
        tp1, tp2, tp3 = entry - tp_reward, entry - tp_reward * 1.6, entry - tp_reward * 2.2

    return _finalize_signal_geometry(
        direction, "BREAKOUT", "COMPRESSION_EXPANSION", entry, sl, tp1, tp2, tp3, atr, sym_cfg, mode_cfg,
        {"vol_z": round(vol_z, 2), "ctx_bias": ctx_bias, "eur_bias": eur_bias})


def evaluate_strategy(strategy: str, row: Mapping[str, Any], ctx_bias: str,
                      mac_bias: Optional[str], eur_bias: str, sym_cfg: Dict[str, Any],
                      mode_cfg: Dict[str, Any], params: Dict[str, Any]) -> Dict[str, Any]:
    if strategy == "TREND": return _sig_a_trend(row, ctx_bias, mac_bias, eur_bias, sym_cfg, mode_cfg, params)
    if strategy == "RANGE": return _sig_b_range(row, ctx_bias, eur_bias, sym_cfg, mode_cfg, params)
    if strategy == "BREAKOUT": return _sig_c_breakout(row, ctx_bias, eur_bias, sym_cfg, mode_cfg, params)
    return {"decision": "NO_SIGNAL", "reason": "UNKNOWN_STRATEGY"}


def evaluate_portfolio(p_df: pd.DataFrame, c_df: pd.DataFrame, m_df: Optional[pd.DataFrame],
                       eur_df: Optional[pd.DataFrame], idx: int, sym_cfg: Dict[str, Any],
                       mode_cfg: Dict[str, Any], strategy_params: Dict[str, Dict[str, Any]],
                       healthy_strategies: List[str]) -> Dict[str, Any]:
    if not healthy_strategies:
        return {"decision": "NO_SIGNAL", "reason": "NO_HEALTHY_STRATEGY"}
    row = p_df.iloc[idx]
    bar_ts, p_tf = row["timestamp"], mode_cfg["primary_tf"]
    ctx_bias = _htf_bias(c_df, bar_ts, p_tf, mode_cfg["context_tf"])
    mac_bias = _htf_bias(m_df, bar_ts, p_tf, mode_cfg["macro_tf"]) if (m_df is not None and mode_cfg["macro_tf"]) else None
    eur_bias = _eur_bias(eur_df, bar_ts, p_tf=p_tf)

    signals = []
    for strat in healthy_strategies:
        sig = evaluate_strategy(strat, row, ctx_bias, mac_bias, eur_bias, sym_cfg, mode_cfg, strategy_params.get(strat, {}))
        if sig["decision"] in ("BUY", "SELL"):
            signals.append(sig)
    if not signals: return {"decision": "NO_SIGNAL", "reason": "NO_STRATEGY_SIGNAL"}
    if len(set(s["direction"] for s in signals)) > 1:
        return {"decision": "NO_SIGNAL", "reason": "CONFLICT"}

    priority = {"TREND": 3, "BREAKOUT": 2, "RANGE": 1}
    signals.sort(key=lambda s: priority.get(s["strategy"], 0), reverse=True)
    best = dict(signals[0])
    best["confirmed_by"] = [s["strategy"] for s in signals]
    return best


def simulate(rows: List[Dict[str, Any]], ctx_biases: List[str], mac_biases: Optional[List[str]],
             eur_biases: List[str], start: int, end: int, sym_cfg: Dict[str, Any],
             mode_cfg: Dict[str, Any], strategy: str, params: Dict[str, Any],
             rejections: Optional[Dict[str, int]] = None) -> Dict[str, Any]:
    tick, tick_val = float(sym_cfg["tick_size"]), float(sym_cfg["tick_value_usd"])
    spread = float(sym_cfg["spread_points"]) * tick
    slip = float(sym_cfg["slippage_points"]) * tick
    cost_half = (spread * 0.5) + slip
    min_stop = max(float(sym_cfg["min_stop_ticks"]) * tick, spread * 2.5)
    balance = max(float(GLOBAL_CONFIG["account_balance_usd"]), EPS)

    equity, eq_curve, trade_rs = 1.0, [1.0], []
    peak, max_dd = 1.0, 0.0
    i = max(start, 60)
    cooldown_bars, max_hold = int(mode_cfg["cooldown_bars"]), int(mode_cfg["max_hold_bars"])

    while i < end - 2:
        mac_b = mac_biases[i] if mac_biases is not None else None
        sig = evaluate_strategy(strategy, rows[i], ctx_biases[i], mac_b, eur_biases[i], sym_cfg, mode_cfg, params)
        if sig["decision"] not in ("BUY", "SELL"):
            if rejections is not None:
                key = str(sig.get("reason", "OTHER")).split("(")[0]
                rejections[key] = rejections.get(key, 0) + 1
            i += 1; continue

        direction = sig["direction"]
        next_open = float(rows[i + 1]["open"])
        if not (sig["entry_min"] <= next_open <= sig["entry_max"]):
            if rejections is not None: rejections["FILL_MISS"] = rejections.get("FILL_MISS", 0) + 1
            i += 1; continue

        fill = next_open + cost_half if direction == "BUY" else next_open - cost_half
        sl, tp1, tp2, tp3 = float(sig["sl"]), float(sig["tp1"]), float(sig["tp2"]), float(sig["tp3"])
        ok_geo, _ = validate_price_order(direction, fill, sl, tp1, tp2, tp3, min_stop * 0.5)
        if not ok_geo:
            if rejections is not None: rejections["FILL_GEO"] = rejections.get("FILL_GEO", 0) + 1
            i += 1; continue

        risk = abs(fill - sl)
        if risk <= EPS: i += 1; continue

        tp_weights, single = sig["tp_weights"], sig["lot"] <= 0.015
        rem_w, realized, hit1, hit2 = 1.0, 0.0, False, False
        active_sl = sl
        exit_bar = min(end - 1, i + max_hold)
        be_trigger = fill + risk if direction == "BUY" else fill - risk

        for j in range(i + 1, min(end, i + max_hold + 1)):
            rj = rows[j]
            h, l, c = float(rj["high"]), float(rj["low"]), float(rj["close"])

            if single:
                if direction == "BUY":
                    if l <= active_sl: realized = (active_sl - cost_half - fill) / risk; exit_bar = j; break
                    if h >= tp2: realized = (tp2 - cost_half - fill) / risk; exit_bar = j; break
                    if h >= tp1: active_sl = max(active_sl, fill + cost_half)
                    elif h >= be_trigger: active_sl = max(active_sl, fill - 0.25 * risk)
                else:
                    if h >= active_sl: realized = (fill - (active_sl + cost_half)) / risk; exit_bar = j; break
                    if l <= tp2: realized = (fill - (tp2 + cost_half)) / risk; exit_bar = j; break
                    if l <= tp1: active_sl = min(active_sl, fill - cost_half)
                    elif l <= be_trigger: active_sl = min(active_sl, fill + 0.25 * risk)
                if j == min(end - 1, i + max_hold):
                    realized = ((c - cost_half - fill) / risk if direction == "BUY"
                                else (fill - (c + cost_half)) / risk)
                    exit_bar = j
                continue

            if direction == "BUY":
                if l <= active_sl:
                    realized += rem_w * (((active_sl - cost_half) - fill) / risk); rem_w = 0.0; exit_bar = j; break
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
                    realized += rem_w * (((tp3 - cost_half) - fill) / risk); rem_w = 0.0; exit_bar = j; break
                if j == min(end - 1, i + max_hold) and rem_w > EPS:
                    realized += rem_w * (((c - cost_half) - fill) / risk); rem_w = 0.0; exit_bar = j
            else:
                if h >= active_sl:
                    realized += rem_w * ((fill - (active_sl + cost_half)) / risk); rem_w = 0.0; exit_bar = j; break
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
                    realized += rem_w * ((fill - (tp3 + cost_half)) / risk); rem_w = 0.0; exit_bar = j; break
                if j == min(end - 1, i + max_hold) and rem_w > EPS:
                    realized += rem_w * ((fill - (c + cost_half)) / risk); rem_w = 0.0; exit_bar = j

        actual_risk_usd = float(sig["lot"]) * (risk / tick) * tick_val
        rf = actual_risk_usd / balance
        equity *= max(0.05, 1.0 + realized * rf)
        eq_curve.append(equity); trade_rs.append(realized)
        peak = max(peak, equity)
        max_dd = max(max_dd, (peak - equity) / max(peak, EPS))
        i = exit_bar + cooldown_bars

    trades = len(trade_rs); wins = sum(1 for r in trade_rs if r > 0)
    gw, gl = sum(r for r in trade_rs if r > 0), abs(sum(r for r in trade_rs if r < 0))
    pf = gw / gl if gl > EPS else (3.0 if gw > 0 else 0.0)
    exp = float(np.mean(trade_rs)) if trades > 0 else 0.0
    std = float(np.std(trade_rs, ddof=1)) if trades > 1 else 0.0
    t = (exp / (std / math.sqrt(trades) + EPS)) if trades > 1 else 0.0
    wr = (wins / trades) * 100.0 if trades > 0 else 0.0
    return {"trades": trades, "wins": wins, "win_rate_pct": round(wr, 1),
            "profit_factor": round(pf, 2), "expectancy_r": round(exp, 3), "t_stat_r": round(t, 2),
            "max_drawdown_pct": round(max_dd * 100.0, 2), "net_return_pct": round((equity - 1.0) * 100.0, 2),
            "equity_curve": eq_curve}


def optimize_strategy(strategy: str, p_df: pd.DataFrame, c_df: pd.DataFrame, m_df: Optional[pd.DataFrame],
                      eur_df: Optional[pd.DataFrame], sym_cfg: Dict[str, Any], mode_cfg: Dict[str, Any],
                      auditor: ForensicAuditor, symbol: str, mode: str,
                      pre_bias: Optional[Tuple[List[str], Optional[List[str]], List[str]]] = None) -> Dict[str, Any]:
    cfg = STRATEGIES_CONFIG[strategy]
    max_bars = int(GLOBAL_CONFIG["max_bt_bars"])
    if len(p_df) > max_bars:
        bt = p_df.tail(max_bars).reset_index(drop=True); pre_bias = None
    else:
        bt = p_df

    n = len(bt)
    split = min(max(100, int(n * GLOBAL_CONFIG["is_split_ratio"])), n - 40)
    mid = split + max(20, (n - split) // 2)
    p_tf = mode_cfg["primary_tf"]
    if pre_bias is None:
        ctx_b = _precompute_bias_array(bt, c_df, p_tf, mode_cfg["context_tf"], "ema21")
        mac_b = _precompute_bias_array(bt, m_df, p_tf, mode_cfg["macro_tf"], "ema21") if (m_df is not None and mode_cfg["macro_tf"]) else None
        eur_b = _precompute_bias_array(bt, eur_df, p_tf, "H4", "ema20")
    else:
        ctx_b, mac_b, eur_b = pre_bias

    rows = bt.to_dict("records")
    min_tr = int(GLOBAL_CONFIG["min_is_trades"])

    def _score(res: Dict[str, Any]) -> float:
        penalty = 0.0 if res["trades"] >= min_tr else (min_tr - res["trades"]) * 5.0
        return (res["expectancy_r"] * 25.0 + res["t_stat_r"] * 3.5 + min(res["profit_factor"], 3.5) * 8.0
                + res["net_return_pct"] * 0.30 - res["max_drawdown_pct"] * 1.8 - penalty)

    best = dict(cfg["default"])
    best_is = simulate(rows, ctx_b, mac_b, eur_b, 60, split, sym_cfg, mode_cfg, strategy, best)
    best_is["_obj"] = _score(best_is)

    grid, param_keys = cfg["grid"], cfg["params"]
    rejections: Dict[str, int] = {}
    for k1 in grid[param_keys[0]]:
        for k2 in grid[param_keys[1]]:
            p = {param_keys[0]: k1, param_keys[1]: k2}
            res = simulate(rows, ctx_b, mac_b, eur_b, 60, split, sym_cfg, mode_cfg, strategy, p, rejections=rejections)
            res["_obj"] = _score(res)
            if res["_obj"] > best_is["_obj"]:
                best_is, best = res, p

    oos = simulate(rows, ctx_b, mac_b, eur_b, split, n, sym_cfg, mode_cfg, strategy, best, rejections=rejections)
    f1 = simulate(rows, ctx_b, mac_b, eur_b, split, mid, sym_cfg, mode_cfg, strategy, best)
    f2 = simulate(rows, ctx_b, mac_b, eur_b, mid, n, sym_cfg, mode_cfg, strategy, best)

    min_oos_tr, min_fold, max_neg = int(GLOBAL_CONFIG["min_oos_trades"]), int(GLOBAL_CONFIG["min_fold_trades"]), float(GLOBAL_CONFIG["max_fold_neg_r"])

    def fold_ok(fr: Dict[str, Any], is_recent: bool) -> Tuple[bool, str]:
        tr, e = int(fr.get("trades", 0)), float(fr.get("expectancy_r", 0.0))
        if tr == 0:
            if is_recent and oos["trades"] < min_oos_tr + 2: return False, "RECENT_DEAD(0t)"
            return True, "EMPTY"
        if tr < min_fold: return True, f"SKIP({tr})"
        if e <= max_neg: return False, f"COLLAPSE({e:+.2f})"
        return True, "OK"

    f1_ok, f1_tag = fold_ok(f1, False); f2_ok, f2_tag = fold_ok(f2, True)
    is_ok = best_is["trades"] >= int(GLOBAL_CONFIG["min_is_trades"]) and best_is["profit_factor"] >= float(GLOBAL_CONFIG["min_is_pf"])
    oos_ok = oos["trades"] >= min_oos_tr and oos["profit_factor"] >= float(GLOBAL_CONFIG["min_oos_pf"]) and oos["expectancy_r"] >= float(GLOBAL_CONFIG["min_oos_e"])
    healthy = is_ok and oos_ok and f1_ok and f2_ok

    failures = []
    if best_is["trades"] < int(GLOBAL_CONFIG["min_is_trades"]): failures.append(f"IS_TRADES({best_is['trades']})")
    if best_is["profit_factor"] < float(GLOBAL_CONFIG["min_is_pf"]): failures.append(f"IS_PF({best_is['profit_factor']:.2f})")
    if oos["trades"] < min_oos_tr: failures.append(f"OOS_TRADES({oos['trades']})")
    if oos["profit_factor"] < float(GLOBAL_CONFIG["min_oos_pf"]): failures.append(f"OOS_PF({oos['profit_factor']:.2f})")
    if oos["expectancy_r"] < float(GLOBAL_CONFIG["min_oos_e"]): failures.append(f"OOS_E({oos['expectancy_r']:+.3f})")
    if not f1_ok: failures.append(f"F1({f1_tag})")
    if not f2_ok: failures.append(f"F2({f2_tag})")

    status = "HEALTHY" if healthy else "UNPROVEN"
    gate = "PASS" if not failures else " | ".join(failures)
    auditor.log("STRATEGY_VALIDATION", symbol, f"{mode}:{strategy}", p_tf, status,
                f"IS={best_is['trades']}t(PF:{best_is['profit_factor']:.2f}) | "
                f"OOS={oos['trades']}t(PF:{oos['profit_factor']:.2f},E:{oos['expectancy_r']:+.3f}R) | gate={gate}",
                {"params": best, "is": {k: v for k, v in best_is.items() if k not in ("equity_curve", "_obj")},
                 "oos": {k: v for k, v in oos.items() if k != "equity_curve"},
                 "rejections": dict(sorted(rejections.items(), key=lambda x: -x[1])[:6])})
    return {"strategy": strategy, "mode": mode, "params": best, "is": best_is, "oos": oos,
            "oos_f1": f1, "oos_f2": f2, "healthy": healthy, "gate_reason": gate}


def render_chart(results: List[Dict[str, Any]], path: str) -> None:
    n = max(len(results), 1); rows = max(1, math.ceil(n / 2))
    fig, axes = plt.subplots(rows, 2, figsize=(13, 3.6 * rows), dpi=130)
    fig.patch.set_facecolor("#0d1117")
    flat = np.atleast_1d(axes).flatten()
    for idx, ax in enumerate(flat):
        ax.set_facecolor("#161b22"); ax.tick_params(colors="#c9d1d9", labelsize=8)
        for sp in ax.spines.values(): sp.set_color("#30363d")
        if idx >= len(results): ax.set_visible(False); continue
        r = results[idx]
        is_eq, oos_eq = r["is"]["equity_curve"], r["oos"]["equity_curve"]
        scale = is_eq[-1] if is_eq else 1.0
        comb = list(is_eq) + [scale * x for x in oos_eq[1:]]
        xs, sx = list(range(len(comb))), max(0, len(is_eq) - 1)
        ax.plot(xs[:sx + 1], comb[:sx + 1], color="#58a6ff", lw=1.8, label="IS")
        if len(comb) > sx + 1: ax.plot(xs[sx:], comb[sx:], color="#3fb950", lw=2.0, label="OOS")
        ax.axvline(sx, color="#f0883e", ls="--", lw=1.0, alpha=0.85)
        ax.axhline(1.0, color="#8b949e", ls=":", lw=0.9, alpha=0.6)
        oos, i_s = r["oos"], r["is"]
        gate = "[OK]" if r["healthy"] else "[--]"
        ax.set_title(f"{gate} {r['strategy']} | {r['mode']} — IS PF:{i_s['profit_factor']:.2f}({i_s['trades']}t) "
                     f"OOS PF:{oos['profit_factor']:.2f} E:{oos['expectancy_r']:+.2f}R({oos['trades']}t)",
                     color="#f0f6fc", fontsize=8.5, fontweight="bold", pad=8)
        ax.set_xlabel("Trades", color="#8b949e", fontsize=8)
        ax.set_ylabel("Equity", color="#8b949e", fontsize=8)
        ax.grid(color="#21262d", lw=0.6)
        ax.legend(loc="upper left", fontsize=7.5, facecolor="#0d1117", edgecolor="#30363d", labelcolor="#c9d1d9")
    fig.suptitle(f"XAUUSD V7.1 Triple-Edge | {utc_now().strftime('%Y-%m-%d %H:%M UTC')}",
                 color="#f0f6fc", fontsize=11, fontweight="bold", y=0.99)
    plt.tight_layout(rect=[0, 0, 1, 0.96])
    fig.savefig(path, facecolor=fig.get_facecolor()); plt.close(fig)


def _esc(v: Any) -> str: return html.escape(str(v), quote=False)


def _tg(method: str, payload: Optional[Dict[str, Any]] = None,
        files: Optional[Dict[str, Any]] = None, timeout: float = 12.0) -> Optional[Dict[str, Any]]:
    token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    if not token: return None
    url = f"https://api.telegram.org/bot{token}/{method}"
    backoff = 1.0
    for _ in range(4):
        try:
            r = requests.post(url, data=payload, files=files, timeout=timeout) if files else requests.post(url, json=payload or {}, timeout=timeout)
            if r.status_code == 200:
                try:
                    d = r.json(); return d if d.get("ok") else None
                except ValueError: return None
            if r.status_code == 429:
                try: ra = float(r.json().get("parameters", {}).get("retry_after", backoff))
                except (ValueError, TypeError): ra = backoff
                time.sleep(min(ra + 0.5, 15.0)); backoff *= 2.0; continue
            if r.status_code >= 500:
                time.sleep(backoff); backoff *= 2.0; continue
            return None
        except requests.RequestException:
            time.sleep(backoff); backoff *= 2.0
    return None


def tg_send(text: str, chat_id: Optional[str] = None) -> bool:
    chat = (chat_id or os.getenv("TELEGRAM_CHAT_ID", "")).strip()
    if not chat: return False
    safe_text = text if len(text) <= 4000 else text[:3980] + "\n<i>...(truncated)</i>"
    return _tg("sendMessage", {"chat_id": chat, "text": safe_text,
                               "parse_mode": "HTML", "disable_web_page_preview": True}) is not None


def tg_send_photo(path: str, caption: str = "", chat_id: Optional[str] = None) -> bool:
    chat = (chat_id or os.getenv("TELEGRAM_CHAT_ID", "")).strip()
    if not chat or not Path(path).exists(): return False
    try:
        with open(path, "rb") as f:
            return _tg("sendPhoto", {"chat_id": chat, "caption": caption[:1024], "parse_mode": "HTML"},
                       files={"photo": f}, timeout=25.0) is not None
    except OSError:
        return False


def dc_send(text: str) -> None:
    url = os.getenv("DISCORD_WEBHOOK_URL", "").strip()
    if not url: return
    clean = (html.unescape(text).replace("<b>", "**").replace("</b>", "**")
             .replace("<i>", "*").replace("</i>", "*")
             .replace("<code>", "`").replace("</code>", "`"))
    if len(clean) > 1990: clean = clean[:1975] + "\n...(truncated)"
    for _ in range(3):
        try:
            r = requests.post(url, json={"content": clean}, timeout=10.0)
            if r.status_code in (200, 204): return
            if r.status_code == 429 or r.status_code >= 500:
                time.sleep(2.0); continue
            return
        except requests.RequestException:
            time.sleep(2.0)


def _alert_outage(db: SignalDatabase, sym: str, reason: str) -> None:
    cooldown_min = int(GLOBAL_CONFIG["outage_alert_cooldown_min"])
    key = f"outage_alert_{sym}"
    last_ts = db.get_state(key)
    if last_ts:
        try:
            elapsed = (utc_now() - datetime.fromisoformat(last_ts.replace("Z", "+00:00"))).total_seconds() / 60.0
            if elapsed < cooldown_min: return
        except ValueError: pass
    db.set_state(key, utc_now().strftime("%Y-%m-%dT%H:%M:%SZ"))
    msg = f"⚠️ <b>DATA OUTAGE [{sym}]</b>\nReason: <code>{_esc(reason)}</code>"
    tg_send(msg); dc_send(msg)


def fmt_signal(sig: Dict[str, Any], digits: int) -> str:
    e = format_price(sig["entry"], digits)
    emin, emax = format_price(sig["entry_min"], digits), format_price(sig["entry_max"], digits)
    sl = format_price(sig["sl"], digits)
    tp1, tp2, tp3 = format_price(sig["tp1"], digits), format_price(sig["tp2"], digits), format_price(sig["tp3"], digits)
    risk = abs(sig["entry"] - sig["sl"])
    one_r = format_price(sig["entry"] + risk if sig["direction"] == "BUY" else sig["entry"] - risk, digits)
    lot = float(sig["lot"])
    strat_icon = {"TREND": "📈", "RANGE": "🔄", "BREAKOUT": "🚀"}.get(sig["strategy"], "🎯")
    confirmed = sig.get("confirmed_by", [sig["strategy"]])
    confirm_str = " + ".join(confirmed) if len(confirmed) > 1 else confirmed[0]

    if lot <= 0.015:
        trail_line = f"  • Trail: +1.00R @ {one_r} → SL → -0.25R\n" if abs(sig["tp1"] - sig["entry"]) > risk * 1.02 else ""
        exec_plan = (f"🎯 <b>EKSEKUSI 0.01 LOT</b>\n  • CLOSE 100% di <b>TP2</b> ({tp2})\n"
                     f"{trail_line}  • Trail: TP1 @ {tp1} → SL → BE ({e})")
    else:
        w1, w2, w3 = sig["tp_weights"]
        exec_plan = (f"🎯 <b>EKSEKUSI {lot:.2f} LOT (SPLIT)</b>\n"
                     f"  • TP1: {tp1} → close {w1 * 100:.0f}% | SL→BE\n"
                     f"  • TP2: {tp2} → close {w2 * 100:.0f}% | SL→TP1\n"
                     f"  • TP3: {tp3} → close {w3 * 100:.0f}% (runner)")

    lines = [f"{strat_icon} <b>XAUUSD {sig['mode']}</b> | <b>{sig['direction']}</b>",
             "━━━━━━━━━━━━━━━━━━━━━━━━",
             f"⏰ {utc_now().strftime('%H:%M UTC')} | Strategy: <b>{confirm_str}</b>",
             f"🎯 Regime: <b>{sig['regime']}</b>"]
    if sig["strategy"] == "TREND":
        lines.append(f"📊 ADX {sig.get('adx', 0):.1f} | ER {sig.get('er', 0):.2f} | Slope {sig.get('slope', 0):+.2f}")
    elif sig["strategy"] == "RANGE":
        lines.append(f"📊 ADX {sig.get('adx', 0):.1f} | Z {sig.get('zscore', 0):+.2f} | RSI {sig.get('rsi', 0):.0f}")
    elif sig["strategy"] == "BREAKOUT":
        lines.append(f"📊 Vol-Z {sig.get('vol_z', 0):+.2f}")

    lines.extend([
        f"🌐 EURUSD: {sig.get('eur_bias', '—')} | CTX: {sig.get('ctx_bias', '—')}",
        f"📈 OOS PF: {float(sig['oos_pf']):.2f}", "",
        f"💹 ENTRY ZONE: {emin} — {emax}", f"🎯 FILL: {e}",
        f"🛡️ SL: {sl} (Risk: ${float(sig['risk_usd']):.2f} / {float(sig['risk_pct']):.2f}%)",
        f"🎯 TP1: {tp1} | TP2: {tp2} | TP3: {tp3}", "", exec_plan, "",
        f"📦 Lot: <b>{lot:.2f}</b> | Margin: ${float(sig['margin_usd']):.2f}",
    ])
    return "\n".join(lines)


def fmt_check(db: SignalDatabase) -> str:
    L = [f"📊 <b>BOT V7.1 TRIPLE-EDGE</b> | {utc_now().strftime('%Y-%m-%d %H:%M UTC')}",
         "━━━━━━━━━━━━━━━━━━━━━━━━",
         f"💵 ${GLOBAL_CONFIG['account_balance_usd']:.2f} ({GLOBAL_CONFIG['account_type']}) | "
         f"📈 Today: {db.count_today()}/{GLOBAL_CONFIG['max_daily_signals_total']}", ""]

    eur = _load_raw(db, "EURUSD", "H4", ttl=24.0)
    if eur is not None and not eur.empty:
        eur_df = compute_indicators(eur, float(EURUSD_CFG["tick_size"]))
        closed_i = get_closed_idx(eur_df, "H4")
        eur_lbl = _bias_from_row(eur_df.iloc[closed_i], "ema20") if closed_i >= 30 else "RANGE"
        L.extend([f"🌐 EURUSD: {eur_lbl}", ""])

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
                L.append(f"  {icon} <b>{strat_key}</b> {mode} — IS:{is_m.get('profit_factor', 0):.2f}({is_m.get('trades', 0)}t) "
                         f"OOS:{oos.get('profit_factor', 0):.2f}({oos.get('trades', 0)}t,E:{oos.get('expectancy_r', 0):+.2f}R)")
                if not v.get("healthy") and v.get("gate_reason"):
                    L.append(f"     <i>🚫 {_esc(str(v['gate_reason'])[:70])}</i>")
                any_v = True
            except (json.JSONDecodeError, KeyError, TypeError): continue
    if not any_v: L.append("  <i>Belum ada cache.</i>")
    L.append("")

    L.append("<b>📍 Last Signal</b>")
    for sym in SYMBOLS_CONFIG:
        last = db.last_signal(sym)
        if last is not None:
            try:
                px = format_price(float(last["entry"]), int(SYMBOLS_CONFIG[sym]["digits"]))
                keys = last.keys()
                strat_lbl = last["strategy"] if ("strategy" in keys and last["strategy"]) else "?"
                L.append(f"  • {sym}: <b>{last['direction']}</b> @ {px} ({last['mode']}:{strat_lbl})")
            except (ValueError, TypeError, KeyError): pass
        else:
            L.append(f"  • {sym}: <i>belum ada</i>")
    return "\n".join(L)


def _is_authorized_chat(chat_id: str) -> bool:
    allowed_raw = os.getenv("TELEGRAM_ALLOWED_CHATS", os.getenv("TELEGRAM_CHAT_ID", "")).strip()
    if not allowed_raw: return True
    return chat_id in {c.strip() for c in allowed_raw.split(",") if c.strip()}


def poll_tg(db: SignalDatabase, auditor: ForensicAuditor) -> None:
    if not os.getenv("TELEGRAM_BOT_TOKEN", "").strip(): return
    last = db.get_state("tg_id")
    payload: Dict[str, Any] = {"timeout": 0, "allowed_updates": ["message"]}
    if last:
        try: payload["offset"] = int(last) + 1
        except ValueError: pass
    data = _tg("getUpdates", payload, timeout=8.0)
    if not data or not data.get("ok"): return
    for upd in data.get("result", []) or []:
        try: uid = int(upd.get("update_id", 0))
        except (TypeError, ValueError): continue
        msg = upd.get("message") or {}
        raw_text = str(msg.get("text") or "").strip()
        cmd = raw_text.split()[0].split("@")[0].lower() if raw_text else ""
        chat = str((msg.get("chat") or {}).get("id", "")).strip()
        try:
            if not chat:
                pass
            elif not _is_authorized_chat(chat):
                auditor.log("TELEGRAM", "ALL", "ALL", "ALL", "UNAUTHORIZED", f"chat={chat} cmd={cmd}")
            elif cmd in ("/check", "/status"):
                tg_send(fmt_check(db), chat_id=chat)
            elif cmd == "/start":
                tg_send("🤖 <b>XAUUSD V7.1 Triple-Edge</b>\nTrend + Range + Breakout portfolio\n\n"
                        "/check  — status portfolio\n/chart  — chart equity backtest\n"
                        "/reset  — reset cache strategi\n/help   — daftar perintah", chat_id=chat)
            elif cmd == "/help":
                tg_send("📖 <b>Perintah</b>\n/check /status — status lengkap\n/chart          — kirim chart backtest\n"
                        "/reset          — hapus cache validasi\n/start /help    — bantuan", chat_id=chat)
            elif cmd == "/chart":
                if Path(GLOBAL_CONFIG["chart_path"]).exists():
                    tg_send_photo(GLOBAL_CONFIG["chart_path"],
                                  f"📈 XAUUSD V7.1 — {utc_now().strftime('%Y-%m-%d %H:%M UTC')}", chat_id=chat)
                else:
                    tg_send("⚠️ Chart belum tersedia.", chat_id=chat)
            elif cmd == "/reset":
                n = db.delete_state_prefix("strat_")
                tg_send(f"♻️ Cache strategi di-reset ({n} key). Validasi ulang pada cycle berikutnya.", chat_id=chat)
        except Exception as exc:
            logger.exception("poll_tg handler: %s", exc)
        if uid > 0: db.set_state("tg_id", str(uid))


def load_or_validate(sym: str, mode: str, strat: str, v_p: pd.DataFrame, v_c: pd.DataFrame,
                     v_m: Optional[pd.DataFrame], eur: Optional[pd.DataFrame],
                     sym_cfg: Dict[str, Any], mode_cfg: Dict[str, Any],
                     db: SignalDatabase, auditor: ForensicAuditor,
                     pre_bias: Optional[Tuple[List[str], Optional[List[str]], List[str]]] = None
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
            except (ValueError, json.JSONDecodeError): pass
    else:
        logger.info("FORCE_REVALIDATE: skip cache for %s/%s/%s", sym, mode, strat)

    try:
        live = optimize_strategy(strat, v_p, v_c, v_m, eur, sym_cfg, mode_cfg, auditor, sym, mode, pre_bias=pre_bias)
    except Exception as exc:
        logger.exception("opt %s/%s/%s fail: %s", sym, mode, strat, exc)
        return {"strategy": strat, "mode": mode, "params": dict(STRATEGIES_CONFIG[strat]["default"]),
                "is": {"trades": 0, "profit_factor": 0.0},
                "oos": {"trades": 0, "profit_factor": 0.0, "expectancy_r": 0.0},
                "healthy": False, "gate_reason": f"EXC: {str(exc)[:100]}"}, None

    summary = {"strategy": live["strategy"], "mode": live["mode"], "params": live["params"],
               "is": {k: v for k, v in live["is"].items() if k not in ("equity_curve", "_obj")},
               "oos": {k: v for k, v in live["oos"].items() if k != "equity_curve"},
               "healthy": bool(live["healthy"]), "gate_reason": live["gate_reason"],
               "version": STRATEGY_LOGIC_VERSION}
    try:
        db.set_state(key, json.dumps(summary, default=str))
        db.set_state(ts_key, utc_now().strftime("%Y-%m-%dT%H:%M:%SZ"))
    except (sqlite3.Error, TypeError): pass
    return summary, live


def run_mode(sym: str, mode: str, sym_cfg: Dict[str, Any], mode_cfg: Dict[str, Any],
             frames: Dict[str, pd.DataFrame], eur: Optional[pd.DataFrame],
             db: SignalDatabase, auditor: ForensicAuditor, events: List[Dict[str, str]],
             fresh: List[Dict[str, Any]], validate_only: bool = False) -> Optional[Dict[str, Any]]:
    p_tf, c_tf, m_tf = mode_cfg["primary_tf"], mode_cfg["context_tf"], mode_cfg["macro_tf"]
    required = [p_tf, c_tf] + ([m_tf] if m_tf else [])
    for tf in required:
        if tf not in frames:
            auditor.log("CYCLE", sym, mode, tf, "SKIP", f"TF_MISSING({tf})")
            return None

    ts = float(sym_cfg["tick_size"])
    for tf in required:
        _cache_raw(db, sym, tf, frames[tf])

    p_df = compute_indicators(frames[p_tf], ts)
    c_df = compute_indicators(frames[c_tf], ts)
    m_df = compute_indicators(frames[m_tf], ts) if m_tf else None

    max_bars = int(GLOBAL_CONFIG["max_bt_bars"])
    bt = p_df.tail(max_bars).reset_index(drop=True) if len(p_df) > max_bars else p_df
    pre_bias = (
        _precompute_bias_array(bt, c_df, p_tf, c_tf, "ema21"),
        _precompute_bias_array(bt, m_df, p_tf, m_tf, "ema21") if (m_df is not None and m_tf) else None,
        _precompute_bias_array(bt, eur, p_tf, "H4", "ema20"),
    )

    strategy_summaries: Dict[str, Dict[str, Any]] = {}
    strategy_params: Dict[str, Dict[str, Any]] = {}
    healthy_strategies: List[str] = []

    for strat in ["TREND", "RANGE", "BREAKOUT"]:
        val, live = load_or_validate(sym, mode, strat, bt, c_df, m_df, eur,
                                     sym_cfg, mode_cfg, db, auditor, pre_bias=pre_bias)
        strategy_summaries[strat] = val
        strategy_params[strat] = val.get("params", dict(STRATEGIES_CONFIG[strat]["default"]))
        if live is not None: fresh.append(live)
        if val.get("healthy", False): healthy_strategies.append(strat)

    if validate_only:
        auditor.log("VALIDATE_ONLY", sym, mode, p_tf, "DONE", f"healthy={healthy_strategies}")
        return None

    if GLOBAL_CONFIG["enforce_oos_gate"] is False:
        healthy_strategies = ["TREND", "RANGE", "BREAKOUT"]
        auditor.log("GATE", sym, mode, p_tf, "BYPASS", "enforce_oos_gate=False")
    elif not healthy_strategies:
        auditor.log("GATE", sym, mode, p_tf, "BLOCK_ALL", "0/3 strategies healthy",
                    {"strategies": {k: v.get("gate_reason", "") for k, v in strategy_summaries.items()}})
        return None
    else:
        auditor.log("GATE", sym, mode, p_tf, "OK", f"{len(healthy_strategies)}/3 healthy: {healthy_strategies}")

    try: idx = get_closed_idx(p_df, p_tf)
    except Exception: return None
    if idx < 60: return None
    try: _ = p_df["timestamp"].iloc[idx].to_pydatetime()
    except (AttributeError, ValueError): return None

    sig = evaluate_portfolio(p_df, c_df, m_df, eur, idx, sym_cfg, mode_cfg, strategy_params, healthy_strategies)
    if sig["decision"] not in ("BUY", "SELL"):
        auditor.log("EVAL", sym, mode, p_tf, "NO_SIGNAL", str(sig.get("reason", "—")))
        return None

    direction = sig["direction"]
    black, black_r = check_news(sym_cfg["currencies"], events)
    if black: auditor.log("NEWS", sym, mode, p_tf, "BLOCK", black_r); return None
    if db.count_today() >= GLOBAL_CONFIG["max_daily_signals_total"]:
        auditor.log("DAILY", sym, mode, p_tf, "BLOCK", "MAX_DAILY"); return None
    ok_sym, xmode_r = db.check_symbol_conflict(sym, direction, int(GLOBAL_CONFIG["symbol_conflict_minutes"]))
    if not ok_sym: auditor.log("XMODE", sym, mode, p_tf, "BLOCK", xmode_r); return None

    strat_name = sig["strategy"]
    ok, cd = db.check_cooldown(sym, mode, strat_name, direction,
                               int(mode_cfg["cooldown_minutes"]), int(mode_cfg["anti_flip_flop_minutes"]))
    if not ok: auditor.log("COOLDOWN", sym, mode, p_tf, "BLOCK", cd); return None

    sig["symbol"], sig["mode"] = sym, mode
    sig["timestamp_utc"] = utc_now().strftime("%Y-%m-%dT%H:%M:%SZ")
    sig["oos_pf"] = float(strategy_summaries.get(strat_name, {}).get("oos", {}).get("profit_factor", 0.0))

    try: db.record(sig)
    except sqlite3.Error as exc:
        auditor.log("DB", sym, mode, p_tf, "ERROR", str(exc)[:100]); return None

    auditor.log("SIGNAL_EMITTED", sym, mode, p_tf, "SENT", f"{strat_name}:{direction} @ {sig['entry']}",
                {"strategy": strat_name, "confirmed_by": sig.get("confirmed_by", []),
                 "entry": sig["entry"], "sl": sig["sl"], "lot": sig["lot"],
                 "risk_pct": sig["risk_pct"], "regime": sig["regime"]})
    try:
        text = fmt_signal(sig, int(sym_cfg["digits"]))
        tg_send(text); dc_send(text)
    except Exception as exc: logger.exception("notify: %s", exc)
    return sig


def _needed_tfs() -> List[str]:
    s = set()
    for cfg in MODE_CONFIG.values():
        s.add(cfg["primary_tf"]); s.add(cfg["context_tf"])
        if cfg["macro_tf"]: s.add(cfg["macro_tf"])
    return sorted(s)


def run_cycle(db: SignalDatabase, auditor: ForensicAuditor, validate_only: bool = False) -> None:
    start = time.time()
    logger.info("=== CYCLE START === (version=%s, validate_only=%s)", STRATEGY_LOGIC_VERSION, validate_only)
    events = fetch_news(db, auditor)
    try: poll_tg(db, auditor)
    except Exception as exc: logger.exception("poll: %s", exc)

    eur: Optional[pd.DataFrame] = None
    try:
        eur = fetch_eur(db, auditor)
        if eur is not None and not eur.empty:
            c_i = get_closed_idx(eur, "H4")
            logger.info("EURUSD closed H4 bias: %s", _bias_from_row(eur.iloc[c_i], "ema20") if c_i >= 30 else "RANGE")
    except Exception as exc: logger.warning("EUR: %s", exc)

    fresh: List[Dict[str, Any]] = []
    for sym, cfg in SYMBOLS_CONFIG.items():
        open_m, r = is_market_open(cfg["market_type"])
        if not open_m and not validate_only:
            auditor.log("MARKET", sym, "ALL", "ALL", "CLOSED", r); continue
        try:
            frames, sources = fetch_tfs(db, sym, _needed_tfs(), cfg, open_m, auditor)
        except Exception as exc:
            logger.exception("fetch %s: %s", sym, exc); continue
        if not frames:
            auditor.log("DATA", sym, "ALL", "ALL", "NO_FRAMES", "ALL_TFS_FAILED")
            if open_m and not validate_only: _alert_outage(db, sym, "All timeframes failed to load")
            continue
        auditor.log("DATA", sym, "ALL", "ALL", "OK", f"sources={sources}",
                    {"frames": {k: len(v) for k, v in frames.items()}})
        for mode, m_cfg in MODE_CONFIG.items():
            try: run_mode(sym, mode, cfg, m_cfg, frames, eur, db, auditor, events, fresh, validate_only=validate_only)
            except Exception as exc: logger.exception("mode %s/%s: %s", sym, mode, exc)

    if fresh:
        try:
            render_chart(fresh, GLOBAL_CONFIG["chart_path"])
            logger.info("Chart: %s (%d)", GLOBAL_CONFIG["chart_path"], len(fresh))
        except Exception as exc: logger.warning("chart: %s", exc)

    try:
        if auditor.entries: db.save_audit(auditor.entries); auditor.entries.clear()
    except sqlite3.Error: pass
    logger.info("=== CYCLE END (%.1fs) ===", time.time() - start)


def main() -> None:
    ap = argparse.ArgumentParser(description="XAUUSD V7.1 Triple-Edge Portfolio Bot")
    ap.add_argument("--once", action="store_true", help="Jalankan satu siklus lalu keluar")
    ap.add_argument("--validate-only", action="store_true", help="Hanya validasi strategy (tanpa emit signal)")
    ap.add_argument("--force-revalidate", action="store_true", help="Abaikan cache validasi (paksa hitung ulang)")
    ap.add_argument("--reset-strategy-cache", action="store_true", help="Hapus cache validasi strategy di DB lalu keluar")
    args = ap.parse_args()

    logger.info("╔══════════════════════════════════════════════════════════╗")
    logger.info("║  XAUUSD V7.1 — TRIPLE-EDGE PORTFOLIO (COMBAT-HARDENED)   ║")
    logger.info("║  Trend Continuation + Range MR + Volatility Breakout    ║")
    logger.info("║  Zero Look-Ahead | Symmetric OOS | Portfolio Risk Guard ║")
    logger.info("╚══════════════════════════════════════════════════════════╝")
    logger.info("Account : %s | Balance: $%.2f | Risk/trade: %.2f%%",
                GLOBAL_CONFIG["account_type"], GLOBAL_CONFIG["account_balance_usd"], GLOBAL_CONFIG["risk_per_trade_pct"])
    logger.info("DB      : %s | Chart: %s", GLOBAL_CONFIG["db_path"], GLOBAL_CONFIG["chart_path"])
    logger.info("News    : %s | OOS gate: %s | ValidateOnly: %s",
                GLOBAL_CONFIG["enable_news_blackout"], GLOBAL_CONFIG["enforce_oos_gate"], args.validate_only)
    logger.info("Version : %s | FORCE_REVALIDATE: %s",
                STRATEGY_LOGIC_VERSION, args.force_revalidate or GLOBAL_CONFIG["force_revalidate"])

    if not os.getenv("TELEGRAM_BOT_TOKEN") and not os.getenv("DISCORD_WEBHOOK_URL"):
        logger.warning("⚠️  Tidak ada channel notifikasi — signal hanya masuk DB")

    try: db = SignalDatabase(GLOBAL_CONFIG["db_path"])
    except sqlite3.Error as exc: logger.critical("DB init failed: %s", exc); sys.exit(1)

    if args.reset_strategy_cache:
        n = db.delete_state_prefix("strat_")
        logger.info("✅ Strategy cache reset: %d keys dihapus", n)
        db.close(); return

    if args.force_revalidate:
        GLOBAL_CONFIG["force_revalidate"] = True
        n = db.delete_state_prefix("strat_")
        logger.info("🔁 Force revalidate aktif — %d cache strategy lama dihapus", n)

    auditor = ForensicAuditor()
    shutdown = {"flag": False}

    def _on_signal(signum, _frame):
        logger.info("Signal %d — shutdown graceful dimulai...", signum)
        shutdown["flag"] = True

    try:
        signal.signal(signal.SIGINT, _on_signal); signal.signal(signal.SIGTERM, _on_signal)
    except (ValueError, OSError):
        logger.warning("Signal handler tidak bisa dipasang (bukan main thread)")

    cycle_sec = int(os.getenv("CYCLE_SECONDS", "60"))
    err_backoff = int(os.getenv("ERROR_BACKOFF_SEC", "30"))
    run_once = args.once or args.validate_only or os.getenv("RUN_ONCE", "false").lower() == "true"

    try:
        while not shutdown["flag"]:
            t0 = time.time()
            try:
                run_cycle(db, auditor, validate_only=args.validate_only)
            except Exception as exc:
                logger.exception("Cycle crashed: %s", exc)
                try:
                    if auditor.entries: db.save_audit(auditor.entries); auditor.entries.clear()
                except sqlite3.Error: pass
                if run_once: return
                end_sleep = time.time() + err_backoff
                while time.time() < end_sleep and not shutdown["flag"]:
                    time.sleep(min(1.0, max(0.0, end_sleep - time.time())))
                continue

            if run_once:
                logger.info("Single-cycle selesai — keluar"); return

            elapsed = time.time() - t0
            end_sleep = time.time() + max(1.0, cycle_sec - elapsed)
            while time.time() < end_sleep and not shutdown["flag"]:
                time.sleep(min(1.0, max(0.0, end_sleep - time.time())))
    except KeyboardInterrupt:
        logger.info("KeyboardInterrupt")
    finally:
        logger.info("Flushing audit...")
        try:
            if auditor.entries: db.save_audit(auditor.entries); auditor.entries.clear()
        except sqlite3.Error: pass
        try: db.close()
        except sqlite3.Error: pass
        logger.info("Shutdown complete.")


if __name__ == "__main__":
    try: main()
    except KeyboardInterrupt: logger.info("Interrupted")
    except Exception: logger.exception("Fatal"); sys.exit(1)
