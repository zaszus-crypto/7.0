# XAUUSD V8.2 — Triple-Edge Portfolio Signal Bot

Bot sinyal trading **XAUUSD (Gold)** berbasis Python yang berjalan otomatis di **GitHub Actions** (tanpa server/VPS) dan mengirim sinyal ke **Telegram** & **Discord**.

## Arsitektur

Tiga strategi portofolio yang dievaluasi bersamaan, hanya satu sinyal terbaik yang dipancarkan per bar:

| Strategi | Kondisi pasar | Logika inti |
|---|---|---|
| **TREND** (A) | Regime TREND | Struktur EMA50/EMA20 + DI + slope, entry saat pullback & rejection |
| **RANGE** (B) | Regime RANGE | Exkursi Bollinger/Z-score + wick rejection + RSI |
| **BREAKOUT** (C) | Setelah squeeze | Box prior 10 bar + ekspansi harga (volume sintetis tidak dipercaya) |

Fitur kelembagaan:
- **OOS gate**: parameter dioptimasi di in-sample, wajib lolos out-of-sample (PF ≥ 1.20, E ≥ 0.04R, ≥ 20 trade) + 3 fold sehat; strategi tidak sehat otomatis diblokir.
- **Killzone DST-aware** (waktu New York): London KZ, NY AM, sesi PM.
- **Kalibrasi harga live** via Swissquote BBO (fallback cache 30 menit, tag UNCALIBRATED).
- **Blackout berita** high-impact USD (Faireconomy/ForexFactory) ±30/45 menit.
- **Simulasi realistis**: spread + slippage per sisi, partial TP 3 tingkat, breakeven & runner trail.
- **Risk management**: risk/trade 1.5%, cap risiko aktual 3%, cap margin 40%, max 6 sinyal/hari, cooldown & anti flip-flop per strategi.
- **Forensic audit** SQLite + grafik equity backtest.

## Menjalankan

Otomatis: cron `2,17,32,47 * * * 0-5` UTC (Minggu–Jumat, setelah candle M15 close).

Manual (`workflow_dispatch` di tab Actions → *XAUUSD V8.2 Triple-Edge Bot*):
- `normal` — satu siklus normal
- `validate_only` — backtest + validasi tanpa emit sinyal
- `force_revalidate` — hitung ulang parameter (abaikan cache)
- `reset_cache` — hapus cache strategi
- `self_test` — uji offline

Lokal:
```bash
pip install requests pandas numpy matplotlib
python bot.py --once          # satu siklus
python bot.py --self-test     # uji sintetis offline
python bot.py --validate-only
```

## Perintah Telegram

| Perintah | Fungsi |
|---|---|
| `/check`, `/status` | Status portofolio, hasil validasi, sinyal terakhir |
| `/chart` | Grafik equity backtest |
| `/eq 123.45` | Set equity riil → lot otomatis mengikuti min(equity, saldo konfig) |
| `/reset` | Reset cache validasi strategi |
| `/help` | Daftar perintah |

## Konfigurasi (repo Variables / Secrets)

Secrets: `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID`, `DISCORD_WEBHOOK_URL`, `ACCOUNT_BALANCE_USD`.

Variables penting (default aman bila kosong):

| Variable | Default | Arti |
|---|---|---|
| `ACCOUNT_TYPE` | `CENT` | Jenis akun (skala tick value) |
| `RISK_PER_TRADE_PCT` | `1.5` | Target risiko per trade (% equity) |
| `MAX_ACTUAL_RISK_PCT` | `3.0` | Cap risiko aktual |
| `MAX_MARGIN_USAGE_PCT` | `40.0` | Cap margin |
| `MAX_DAILY_SIGNALS_TOTAL` | `6` | Batas sinyal per hari |
| `SPREAD_PTS_XAUUSD` | `42` | Asumsi spread (points, 1 pt = $0.01) |
| `ALLOW_MIN_LOT_BREACH` | `true` | Lot minimum tetap dipakai bila lantai lot broker > target risiko |
| `ENFORCE_OOS_GATE` | `true` | Wajib lolos validasi OOS sebelum sinyal |
| `ENABLE_NEWS_BLACKOUT` | `true` | Blackout berita high-impact |

## Versi

- **V8.2** (2026-12-16): killzone DST-aware (ET), `ALLOW_MIN_LOT_BREACH`, parser env anti-crash, cache berita 24 jam, workflow legacy V5.2.2 dinonaktifkan, CI diperbaiki (compile + self-test otomatis).
- **V8.1** (2026-12-08): basis BBO ketat, spike winsorize, OOS gate diperketat, runner trail setelah TP2.
- File `xauusd_v7.py` adalah basis lama V5.2.2 (jadwal nonaktif, bisa dipakai manual).

> ⚠️ Sinyal ini alat bantu keputusan, bukan jaminan profit. Selalu verifikasi di platform broker sebelum eksekusi.
