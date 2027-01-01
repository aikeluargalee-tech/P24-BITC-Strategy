# P24 BITC Strategy

Live, read-only **BTC/USDT** daily spot trend dashboard implementing the 10/20-day EMA rotation strategy (an independent spot adaptation of Bitwise's BITC Trendwise rule).

> **2027 Status: Paper-Test / Daily Trend Indicator Only.** Historical replay showed completed rotations lost BTC before the still-open October 2026 sale and beat buy-and-hold in only 42 of 84 rolling 1-year windows. Keep any future tactical allocation inside a single shared `20%–40%` rotation cap (`60%–80%` untouched core BTC floor).

## Live Dashboard

Open the GitHub Pages site for this repository (`https://aikeluargalee-tech.github.io/P24-BITC-Strategy/`) to view the live dashboard directly in your browser:

- **Direct Binance Spot public market data** (`data-api.binance.vision`, with automatic fallback to `api.binance.com`).
- **Rate-limit backoff**: on HTTP `429`/`418`, honors Binance's `Retry-After` header (minimum `60s`, default `180s`) and aborts the fallback host loop to protect against IP bans.
- **Completed UTC daily closes only** (`00:00 UTC` / `08:00 SGT` / `08:00 MYT`) for all EMA 10, EMA 20, spread, and crossover signals. Open intraday price is isolated as a provisional quote.
- **High-precision EMA & crossover math** matching `BTC_Rotation.py` (`EMA 10` vs `EMA 20`, simple-average seed, next-close switch threshold $P^* = (209S - 189F) / 20$ rounded to the first qualifying whole cent).
- **Zero API keys, zero exchange login, zero order execution** — completely read-only and client-side, enforced with a strict Content Security Policy.
- **Auto-refresh** every 60 seconds while visible, with live countdown to the next daily close, interactive candlestick/line chart, tactical allocation planner, signal history modal, and CSV/summary export (copied summaries include both `UTC` and `MYT` / `UTC+8` timestamps).

## Daily Check Prompt

See [`DAILY_CHECK_PROMPT.md`](DAILY_CHECK_PROMPT.md) for the reusable daily check prompt (includes the 2027 paper-test default, shared `20%–40%` rotation cap reminder, `CAT-3 USDT` peg check, and `UTC` + `SGT`/`MYT` formatting).

## Local Python Companion

To run the local Python 3.9+ dashboard (synced with the GitHub Pages UI) or deterministic offline checks:

```bash
python3 BTC_Rotation.py --self-test
python3 BTC_Rotation.py --check
python3 BTC_Rotation.py
```

The local server binds strictly exclusively (`allow_reuse_address = False` and `SO_EXCLUSIVEADDRUSE` on Windows) to `127.0.0.1:8791` by default, falling back to an OS-assigned free port if `8791` is already occupied. Pass `--port <PORT>` to pick a specific free port explicitly.
