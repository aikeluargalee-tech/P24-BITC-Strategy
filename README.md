# P24 BITC Strategy

Live, read-only **BTC/USDT** daily spot trend dashboard implementing the 10/20-day EMA rotation strategy (an independent spot adaptation of Bitwise's BITC Trendwise rule).

## Live Dashboard

Open the GitHub Pages site for this repository to view the live dashboard directly in your browser:

- **Direct Binance Spot public market data** (`data-api.binance.vision`, with automatic fallback to `api.binance.com`).
- **Completed UTC daily closes only** (`00:00 UTC` / `08:00 MYT`) for all EMA 10, EMA 20, spread, and crossover signals. Open intraday price is isolated as a provisional quote.
- **High-precision EMA & crossover math** matching `BTC_Rotation.py` (`EMA 10` vs `EMA 20`, simple-average seed, next-close switch threshold $P^* = (209S - 189F) / 20$ rounded to the first qualifying whole cent).
- **Zero API keys, zero exchange login, zero order execution** — completely read-only and client-side.
- **Auto-refresh** every 60 seconds while visible, with live countdown to the next daily close, interactive candlestick/line chart, tactical allocation planner, signal history modal, and CSV/summary export.

## Local Python Companion

To run the original local Python 3.9+ dashboard or deterministic offline checks:

```bash
python3 BTC_Rotation.py --self-test
python3 BTC_Rotation.py
```
