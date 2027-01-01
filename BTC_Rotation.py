#!/usr/bin/env python3
"""BTC Rotation – a local, read-only BTC/USDT spot EMA 10/20 dashboard.

Run with Python 3.9 or later. No pip packages or API keys required.
    python3 BTC_Rotation.py                   # opens the dashboard
    python3 BTC_Rotation.py --port 8792 --no-browser
    python3 BTC_Rotation.py --check           # fetch and validate one update
    python3 BTC_Rotation.py --self-test       # deterministic offline checks
    python3 BTC_Rotation.py --snapshot view.html
Use Ctrl+C to stop the local server. The web UI is embedded below.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone, timedelta
from decimal import Decimal, InvalidOperation, localcontext, ROUND_FLOOR, ROUND_CEILING
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import socket
import sys
import tempfile
import threading
import time
from urllib.error import HTTPError
from urllib.request import Request, urlopen
import webbrowser

VERSION = "1.0"
DAY = 86_400_000
D = Decimal
CENT, PRECISION = D("0.01"), D("1e-18")
MYT = timezone(timedelta(hours=8))
FEEDS = ("data-api.binance.vision", "api.binance.com")
KLINES = "/api/v3/klines?symbol=BTCUSDT&interval=1d&limit=1000"
CACHE = Path.home() / ".btc-rotation" / "btc-usdt-daily-v1.json"
HISTORY = 730
WARMUP = 220
MAX_AGE = 150


def ms():
    return int(time.time() * 1000)


def iso_day(stamp):
    return datetime.fromtimestamp(stamp / 1000, timezone.utc).date().isoformat()


def utc(stamp):
    return datetime.fromtimestamp(stamp / 1000, timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


def myt(stamp):
    return datetime.fromtimestamp(stamp / 1000, MYT).strftime("%Y-%m-%d %H:%M:%S MYT")


class BadData(ValueError):
    pass


class Throttled(Exception):
    def __init__(self, wait):
        super().__init__("Binance rate limit. Waiting before retrying.")
        self.wait = wait


def validate(raw, stamp):
    """Only accept consecutive, UTC-aligned daily klines through the open day."""
    if type(stamp) is not int or not 1_500_000_000_000 <= stamp < 8_000_000_000_000:
        raise BadData("Invalid exchange time.")
    if type(raw) is not list or not HISTORY + WARMUP + 1 <= len(raw) <= 1000:
        raise BadData("Insufficient history for two years and EMA warm-up.")
    today = stamp - stamp % DAY
    first = today - (len(raw) - 1) * DAY
    bars = []
    for i, r in enumerate(raw):
        start = first + i * DAY
        if (not isinstance(r, list) or len(r) < 7 or type(r[0]) is not int or
                type(r[6]) is not int or r[0] != start or r[6] != start + DAY - 1):
            raise BadData("Missing, duplicate, misaligned or out-of-date daily candle.")
        try:
            values = [D(str(x)) for x in r[1:5]]
            if any(not x.is_finite() or not D("0.01") <= x <= D("1000000000")
                   for x in values):
                raise BadData("Price outside the supported range.")
        except (TypeError, InvalidOperation) as exc:
            raise BadData("Malformed candle price.") from exc
        o, h, l, c = values
        if l > min(o, c) or h < max(o, c):
            raise BadData("Inconsistent candle high or low.")
        bars.append((start, o, h, l, c))
    # Monitored intraday price is isolated from every confirmed calculation.
    return bars[:-1], bars[-1][-1]


def ema(series, days):
    """Simple average seed. Iterated in chronological order, without price rounding."""
    if len(series) < days:
        raise BadData("Cannot seed the moving average.")
    avg = sum(series[:days], D(0)) / days
    out = [None] * (days - 1) + [avg]
    for close in series[days:]:
        avg += (close - avg) * 2 / (days + 1)
        out.append(avg)
    return out


def sign(diff):
    # Suppress only sub-atto-USDT noise on long flat runs.
    return 1 if diff > PRECISION else -1 if diff < -PRECISION else 0


def classify(prev, diff):
    now = sign(diff) or prev
    switch = ("BUY" if now == 1 else "SELL") if prev and prev != now else ""
    return now, switch


def next_switch(f, s, state):
    """First whole-cent close strictly across the next EMA equality point."""
    # (9*f + 2*p)/11 == (19*s + 2*p)/21
    level = (209 * s - 189 * f) / 20
    if state == 0:
        return None
    if state < 0:
        x = (level + PRECISION * 12).quantize(CENT, rounding=ROUND_FLOOR) + CENT
        return max(CENT, x)
    x = (level - PRECISION * 12).quantize(CENT, rounding=ROUND_CEILING) - CENT
    return x if x >= CENT else None


def model(raw, stamp, host):
    bars, quote = validate(raw, stamp)
    with localcontext() as ctx:
        ctx.prec = 42
        series = [x[4] for x in bars]
        fast, slow = ema(series, 10), ema(series, 20)
        state = 0
        output = []
        for i in range(19, len(bars)):
            start, o, h, l, c = bars[i]
            f, s = fast[i], slow[i]
            state, event = classify(state, f - s)
            if i >= len(bars) - HISTORY:
                output.append(dict(day=iso_day(start), at=start + DAY, o=float(o),
                                   h=float(h), l=float(l), c=float(c), fast=float(f),
                                   slow=float(s), spread=float(f - s), side=state,
                                   relation=sign(f - s), event=event))
        trigger = next_switch(fast[-1], slow[-1], state)
    return dict(version=VERSION, host=host, stamp=stamp, expires=min(stamp + MAX_AGE * 1000,
                output[-1]["at"] + DAY), quote=float(quote), next=output[-1]["at"] + DAY,
                trigger=float(trigger) if trigger is not None else None, bars=output,
                used=len(bars), warmup=len(bars)-len(output), error="")


def read_api(host, path):
    req = Request("https://" + host + path, headers={
        "User-Agent": "BTC-Rotation/" + VERSION, "Accept": "application/json",
        "Cache-Control": "no-cache"})
    try:
        with urlopen(req, timeout=9) as r:
            if r.status != 200:
                raise BadData("Unexpected market data status.")
            data = r.read(600001)
            if len(data) > 600000:
                raise BadData("Market response too large.")
            return json.loads(data)
    except HTTPError as e:
        if e.code in (429, 418):
            raw = e.headers.get("Retry-After", "")
            raise Throttled(max(60, int(raw) if raw.isdigit() else 180)) from e
        raise


def live():
    problems = []
    for host in FEEDS:
        try:
            with ThreadPoolExecutor(max_workers=2) as pool:
                clock = pool.submit(read_api, host, "/api/v3/time")
                candles = pool.submit(read_api, host, KLINES)
                info = clock.result()
                raw = candles.result()
            stamp = info.get("serverTime") if isinstance(info, dict) else None
            now = ms()
            if type(stamp) is not int or abs(stamp - now) > 90000:
                raise BadData("Clock disagreement. Check the computer clock.")
            if now // DAY != stamp // DAY or stamp % DAY < 5000:
                raise BadData("Waiting for the new UTC daily candle.")
            obj = model(raw, stamp, host)
            elapsed = max(0, ms() - now)
            if stamp + elapsed >= obj["expires"]:
                raise BadData("A new daily candle is due.")
            return obj, raw
        except Throttled:
            raise
        except (OSError, ValueError, InvalidOperation) as e:
            msg = str(e) if isinstance(e, BadData) else (
                "HTTP " + str(e.code) if isinstance(e, HTTPError) else
                "Request failed (" + type(e).__name__ + ")")
            problems.append(host + " · " + msg)
    raise BadData(" / ".join(problems))


def save_cache(data, raw):
    """Only public market data is cached. Atomic writes tolerate interrupted refreshes."""
    tmp = None
    try:
        CACHE.parent.mkdir(mode=0o700, exist_ok=True, parents=True)
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf8", dir=CACHE.parent,
                                         delete=False) as f:
            tmp = Path(f.name)
            json.dump([data["host"], data["stamp"], raw], f, allow_nan=False)
        tmp.replace(CACHE)
    except (OSError, ValueError):
        if tmp:
            try:
                tmp.unlink(missing_ok=True)
            except OSError:
                pass


def load_cache():
    try:
        if CACHE.stat().st_size < 800000:
            host, stamp, raw = json.loads(CACHE.read_text(encoding="utf8"))
            if host in FEEDS and type(stamp) is int and stamp <= ms() + 90000:
                return model(raw, stamp, host)
    except (OSError, ValueError, InvalidOperation, TypeError):
        pass
    return {}


class DataFeed:
    def __init__(self):
        self.lock = threading.Lock()
        self.data = None
        self.until = 0
        self.last_day = None
        self.limited = False

    def refresh(self):
        with self.lock:
            if (time.monotonic() >= self.until or
                    (ms() // DAY != self.last_day and not self.limited)):
                wait = 12
                self.limited = False
                try:
                    good, raw = live()
                    self.data = good
                    save_cache(good, raw)
                except Exception as e:
                    if isinstance(e, Throttled):
                        wait = e.wait
                        self.limited = True
                    msg = str(e) if isinstance(e, (BadData, Throttled)) else "Data unavailable."
                    self.data = dict(self.data or load_cache(), error=msg)
                    print("Feed paused:", msg, file=sys.stderr)
                self.until = time.monotonic() + wait
                self.last_day = ms() // DAY
            result = dict(self.data)
            if ms() >= result.get("expires", 0) and not result.get("error"):
                result["error"] = "Waiting for a fresh market update."
            result["sent"] = ms()
            return result


PAGE = r"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="theme-color" content="#090e15">
<title>P24 BITC Strategy · Binance Spot</title>
<link rel="icon" href="data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 32 32'%3E%3Crect width='32' height='32' rx='8' fill='%230e1c28'/%3E%3Cpath d='M4 24Q14 26 17 14T28 7' stroke='%234fe0c6' fill='none' stroke-width='3'/%3E%3Cpath d='M4 11Q12 6 17 16T28 22' stroke='%23f5ba53' fill='none' stroke-width='3'/%3E%3C/svg%3E">
<style>
:root{color-scheme:dark;--bg:#090e15;--panel:#101821;--inset:#0c131c;--line:#24303d;--muted:#9cabbe;--white:#eef3f8;--faint:#8191a6;--mint:#45dbb9;--green:#44dbab;--red:#ff8385;--fast:#65bbff;--slow:#f2b960;--gold:#f9a63d;--mono:"SFMono-Regular",Consolas,"Liberation Mono",monospace;--radius:15px}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--white);font:14px/1.46 -apple-system,BlinkMacSystemFont,"Segoe UI",Arial,sans-serif;font-variant-numeric:tabular-nums;-webkit-font-smoothing:antialiased}
h1,h2,h3,p{margin:0}h1,h2,h3,b,strong,button{font-weight:600}h1,.figure,.brand{letter-spacing:-.04em}h2{font-size:17px;letter-spacing:-.024em}h3{font-size:15px}strong{font-weight:650}small,.small{font-size:12px;color:var(--muted)}[hidden]{display:none!important}
button,input,select{font:inherit;color:inherit}button,select{cursor:pointer}button{border:0;background:none;padding:0;color:var(--muted);font-weight:550}button:hover{color:white}button:disabled{cursor:default;opacity:.55}button:focus-visible,a:focus-visible,select:focus-visible,canvas:focus-visible,input:focus-visible{outline:2px solid var(--mint);outline-offset:3px;border-radius:5px}a{color:var(--fast)}a:hover{color:white}
svg{vertical-align:middle;flex-shrink:0;display:inline-block}svg.ic{width:17px;height:17px;fill:none;stroke:currentColor;stroke-width:1.8;stroke-linecap:round;stroke-linejoin:round}
.wrap{width:min(1400px,94%);margin:auto}.flex,.between,.btn,.pill,.legend,.status,.brand,.asset,.metrics,.toggle,.quick,.key{display:flex;align-items:center;gap:8px}.between{justify-content:space-between}.dim{color:var(--muted)}.pos{color:var(--green)}.neg{color:var(--red)}.amber{color:var(--slow)}.blue{color:var(--fast)}.mono{font-family:var(--mono);font-variant-numeric:tabular-nums}.sub{color:var(--muted);font-size:13px}.eyebrow{font-size:11px;letter-spacing:.105em;font-weight:650;text-transform:uppercase;color:var(--muted)}
nav{border-bottom:1px solid #1d2935;background:#0c121b}.top{min-height:68px;gap:16px}.brand{font-size:20px;white-space:nowrap;font-weight:650;gap:10px}.brand svg{width:34px;height:34px}.brand span{font:500 11px var(--mono);letter-spacing:.04em;margin-left:4px;padding:4px 8px;border:1px solid var(--line);border-radius:5px;color:#b3c4d5}.quick{gap:10px}.btn{justify-content:center;color:#d5dfeb;border:1px solid #2b3847;background:#131c27;border-radius:9px;font-size:13px;padding:0 13px;min-height:35px;white-space:nowrap;transition:background .15s}.btn:hover{background:#1e2a39;border-color:#445367}.btn.square{padding:0;width:36px;flex-shrink:0}.bare{border-color:transparent;background:transparent}.status{font-size:12px;color:var(--muted);margin-right:9px;gap:8px}.light{width:7px;height:7px;border-radius:50%;background:currentColor;display:inline-block;box-shadow:0 0 0 4px color-mix(in srgb,currentColor 10%,transparent);flex-shrink:0}.status .light{color:var(--mint)}.status[data-state="offline"] .light,.status[data-state="waiting"] .light{color:var(--slow)}.status[data-state="paused"] .light{color:var(--red)}.rotating svg{animation:spin 1s linear infinite}@keyframes spin{to{transform:rotate(360deg)}}
.intro{padding:25px 1px 21px}.asset{gap:11px}.asset h1{font-weight:630;font-size:26px;white-space:nowrap}.coin{width:35px;height:35px}.intro .venue{font-size:13px;color:#9eafc3;margin-left:4px;border-left:1px solid #304050;padding-left:15px}.pill{display:inline-flex;border-radius:6px;font-weight:550;font-size:12px;gap:5px;color:#c4d2df;background:#182432;padding:4px 8px;white-space:nowrap;line-height:1.35}.clock{color:var(--muted);font-size:13px;gap:9px}.clock strong{font-weight:550;color:#dce4ed}.clock .mono{color:#c1cfdd}.bullet{color:#536478}.warning{background:#2a2117;border:1px solid #61492d;padding:13px 16px;color:#ffd798;border-radius:10px;line-height:1.5;margin-bottom:18px}.warning strong{display:block;margin-bottom:3px}.warning p{font-size:13px;overflow-wrap:anywhere}
.layout{display:grid;grid-template-columns:minmax(0,2.17fr) minmax(348px,1fr);gap:18px;align-items:stretch}.panel{min-width:0;position:relative;background:var(--panel);border:1px solid var(--line);border-radius:var(--radius);box-shadow:0 3px 10px #0000000b;overflow:hidden}
.plot{display:flex;flex-direction:column}.chartHead{padding:21px 23px 0}.figure{font-size:32px;font-weight:620;line-height:1.25;margin:3px 0}.figure small{font-size:13px;font-weight:500;letter-spacing:.02em}.quote{display:flex;gap:11px;align-items:baseline;flex-wrap:wrap}.delta{font-size:13px;font-weight:600}.chartHead .eyebrow{font-size:11px;letter-spacing:.075em}.toggle{background:#0b121b;padding:3px;border:1px solid #202c39;gap:1px;border-radius:9px}.toggle button{padding:6px 11px;min-width:38px;font-size:12px;line-height:1.34;border-radius:6px}.toggle button[aria-pressed="true"]{color:var(--white);background:#243244;box-shadow:0 1px 3px #0003}.toggle button:hover{background:#182531}.toggle button[aria-pressed="true"]:hover{background:#28384c}.plotType button{min-width:30px;padding:6px 8px}.plotType svg{width:16px;height:16px}
.legend{padding:10px 23px 0;gap:15px;flex-wrap:wrap;min-height:28px;font-size:12px;color:var(--muted)}.key{gap:6px}.key i,.metrics i,.planline i{width:15px;height:3px;background:currentColor;display:inline-block;border-radius:2px}.legend .triangle{background:transparent;width:0;height:0;border-left:5px solid transparent;border-right:5px solid transparent;border-bottom:8px solid var(--green);border-radius:1px}.legend .triangle.down{transform:rotate(180deg);border-bottom-color:var(--red)}.legend .divider{width:1px;height:12px;background:#324152}.chart{position:relative;flex:1;min-height:clamp(258px,29vh,350px);margin:5px 12px 3px}
canvas{position:absolute;inset:0;display:block;width:100%;height:100%;cursor:crosshair;touch-action:pan-y;outline:none}.tooltip{position:absolute;top:9px;min-width:170px;padding:11px 13px;pointer-events:none;font-size:12px;color:var(--muted);background:#111c29f7;border:1px solid #37485a;border-radius:9px;box-shadow:0 10px 22px #0004;z-index:2}.tooltip strong{display:block;color:var(--white);margin-bottom:7px}.tooltip .between{gap:14px}.tooltip b{color:#e1ebf3;font-family:var(--mono);font-weight:500}
.metrics{border-top:1px solid var(--line);margin:3px 22px 0;padding:17px 0 19px;gap:0}.metrics>div{flex:1;padding-left:6%;border-left:1px solid var(--line)}.metrics>div:first-child{padding:0;border:0}.metrics .key{font-size:12px;color:var(--muted);gap:8px}.metrics strong{font-size:19px;display:block;letter-spacing:-.025em;margin-top:3px}.metrics small{font-size:12px;font-weight:500;white-space:nowrap;color:inherit;letter-spacing:0}.metrics i{width:9px;height:9px;border-radius:50%}
.signal{padding:22px 23px 20px;display:flex;flex-direction:column;justify-content:space-between;gap:19px;--accent:var(--mint);background:linear-gradient(148deg,color-mix(in srgb,var(--accent) 6%,var(--panel)),var(--panel) 40%)}
.signal .badge{display:flex;align-items:center;gap:5px;color:var(--mint);font-size:12px}.badge svg{width:15px}.signalTitle{gap:13px;margin:16px 0 8px}.signalTitle h2{font-size:clamp(26px,2.25vw,35px);line-height:1.1;letter-spacing:-.041em;color:var(--accent);font-weight:650}.signalIcon{padding:10px;background:color-mix(in srgb,var(--accent) 10%,transparent);border-radius:12px;color:var(--accent);display:flex;align-items:center;justify-content:center}.signalIcon svg{width:24px;height:24px}.signal p{font-size:14px;line-height:1.56;text-wrap:pretty;color:#b9c6d5}.last{margin-top:16px;font-size:13px}.last>div{display:flex;gap:7px;align-items:center}.last .dim{font-size:12px}.switch{border-top:1px solid var(--line);padding-top:17px}.switch .eyebrow{letter-spacing:.075em}.switchPrice{font-size:25px;letter-spacing:-.04em;line-height:1.24;margin:8px 0 5px;font-weight:600}.switchPrice small{font-size:13px;letter-spacing:0;font-weight:500}.provisional{margin-top:15px;border-radius:10px;border:1px solid var(--line);background:#0c131ce0;padding:13px 14px;display:grid;gap:7px;font-size:13px}.provisional strong{font-weight:550}.provisional .between{gap:4px}.event{font-weight:600;font-size:12px;display:inline-flex;align-items:center;gap:4px;padding:4px 8px;border-radius:6px;background:color-mix(in srgb,currentColor 10%,transparent);white-space:nowrap;letter-spacing:.01em}.event .ic{width:14px;height:14px;stroke-width:2}.rule-end{font-size:12px;color:var(--muted);margin-top:1px}
.sectionHead{padding:19px 22px 14px}.sectionHead h2{font-size:17px}.link{display:inline-flex;align-items:center;gap:4px;font-size:13px;color:#b1c6dc}.link:hover{color:var(--mint)}.sectionHead button svg{width:16px}.log table,dialog table{width:100%;border-collapse:collapse;font-size:13px;text-align:left;white-space:nowrap}th{font-size:12px;color:var(--muted);font-weight:450;white-space:nowrap;padding:0 12px 9px}td{padding:10px 12px;border-top:1px solid #1e2a36;color:#ccd6e2}th:first-child,td:first-child{padding-left:22px}th:last-child,td:last-child{padding-right:22px}th.num,td.num{text-align:right}td.num{font-family:var(--mono);font-size:13px}tr:hover td{background:#14202e}.log .sectionHead{padding-bottom:16px}.log td{height:45px}.log td .event{min-width:88px}.empty{padding:22px;color:var(--muted);text-align:center}.subaction{font-weight:500;font-size:12px}.clip{overflow-x:auto}.allocation{padding:18px 22px 19px;display:flex;flex-direction:column;justify-content:space-between;gap:12px}.allocation .sectionHead{padding:0}.allocation .sectionHead .link{padding:4px 0 4px 8px}.bar{width:100%;height:12px;border-radius:5px;overflow:hidden;display:flex;gap:3px;background:#0a1017}.bar>div{background:var(--gold)}.bar>div+div{background:var(--mint);flex:1}.planline{font-size:14px;margin:13px 0 0}.planline i{width:9px;height:9px;border-radius:3px}.planline strong{font-weight:550}.core{color:var(--gold)}.tactic{color:var(--mint)}.allocation p{font-size:13px;color:var(--muted);line-height:1.52}.planNote{padding-top:13px;border-top:1px solid var(--line)}footer{font-size:12px;color:var(--faint);padding:21px 2px 28px;flex-wrap:wrap}footer svg.ic{width:14px;height:14px}
dialog{color:var(--white);background:#101923;padding:0;width:min(510px,94vw);max-height:90vh;border:1px solid #354657;border-radius:15px;box-shadow:0 22px 80px #0009;overflow:auto}dialog::backdrop{background:#03070bc9;backdrop-filter:blur(3px)}dialog[open]{display:flex;flex-direction:column}dialog .sectionHead{border-bottom:1px solid var(--line);padding:15px 20px;flex-shrink:0}dialog h2{font-size:19px}dialog .content{padding:20px 23px 24px;color:#b6c4d4;line-height:1.58;overflow-y:auto;overscroll-behavior:contain}dialog .content h3{color:#edf5ff;margin:18px 0 5px}dialog .content h3:first-child{margin-top:0}dialog .content p+p{margin-top:9px}dialog .content .btn{margin-top:14px}dialog .content .between{padding-top:15px}.primary{color:#07211c;background:var(--mint);border-color:var(--mint)}.primary:hover{background:#83ebd4;color:black}input[type=range]{accent-color:var(--mint);width:100%;margin:17px 0 0}#history{width:min(850px,95vw)}#history .sectionHead{flex-wrap:wrap}#history .clip{overflow:auto;overscroll-behavior:contain}#history th{position:sticky;top:0;background:#182430;z-index:1;padding-top:10px}#history .sub{padding:14px 21px}select{background:var(--inset);border:1px solid #304254;border-radius:8px;padding:7px;font-size:13px}textarea{width:100%;height:42vh;font:13px/1.6 var(--mono);background:var(--inset);border:1px solid var(--line);border-radius:8px;color:var(--white);padding:10px;resize:vertical}#toast{position:fixed;bottom:24px;left:50%;max-width:85vw;background:#d8fff5;color:#10261f;border-radius:9px;padding:12px 20px;transform:translateX(-50%);z-index:6;box-shadow:0 4px 20px #0005;font-weight:600}.loading{min-height:390px;display:flex;align-items:center;justify-content:center;flex-direction:column;gap:10px}.loading svg{width:26px;height:26px;color:var(--mint)}.loading p{max-width:450px;text-align:center;margin:0 20px}
@media(min-width:1510px){.wrap{width:min(1430px,91%)}.layout{grid-template-columns:minmax(0,2.05fr) minmax(400px,1fr)}.signal{padding:25px 27px}.signal p{font-size:15px}.chartHead{padding:25px 26px 0}.chart{min-height:325px}}
@media(max-width:1120px){.layout{grid-template-columns:minmax(0,1.8fr) minmax(313px,1fr);gap:14px}.wrap{width:95%}.chartHead{padding:18px 16px 0;align-items:start;gap:6px}.chartHead .figure{font-size:27px}.chartHead .quote{gap:4px 7px}.chartHead .delta{font-size:12px}.legend{padding-left:16px}.toggle button{padding:6px 8px;min-width:30px}.metrics{margin:0 16px}.metrics>div{padding-left:3%}.metrics strong{font-size:17px}.signal,.allocation{padding:18px}.signal .last{flex-wrap:wrap}.top .quick{gap:6px}.sub{font-size:12px}.log tr>*{padding-left:8px;padding-right:8px}.log tr>*:first-child{padding-left:16px}.log tr>*:last-child{padding-right:16px}.sectionHead{padding:18px 16px 14px}.chartHead .toggle{gap:0}.brand span{display:none}.clock .bullet,.clock .soft{display:none}.signal .last .event{font-size:11px}.chartHead>.flex:last-child{margin-top:6px}}
@media(max-width:930px){.chartHead{flex-wrap:wrap;align-items:center;gap:3px}.chartHead>.flex:last-child{margin-top:4px}.chartHead .quote{gap:12px}.log .optional{display:none}.quick button{padding:0 10px}.metrics strong small{display:none}.status{margin:0 5px}.chart{min-height:238px}.quick #copies span{display:none}.intro{padding:19px 0}.signal .last .event{font-size:11px}.brand{font-size:18px;gap:7px}.plotType button{min-width:32px}.status{font-size:11px}.toggle button{padding:5px 9px}.clock{font-size:12px}}
@media(max-width:795px){.wrap{width:min(95%,680px)}.layout{grid-template-columns:minmax(0,1fr);gap:13px}.signal{grid-row:1;display:grid;grid-template-columns:1fr 1fr;gap:20px;padding:18px}.switch{border:0;border-left:1px solid #2c3946;padding:0 0 0 18px}.signalTitle{margin:12px 0 7px}.signalTitle h2{font-size:25px}.signal p{font-size:13px}.signal .last{align-items:start;flex-direction:column;gap:6px}.switchPrice{font-size:22px}.provisional{padding:11px;margin-top:10px;font-size:12px}.clock{white-space:nowrap}.clock .remaining{display:none}.chart{min-height:260px}.top{min-height:58px;gap:5px}.top .btn{min-height:33px}.quick #guideBtn span{display:none}.quick #guideBtn{border:1px solid var(--line)}.status{text-align:right}.intro .venue{font-size:12px;padding-left:9px;margin:0}.asset{gap:8px}.asset h1{font-size:23px}.asset .coin{width:31px;height:31px}.sectionHead{padding:16px}.planline{margin-top:11px}.log .optional{display:table-cell}.metrics strong small{display:inline}.allocation{gap:16px}.allocation p{font-size:13px}.metrics>div{padding-left:5%}footer{justify-content:center!important;text-align:center}.chartHead>.flex:last-child{margin-top:0}.chartHead .figure{font-size:27px}.figure small{font-size:12px}}
@media(max-width:630px){.wrap{width:calc(100% - 26px)}.top{flex-wrap:wrap;position:relative;padding:12px 0 34px}.quick .status{position:absolute;bottom:9px;left:4px}.brand svg{width:29px;height:29px}.brand{font-size:18px}.quick button{padding:0 9px}.quick .btn.square{width:34px}.quick #copies span,.quick #guideBtn span{display:inline}.btn{font-size:12px;gap:5px}.btn svg.ic{width:16px;height:16px}.intro{flex-wrap:wrap;padding:15px 1px 13px;gap:8px}.intro .venue{font-size:12px}.clock{font-size:11px;flex-wrap:wrap;gap:6px}.clock .remaining{display:inline;margin-left:3px}.clock svg{display:none}.clock .mono{font-size:11px}.signal{display:flex;gap:16px}.signal .last{align-items:center;flex-direction:row;gap:4px;flex-wrap:wrap;margin-top:11px}.signal .signalIcon{padding:7px}.signalTitle h2{font-size:26px}.switch{padding:14px 0 0;border:0;border-top:1px solid var(--line)}.switchPrice{font-size:22px;margin:5px 0}.provisional{display:flex;justify-content:space-between;padding:10px 12px;flex-wrap:wrap;gap:5px 12px}.provisional .between{display:grid;gap:1px}.provisional .between:last-child{text-align:right}.chartHead{align-items:flex-start;flex-direction:column;gap:10px}.chartHead>.flex:last-child{width:100%;justify-content:space-between}.toggle button{padding:6px 10px}.plotType button{padding:6px 8px}.chart{min-height:225px;margin:4px 6px 0}.legend{gap:10px;font-size:11px;padding-right:0}.legend .key{gap:4px}.legend .divider{display:none}.metrics{padding:13px 0 15px;margin:0 12px}.metrics>div{padding-left:3.5%}.metrics strong{font-size:15px}.metrics strong small{display:none}.metrics .key{font-size:11px;gap:5px}.metrics .key i{width:7px;height:7px}.log .optional,.log .tinyHide{display:none}.log td,.log th,.log td.num{font-size:12px}.log td .event{min-width:auto;font-size:11px;padding:4px 6px}.log tr>*{padding:9px 4px}.log tr>*:first-child{padding-left:12px}.log tr>*:last-child{padding-right:12px}.sectionHead h2{font-size:16px}.sectionHead .link{font-size:12px}.log .sectionHead{padding:15px 13px 11px}.figure{margin:0}.tooltip{min-width:147px;padding:8px 10px;font-size:11px}.tooltip .between{gap:8px}.allocation{gap:14px}#history .sectionHead{padding:12px}.signal p{line-height:1.42}.log td{height:41px}.rule-end{margin:0}.panel{border-radius:13px}footer{font-size:11px}}
@media(max-width:445px){.quick #guideBtn span{display:none}.quick #copies span{display:none}.brand{font-size:17px}.brand svg{width:28px;height:28px}.signal{padding:16px}.clock .remaining{font-size:10px}.log td .event svg{display:none}.toggle button{min-width:0;padding:6px 8px}.chartHead{padding:15px 12px 0}.legend{padding-left:12px}}
@media(max-width:365px){.wrap{width:calc(100% - 16px)}.metrics strong{font-size:13px}.toggle button{padding:6px}.intro .venue{font-size:11px}.signal{padding:13px}.log td,.log td.num{font-size:11px}.legend{gap:7px}.provisional{padding:8px;gap:5px}.provisional .between{font-size:11px}.clock .remaining{display:none}}
.spark{margin-top:17px;color:var(--muted);font-size:12px}.spark svg{display:block;height:39px;width:100%;margin-top:7px}.spark strong{font-weight:500;color:#cbd8e6}
@media(max-width:1120px){.spark svg{height:32px}.spark{margin-top:14px}.signal p{font-size:13px}.signal{gap:15px}.quote{flex-wrap:nowrap}.chartHead .quote{flex-wrap:wrap}}
@media(max-width:795px){.spark{display:none}}
.intro{display:grid;grid-template-columns:1fr auto;gap:6px 20px}
.prices{grid-column:2;grid-row:1/3;display:grid;grid-template-columns:1fr 1fr;gap:clamp(20px,4vw,64px)}
.prices>div{border-left:1px solid var(--line);padding-left:clamp(16px,2vw,32px)}
.prices .figure{white-space:nowrap;font-size:clamp(24px,2.3vw,34px)}
.prices .eyebrow{letter-spacing:.065em}
.prices .delta{font-size:12px}
#spotLabel{color:var(--mint)}
.prices .note{color:var(--muted);font-weight:400}
@media(max-width:930px){
 .intro{grid-template-columns:1fr;gap:9px}
 .prices{grid-column:1;grid-row:auto;gap:10px;margin-top:5px}
 .prices>div:first-child{border:0;padding:0}
 .prices .figure{font-size:clamp(20px,5.5vw,28px)}
 .prices .figure small{font-size:11px}
 .prices .eyebrow{font-size:10px}
 .prices>div{padding-left:12px}
 .prices .delta{font-size:11px}
}
@media(max-width:365px){
 .prices .figure{font-size:18px}
 .prices .figure small{font-size:10px}
 .prices>div{padding-left:7px}
}
@media(prefers-reduced-motion:reduce){*{animation:none!important;transition:none!important}}
</style>
</head>
<body>
<nav>
<div class="wrap between top">
  <div class="brand">
   <svg viewBox="0 0 36 36" aria-hidden="true"><rect x=".7" y=".7" width="34.6" height="34.6" rx="10" fill="#122736" stroke="#294355"/><g fill="none" stroke-width="3.1" stroke-linecap="round"><path d="M7 12 Q14 9 18 18 T29 24" stroke="#ffbe5e"/><path d="M7 26 Q14 26 18 17 T29 9" stroke="#48e2be"/></g></svg>
   P24 BITC Strategy <span>EMA 10 / 20</span>
  </div>
  <div class="quick">
    <div class="status" id="status" data-state="waiting" role="status"><i class="light"></i><span id="stamp">Checking Binance…</span></div>
    <button id="guideBtn" class="btn bare" title="Strategy rules" aria-label="Strategy rules" data-i="book"><span>Rules</span></button>
    <button id="copies" class="btn" title="Copy data summary" aria-label="Copy data summary" data-i="copy" disabled><span>Copy data</span></button>
    <button id="refresh" class="btn square" title="Refresh Binance data" aria-label="Refresh Binance data" data-i="refresh"></button>
  </div>
</div>
</nav>
<main class="wrap">
  <div class="between intro">
    <div class="asset"><svg class="coin" viewBox="0 0 36 36" aria-hidden="true"><circle cx="18" cy="18" r="18" fill="#f79c22"/><g transform="rotate(13 18 18)"><path fill="white" fill-rule="evenodd" d="M10 9h10c8 0 8 7 4 8 6 1 5 10-4 10H10l.6-3h2V12H10zM17 12v4h2c4.3 0 4.3-4 0-4zM17 19v5h2c5.8 0 5.8-5 0-5z"/><path stroke="white" stroke-width="2" d="M16 6v4m4-4v4m-4 16v4m4-4v4"/></g></svg>
      <h1>BTC/USDT</h1><span class="pill">1D</span><span class="venue">Binance Spot</span>
    </div>
    <div id="clock" class="flex clock" data-i="clock"><span id="closedAt">Daily close at 08:00 MYT</span><span class="bullet" hidden>·</span><span id="remaining" class="remaining"></span></div>
    <div class="prices" id="prices" hidden>
      <div>
        <div class="eyebrow" id="spotLabel">Current BTC price</div>
        <h2 class="figure"><span id="spotPrice">—</span> <small id="spotUnit">USDT</small></h2>
        <div class="delta"><span id="spotChange"></span> <span class="note" id="spotNote"></span></div>
      </div>
      <div>
        <div class="eyebrow">Last daily close</div>
        <h2 class="figure"><span id="close">—</span> <small>USDT</small></h2>
        <div class="delta"><span id="daily"></span> <span class="note">vs prior close</span></div>
      </div>
    </div>
  </div>
  <div id="warning" class="warning" role="alert" hidden><strong id="warnTitle"></strong><p id="issue"></p></div>
  <div id="loading" class="panel loading"><span class="rotating" id="loaderIcon" data-i="refresh"></span><h2 id="loaderTitle">Verifying daily candles</h2><p class="dim" id="loaderText">Checking exchange time and the last completed BTC/USDT session.</p></div>
  <div class="layout" id="board" hidden>
    <section class="panel plot">
      <div class="between chartHead">
        <div>
          <h2>Daily chart</h2>
          <div class="sub" id="closeLabel"></div>
        </div>
        <div class="flex">
          <div class="toggle" id="ranges" role="group" aria-label="Chart range">
            <button data-n="30" aria-pressed="false">30D</button><button data-n="90" aria-pressed="true">90D</button><button data-n="180" aria-pressed="false">6M</button><button data-n="365" aria-pressed="false">1Y</button><button data-n="730" aria-pressed="false">2Y</button>
          </div>
          <div class="toggle plotType" id="styles" role="group" aria-label="Chart type"><button aria-label="Candlesticks" title="Candlesticks" data-style="candle" aria-pressed="true" data-i="candle"></button><button aria-label="Closing price line" title="Closing price line" data-style="line" aria-pressed="false" data-i="chart"></button></div>
        </div>
      </div>
      <div class="legend"><span class="key"><i class="blue"></i>EMA 10</span><span class="key"><i class="amber"></i>EMA 20</span><span class="divider"></span><span class="key"><i class="triangle"></i>Buy</span><span class="key"><i class="triangle down"></i>Sell</span><span class="divider"></span><span>UTC candles</span></div>
      <div class="chart">
        <canvas tabindex="0" id="priceChart" role="img" aria-label="Daily BTC/USDT candlestick chart with EMA overlays. Use the left and right arrows to inspect candles."></canvas>
        <div class="tooltip" id="tooltip" role="status" hidden></div>
      </div>
      <div class="metrics">
        <div><div class="key"><i class="blue"></i>EMA 10</div><strong id="fast"></strong></div>
        <div><div class="key"><i class="amber"></i>EMA 20</div><strong id="slow"></strong></div>
        <div><div class="key">EMA spread</div><strong id="spread"></strong></div>
      </div>
    </section>
    <section id="signal" class="panel signal">
      <div>
        <div class="between"><h2 id="resultLabel">Daily signal</h2><div class="badge" id="badge"></div></div>
        <div class="signalTitle flex"><span class="signalIcon" id="signalIcon"></span><h2 id="action" aria-live="polite"></h2></div>
        <p id="message"></p>
        <div class="between last"><div class="dim">Last crossover</div><div id="lastSwitch"></div></div>
        <div class="spark"><div class="between"><span>EMA spread · 30 days</span><strong id="direction"></strong></div><svg id="minichart" role="img" aria-label="EMA 10 minus EMA 20 over the last 30 closes" viewBox="0 0 300 40" preserveAspectRatio="none"></svg></div>
      </div>
      <div class="switch">
        <div class="between"><h3 class="eyebrow" id="nextHeading">Next crossover</h3><div id="nextEvent"></div></div>
        <div class="switchPrice" id="trigger"></div>
        <div class="sub" id="thresholdDesc"></div>
        <div class="provisional">
          <div class="between"><span class="dim" id="quoteLabel">Spot price</span><strong id="quote"></strong></div>
          <div class="between"><span class="dim" id="gapLabel">Gap to trigger</span><strong id="gap"></strong></div>
        </div>
      </div>
    </section>
    <section class="panel log">
      <div class="sectionHead between"><h2>Recent crossovers</h2><button id="viewAll" class="link">View history <span data-i="right"></span></button></div>
      <div class="clip"><table><thead><tr><th>Confirmed <span class="tinyHide">(MYT)</span></th><th>Signal</th><th class="num">Close <span class="tinyHide">(USDT)</span></th><th class="num optional">Spread</th><th class="num tinyHide">Duration</th></tr></thead><tbody id="recent"></tbody></table></div>
    </section>
    <section class="panel allocation">
      <div class="sectionHead between"><h2>Allocation plan</h2><button class="link" id="edit" data-i="sliders">Edit</button></div>
      <div>
        <div class="bar" aria-hidden="true"><div id="corebar" style="width:60%"></div><div></div></div>
        <div class="between planline"><span class="flex"><i class="core"></i>Core BTC</span><strong id="core"></strong></div>
        <div class="between planline"><span class="flex"><i class="tactic"></i><span id="target">Tactical</span></span><strong id="tactical"></strong></div>
      </div>
      <p class="planNote" id="planNote"></p>
    </section>
  </div>
  <footer class="between"><span class="flex" data-i="lock">Read only · No account connected · No order placement</span><span id="source">Binance Spot · BTC/USDT · UTC daily candles</span></footer>
</main>
<dialog id="guide" aria-labelledby="rulesTitle">
  <div class="sectionHead between"><h2 id="rulesTitle">Strategy &amp; data</h2><button class="btn square bare" data-close data-i="x" aria-label="Close"></button></div>
  <div class="content">
    <h3>BTC/USDT spot adaptation</h3>
    <p>Compare the 10-day and 20-day exponential moving averages of Binance BTC/USDT closes. This is an independent adaptation of Bitwise’s published idea. The ETF uses futures and Treasuries. Its exact timing and returns can differ.</p>
    <h3>One decision per daily close</h3>
    <p><b class="pos">Buy BTC</b> when EMA 10 crosses from below to above EMA 20. The tactical target changes from USDT to BTC.</p>
    <p><b class="neg">Sell BTC</b> when EMA 10 crosses from above to below EMA 20. Only the tactical BTC already owned is in scope. The new target is USDT.</p>
    <p>Between crossovers the target stays unchanged. Equality carries the last side forward. A HOLD describes the model’s target. It cannot tell whether you filled an earlier limit order. The core stays in BTC throughout.</p>
    <h3>Reading the next crossover</h3>
    <p>The threshold is the nearest qualifying close at one-cent precision. It comes from solving for the next close where both EMAs would be equal. A touch during the day is provisional. The threshold updates after the next close. The required move is relative to the latest sampled spot price.</p>
    <p>The spot reading comes from the still-open candle. Even if it crosses the threshold, only a completed daily candle can change the signal. A price crossing a single average does not qualify.</p>
    <h3>Timing &amp; calculations</h3>
    <p>A daily candle closes at 00:00 UTC the following day, or 08:00 in Malaysia and Singapore. Chart dates identify the UTC session. The log dates identify the following morning in MYT.</p>
    <p>Each EMA starts with the mean of its first 10 or 20 closes. Each update adds 2 ÷ (period + 1) times the difference between the new close and the previous EMA. Spread equals EMA 10 minus EMA 20. The percentage uses EMA 20 as the denominator. The 30-day spread bars are green above zero and red below. Narrowing or widening refers to the absolute gap versus the previous close. Calculations precede display rounding.</p>
    <p id="health" class="dim"></p>
    <h3>Limits</h3>
    <p>Fast reversals can cause losses and delayed signals. This monitor shows historical closes and model targets. It provides no fill prices, return forecasts, crash protection or order routing. USDT carries its own risks. No short selling or leverage.</p>
    <p><a target="_blank" rel="noopener noreferrer" href="https://bitwiseinvestments.com/newsroom/bitwise-debuts-momentum-based-trendwise-strategies-in-three-crypto-futures-etfs">Bitwise’s strategy description ↗</a> &nbsp; <a href="https://developers.binance.com/docs/binance-spot-api-docs/rest-api/market-data-endpoints" target="_blank" rel="noopener noreferrer">Binance data ↗</a></p>
  </div>
</dialog>
<dialog id="allocation" aria-labelledby="planTitle">
  <div class="sectionHead between"><h2 id="planTitle">Edit allocation plan</h2><button class="btn square bare" data-close data-i="x" aria-label="Close"></button></div>
  <div class="content">
    <p>The core portion stays in BTC. Only the tactical portion follows the crossover. These percentages describe your plan and do not rebalance any holdings.</p>
    <div class="between"><label for="weight">Tactical share</label><b class="pos" id="weightVal">40%</b></div>
    <input type="range" min="20" max="40" step="1" id="weight" value="40">
    <div class="between" style="padding-top:0"><small>20%</small><small>40%</small></div>
    <div class="between"><span>Core BTC</span><b class="core" id="coreVal">60%</b></div>
    <div class="between"><button id="defaults" class="btn bare">Reset to 60 / 40</button><button id="apply" class="btn primary">Apply plan</button></div>
    <p style="margin-top:12px" class="small">This preference stays in your browser when local storage is available.</p>
  </div>
</dialog>
<dialog id="history" aria-labelledby="historyTitle">
  <div class="sectionHead between"><h2 id="historyTitle">Crossover history</h2><div class="flex">
    <select id="filter" aria-label="Filter history"><option value="">All signals</option><option value="BUY">Buy BTC</option><option value="SELL">Sell BTC</option></select>
    <button class="btn" id="download" data-i="download" title="Download filtered history">CSV</button><button class="btn square bare" data-close data-i="x" aria-label="Close"></button>
  </div></div>
  <p class="sub" id="logCount"></p>
  <div class="clip"><table><thead><tr><th>Confirmed (MYT)</th><th>Signal</th><th class="num">UTC candle</th><th class="num">Close</th><th class="num">EMA 10</th><th class="num">EMA 20</th><th class="num">Duration</th></tr></thead><tbody id="records"></tbody></table></div>
  <p class="sub">All confirmations occur at 08:00 MYT. Duration runs until the next crossover or the most recent confirmed close. Prices in USDT. Signals do not represent fills.</p>
</dialog>
<dialog id="manual" aria-labelledby="copyTitle"><div class="sectionHead between"><h2 id="copyTitle">Copy data</h2><button class="btn square bare" data-close data-i="x" aria-label="Close"></button></div><div class="content"><p>Use your device’s Copy command on the selected text.</p><br><textarea id="copyText" readonly aria-label="Dashboard data"></textarea></div></dialog>
<div id="toast" hidden role="status"></div>
<script>
'use strict';
const snapshot=/*STATIC_PAYLOAD*/null;
const $=id=>document.getElementById(id), set=(id,x)=>{$(id).textContent=x}, today=86400000;
const icons={
 book:'<path d="M12 6C9 4 6 4 2 5v14c4-1 7-1 10 1 3-2 6-2 10-1V5c-4-1-7-1-10 1v14"/>',
 copy:'<rect x="8" y="8" width="12" height="13" rx="2"/><path d="M16 5V4a1 1 0 0 0-1-1H5a2 2 0 0 0-2 2v10a1 1 0 0 0 1 1h1"/>',
 refresh:'<path d="M20 10a8 8 0 0 0-14-4L3 9m0-6v6h6M4 14a8 8 0 0 0 14 4l3-3m0 6v-6h-6"/>',
 clock:'<circle cx="12" cy="12" r="9"/><path d="M12 7v5l3 2"/>',
 candle:'<path d="M6 3v4m0 9v5m12-18v7m0 8v3"/><rect x="3" y="7" width="6" height="9" rx="1"/><rect x="15" y="10" width="6" height="8" rx="1"/>',
 chart:'<path d="M3 3v18h18M6 15l4-6 4 3 7-8"/>',
 right:'<path d="M9 5l7 7-7 7"/>',
 sliders:'<path d="M3 7h6m4 0h8M3 17h10m4 0h4"/><circle cx="11" cy="7" r="2"/><circle cx="15" cy="17" r="2"/>',
 lock:'<rect x="5" y="10" width="14" height="11" rx="2"/><path d="M8 10V7a4 4 0 0 1 8 0v3M12 14v3"/>',
 x:'<path d="M6 6l12 12M6 18L18 6"/>',
 download:'<path d="M12 3v12m-5-5 5 5 5-5M4 15v5h16v-5"/>',
 tick:'<circle cx="12" cy="12" r="9"/><path d="M8 12l3 3 5-6"/>',
 shield:'<path d="M12 2C9 4 6 5 4 5v6c0 5 4 9 8 11 4-2 8-6 8-11V5c-2 0-5-1-8-3z"/><path d="m8.5 11.5 2.5 2.5 4.5-5"/>',
 up:'<path d="M5 18 18 5M6 5h12v12"/>',
 down:'<path d="M5 6 18 19M6 19h12V7"/>',
 pause:'<circle cx="12" cy="12" r="9"/><path d="M9 9v6m6-6v6"/>'
};
const ico=k=>'<svg class="ic" viewBox="0 0 24 24" aria-hidden="true">'+icons[k]+'</svg>';
document.querySelectorAll('[data-i]').forEach(n=>n.insertAdjacentHTML('afterbegin',ico(n.dataset.i)));
const fmt=new Intl.NumberFormat('en-US',{minimumFractionDigits:2,maximumFractionDigits:2});
const num=n=>fmt.format(n), sign=n=>n<0?'−':n>0?'+':'', signed=n=>sign(n)+num(Math.abs(n)), percent=n=>signed(n)+'%';
const dateFmt=new Intl.DateTimeFormat('en-GB',{day:'2-digit',month:'short',year:'numeric',timeZone:'UTC'});
const shortFmt=new Intl.DateTimeFormat('en-GB',{day:'numeric',month:'short',timeZone:'UTC'});
const md=d=>dateFmt.format(d), short=d=>shortFmt.format(d);
const hms=t=>new Date(t+28800000).toISOString().slice(11,19);
const when=t=>md(t+28800000)+' '+hms(t)+' MYT';
const whenBoth=t=>md(t)+' '+new Date(t).toISOString().slice(11,19)+' UTC / '+when(t);
const pill=action=>action?'<span class="event '+(action==='BUY'?'pos':'neg')+'">'+ico(action==='BUY'?'up':'down')+(action==='BUY'?'Buy':'Sell')+' BTC</span>':'';
let data=null, tip=-1, days=90, style='candle', events=[], active=[], pending=false, suspend='', clockOffset=0, tickHandle, noteTimer;
let weight=40;
try{const v=Number(localStorage.getItem('p24-bitc-tactical-v1'));if(Number.isInteger(v)&&v>=20&&v<=40)weight=v}catch(e){}
function flash(text){set('toast',text);$('toast').hidden=false;clearTimeout(noteTimer);noteTimer=setTimeout(()=>$('toast').hidden=true,2500)}
const most=()=>data.bars[data.bars.length-1];
const target=x=>x.side===1?'BTC':x.side===-1?'USDT':'Pending';
function signalLabel(x){if(suspend)return 'Signal paused';if(!x.side)return 'Await crossover';return x.event?(x.event==='SELL'?'Sell BTC':'Buy BTC'):'Hold '+target(x)}
function triggerText(x){if(!data.trigger||!x.side)return 'No positive threshold';return (x.side>0?'≤ ':'≥ ')+num(data.trigger)+' USDT'}
function plan(){
 const x=most();const ok=!suspend&&x.side;
 set('core',(100-weight)+'%');$('corebar').style.width=(100-weight)+'%';set('tactical',weight+'%');
 set('target','Tactical'+(ok?' · '+target(x):' · Paused'));
 set('planNote',ok?'Only the tactical share follows the crossover. The core stays in BTC. Limit orders only.':'Targets are paused. Your allocation settings remain unchanged.');
}
function showHistory(){
 active=events.filter(x=>!$('filter').value||x.event===$('filter').value);
 set('logCount',active.length+' signals · '+md(data.bars[0].at-today)+' – '+md(most().at-today)+' UTC'+(suspend?' · Historical data only':snapshot?' · Snapshot':''));
 $('download').disabled=!active.length;
 $('records').innerHTML=active.map(x=>'<tr><td>'+md(x.at)+'</td><td>'+pill(x.event)+'</td><td class="num">'+x.day+'</td><td class="num">'+num(x.c)+'</td><td class="num">'+num(x.fast)+'</td><td class="num">'+num(x.slow)+'</td><td class="num">'+lengthText(x)+'</td></tr>').join('')||'<tr><td colspan="7" class="empty">No crossovers in this period</td></tr>';
}
const lengthText=x=>x.length+'d'+(x.latest?' · active':'');
function log(){
 const marks=data.bars.filter(b=>b.event);
 events=marks.map((x,i)=>({...x,latest:i===marks.length-1,length:((marks[i+1]||most()).at-x.at)/today})).reverse();
 $('recent').innerHTML=events.slice(0,4).map(x=>'<tr><td>'+md(x.at)+'</td><td>'+pill(x.event)+'</td><td class="num">'+num(x.c)+'</td><td class="num optional '+(x.spread>=0?'pos':'neg')+'">'+signed(x.spread)+'</td><td class="num tinyHide">'+lengthText(x)+'</td></tr>').join('')||'<tr><td colspan="5" class="empty">No crossover in the past 730 days</td></tr>';
 showHistory();
}
function download(){
 const rows=[['confirmation_myt','utc_candle','signal','close_usdt','ema_10','ema_20','spread_usdt','days_to_next_or_last_close','status','as_of_myt'],...active.map(x=>[new Date(x.at).toISOString().slice(0,10)+' 08:00',x.day,x.event+'_BTC',x.c.toFixed(2),x.fast.toFixed(8),x.slow.toFixed(8),x.spread.toFixed(8),x.length,x.latest?'ongoing_at_cutoff':'ended',when(data.stamp)])];
 const url=URL.createObjectURL(new Blob([rows.map(r=>r.join(',')).join('\r\n')+'\r\n'],{type:'text/csv;charset=utf-8'}));const a=document.createElement('a');a.href=url;a.download='BTCUSDT-crossovers-'+most().day+'.csv';document.body.append(a);a.click();a.remove();setTimeout(()=>URL.revokeObjectURL(url),3000);
}
function copySummary(){
 checkAge();const x=most(),prev=data.bars[data.bars.length-2],last=events[0];
 const lines=['P24 BITC STRATEGY  |  BTC/USDT spot  |  EMA 10 / 20',
   (suspend?'PAUSED · historical only · '+suspend:snapshot?'OFFLINE SNAPSHOT':'EXCHANGE CHECKED')+' · '+whenBoth(data.stamp),
   'Source · Binance Spot · '+data.host+' · 1d UTC',
   'Completed candle · '+x.day+' UTC · Confirmed '+md(x.at)+' 00:00 UTC / 08:00 MYT',
   'Close '+num(x.c)+' USDT · Daily change '+percent((x.c/prev.c-1)*100),
   'EMA10 '+x.fast.toFixed(6)+' · EMA20 '+x.slow.toFixed(6)+' · Spread '+signed(x.spread)+' USDT',
   'Model · '+signalLabel(x)+(suspend?'':' · New crossover '+(x.event||'NONE')),
   'Last crossover · '+(last?last.event+' BTC · '+md(last.at)+' 00:00 UTC / 08:00 MYT':'None in the past 730 days')];
 if(!suspend&&x.side){
   lines.push('Plan · '+(100-weight)+'% core BTC · '+weight+'% tactical '+target(x),
   'Next switch requires a close '+triggerText(x)+' · '+md(data.next)+' 00:00 UTC / 08:00 MYT',
   'Unconfirmed spot at sample · '+num(data.quote)+' USDT');
 }
 lines.push('Read only. Limit orders only. Model signals are not executed orders.');
 return lines.join('\n')
}
async function copy(){const text=copySummary();try{await navigator.clipboard.writeText(text);flash('Data copied')}catch(e){$('copyText').value=text;$('manual').showModal();$('copyText').focus();$('copyText').select()}}
function spreadHistory(){
 const history=data.bars.slice(-30).map(x=>x.spread);
 const hi=Math.max(0,...history),lo=Math.min(0,...history),scale=37/Math.max(hi-lo,.00001),zero=1.5+hi*scale;
 const last=history[29], prior=history[28];
 set('direction',last*prior<0?'Crossed':Math.abs(last)<Math.abs(prior)?'Narrowing':Math.abs(last)>Math.abs(prior)?'Widening':'Unchanged');
 const desc='Negative bars show EMA 10 below EMA 20. The latest change compares two daily closes.';
 let g='<title>'+desc+'</title><path d="M0 '+zero+'H300" stroke="#748297" stroke-width=".8"/>';
 history.forEach((v,i)=>{
  const y=v>=0?zero-Math.max(v*scale,1):zero;
  const fill=v<0?'#f07a81':'#40d1ad';
  if(v)g+='<rect x="'+(i*10+.5)+'" width="8" y="'+y+'" height="'+Math.max(1,Math.abs(v)*scale)+'" rx="1.5" fill="'+fill+'" opacity="'+(i===29?1:.65)+'"><title>'+short(data.bars[data.bars.length-30+i].at-today)+' UTC · '+signed(v)+' USDT</title></rect>';
 });
 $('minichart').innerHTML=g
}
function render(){
 const have=!!data?.bars?.length, stopped=!!suspend;
 $('prices').hidden=!have;
 $('board').hidden=!have; $('loading').hidden=have; $('warning').hidden=!stopped;$('copies').disabled=!have;
 $('status').dataset.state=stopped?'paused':snapshot?'offline':'ok';
 if(stopped){
    set('warnTitle',have?'Signal paused · Historical data only':'Signal paused · No verified candles');
    set('issue',suspend+(have?' Last sample '+when(data.stamp)+'.':'')+' Retrying automatically.');
    set('stamp','Feed paused'); set('remaining','');$('clock').querySelector('.bullet').hidden=true; set('health','Live checks are paused. '+suspend);
 }
 if(!have){
    set('closedAt','Daily close at 08:00 MYT');$('loaderIcon').classList.remove('rotating');$('loaderIcon').innerHTML=ico('pause');
    set('loaderTitle','Waiting for Binance');set('loaderText','Check your connection and system clock. You can also use the refresh button to retry.');return
 }
 const x=most(), prev=data.bars[data.bars.length-2], ch=(x.c/prev.c-1)*100;
 if(!stopped)set('stamp',snapshot?'Snapshot · '+when(data.stamp):'Updated '+hms(data.stamp)+' MYT');
 $('closedAt').innerHTML=(stopped?'Last record ':snapshot?'Snapshot close ':'Confirmed ')+'<strong>'+md(x.at)+' · 08:00 MYT</strong>';
 set('closeLabel','Closed candles through '+short(x.at-today)+' UTC');
 set('close',num(x.c));set('daily',percent(ch));$('daily').className=ch>0?'pos':ch<0?'neg':'dim';
 const live=!stopped&&!snapshot, change=(data.quote/x.c-1)*100;
 set('spotLabel',live?'Current BTC price':'BTC spot price');
 set('spotPrice',live?num(data.quote):'—');$('spotUnit').hidden=!live;
 set('spotChange',live?percent(change):'');
 $('spotChange').className=change>0?'pos':change<0?'neg':'dim';
 set('spotNote',live?'since last close':stopped?'Feed paused':'Offline snapshot');
 set('fast',num(x.fast));set('slow',num(x.slow));$('spread').className=x.relation>0?'pos':x.relation<0?'neg':'dim';
 $('spread').innerHTML=signed(x.spread)+' <small>('+percent(x.spread/x.slow*100)+')</small>';
 log();plan();spreadHistory();const last=events[0];
 $('badge').innerHTML=ico(stopped?'pause':snapshot?'clock':'tick')+(stopped?'Paused':snapshot?'Snapshot':'Confirmed');
 $('badge').style.color=stopped?'var(--red)':snapshot?'var(--slow)':'var(--mint)';
 const accent=stopped?'var(--slow)':x.event==='SELL'?'var(--red)':x.side>0?'var(--green)':'#78c9ff';
 $('signal').style.setProperty('--accent',accent);set('resultLabel',snapshot?'Historical signal':'Daily signal');
 $('signalIcon').innerHTML=ico(stopped?'pause':x.event?(x.event==='BUY'?'up':'down'):x.side<0?'shield':'tick');
 set('action',signalLabel(x));
 let msg='No new cross. EMA 10 stays '+(x.side===1?'above':'below')+' EMA 20.';
 if(!x.relation)msg=x.side?'EMAs are equal. The previous target is unchanged.':'Waiting for a direction. No crossover has been confirmed.';
 if(x.event)msg='EMA 10 crossed '+(x.side===1?'above':'below')+' EMA 20 at the last close. Only the tactical share changes.';
 if(stopped)msg='Waiting for verified Binance data. No current signal is available.';
 set('message',msg);
 $('lastSwitch').innerHTML=last?pill(last.event)+'<span class="dim">'+md(last.at)+'</span>':'<span class="dim">None in range</span>';
 set('nextHeading',stopped?'Next check':'Next crossover');
 $('nextEvent').innerHTML=!stopped&&x.side&&data.trigger?pill(x.side>0?'SELL':'BUY'):'';
 if(stopped||!x.side||!data.trigger){
   set('trigger',stopped?'Awaiting data':'No threshold');set('thresholdDesc',stopped?'Cached chart and log remain available.':'No qualifying positive closing price for this switch.');
 }else{
   $('trigger').innerHTML=(x.side<0?'≥ ':'≤ ')+num(data.trigger)+' <small>USDT</small>';
   set('thresholdDesc','Required close · '+md(data.next)+' at 08:00 MYT');
 }
 const gap=(data.trigger/data.quote-1)*100, pendingCross=!!data.trigger&&(x.side<0?gap<=0:gap>=0);
 set('quoteLabel',stopped?'Feed':'Spot · unconfirmed');set('quote',stopped?'Offline':num(data.quote)+' USDT');
 set('gapLabel',stopped?'Signal':pendingCross?'If closed now':'Move to trigger');
 set('gap',stopped?'Paused':!data.trigger?'—':pendingCross?'Cross pending':percent(gap));
 $('gap').className=pendingCross&&!stopped?'amber':'';
 set('source','Binance Spot · '+data.used+' closed days · '+data.host);
 set('health',(stopped?'Historical data. ':snapshot?'Frozen snapshot. ':'Refreshes approximately every 60 seconds while visible. ')+data.host+' · '+data.used+' consecutive closed candles, including '+data.warmup+' warm-up days. Last sample '+when(data.stamp)+'.');
 if(snapshot||stopped){set('remaining','');$('clock').querySelector('.bullet').hidden=true}
 else{$('clock').querySelector('.bullet').hidden=false;countdown()}
 tip=-1;$('tooltip').hidden=true;draw()
}
function countdown(){
 if(!data?.bars||snapshot||suspend)return;
 const secs=Math.max(0,Math.ceil((data.next-Date.now()-clockOffset)/1000));
 const t=[Math.floor(secs/3600),Math.floor(secs%3600/60),secs%60].map(n=>String(n).padStart(2,'0')).join(':');
 $('remaining').innerHTML='Next in <span class="mono">'+t+'</span>'
}
function checkAge(){
 if(!snapshot&&!suspend&&data?.bars){
  const now=Date.now()+clockOffset;
  if(now>=data.expires||now<data.stamp-90000){
    suspend=now>=data.next?'New daily close due. Waiting for Binance confirmation.':'Last exchange check has expired.';
    render()
  }
 }
}
function schedule(){
 clearTimeout(tickHandle);if(snapshot)return;
 const delay=data?.next-(Date.now()+clockOffset);
 const untilClose=delay>0?delay+6500:60000;
 tickHandle=setTimeout(()=>{if(document.hidden)schedule();else refresh()},Math.max(1000,Math.min(suspend?30000:60000,untilClose)))
}
async function refresh(){
 if(pending||snapshot)return;
 pending=true;$('refresh').disabled=true;$('refresh').classList.add('rotating');
 const aes=new AbortController(),timeout=setTimeout(()=>aes.abort(),26000);
 try{
   const r=await fetch('/api/market',{cache:'no-store',signal:aes.signal});
   if(!r.ok)throw new Error('Local server returned '+r.status);
   const m=await r.json();
   if(!Number.isFinite(m.sent)||(!m.error&&!m.bars?.length))throw new Error('Invalid response');
   clockOffset=m.sent-Date.now();suspend=m.error||'';
   if(m.bars?.length)data=m;
   if(!suspend&&m.sent>=m.expires)suspend='Exchange sample has expired.';
 }catch(e){suspend='Cannot reach the Python dashboard. Check that the local program is running.'}
 finally{clearTimeout(timeout);pending=false;$('refresh').disabled=false;$('refresh').classList.remove('rotating');render();schedule()}
}
function setRange(k){
 days=k;tip=-1;
 document.querySelectorAll('[data-n]').forEach(b=>b.setAttribute('aria-pressed',+b.dataset.n===days));
 draw()
}
const canvas=$('priceChart'),ctx=canvas.getContext('2d');
let geom=null;
function draw(){
 if(!data?.bars)return;
 const w=canvas.clientWidth,h=canvas.clientHeight;if(w<60||h<60)return;
 const dpr=Math.min(3,window.devicePixelRatio||1);
 canvas.width=Math.round(w*dpr);canvas.height=Math.round(h*dpr);ctx.scale(dpr,dpr);
 const dataSet=data.bars.slice(-days),compact=w<470;
 const left=compact?6:11,right=w-(compact?63:81),top=16,bottom=h-27;
 const n=dataSet.length,dx=(right-left)/n;
 const min=Math.min(...dataSet.map(b=>Math.min(style==='candle'?b.l:b.c,b.fast,b.slow)));
 const max=Math.max(...dataSet.map(b=>Math.max(style==='candle'?b.h:b.c,b.fast,b.slow)));
 const margin=Math.max((max-min)*.095,max*.0001);
 const low=min-margin,high=max+margin;
 const X=i=>left+(i+.5)*dx, Y=v=>bottom-(v-low)/(high-low)*(bottom-top);
 geom={left,dx,n};
 const line=(x1,y1,x2,y2,color,width=1)=>{ctx.beginPath();ctx.moveTo(x1,y1);ctx.lineTo(x2,y2);ctx.lineWidth=width;ctx.strokeStyle=color;ctx.stroke()};
 const font=(size,bold=false)=>ctx.font=(bold?'600 ':'')+size+'px -apple-system,BlinkMacSystemFont,"Segoe UI",Arial,sans-serif';
 const text=(label,x,y,color,align='left')=>{ctx.textAlign=align;ctx.textBaseline='middle';ctx.fillStyle=color;ctx.fillText(label,x,y)};
 const round=v=>v.toLocaleString('en-US',{maximumFractionDigits:0});
 const priceY=Y(most().c);
 const rawStep=(high-low)/(compact?4.5:5),base=Math.pow(10,Math.floor(Math.log10(rawStep)));
 const step=[1,1.5,2,2.5,3,4,5,6,8,10].map(v=>v*base).reduce((a,b)=>Math.abs(a-rawStep)<Math.abs(b-rawStep)?a:b);
 font(compact?10:11);
 for(let k=Math.ceil(low/step);k<=Math.floor(high/step);k++){
  const y=Math.round(Y(k*step))+.5;
  line(left,y,right,y,'#22303c',.8);
  if(Math.abs(priceY-y)>17)text(step>=1?round(step*k):num(step*k),right+9,y,'#8799ae')
 }
 const count=Math.min(8,Math.max(3,Math.floor((right-left)/88)));
 for(let k=0;k<count;k++){
  const i=Math.round((n-1)*k/(count-1)),x=X(i),d=dataSet[i].at-today;
  const caption=days>180?new Date(d).toLocaleDateString('en-US',{month:'short',year:'2-digit',timeZone:'UTC'}):short(d);
  if(k&&k<count-1)line(Math.round(x)+.5,top,Math.round(x)+.5,bottom,'#1c2936',.75);
  text(caption,x,h-11,'#91a1b4',k===0?'left':k===count-1?'right':'center')
 }
 function path(key,color,stroke,fill){
  ctx.beginPath();dataSet.forEach((b,i)=>{if(i)ctx.lineTo(X(i),Y(b[key]));else ctx.moveTo(X(i),Y(b[key]))});
  ctx.lineWidth=stroke;ctx.strokeStyle=color;ctx.lineJoin='round';ctx.stroke();
  if(fill){ctx.lineTo(X(n-1),bottom);ctx.lineTo(X(0),bottom);ctx.closePath();const g=ctx.createLinearGradient(0,top,0,bottom);g.addColorStop(0,'#95b5df35');g.addColorStop(1,'#95b5df00');ctx.fillStyle=g;ctx.fill()}
 }
 if(style==='candle'){
  const bw=Math.max(.8,Math.min(17,dx*.66));
  dataSet.forEach((b,i)=>{
   const x=X(i),col=b.c>=b.o?'#36c5a7':'#ef737b';
   line(x,Y(b.h),x,Y(b.l),col,dx<2?.75:1.1);
   ctx.fillStyle=col;ctx.fillRect(x-bw/2,Y(Math.max(b.o,b.c)),bw,Math.max(1,Math.abs(Y(b.c)-Y(b.o))))
  })
 }else path('c','#bfd1e4',1.6,true);
 path('slow','#f2b960',compact?1.7:2.05,false);path('fast','#65bbff',compact?1.7:2.05,false);
 ctx.setLineDash([3,4]);line(left,priceY,right,priceY,'#7792a7',.9);ctx.setLineDash([]);
 const tagw=compact?61:78;ctx.fillStyle='#273a4d';
 ctx.beginPath();if(ctx.roundRect)ctx.roundRect(right+2,priceY-10,tagw,20,4);else ctx.rect(right+2,priceY-10,tagw,20);ctx.fill();font(compact?10:11,true);
 text(compact?round(most().c):num(most().c),right+2+tagw/2,priceY,'#ecf5fd','center');
 dataSet.forEach((b,i)=>{
  if(!b.event)return;
  const buy=b.event==='BUY',dir=buy?1:-1,x=X(i),r=n>240?4.6:6;
  const y=(style==='candle'?Y(buy?b.l:b.h):Y(b.c))+dir*6;
  ctx.beginPath();ctx.moveTo(x,y);ctx.lineTo(x-r,y+dir*r*1.72);ctx.lineTo(x+r,y+dir*r*1.72);ctx.closePath();
  ctx.fillStyle=buy?'#45e8b8':'#ff8589';ctx.strokeStyle='#0b131d';ctx.lineWidth=2.3;ctx.stroke();ctx.fill()
 });
 const t=$('tooltip');
 if(tip<0||tip>=n){t.hidden=true;return}
 const b=dataSet[tip],x=X(tip),y=Y(b.c);
 ctx.setLineDash([3,3]);line(x,top-7,x,bottom+2,'#8597aa');line(left,y,right,y,'#8597aa');ctx.setLineDash([]);
 ctx.beginPath();ctx.arc(x,y,4.2,0,Math.PI*2);ctx.fillStyle='#e9f5ff';ctx.fill();ctx.lineWidth=2;ctx.strokeStyle='#223f5f';ctx.stroke();
 t.innerHTML='<strong>'+md(b.at-today)+' UTC</strong>'+[['Open',b.o],['High',b.h],['Low',b.l],['Close',b.c],['EMA 10',b.fast],['EMA 20',b.slow]].map(([label,v])=>'<div class="between"><span>'+label+'</span><b>'+num(v)+'</b></div>').join('')+(b.event?'<div style="margin-top:6px">'+pill(b.event)+'</div>':'');
 t.hidden=false;t.style.left=Math.max(0,Math.min(w-t.offsetWidth,x<w*.5?x+14:x-t.offsetWidth-14))+'px'
}
function hover(e){
 if(!geom)return;
 const j=Math.floor((e.clientX-canvas.getBoundingClientRect().left-geom.left)/geom.dx);
 const next=Math.max(0,Math.min(geom.n-1,j));
 if(tip!==next){tip=next;draw()}
}
canvas.addEventListener('pointermove',hover);canvas.addEventListener('pointerdown',hover);
canvas.addEventListener('pointerleave',e=>{if(e.pointerType!=='touch'){tip=-1;draw()}});
canvas.addEventListener('blur',()=>{tip=-1;draw()});
canvas.addEventListener('keydown',e=>{
 if(!geom)return;
 if(e.key==='Escape')tip=-1;
 else if(e.key==='ArrowLeft')tip=tip<0?geom.n-1:Math.max(0,tip-1);
 else if(e.key==='ArrowRight')tip=tip<0?geom.n-1:Math.min(geom.n-1,tip+1);
 else return;
 e.preventDefault();draw()
});
new ResizeObserver(draw).observe(canvas);
document.querySelectorAll('[data-n]').forEach(b=>b.onclick=()=>setRange(+b.dataset.n));
document.querySelectorAll('[data-style]').forEach(b=>b.onclick=()=>{
 style=b.dataset.style;tip=-1;
 document.querySelectorAll('[data-style]').forEach(el=>el.setAttribute('aria-pressed',el===b));
 draw()
});
function previewWeight(){set('weightVal',$('weight').value+'%');set('coreVal',(100-$('weight').value)+'%')}
$('weight').oninput=previewWeight;
$('edit').onclick=()=>{$('weight').value=weight;previewWeight();$('allocation').showModal()};
$('defaults').onclick=()=>{$('weight').value=40;previewWeight()};
$('apply').onclick=()=>{weight=+$('weight').value;try{localStorage.setItem('p24-bitc-tactical-v1',String(weight))}catch(e){}plan();$('allocation').close();flash('Allocation plan updated')};
$('filter').onchange=showHistory;$('download').onclick=download;
$('viewAll').onclick=()=>{showHistory();$('history').showModal();$('history').querySelector('.clip').scrollTop=0};
$('guideBtn').onclick=()=>$('guide').showModal();
document.querySelectorAll('[data-close]').forEach(b=>b.onclick=()=>b.closest('dialog').close());
document.querySelectorAll('dialog').forEach(d=>d.addEventListener('click',e=>{
 const r=d.getBoundingClientRect();if(e.target===d&&(e.clientX<r.left||e.clientX>r.right||e.clientY<r.top||e.clientY>r.bottom))d.close()
}));
$('copies').onclick=copy;$('refresh').onclick=refresh;
if(snapshot){
 data=snapshot;$('refresh').hidden=true;document.title='Snapshot · P24 BITC Strategy';render();
}else{
 refresh();setInterval(()=>{checkAge();countdown()},1000);
 document.addEventListener('visibilitychange',()=>{if(!document.hidden){checkAge();refresh()}});
 window.addEventListener('pageshow',e=>{if(e.persisted){checkAge();refresh()}})
}
</script>
</body>
</html>
"""


def render(data=None):
    payload = json.dumps(data, separators=(",", ":"), allow_nan=False).replace("<", r"\u003c")
    return PAGE.replace("/*STATIC_PAYLOAD*/null", payload, 1)


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        if self.headers.get("Host", "") not in self.server.allowed:
            self.send_error(403)
            return
        path = self.path.split("?", 1)[0]
        if path == "/":
            body = self.server.page
            kind = "text/html"
        elif path == "/api/market":
            body = json.dumps(self.server.feed.refresh(), separators=(",", ":"),
                              allow_nan=False).encode("utf-8")
            kind = "application/json"
        else:
            self.send_error(404)
            return
        try:
            self.send_response(200)
            self.send_header("Content-Type", kind + "; charset=utf-8")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("X-Frame-Options", "DENY")
            self.send_header("Referrer-Policy", "no-referrer")
            self.send_header("Content-Security-Policy", "default-src 'none'; style-src 'unsafe-inline'; "
                             "script-src 'unsafe-inline'; img-src data:; connect-src 'self'; "
                             "object-src 'none'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        except (ConnectionError, socket.timeout):
            return


class LocalHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = False

    def server_bind(self):
        if hasattr(socket, "SO_EXCLUSIVEADDRUSE"):
            self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        super().server_bind()


def serve(port, launch):
    try:
        s = LocalHTTPServer(("127.0.0.1", port), Handler)
    except OSError:
        if port != 8791:
            raise
        s = LocalHTTPServer(("127.0.0.1", 0), Handler)
    with s:
        port = s.server_address[1]
        s.allowed = {"127.0.0.1:" + str(port), "localhost:" + str(port)}
        s.feed = DataFeed()
        s.page = render().encode("utf-8")
        url = "http://127.0.0.1:%d/" % port
        print("BTC Rotation  |  %s\nKeep this window open. Press Ctrl+C to stop." % url, flush=True)
        if launch:
            def show():
                try:
                    webbrowser.open(url)
                except Exception:
                    pass
            threading.Thread(target=show, daemon=True).start()
        try:
            s.serve_forever()
        except KeyboardInterrupt:
            print("\nDashboard stopped.")


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--port", type=int, default=8791, help="Local port, default 8791")
    p.add_argument("--no-browser", action="store_true", help="Print the URL without opening it")
    mode = p.add_mutually_exclusive_group()
    mode.add_argument("--check", action="store_true", help="Verify the Binance feed and exit")
    mode.add_argument("--self-test", action="store_true", help="Run offline checks and exit")
    mode.add_argument("--snapshot", type=Path, help="Export an interactive offline .html snapshot")
    a = p.parse_args()
    if a.self_test:
        return self_test()
    if not 0 <= a.port <= 65535:
        p.error("Invalid local port")
    try:
        if a.check or a.snapshot:
            data, _ = live()
            bar = data["bars"][-1]
            print("Checked", utc(data["stamp"]), "/", myt(data["stamp"]), data["host"], "closed candles", data["used"])
            print("Last UTC day:", bar["day"], "close", bar["c"], "EMA 10", round(bar["fast"], 4),
                  "EMA 20", round(bar["slow"], 4), "new event", bar["event"] or "none")
            if a.snapshot:
                if a.snapshot.suffix.lower() != ".html":
                    p.error("Snapshot filename must end in .html")
                with a.snapshot.open("x", encoding="utf-8") as f:
                    f.write(render(data))
                print("Saved", a.snapshot)
        else:
            serve(a.port, not a.no_browser)
    except (OSError, BadData, Throttled) as e:
        print("Unable to continue:", e, file=sys.stderr)
        return 1
    return 0


def self_test():
    import unittest
    from unittest.mock import patch

    class Checks(unittest.TestCase):
        def setUp(self):
            self.today = DAY * 20400
            self.stamp = self.today + 43210000
            self.raw = []
            for k in range(1000):
                t = self.today - (999 - k) * DAY
                self.raw.append([t, "100", "100", "100", "100", "1", t + DAY - 1])

        def result(self):
            return model(self.raw, self.stamp, FEEDS[0])

        def price(self, index, value):
            self.raw[index][1:5] = [str(value)] * 4

        def test_ema_seed_and_update(self):
            self.assertEqual(ema([D(x) for x in (1, 2, 3, 5)], 3),
                             [None, None, D(2), D("3.5")])

        def test_open_candle_is_never_a_signal(self):
            before = self.result()
            self.price(-1, 800000)
            after = self.result()
            self.assertNotEqual(before["quote"], after["quote"])
            self.assertEqual(before["bars"], after["bars"])
            self.assertEqual(after["bars"][-1]["at"], self.today)
            self.assertEqual(len(after["bars"]), HISTORY)
            self.assertIn("08:00:00 MYT", myt(self.today))
            self.assertEqual(after["next"], self.today + DAY)

        def test_buy_then_hold(self):
            self.price(-4, 80)
            self.price(-3, 130)
            self.price(-2, 135)
            bars = self.result()["bars"]
            self.assertEqual([x["event"] for x in bars[-3:]], ["", "BUY", ""])
            self.assertEqual(bars[-1]["side"], 1)

        def test_sell_then_hold(self):
            self.price(-4, 130)
            self.price(-3, 50)
            self.price(-2, 45)
            bars = self.result()["bars"]
            self.assertEqual([x["event"] for x in bars[-3:]], ["", "SELL", ""])
            self.assertEqual(bars[-1]["side"], -1)

        def test_tie_retains_direction(self):
            self.assertEqual(classify(-1, D(0)), (-1, ""))
            self.assertEqual(classify(1, D(0)), (1, ""))
            self.assertEqual(classify(0, D(0)), (0, ""))
            self.assertEqual(classify(0, D(3)), (1, ""))
            self.assertEqual(classify(-1, D("0.0001")), (1, "BUY"))
            self.assertIsNone(self.result()["trigger"])

        def test_threshold_on_exact_cent(self):
            self.assertEqual(next_switch(D(100), D(100), 1), D("99.99"))
            self.assertEqual(next_switch(D(100), D(100), -1), D("100.01"))
            self.assertIsNone(next_switch(D(200), D(100), 1))

        def test_threshold_is_first_crossing_cent(self):
            for f, s in [(D("48602.50687248"), D("48857.80944538")),
                         (D("58500.08342"), D("55210.96755")),
                         (D("102"), D("101")), (D("101"), D("102"))]:
                side = sign(f - s)
                p = next_switch(f, s, side)
                def crossed(close):
                    fn = f + (close - f) * 2 / 11
                    sn = s + (close - s) * 2 / 21
                    return classify(side, fn - sn)[0] != side
                self.assertTrue(crossed(p))
                self.assertFalse(crossed(p + side * CENT))

        def test_latest_day_must_be_present(self):
            self.raw.pop()
            self.assertRaises(BadData, self.result)

        def test_gap_and_duplicate_rejected(self):
            row = self.raw.pop(600)
            self.assertRaises(BadData, self.result)
            self.raw.insert(600, self.raw[599])
            self.assertRaises(BadData, self.result)
            self.raw[600] = row
            self.raw[-2][6] -= 1
            self.assertRaises(BadData, self.result)

        def test_bad_prices_rejected(self):
            for v in ["0", "-1", "NaN", "Infinity", "oops", "101", "99"]:
                self.raw[-2][4] = v
                self.assertRaises(BadData, self.result)

        def test_insufficient_warmup(self):
            self.raw = self.raw[-800:]
            self.assertRaises(BadData, self.result)

        def test_signal_expires_at_rollover(self):
            self.stamp = self.today + DAY - 300
            self.assertEqual(self.result()["expires"], self.today + DAY)

        def test_failed_refresh_is_flagged(self):
            f = DataFeed()
            f.data = self.result()
            with patch(__name__ + ".live", side_effect=BadData("Offline")), \
                    patch.object(sys, "stderr"):
                data = f.refresh()
                self.assertTrue(data["error"])
                self.assertEqual(data["bars"], self.result()["bars"])

        def test_stale_server_time(self):
            with patch(__name__ + ".read_api", return_value={"serverTime": self.stamp}), \
                    patch(__name__ + ".ms", return_value=self.stamp + 999000):
                self.assertRaises(BadData, live)

        def test_cache_round_trip(self):
            with tempfile.TemporaryDirectory() as folder, \
                    patch(__name__ + ".CACHE", Path(folder) / "cache.json"), \
                    patch(__name__ + ".ms", return_value=self.stamp):
                data = self.result()
                save_cache(data, self.raw)
                self.assertEqual(load_cache(), data)
                CACHE.write_text("corrupt", encoding="utf-8")
                self.assertEqual(load_cache(), {})

        def test_no_trade_routes(self):
            self.assertIn("const snapshot=null", render())
            self.assertNotIn("const snapshot=null", render(self.result()))
            self.assertNotIn("/api/v3/order", PAGE)

        def test_exclusive_bind_rejects_duplicate_port(self):
            self.assertIs(LocalHTTPServer.allow_reuse_address, False)
            with LocalHTTPServer(("127.0.0.1", 0), Handler) as first:
                bound_port = first.server_address[1]
                with self.assertRaises(OSError):
                    LocalHTTPServer(("127.0.0.1", bound_port), Handler)

    suite = unittest.defaultTestLoader.loadTestsFromTestCase(Checks)
    return 0 if unittest.TextTestRunner(verbosity=2).run(suite).wasSuccessful() else 1


if __name__ == "__main__":
    sys.exit(main())
