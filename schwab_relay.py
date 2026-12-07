#!/usr/bin/env python3
"""
Depthline stock helper
======================
Streams Charles Schwab Level 2 books (NASDAQ_BOOK / NYSE_BOOK) and Level 1
quotes to the Depthline page (orderflow.html) on your own computer.

For your personal use only: it serves your own Schwab data to your own browser.

ONE-TIME SETUP
  1. Open a Schwab brokerage account.
  2. At https://developer.schwab.com create a developer account, request access
     to "Trader API - Individual", then create an app with the callback URL
         https://127.0.0.1:8182
     and wait until it shows "Ready For Use".
  3. Install Python 3.10+ and the two packages:
         pip install "schwab-py<2" websockets
  4. Give the helper your app key and secret, either as environment variables
         SCHWAB_API_KEY=...   SCHWAB_APP_SECRET=...
     or by typing them between the quotes in CONFIG below.

RUN
  python schwab_relay.py           real Schwab data
  python schwab_relay.py --demo    made-up data, to test the page without Schwab
  python schwab_relay.py --lan     also reachable from your phone on the same Wi-Fi

Then open the address it prints (keep the page, index.html or orderflow.html, in
the same folder as this file), choose Feed -> "Schwab helper" and type a ticker.

The first run opens a browser so you can log in to Schwab. Schwab makes that login
expire after 7 days: when it does, delete schwab_token.json and run this again.

NOTE: Schwab does not stream individual trades. The helper turns each increase in
the day's total volume into a trade at the last price, and estimates whether the
buyer or seller was aggressive from the bid and ask.
"""
import argparse
import asyncio
import functools
import http.server
import json
import math
import os
import random
import socket
import sys
import threading

HERE = os.path.dirname(os.path.abspath(__file__))

CONFIG = {
    "api_key": os.environ.get("SCHWAB_API_KEY", ""),       # or paste your app key here
    "app_secret": os.environ.get("SCHWAB_APP_SECRET", ""),  # or paste your app secret here
    "callback_url": os.environ.get("SCHWAB_CALLBACK_URL", "https://127.0.0.1:8182"),
    "token_path": os.environ.get("SCHWAB_TOKEN_PATH", os.path.join(HERE, "schwab_token.json")),
}
WS_PORT = 8765
HTTP_PORT = 8766

try:
    import websockets
    from websockets.exceptions import ConnectionClosed
except ImportError:
    sys.exit("Missing package. Run:  pip install websockets")

CLIENTS = set()


async def broadcast(msg):
    if not CLIENTS:
        return
    data = json.dumps(msg, separators=(",", ":"))
    for ws in list(CLIENTS):
        try:
            await ws.send(data)
        except Exception:
            CLIENTS.discard(ws)


def emit(msg):
    """Send from a synchronous callback running inside the event loop."""
    asyncio.get_running_loop().create_task(broadcast(msg))


def clean_symbol(s):
    s = "".join(ch for ch in str(s or "").upper() if ch.isalnum() or ch in ".-/")
    return s[:10] or None


# ─────────────────────────── message parsing ───────────────────────────
# schwab-py may hand over fields by name (BID_PRICE) or by Schwab's numeric
# keys ("1"). Both are accepted so the helper keeps working either way.

def pick(d, *keys):
    if not isinstance(d, dict):
        return None
    for k in keys:
        for kk in (k, str(k)):
            if kk in d and d[kk] is not None:
                return d[kk]
        if isinstance(k, str) and k.isdigit() and int(k) in d:
            return d[int(k)]
    return None


def num(v):
    try:
        f = float(v)
        return f if math.isfinite(f) else None
    except (TypeError, ValueError):
        return None


def parse_levels(levels, price_keys, size_keys):
    out = []
    for lv in levels or []:
        p = num(pick(lv, *price_keys))
        q = num(pick(lv, *size_keys))
        if p and p > 0 and q is not None and q > 0:
            out.append([round(p, 6), q])
    return out


def parse_book(content):
    bids = parse_levels(pick(content, "BIDS", "2"), ("BID_PRICE", "PRICE", "0"), ("TOTAL_VOLUME", "BID_VOLUME", "1"))
    asks = parse_levels(pick(content, "ASKS", "3"), ("ASK_PRICE", "PRICE", "0"), ("TOTAL_VOLUME", "ASK_VOLUME", "1"))
    bids.sort(key=lambda x: -x[0])
    asks.sort(key=lambda x: x[0])
    return bids, asks


L1_FIELDS = (("BID_PRICE", "1", "bid"), ("ASK_PRICE", "2", "ask"), ("LAST_PRICE", "3", "last"),
             ("BID_SIZE", "4", "bidSize"), ("ASK_SIZE", "5", "askSize"),
             ("TOTAL_VOLUME", "8", "vol"), ("LAST_SIZE", "9", "lastSize"))


class Level1:
    """Keeps the latest Level 1 state (Schwab sends only changed fields) and
    turns volume increases into trades."""

    def __init__(self):
        self.s = {}

    def update(self, content):
        out = []
        s = self.s
        for name, number, field in L1_FIELDS:
            v = num(pick(content, name, number))
            if v is not None:
                s[field] = v
        if s.get("bid") and s.get("ask"):
            out.append({"type": "quote", "bid": s["bid"], "ask": s["ask"],
                        "bidSize": s.get("bidSize", 0), "askSize": s.get("askSize", 0)})
        vol, prev = s.get("vol"), s.get("prevVol")
        if vol is not None:
            s["prevVol"] = vol
            if prev is not None and vol > prev and s.get("last"):
                p = s["last"]
                lastp = s.get("prevLast", p)
                if p >= s.get("ask", math.inf):
                    side = 1
                elif p <= s.get("bid", -math.inf):
                    side = -1
                elif p > lastp:
                    side = 1
                elif p < lastp:
                    side = -1
                else:
                    side = s.get("side", 1)
                s["side"], s["prevLast"] = side, p
                out.append({"type": "trade", "p": p, "q": vol - prev, "side": side})
        return out


# ─────────────────────────── Schwab feed ───────────────────────────
class SchwabFeed:
    source = "Schwab"

    def __init__(self):
        self.stream = None
        self.sym = None
        self.pending = None
        self.primary = None
        self.l1 = Level1()
        self.last_book = None

    async def connect(self):
        try:
            from schwab.auth import easy_client
            from schwab.streaming import StreamClient
        except ImportError:
            sys.exit("Missing package. Run:  pip install \"schwab-py<2\"")
        if not CONFIG["api_key"] or not CONFIG["app_secret"]:
            sys.exit("Add your Schwab app key and secret first (see the top of this file), "
                     "or run with --demo to test without Schwab.")
        print("Logging in to Schwab… (a browser opens the first time)")
        try:
            client = easy_client(CONFIG["api_key"], CONFIG["app_secret"], CONFIG["callback_url"],
                                 CONFIG["token_path"], asyncio=True)
        except TypeError:  # older schwab-py without the asyncio flag
            client = easy_client(CONFIG["api_key"], CONFIG["app_secret"], CONFIG["callback_url"],
                                 CONFIG["token_path"])
        self.stream = StreamClient(client)
        await self.stream.login()
        self.stream.add_nasdaq_book_handler(lambda m: self.on_book(m, "NASDAQ"))
        self.stream.add_nyse_book_handler(lambda m: self.on_book(m, "NYSE"))
        self.stream.add_level_one_equity_handler(self.on_l1)
        print("Connected to Schwab streaming.")

    def on_book(self, msg, venue):
        for c in (msg or {}).get("content", []):
            key = pick(c, "key", "SYMBOL", "0")
            if key != self.sym:
                continue
            bids, asks = parse_book(c)
            if not bids and not asks:
                continue
            if self.primary is None:
                self.primary = venue
                print(f"Using the {venue} book for {key}")
            if venue != self.primary:
                continue
            self.last_book = {"type": "book", "symbol": key, "bids": bids, "asks": asks}
            emit(self.last_book)

    def on_l1(self, msg):
        for c in (msg or {}).get("content", []):
            if pick(c, "key", "SYMBOL", "0") != self.sym:
                continue
            for out in self.l1.update(c):
                out["symbol"] = self.sym
                emit(out)

    async def subscribe(self, sym):
        self.sym, self.primary, self.l1, self.last_book = sym, None, Level1(), None
        # A SUBS request replaces the previous symbol on each service.
        await self.stream.nasdaq_book_subs([sym])
        await self.stream.nyse_book_subs([sym])
        await self.stream.level_one_equity_subs([sym])
        print(f"Streaming {sym}")
        await broadcast({"type": "ready", "symbol": sym, "source": "Schwab"})

    def request(self, sym):
        self.pending = sym

    async def run(self):
        while True:
            try:
                await self.connect()
                if self.sym:
                    self.pending, self.sym = self.sym, None
                while True:
                    if self.pending and self.pending != self.sym:
                        await self.subscribe(self.pending)
                    try:
                        # short waits so a new ticker from the page is picked up quickly
                        await asyncio.wait_for(self.stream.handle_message(), timeout=0.5)
                    except (asyncio.TimeoutError, TimeoutError):
                        pass
            except SystemExit:
                raise
            except Exception as e:  # dropped connection, expired token, ...
                print(f"Schwab stream error: {e!r}")
                print("If it says the token expired, delete schwab_token.json and run this again.")
                await broadcast({"type": "error", "msg": f"Schwab stream error: {e}. Retrying in 10 s."})
                await asyncio.sleep(10)


# ─────────────────────────── demo feed ───────────────────────────
class DemoFeed:
    """Made-up stock data in the same format, for testing without Schwab."""
    source = "Demo"

    def __init__(self):
        self.sym = None
        self.pending = None
        self.last_book = None

    def request(self, sym):
        self.pending = sym

    async def run(self):
        rnd = random.Random()
        mid, drift, vol = 100.0, 0.0, 0
        walls = {}
        while True:
            await asyncio.sleep(0.1)
            if self.pending != self.sym:
                self.sym = self.pending
                mid = round(50 + (sum(map(ord, self.sym)) % 400) + rnd.random(), 2)
                walls = {}
                await broadcast({"type": "ready", "symbol": self.sym, "source": "Demo data"})
            if not self.sym:
                continue
            if rnd.random() < 0.01:
                drift = rnd.uniform(-0.3, 0.3)
            if rnd.random() < 0.02:
                walls[round(mid + rnd.choice([-1, 1]) * rnd.randint(3, 18) * 0.01, 2)] = rnd.randint(3000, 12000)
            bid = round(math.floor(mid * 100) / 100, 2)
            ask = round(bid + 0.01, 2)
            bids, asks = [], []
            for i in range(25):
                pb, pa = round(bid - i * 0.01, 2), round(ask + i * 0.01, 2)
                bids.append([pb, rnd.randint(100, 900) + i * 60 + walls.get(pb, 0)])
                asks.append([pa, rnd.randint(100, 900) + i * 60 + walls.get(pa, 0)])
            for _ in range(rnd.randint(0, 4)):
                side = 1 if rnd.random() < 0.5 + drift else -1
                q = rnd.choice([100, 100, 100, 200, 300, 500, 1000]) if rnd.random() < 0.97 else rnd.randint(20, 80) * 100
                p = ask if side > 0 else bid
                vol += q
                await broadcast({"type": "trade", "symbol": self.sym, "p": p, "q": q, "side": side})
                mid += side * min(q, 2000) / 2000 * 0.004
            mid += rnd.gauss(0, 0.002)
            walls = {p: w for p, w in walls.items() if abs(p - mid) > 0.015 or rnd.random() < 0.9}
            self.last_book = {"type": "book", "symbol": self.sym, "bids": bids, "asks": asks}
            await broadcast(self.last_book)
            await broadcast({"type": "quote", "symbol": self.sym, "bid": bid, "ask": ask,
                             "bidSize": bids[0][1], "askSize": asks[0][1]})


# ─────────────────────────── servers ───────────────────────────
FEED = None


async def handler(ws, path=None):  # "path" keeps older websockets versions happy
    CLIENTS.add(ws)
    try:
        async for raw in ws:
            try:
                m = json.loads(raw)
            except ValueError:
                continue
            if m.get("type") == "subscribe":
                sym = clean_symbol(m.get("symbol"))
                if not sym:
                    continue
                if sym == FEED.sym:  # already streaming: catch this page up
                    await ws.send(json.dumps({"type": "ready", "symbol": sym, "source": FEED.source}))
                    if FEED.last_book:
                        await ws.send(json.dumps(FEED.last_book))
                else:
                    FEED.request(sym)
    except ConnectionClosed:
        pass
    finally:
        CLIENTS.discard(ws)


class QuietHandler(http.server.SimpleHTTPRequestHandler):
    def log_message(self, *args):
        pass


def start_http(host):
    srv = http.server.ThreadingHTTPServer((host, HTTP_PORT), functools.partial(QuietHandler, directory=HERE))
    threading.Thread(target=srv.serve_forever, daemon=True).start()


def lan_ip():
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        s.connect(("10.255.255.255", 1))  # no packet is sent; this just picks the LAN interface
        return s.getsockname()[0]
    except OSError:
        return "your-computer-ip"
    finally:
        s.close()


async def main():
    global FEED
    ap = argparse.ArgumentParser(description="Stream Schwab Level 2 data to the Depthline page.")
    ap.add_argument("--demo", action="store_true", help="made-up data, no Schwab account needed")
    ap.add_argument("--lan", action="store_true", help="also allow devices on your home network (e.g. your phone)")
    args = ap.parse_args()

    host = "0.0.0.0" if args.lan else "127.0.0.1"
    FEED = DemoFeed() if args.demo else SchwabFeed()
    start_http(host)
    shown = lan_ip() if args.lan else "localhost"
    page = "orderflow.html" if os.path.exists(os.path.join(HERE, "orderflow.html")) else ""
    if not page and not os.path.exists(os.path.join(HERE, "index.html")):
        print("Note: put the page (index.html or orderflow.html) in this folder so it can be served.")
    async with websockets.serve(handler, host, WS_PORT):
        print("Depthline helper is running" + (" (demo data)" if args.demo else ""))
        print(f"  Open:  http://{shown}:{HTTP_PORT}/{page}")
        print(f"  Then choose Feed -> Schwab helper and type a ticker.  (data on ws://{shown}:{WS_PORT})")
        print("  Stop with Ctrl+C.")
        await FEED.run()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nStopped.")
