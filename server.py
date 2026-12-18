#!/usr/bin/env python3
"""
AURUM OTC server  —  READ-ONLY Pocket Option OTC candle feed for the AURUM SIGNALS app.

* Reads 1-minute OTC candles through the open-source BinaryOptionsToolsV2 library.
* It NEVER places trades: only history / price calls exist in this file.
* Your Pocket Option SSID stays here, in the PO_SSID environment variable.
  It is never sent to the app and never printed.
* Every data request must carry your APP_KEY (?key=... or header x-key).

Environment variables
  PO_SSID   full SSID string of a DEMO account session   (required)
  APP_KEY   any long random password you invent          (required)
  PORT      default 7860
"""
import asyncio, hmac, json, math, os, re, threading, time
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

SSID = os.environ.get("PO_SSID", "").strip()
KEY = os.environ.get("APP_KEY", "").strip()
PORT = int(os.environ.get("PORT", "7860"))

PAGE_CANDLES = 150          # ~rows returned per history request
CACHE_TTL = 15              # seconds a candle history is reused
PRICE_TTL = 2
MIN_GAP = 0.25              # seconds between calls to Pocket Option (~4 per second)
ASSET_RE = re.compile(r"^[A-Z0-9]{3,10}$")

STATE = {"connected": False, "last_error": "", "started": time.time()}


# ---------------------------------------------------------------- helpers
def _num(x):
    try:
        v = float(x)
        return v if math.isfinite(v) else None
    except (TypeError, ValueError):
        return None


def _ts(x):
    if x is None:
        return None
    if isinstance(x, datetime):
        return int((x if x.tzinfo else x.replace(tzinfo=timezone.utc)).timestamp())
    if isinstance(x, (int, float)):
        v = float(x)
        return int(v / 1000) if v > 1e12 else int(v)
    s = str(x).strip()
    try:
        v = float(s)
        return int(v / 1000) if v > 1e12 else int(v)
    except ValueError:
        pass
    try:
        d = datetime.fromisoformat(s.replace("Z", "+00:00"))
        return int((d if d.tzinfo else d.replace(tzinfo=timezone.utc)).timestamp())
    except ValueError:
        return None


def norm(r):
    """Row (dict or object) -> [t, o, h, l, c] or None."""
    get = (lambda k: r.get(k)) if isinstance(r, dict) else (lambda k: getattr(r, k, None))
    t = _ts(get("time") if get("time") is not None else get("timestamp"))
    o, h, l, c = (_num(get(k)) for k in ("open", "high", "low", "close"))
    if None in (t, o, h, l, c):
        return None
    t -= t % 60
    return [t, o, max(h, o, c), min(l, o, c), c]


# ---------------------------------------------------------------- Pocket Option access
LOOP = asyncio.new_event_loop()
threading.Thread(target=LOOP.run_forever, daemon=True).start()


def run(coro, timeout=60):
    return asyncio.run_coroutine_threadsafe(coro, LOOP).result(timeout)


def _import_client():
    try:
        from BinaryOptionsToolsV2 import PocketOptionAsync
    except ImportError:
        from BinaryOptionsToolsV2.pocketoption import PocketOptionAsync
    return PocketOptionAsync


class Feed:
    def __init__(self):
        self.c = None
        self.conn_lock = asyncio.Lock()
        self.rate_lock = asyncio.Lock()
        self.last_call = 0.0
        self.asset_locks = {}
        self.hist = {}      # asset -> (time, candles)
        self.px = {}        # asset -> (time, price)
        self.fails = 0

    async def client(self):
        async with self.conn_lock:
            if self.c is None:
                self.c = _import_client()(SSID)       # starts connecting in the background
                w = getattr(self.c, "wait_for_assets", None)
                if callable(w):
                    try:
                        r = w()
                        if asyncio.iscoroutine(r) or isinstance(r, asyncio.Future):
                            await asyncio.wait_for(r, 40)
                    except Exception:
                        await asyncio.sleep(5)
                else:
                    await asyncio.sleep(6)
                STATE["connected"] = True
            return self.c

    async def reset(self):
        async with self.conn_lock:
            c, self.c = self.c, None
            STATE["connected"] = False
        if c is not None:
            try:
                sd = getattr(c, "shutdown", None)
                if callable(sd):
                    r = sd()
                    if asyncio.iscoroutine(r):
                        await asyncio.wait_for(r, 10)
            except Exception:
                pass

    async def throttle(self):
        async with self.rate_lock:
            wait = self.last_call + MIN_GAP - time.time()
            if wait > 0:
                await asyncio.sleep(wait)
            self.last_call = time.time()

    async def page(self, asset, end_ts, window_s):
        """One history request: candles inside (end_ts - window_s, end_ts]."""
        c = await self.client()
        await self.throttle()
        fn = getattr(c, "get_candles_advanced", None)
        try:
            if callable(fn):
                rows = await asyncio.wait_for(fn(asset, 60, window_s, end_ts), 25)
            else:
                rows = await asyncio.wait_for(c.get_candles(asset, 60, max(2, window_s // 60)), 25)
        except (TypeError, AttributeError):
            rows = await asyncio.wait_for(c.get_candles(asset, 60, max(2, window_s // 60)), 25)
        out = [x for x in (norm(r) for r in (rows or [])) if x]
        return out

    async def _guard(self, coro):
        try:
            r = await coro
            self.fails = 0
            STATE["last_error"] = ""
            return r
        except Exception as e:
            self.fails += 1
            STATE["last_error"] = (type(e).__name__ + ": " + str(e))[:200]
            if self.fails >= 3:                       # connection probably dead → rebuild it next time
                self.fails = 0
                await self.reset()
            raise

    async def history(self, asset, n):
        lock = self.asset_locks.setdefault(asset, asyncio.Lock())
        async with lock:
            hit = self.hist.get(asset)
            if hit and time.time() - hit[0] < CACHE_TTL and len(hit[1]) >= min(n, 200):
                return hit[1][-n:]

            async def work():
                got, end, prev_oldest = {}, int(time.time()) + 60, None
                for _ in range(12):
                    rows = await self.page(asset, end, PAGE_CANDLES * 60)
                    if not rows:
                        break
                    for k in rows:
                        got[k[0]] = k
                    oldest = min(k[0] for k in rows)
                    if prev_oldest is not None and oldest >= prev_oldest:
                        break
                    prev_oldest = oldest
                    if len(got) >= n:
                        break
                    end = oldest - 1
                if not got:
                    raise RuntimeError("no candles returned for " + asset)
                return [got[t] for t in sorted(got)]

            cs = await self._guard(work())
            self.hist[asset] = (time.time(), cs)
            return cs[-n:]

    async def price(self, asset):
        hit = self.px.get(asset)
        if hit and time.time() - hit[0] < PRICE_TTL:
            return hit[1]

        async def work():
            rows = await self.page(asset, int(time.time()) + 5, 240)
            if not rows:
                raise RuntimeError("no price for " + asset)
            return max(rows, key=lambda k: k[0])

        k = await self._guard(work())
        self.px[asset] = (time.time(), k)
        return k


FEED = None


def start_feed():
    global FEED

    async def make():
        return Feed()
    FEED = run(make())
    if SSID:
        async def warm():
            try:
                await FEED.client()
            except Exception as e:
                STATE["last_error"] = (type(e).__name__ + ": " + str(e))[:200]
        asyncio.run_coroutine_threadsafe(warm(), LOOP)


# ---------------------------------------------------------------- HTTP
def clean_asset(a):
    a = (a or "").strip().upper().replace("_OTC", "")
    return a + "_otc" if ASSET_RE.match(a) else None


class H(BaseHTTPRequestHandler):
    server_version = "AurumOTC"

    def log_message(self, *a):          # no request logging (keeps the key out of logs)
        pass

    def _send(self, code, obj=None):
        b = b"" if obj is None else json.dumps(obj, separators=(",", ":")).encode()
        self.send_response(code)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Headers", "x-key, content-type")
        self.send_header("Access-Control-Allow-Methods", "GET, OPTIONS")
        self.send_header("Cache-Control", "no-store")
        if obj is not None:
            self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(b)))
        self.end_headers()
        if b:
            self.wfile.write(b)

    def do_OPTIONS(self):
        self._send(204)

    def do_GET(self):
        u = urlparse(self.path)
        q = parse_qs(u.query)
        if u.path in ("/", "/health"):
            return self._send(200, {"ok": bool(SSID and KEY), "configured": bool(SSID and KEY),
                                    "connected": STATE["connected"], "error": STATE["last_error"],
                                    "uptime": int(time.time() - STATE["started"])})
        if not (SSID and KEY):
            return self._send(503, {"error": "server not configured (PO_SSID / APP_KEY missing)"})
        given = (q.get("key", [""])[0] or self.headers.get("x-key", "")).strip()
        if not hmac.compare_digest(given.encode(), KEY.encode()):
            return self._send(401, {"error": "bad key"})
        asset = clean_asset(q.get("asset", [""])[0])
        if not asset:
            return self._send(400, {"error": "bad asset"})
        try:
            if u.path == "/candles":
                n = max(60, min(1500, int((q.get("n", ["900"])[0]) or 900)))
                cs = run(FEED.history(asset, n), 90)
                return self._send(200, {"asset": asset, "period": 60, "t": int(time.time()), "c": cs})
            if u.path == "/price":
                k = run(FEED.price(asset), 45)
                return self._send(200, {"asset": asset, "t": int(time.time()), "bar": k[0], "price": k[4]})
            return self._send(404, {"error": "not found"})
        except Exception as e:
            return self._send(502, {"error": (type(e).__name__ + ": " + str(e))[:200]})


if __name__ == "__main__":
    start_feed()
    if not (SSID and KEY):
        print("!! PO_SSID and/or APP_KEY not set — running in setup mode (only /health works).", flush=True)
    srv = ThreadingHTTPServer(("0.0.0.0", PORT), H)
    srv.daemon_threads = True
    print("AURUM OTC server listening on :%d  (read-only, no trading)" % PORT, flush=True)
    srv.serve_forever()
