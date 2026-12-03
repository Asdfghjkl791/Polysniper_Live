"""
MEME PAPER SNIPER  -  paper trading only. No wallet, no private key, no orders.

Four parts in one process:
  1. Scanner      - free PumpPortal feed of new Pump.fun launches
  2. Risk filter  - dev buy size, serial launchers, early money flow, dev selling, RugCheck
  3. Paper entry  - simulated buy on the real bonding curve, filled at the WORST price
                    seen during the entry delay
  4. Paper exit   - take-profit ladder, stop-loss, time limit; filled at the WORST price
                    seen during the exit delay

Prices come straight from each coin's bonding-curve account on Solana (free public
RPC), so buy/sell quotes include real price impact. Every cost is rounded against us.
"""
import base64
import csv
import io
import json
import logging
import os
import sqlite3
import struct
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

log = logging.getLogger("meme")


# ----------------------------------------------------------------------------- config
def _f(name, default):
    return float(os.environ.get(name, default))


def _i(name, default):
    return int(float(os.environ.get(name, default)))


@dataclass
class Config:
    db_path: str = os.environ.get("MEME_DB_PATH", "/data/meme_paper.db")
    ws_url: str = os.environ.get("PUMP_WS_URL", "wss://pumpportal.fun/api/data")
    rpc_url: str = os.environ.get("SOLANA_RPC_URL", "https://api.mainnet-beta.solana.com")
    tz: str = os.environ.get("REPORT_TZ", "America/Toronto")
    # trade size and costs
    trade_sol: float = _f("TRADE_SOL", 0.08)            # about $5 at SOL ~ $65
    fee_pct: float = _f("FEE_PCT", 1.25)                # Pump.fun bonding-curve fee, each side
    extra_slip_pct: float = _f("EXTRA_SLIP_PCT", 1.0)   # extra haircut, each side
    tx_cost_sol: float = _f("TX_COST_SOL", 0.001)       # priority fee + tip, every transaction
    entry_delay: float = _f("ENTRY_DELAY_SECS", 3)
    exit_delay: float = _f("EXIT_DELAY_SECS", 3)
    max_entry_runup: float = _f("MAX_ENTRY_RUNUP", 0.25)  # skip if price runs >25% during the delay
    # risk filter
    max_dev_pct: float = _f("MAX_DEV_PCT", 5.0)
    serial_hours: float = _f("SERIAL_CREATOR_HOURS", 24)
    watch_secs: float = _f("WATCH_SECS", 30)
    min_window_sol: float = _f("MIN_WINDOW_SOL", 1.0)   # real SOL bought in during the watch window
    max_window_sol: float = _f("MAX_WINDOW_SOL", 15.0)
    max_fade: float = _f("MAX_FADE", 0.20)              # skip if SOL in curve is >20% off its window peak
    dev_check: str = os.environ.get("DEV_CHECK", "required")        # required | best_effort | off
    rugcheck: str = os.environ.get("RUGCHECK", "best_effort")       # required | best_effort | off
    rugcheck_max_score: float = _f("RUGCHECK_MAX_SCORE", 40)
    # exits
    tp_ladder: str = os.environ.get("TP_LADDER", "0.40:0.5,1.00:1.0")  # gain:fraction of position
    stop_loss: float = _f("STOP_LOSS", 0.25)
    max_hold: float = _f("MAX_HOLD_SECS", 600)
    stale_secs: float = _f("STALE_SECS", 60)            # no price for this long = 100% loss
    grad_haircut: float = _f("GRAD_HAIRCUT", 0.05)
    # limits
    max_open: int = _i("MAX_OPEN", 5)
    max_watch: int = _i("MAX_WATCH", 90)
    poll_secs: float = _f("POLL_SECS", 1.0)
    # reporting
    tg_token: str = os.environ.get("TELEGRAM_TOKEN", "")
    tg_chat: str = os.environ.get("TELEGRAM_CHAT_ID", "")
    trade_alerts: int = _i("TRADE_ALERTS", 1)
    scoreboard_hours: float = _f("SCOREBOARD_HOURS", 24)
    sol_usd: float = _f("SOL_USD", 0)

    def ladder(self):
        out = []
        for part in self.tp_ladder.split(","):
            if ":" in part:
                g, fr = part.split(":")
                out.append((float(g), float(fr)))
        return sorted(out)


TOTAL_SUPPLY = 1_000_000_000.0


# ----------------------------------------------------------------------------- curve math
@dataclass
class Curve:
    vsol: float      # virtual SOL reserves
    vtok: float      # virtual token reserves
    rsol: float      # real SOL paid in by buyers
    complete: bool = False

    @property
    def price(self):
        return self.vsol / self.vtok if self.vtok else 0.0


def decode_curve(b64: str) -> Curve:
    d = base64.b64decode(b64)
    vtok, vsol, _rtok, rsol, _sup = struct.unpack_from("<QQQQQ", d, 8)
    return Curve(vsol=vsol / 1e9, vtok=vtok / 1e6, rsol=rsol / 1e9, complete=bool(d[48]))


def buy_tokens(c: Curve, sol_budget: float, cfg: Config) -> float:
    """Tokens received for sol_budget (budget includes the Pump.fun fee)."""
    net = sol_budget / (1 + cfg.fee_pct / 100)
    tokens = c.vtok * net / (c.vsol + net)
    return tokens * (1 - cfg.extra_slip_pct / 100)


def sell_sol(c: Curve, tokens: float, cfg: Config, haircut: float = 0.0) -> float:
    """Net SOL back for selling tokens into the curve, after fee, slippage and tx cost."""
    if tokens <= 0 or c.vtok <= 0:
        return 0.0
    gross = c.vsol * tokens / (c.vtok + tokens)
    net = gross * (1 - cfg.fee_pct / 100) * (1 - cfg.extra_slip_pct / 100) * (1 - haircut)
    return max(net - cfg.tx_cost_sol, 0.0)


# ----------------------------------------------------------------------------- storage
SCHEMA = """
CREATE TABLE IF NOT EXISTS tokens(
  mint TEXT PRIMARY KEY, ts REAL, creator TEXT, name TEXT, symbol TEXT, curve TEXT,
  dev_tokens REAL, dev_sol REAL, status TEXT, reason TEXT, window_sol REAL, rug_status TEXT, rug_score REAL);
CREATE INDEX IF NOT EXISTS tokens_creator ON tokens(creator, ts);
CREATE INDEX IF NOT EXISTS tokens_ts ON tokens(ts);
CREATE TABLE IF NOT EXISTS trades(
  id INTEGER PRIMARY KEY AUTOINCREMENT, mint TEXT, symbol TEXT, entry_ts REAL, exit_ts REAL,
  cost_sol REAL, tokens REAL, entry_price REAL, signal_price REAL, proceeds_sol REAL DEFAULT 0,
  pnl_sol REAL, status TEXT, exit_reason TEXT, peak_mult REAL DEFAULT 1, low_mult REAL DEFAULT 1,
  window_sol REAL, rug_status TEXT);
CREATE TABLE IF NOT EXISTS fills(
  id INTEGER PRIMARY KEY AUTOINCREMENT, trade_id INTEGER, ts REAL, frac REAL, sol_net REAL, reason TEXT);
"""


class Store:
    def __init__(self, path):
        d = os.path.dirname(path)
        if d:
            os.makedirs(d, exist_ok=True)
        self.db = sqlite3.connect(path, check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.db.executescript(SCHEMA)
        self.db.commit()

    def x(self, sql, args=()):
        cur = self.db.execute(sql, args)
        self.db.commit()
        return cur

    def q(self, sql, args=()):
        return self.db.execute(sql, args).fetchall()


# ----------------------------------------------------------------------------- engine
@dataclass
class Tok:
    mint: str
    curve_key: str
    creator: str
    symbol: str
    created: float
    dev_tokens: float
    state: str = "watch"            # watch | checking | entering | open | exiting
    last: Curve = None
    last_ts: float = 0.0
    peak_rsol: float = 0.0
    window_sol: float = 0.0
    rug_status: str = "off"
    # entry
    signal_ts: float = 0.0
    signal_price: float = 0.0
    worst_entry: Curve = None
    # position
    trade_id: int = 0
    cost: float = 0.0
    tokens: float = 0.0
    tokens_left: float = 0.0
    proceeds: float = 0.0
    entry_ts: float = 0.0
    steps_done: int = 0
    peak_mult: float = 1.0
    low_mult: float = 1.0
    # pending exit
    exit_frac: float = 0.0
    exit_reason: str = ""
    exit_deadline: float = 0.0
    worst_exit: Curve = None
    exit_haircut: float = 0.0


class Engine:
    """All decisions live here. No network: checks are passed in, time is passed in.
    Not thread-safe by itself: the runner holds one lock around every call."""

    def __init__(self, cfg: Config, store: Store, notify=None):
        self.cfg, self.store = cfg, store
        self.notify = notify or (lambda msg: None)
        self.toks: dict[str, Tok] = {}
        self.ladder = cfg.ladder()

    # -- helpers
    def active_curves(self):
        return {t.curve_key: t.mint for t in self.toks.values()}

    def n_open(self):
        return sum(1 for t in self.toks.values() if t.state in ("entering", "open", "exiting"))

    def _skip(self, t: Tok, reason: str):
        self.store.x("UPDATE tokens SET status='skipped', reason=?, window_sol=?, rug_status=? WHERE mint=?",
                     (reason, t.window_sol, t.rug_status, t.mint))
        self.toks.pop(t.mint, None)

    # -- 1. scanner
    def on_create(self, ev: dict, now: float):
        mint = ev.get("mint")
        if not mint or mint in self.toks or self.store.q("SELECT 1 FROM tokens WHERE mint=?", (mint,)):
            return
        creator = ev.get("traderPublicKey", "")
        dev_tokens = float(ev.get("initialBuy") or 0)
        row = (mint, now, creator, (ev.get("name") or "")[:60], (ev.get("symbol") or "")[:20],
               ev.get("bondingCurveKey", ""), dev_tokens, float(ev.get("solAmount") or 0))
        reason = None
        if ev.get("pool", "pump") != "pump" or not ev.get("bondingCurveKey"):
            reason = "not_pump_curve"
        elif ev.get("is_mayhem_mode"):
            reason = "mayhem_mode"
        elif dev_tokens / TOTAL_SUPPLY * 100 > self.cfg.max_dev_pct:
            reason = "dev_buy_too_big"
        elif self.store.q("SELECT 1 FROM tokens WHERE creator=? AND ts>? LIMIT 1",
                          (creator, now - self.cfg.serial_hours * 3600)):
            reason = "serial_creator"
        elif len(self.toks) >= self.cfg.max_watch:
            reason = "watch_full"
        self.store.x("INSERT INTO tokens(mint,ts,creator,name,symbol,curve,dev_tokens,dev_sol,status,reason) "
                     "VALUES(?,?,?,?,?,?,?,?,?,?)", row + ("skipped" if reason else "watching", reason))
        if not reason:
            self.toks[mint] = Tok(mint, ev["bondingCurveKey"], creator, row[4], now, dev_tokens)

    # -- price update for one token; returns "check" when the watch window is over
    def on_curve(self, mint: str, c: Curve | None, now: float):
        t = self.toks.get(mint)
        if not t:
            return None
        if c is not None:
            t.last, t.last_ts = c, now
            t.peak_rsol = max(t.peak_rsol, c.rsol)
        if t.state == "watch":
            return self._watch(t, now)
        if t.state == "entering":
            return self._entering(t, c, now)
        if t.state in ("open", "exiting"):
            return self._position(t, c, now)
        return None

    # -- 2. risk filter, part one (money flow during the watch window)
    def _watch(self, t: Tok, now: float):
        if now - t.created < self.cfg.watch_secs:
            return None
        c = t.last
        if c is None:
            return self._skip(t, "no_price")
        t.window_sol = c.rsol
        if c.complete:
            return self._skip(t, "already_graduated")
        if c.rsol < self.cfg.min_window_sol:
            return self._skip(t, "too_little_buying")
        if c.rsol > self.cfg.max_window_sol:
            return self._skip(t, "already_pumped")
        if t.peak_rsol > 0 and c.rsol < t.peak_rsol * (1 - self.cfg.max_fade):
            return self._skip(t, "fading")
        if self.n_open() >= self.cfg.max_open:
            return self._skip(t, "max_open")
        t.state = "checking"
        return "check"

    # -- 2. risk filter, part two (results of the dev-wallet and RugCheck lookups)
    def on_checks(self, mint: str, dev_balance: float | None, rug: dict | None, now: float):
        t = self.toks.get(mint)
        if not t or t.state != "checking":
            return
        cfg = self.cfg
        if cfg.dev_check != "off":
            if dev_balance is None:
                if cfg.dev_check == "required":
                    return self._skip(t, "dev_check_failed")
            elif dev_balance < t.dev_tokens * 0.9:
                return self._skip(t, "dev_sold")
            elif dev_balance / TOTAL_SUPPLY * 100 > cfg.max_dev_pct:
                return self._skip(t, "dev_holds_too_much")
        if cfg.rugcheck != "off":
            if rug is None:
                t.rug_status = "unknown"
                if cfg.rugcheck == "required":
                    return self._skip(t, "rugcheck_unavailable")
            else:
                score = float(rug.get("score_normalised") or 0)
                danger = [r for r in (rug.get("risks") or []) if str(r.get("level", "")).lower() == "danger"]
                t.rug_status = "ok"
                if danger:
                    t.rug_status = "danger"
                    return self._skip(t, "rugcheck_danger")
                if score > cfg.rugcheck_max_score:
                    t.rug_status = "high_score"
                    return self._skip(t, "rugcheck_score")
        if self.n_open() >= cfg.max_open:
            return self._skip(t, "max_open")
        if t.last is None or now - t.last_ts > 5:
            return self._skip(t, "no_price")
        t.state, t.signal_ts, t.signal_price, t.worst_entry = "entering", now, t.last.price, t.last

    # -- 3. paper entry: worst price seen during the delay
    def _entering(self, t: Tok, c: Curve | None, now: float):
        if c is not None and c.price > t.worst_entry.price:
            t.worst_entry = c
        if now - t.signal_ts < self.cfg.entry_delay:
            return None
        w = t.worst_entry
        if t.last.complete:
            return self._skip(t, "already_graduated")
        if w.price > t.signal_price * (1 + self.cfg.max_entry_runup):
            return self._skip(t, "entry_missed_runup")
        t.tokens = t.tokens_left = buy_tokens(w, self.cfg.trade_sol, self.cfg)
        t.cost = self.cfg.trade_sol + self.cfg.tx_cost_sol
        t.entry_ts, t.state = now, "open"
        t.peak_mult = t.low_mult = self._mult(t, t.last)
        cur = self.store.x(
            "INSERT INTO trades(mint,symbol,entry_ts,cost_sol,tokens,entry_price,signal_price,status,window_sol,rug_status)"
            " VALUES(?,?,?,?,?,?,?,?,?,?)",
            (t.mint, t.symbol, now, t.cost, t.tokens, w.price, t.signal_price, "open", t.window_sol, t.rug_status))
        t.trade_id = cur.lastrowid
        self.store.x("UPDATE tokens SET status='traded', window_sol=?, rug_status=? WHERE mint=?",
                     (t.window_sol, t.rug_status, t.mint))
        return None

    # -- 4. paper exit
    def _mult(self, t: Tok, c: Curve) -> float:
        """Value of what we still hold, after all selling costs, vs what it cost."""
        basis = t.cost * (t.tokens_left / t.tokens)
        return sell_sol(c, t.tokens_left, self.cfg) / basis if basis > 0 else 0.0

    def _position(self, t: Tok, c: Curve | None, now: float):
        cfg = self.cfg
        if now - t.last_ts > cfg.stale_secs:           # price feed gone: assume total loss
            return self._fill(t, None, 1.0, "no_price_total_loss", now)
        if c is None:
            return None
        m = self._mult(t, c)
        t.peak_mult, t.low_mult = max(t.peak_mult, m), min(t.low_mult, m)
        if t.state == "exiting":
            if c.price < t.worst_exit.price:
                t.worst_exit = c
            if now >= t.exit_deadline:
                self._fill(t, t.worst_exit, t.exit_frac, t.exit_reason, now, t.exit_haircut)
            return None
        frac, reason, haircut = 0.0, "", 0.0
        if c.complete:
            frac, reason, haircut = 1.0, "graduated", cfg.grad_haircut
        elif m <= 1 - cfg.stop_loss:
            frac, reason = 1.0, "stop_loss"
        elif now - t.entry_ts >= cfg.max_hold:
            frac, reason = 1.0, "time_limit"
        elif t.steps_done < len(self.ladder) and m >= 1 + self.ladder[t.steps_done][0]:
            gain, f = self.ladder[t.steps_done]
            last_step = t.steps_done == len(self.ladder) - 1
            frac, reason = (1.0 if last_step else f), f"take_profit_{int(gain * 100)}"
            t.steps_done += 1
        if frac:
            t.state, t.exit_frac, t.exit_reason, t.exit_haircut = "exiting", frac, reason, haircut
            t.exit_deadline, t.worst_exit = now + cfg.exit_delay, c
        return None

    def _fill(self, t: Tok, c: Curve | None, frac: float, reason: str, now: float, haircut: float = 0.0):
        sell = t.tokens_left * frac
        got = sell_sol(c, sell, self.cfg, haircut) if c is not None else 0.0
        t.tokens_left -= sell
        t.proceeds += got
        self.store.x("INSERT INTO fills(trade_id,ts,frac,sol_net,reason) VALUES(?,?,?,?,?)",
                     (t.trade_id, now, frac, got, reason))
        if t.tokens_left <= t.tokens * 1e-9:
            pnl = t.proceeds - t.cost
            self.store.x("UPDATE trades SET exit_ts=?, proceeds_sol=?, pnl_sol=?, status='closed', exit_reason=?, "
                         "peak_mult=?, low_mult=? WHERE id=?",
                         (now, t.proceeds, pnl, reason, t.peak_mult, t.low_mult, t.trade_id))
            self.toks.pop(t.mint, None)
            if self.cfg.trade_alerts:
                self.notify(f"{'WIN' if pnl > 0 else 'LOSS'} {t.symbol}  {pnl:+.4f} SOL "
                            f"({pnl / t.cost * 100:+.0f}%)  exit: {reason}  held {int(now - t.entry_ts)}s  [paper]")
        else:
            t.state = "open"
            self.store.x("UPDATE trades SET proceeds_sol=?, peak_mult=?, low_mult=? WHERE id=?",
                         (t.proceeds, t.peak_mult, t.low_mult, t.trade_id))


# ----------------------------------------------------------------------------- scoreboard
def scoreboard(store: Store, cfg: Config, sol_usd: float = 0, now: float | None = None) -> str:
    now = now or time.time()
    tz = ZoneInfo(cfg.tz)
    day0 = datetime.fromtimestamp(now, tz).replace(hour=0, minute=0, second=0, microsecond=0).timestamp()
    usd = (lambda s: f" (${s * sol_usd:+.2f})") if sol_usd else (lambda s: "")

    def block(label, since):
        rows = store.q("SELECT pnl_sol, exit_reason FROM trades WHERE status='closed' AND exit_ts>=?", (since,))
        seen = store.q("SELECT COUNT(*) c FROM tokens WHERE ts>=?", (since,))[0]["c"]
        if not rows:
            return f"{label}: no closed trades yet ({seen} launches seen)"
        pnls = sorted((r["pnl_sol"] for r in rows), reverse=True)
        net, wins = sum(pnls), sum(1 for p in pnls if p > 0)
        ex3 = sum(pnls[3:])
        lines = [f"{label}: {len(pnls)} trades | win {wins / len(pnls) * 100:.0f}% | net {net:+.4f} SOL{usd(net)}",
                 (f"  without the 3 best trades: {ex3:+.4f} SOL | " if len(pnls) > 3 else "  ") + f"{seen} launches seen"]
        by = {}
        for r in rows:
            b = by.setdefault(r["exit_reason"], [0, 0.0])
            b[0] += 1
            b[1] += r["pnl_sol"]
        lines.append("  exits: " + ", ".join(f"{k} {v[0]} ({v[1]:+.3f})" for k, v in sorted(by.items())))
        return "\n".join(lines)

    out = ["MEME PAPER SNIPER  [paper only]", block("Today", day0), block("All time", 0)]
    skips = store.q("SELECT reason, COUNT(*) c FROM tokens WHERE status='skipped' AND ts>=? GROUP BY reason "
                    "ORDER BY c DESC LIMIT 8", (day0,))
    if skips:
        out.append("Skipped today: " + ", ".join(f"{r['reason']} {r['c']}" for r in skips))
    rug = store.q("SELECT rug_status, COUNT(*) c, SUM(pnl_sol) p FROM trades WHERE status='closed' GROUP BY rug_status")
    if rug:
        out.append("By RugCheck result: " + ", ".join(f"{r['rug_status']} {r['c']} ({r['p']:+.3f})" for r in rug))
    opn = store.q("SELECT COUNT(*) c FROM trades WHERE status='open'")[0]["c"]
    out.append(f"Open now: {opn}")
    return "\n".join(out)


# ----------------------------------------------------------------------------- network
class Net:
    """Uses only requests + websocket-client (both already in this repo's requirements)."""

    def __init__(self, cfg: Config):
        import requests
        self.cfg = cfg
        self.http = requests.Session()
        self.sol_usd = cfg.sol_usd

    def rpc(self, method, params):
        try:
            r = self.http.post(self.cfg.rpc_url, json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params},
                               timeout=8)
            return r.json().get("result") if r.status_code == 200 else None
        except Exception:
            return None

    def curves(self, keys: list[str]) -> dict[str, Curve] | None:
        out = {}
        for i in range(0, len(keys), 100):
            chunk = keys[i:i + 100]
            res = self.rpc("getMultipleAccounts", [chunk, {"encoding": "base64", "commitment": "confirmed",
                                                           "dataSlice": {"offset": 0, "length": 49}}])
            if res is None:
                return None
            for k, acc in zip(chunk, res.get("value") or []):
                if acc and acc.get("data"):
                    try:
                        out[k] = decode_curve(acc["data"][0])
                    except Exception:
                        pass
        return out

    def dev_balance(self, creator: str, mint: str) -> float | None:
        res = self.rpc("getTokenAccountsByOwner", [creator, {"mint": mint},
                                                   {"encoding": "jsonParsed", "commitment": "confirmed"}])
        if res is None:
            return None
        try:
            return sum(float(a["account"]["data"]["parsed"]["info"]["tokenAmount"]["uiAmount"] or 0)
                       for a in res.get("value") or [])
        except Exception:
            return None

    def rugcheck(self, mint: str) -> dict | None:
        try:
            r = self.http.get(f"https://api.rugcheck.xyz/v1/tokens/{mint}/report/summary", timeout=8)
            return r.json() if r.status_code == 200 else None
        except Exception:
            return None

    def refresh_sol_usd(self):
        try:
            r = self.http.get("https://api.coingecko.com/api/v3/simple/price?ids=solana&vs_currencies=usd", timeout=8)
            if r.status_code == 200:
                self.sol_usd = float(r.json()["solana"]["usd"])
        except Exception:
            pass

    def telegram(self, text: str):
        if not (self.cfg.tg_token and self.cfg.tg_chat):
            log.info("TG> %s", text.replace("\n", " | "))
            return
        try:
            self.http.post(f"https://api.telegram.org/bot{self.cfg.tg_token}/sendMessage",
                           json={"chat_id": self.cfg.tg_chat, "text": text}, timeout=10)
        except Exception as e:
            log.warning("telegram failed: %r", e)


def run(cfg: Config, run_secs: float = 0):
    import websocket   # websocket-client
    from concurrent.futures import ThreadPoolExecutor
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    store, net = Store(cfg.db_path), Net(cfg)
    pool = ThreadPoolExecutor(max_workers=6)
    lock = threading.Lock()          # one lock around the engine and the database
    engine = Engine(cfg, store, notify=lambda m: pool.submit(net.telegram, m))
    stats = {"creates": 0, "polls": 0, "poll_fail": 0, "ws_reconnects": 0}
    stop = threading.Event()

    # anything left open from before a restart cannot be priced honestly: close as a total loss
    for r in store.q("SELECT id, cost_sol, proceeds_sol FROM trades WHERE status='open'"):
        store.x("UPDATE trades SET status='closed', exit_ts=?, pnl_sol=?, exit_reason='restart_total_loss' WHERE id=?",
                (time.time(), r["proceeds_sol"] - r["cost_sol"], r["id"]))
    store.x("UPDATE tokens SET status='skipped', reason='restart' WHERE status='watching'")

    def scanner():
        backoff = 2
        while not stop.is_set():
            ws = None
            try:
                ws = websocket.create_connection(cfg.ws_url, timeout=90)
                ws.send(json.dumps({"method": "subscribeNewToken"}))
                backoff = 2
                while not stop.is_set():
                    ev = json.loads(ws.recv())
                    if ev.get("txType") == "create":
                        stats["creates"] += 1
                        with lock:
                            engine.on_create(ev, time.time())
            except Exception as e:
                log.warning("feed dropped: %r (retry in %ss)", e, backoff)
            finally:
                try:
                    ws and ws.close()
                except Exception:
                    pass
            stats["ws_reconnects"] += 1
            stop.wait(backoff)
            backoff = min(backoff * 2, 60)   # one connection, slow retries: PumpPortal bans reconnect storms

    def check(mint, creator):
        f_dev = pool.submit(net.dev_balance, creator, mint) if cfg.dev_check != "off" else None
        f_rug = pool.submit(net.rugcheck, mint) if cfg.rugcheck != "off" else None
        dev = f_dev.result() if f_dev else None
        rug = f_rug.result() if f_rug else None
        with lock:
            engine.on_checks(mint, dev, rug, time.time())

    def poller():
        delay = cfg.poll_secs
        while not stop.is_set():
            t0 = time.time()
            with lock:
                active = engine.active_curves()
            if active:
                res = net.curves(list(active))
                stats["polls"] += 1
                now = time.time()
                if res is None:
                    stats["poll_fail"] += 1
                    delay = min(delay * 1.5, 10)
                else:
                    delay = cfg.poll_secs
                to_check = []
                with lock:
                    for key, mint in active.items():
                        try:
                            if engine.on_curve(mint, (res or {}).get(key), now) == "check":
                                to_check.append((mint, engine.toks[mint].creator))
                        except Exception:
                            log.exception("engine error on %s", mint)
                for mint, creator in to_check:
                    threading.Thread(target=check, args=(mint, creator), daemon=True).start()
            stop.wait(max(0.05, delay - (time.time() - t0)))

    def reporter():
        net.refresh_sol_usd()
        net.telegram(f"Meme paper sniper started. Paper only, {cfg.trade_sol} SOL per trade, SOL ${net.sol_usd:.2f}.")
        last_board = last_px = time.time()
        while not stop.wait(30):
            with lock:
                watching, n_open = len(engine.toks), engine.n_open()
            log.info("creates=%s active=%s open=%s polls=%s fail=%s reconnects=%s", stats["creates"], watching,
                     n_open, stats["polls"], stats["poll_fail"], stats["ws_reconnects"])
            if time.time() - last_px > 600:
                net.refresh_sol_usd()
                last_px = time.time()
            if time.time() - last_board > cfg.scoreboard_hours * 3600:
                with lock:
                    text = scoreboard(store, cfg, net.sol_usd)
                net.telegram(text)
                last_board = time.time()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def do_GET(self):
            with lock:
                if self.path.startswith("/trades.csv"):
                    buf, rows = io.StringIO(), store.q("SELECT * FROM trades ORDER BY id")
                    w = csv.writer(buf)
                    if rows:
                        w.writerow(rows[0].keys())
                        w.writerows([tuple(r) for r in rows])
                    body, ctype = buf.getvalue(), "text/csv"
                else:
                    body, ctype = scoreboard(store, cfg, net.sol_usd) + f"\n\n{stats}", "text/plain; charset=utf-8"
            data = body.encode()
            self.send_response(200)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

    threads = [threading.Thread(target=f, daemon=True) for f in (scanner, poller, reporter)]
    if os.environ.get("PORT"):
        srv = ThreadingHTTPServer(("0.0.0.0", int(os.environ["PORT"])), Handler)
        threads.append(threading.Thread(target=srv.serve_forever, daemon=True))
    for t in threads:
        t.start()
    try:
        if run_secs:
            time.sleep(run_secs)
        else:
            while True:
                time.sleep(3600)
    finally:
        stop.set()
    return store, stats, net


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    run(Config(), float(os.environ.get("RUN_SECS", 0)))
