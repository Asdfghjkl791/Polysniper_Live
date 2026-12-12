"""
MEME PAPER SNIPER  -  paper trading only. No wallet, no private key, no orders.

Four parts in one process:
  1. Scanner      - free PumpPortal feed of new Pump.fun launches
  2. Risk filter  - dev buy size, serial launchers, early money flow, dev selling, RugCheck
  3. Paper entry  - simulated buy on the real bonding curve, filled at the WORST price
                    seen during the entry delay
  4. Paper exit   - take-profit ladder, stop-loss, time limit; filled at the WORST price
                    seen during the exit delay

Several entry rules run side by side as paper "twins" (A, B, C), each with its own
database file, so they can be compared on the same launches.

It also RECORDS (never trades) every coin that graduates off the bonding curve: price,
liquidity and buy/sell counts every 15s for an hour, so rules can be built from data.

Prices come straight from each coin's bonding-curve account on Solana (free public
RPC), so buy/sell quotes include real price impact. Every cost is rounded against us.
"""
import base64
import csv
import gzip
import io
import json
import logging
import os
import sqlite3
import struct
import threading
import time
from collections import deque
from dataclasses import dataclass, field, replace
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
    # extra entry rules used by the twins (0 = rule off)
    name: str = "A"
    label: str = "early: buy after 30s of buying"
    require_dip: float = 0.0        # SOL in curve must have dropped at least this much from a peak
    min_rise_60: float = 0.0        # SOL in curve must be up at least this much vs 60s ago
    early_drop_secs: float = 0.0    # stop watching early if the coin is dead by this age
    early_drop_sol: float = 0.3
    dev_sold_ok: bool = False       # allow coins whose dev already sold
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
    # graduate recorder (no trades)
    record_grads: int = _i("RECORD_GRADS", 1)
    grad_track_secs: float = _f("GRAD_TRACK_SECS", 3600)
    grad_poll_secs: float = _f("GRAD_POLL_SECS", 15)

    def ladder(self):
        out = []
        for part in self.tp_ladder.split(","):
            if ":" in part:
                g, fr = part.split(":")
                out.append((float(g), float(fr)))
        return sorted(out)


def strategies(base: Config) -> list[Config]:
    """A = the original rule (env settings apply to it). B and C are paper twins."""
    def path(tag):
        root, ext = os.path.splitext(base.db_path)
        return f"{root}_{tag}{ext}"
    all_ = [
        base,
        replace(base, name="B", label="survivor: dumped, still alive and climbing at 5 min", db_path=path("B"),
                watch_secs=300, min_window_sol=3.0, max_window_sol=40.0, max_fade=0.5, require_dip=0.25,
                min_rise_60=0.05, early_drop_secs=60, early_drop_sol=0.3, dev_sold_ok=True, max_watch=300),
        replace(base, name="C", label="strength: 5+ SOL in and still rising at 2 min", db_path=path("C"),
                watch_secs=120, min_window_sol=5.0, max_window_sol=30.0, max_fade=0.10, min_rise_60=0.10,
                early_drop_secs=45, early_drop_sol=0.5, max_watch=200),
    ]
    want = [x.strip().upper() for x in os.environ.get("STRATEGIES", "A,B,C").split(",")]
    return [c for c in all_ if c.name in want]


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
    max_dd: float = 0.0             # biggest drop from a peak seen so far (only once 0.5+ SOL was in)
    hist: deque = field(default_factory=deque)   # (time, rsol) for the last ~60s
    early_ok: bool = False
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
                if t.peak_rsol >= 0.5:
                    t.max_dd = max(t.max_dd, 1 - c.rsol / t.peak_rsol)
                t.hist.append((now, c.rsol))
                while len(t.hist) > 1 and t.hist[1][0] <= now - 60:
                    t.hist.popleft()
        if t.state == "watch":
            return self._watch(t, now)
        if t.state == "entering":
            return self._entering(t, c, now)
        if t.state in ("open", "exiting"):
            return self._position(t, c, now)
        return None

    # -- 2. risk filter, part one (money flow during the watch window)
    def _watch(self, t: Tok, now: float):
        cfg, age = self.cfg, now - t.created
        if cfg.early_drop_secs and not t.early_ok and age >= cfg.early_drop_secs:
            if t.last is None or t.last.rsol < cfg.early_drop_sol:
                t.window_sol = t.last.rsol if t.last else 0.0
                return self._skip(t, "dead_early")
            t.early_ok = True
        if age < cfg.watch_secs:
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
        if cfg.require_dip and t.max_dd < cfg.require_dip:
            return self._skip(t, "no_dip")
        if cfg.min_rise_60:
            ref = t.hist[0] if t.hist and t.hist[0][0] <= now - 45 else None
            if ref is None or c.rsol < ref[1] * (1 + cfg.min_rise_60):
                return self._skip(t, "not_climbing")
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
            elif dev_balance < t.dev_tokens * 0.9 and not cfg.dev_sold_ok:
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
                self.notify(f"[{self.cfg.name}] {'WIN' if pnl > 0 else 'LOSS'} {t.symbol}  {pnl:+.4f} SOL "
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

    out = [f"[{cfg.name}] {cfg.label}", block("Today", day0), block("All time", 0)]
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


def full_board(engines, sol_usd=0) -> str:
    return "MEME PAPER SNIPER  [paper only]\n\n" + "\n\n".join(
        scoreboard(e.store, e.cfg, sol_usd) for e in engines)


# ----------------------------------------------------------------------------- graduate recorder
GRAD_SCHEMA = """
CREATE TABLE IF NOT EXISTS grads(mint TEXT PRIMARY KEY, ts REAL, raw TEXT);
CREATE TABLE IF NOT EXISTS samples(
  mint TEXT, ts REAL, age REAL, dex TEXT, pair TEXT, price_sol REAL, price_usd REAL, liq_usd REAL, liq_sol REAL,
  buys5 INTEGER, sells5 INTEGER, vol5_usd REAL, fdv REAL);
CREATE INDEX IF NOT EXISTS samples_mint ON samples(mint, ts);
CREATE INDEX IF NOT EXISTS samples_ts ON samples(ts);
"""
SAMPLE_COLS = "mint,ts,age,dex,pair,price_sol,price_usd,liq_usd,liq_sol,buys5,sells5,vol5_usd,fdv"


def is_migration(ev: dict) -> bool:
    return bool(ev.get("mint")) and "migrat" in str(ev.get("txType", "")).lower()


def grad_samples(pairs: list, started: dict, now: float) -> list[tuple]:
    """Turn a DexScreener reply into one row per coin, using its deepest SOL pool."""
    best = {}
    for p in pairs or []:
        try:
            mint = p["baseToken"]["address"]
            liq = float((p.get("liquidity") or {}).get("usd") or 0)
            if mint in started and (mint not in best or liq > best[mint][0]):
                best[mint] = (liq, p)
        except Exception:
            continue
    rows = []
    for mint, (liq, p) in best.items():
        m5 = (p.get("txns") or {}).get("m5") or {}
        rows.append((mint, now, now - started[mint], p.get("dexId", ""), p.get("pairAddress", ""),
                     float(p.get("priceNative") or 0), float(p.get("priceUsd") or 0), liq,
                     float((p.get("liquidity") or {}).get("quote") or 0), int(m5.get("buys") or 0),
                     int(m5.get("sells") or 0), float((p.get("volume") or {}).get("m5") or 0), float(p.get("fdv") or 0)))
    return rows


def grads_csv(gstore: "Store", since: float = 0) -> str:
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(SAMPLE_COLS.split(","))
    for r in gstore.q(f"SELECT {SAMPLE_COLS} FROM samples WHERE ts>=? ORDER BY mint, ts", (since,)):
        w.writerow([round(v, 12) if isinstance(v, float) else v for v in tuple(r)])
    return buf.getvalue()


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

    def dex_pairs(self, mints: list[str]) -> list | None:
        try:
            r = self.http.get("https://api.dexscreener.com/tokens/v1/solana/" + ",".join(mints), timeout=10)
            return r.json() if r.status_code == 200 else None
        except Exception:
            return None

    def telegram_file(self, name: str, data: bytes, caption: str = ""):
        if not (self.cfg.tg_token and self.cfg.tg_chat):
            log.info("TG file> %s (%s bytes) %s", name, len(data), caption)
            return
        try:
            self.http.post(f"https://api.telegram.org/bot{self.cfg.tg_token}/sendDocument",
                           data={"chat_id": self.cfg.tg_chat, "caption": caption},
                           files={"document": (name, data)}, timeout=60)
        except Exception as e:
            log.warning("telegram file failed: %r", e)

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

    net = Net(cfg)
    pool = ThreadPoolExecutor(max_workers=8)
    lock = threading.Lock()          # one lock around the engines and the databases
    engines = [Engine(c, Store(c.db_path), notify=lambda m: pool.submit(net.telegram, m)) for c in strategies(cfg)]
    store = engines[0].store
    stats = {"creates": 0, "polls": 0, "poll_fail": 0, "ws_reconnects": 0, "grads": 0, "grad_samples": 0}
    stop = threading.Event()
    root, ext = os.path.splitext(cfg.db_path)
    gstore = Store(f"{root}_grads{ext}")
    gstore.db.executescript(GRAD_SCHEMA)
    grads = {r["mint"]: r["ts"] for r in gstore.q("SELECT mint, ts FROM grads WHERE ts>?",
                                                  (time.time() - cfg.grad_track_secs,))}

    # anything left open from before a restart cannot be priced honestly: close as a total loss
    for e in engines:
        for r in e.store.q("SELECT id, cost_sol, proceeds_sol FROM trades WHERE status='open'"):
            e.store.x("UPDATE trades SET status='closed', exit_ts=?, pnl_sol=?, exit_reason='restart_total_loss' "
                      "WHERE id=?", (time.time(), r["proceeds_sol"] - r["cost_sol"], r["id"]))
        e.store.x("UPDATE tokens SET status='skipped', reason='restart' WHERE status='watching'")

    def scanner():
        backoff = 2
        while not stop.is_set():
            ws = None
            try:
                ws = websocket.create_connection(cfg.ws_url, timeout=90)
                ws.send(json.dumps({"method": "subscribeNewToken"}))
                if cfg.record_grads:
                    ws.send(json.dumps({"method": "subscribeMigration"}))
                backoff = 2
                while not stop.is_set():
                    ev = json.loads(ws.recv())
                    if ev.get("txType") == "create":
                        stats["creates"] += 1
                        with lock:
                            for e in engines:
                                e.on_create(ev, time.time())
                    elif cfg.record_grads and is_migration(ev):
                        with lock:
                            if ev["mint"] not in grads:
                                grads[ev["mint"]] = time.time()
                                stats["grads"] += 1
                                gstore.x("INSERT OR IGNORE INTO grads(mint,ts,raw) VALUES(?,?,?)",
                                         (ev["mint"], grads[ev["mint"]], json.dumps(ev)[:2000]))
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

    def check(engine, mint, creator):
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
                per = [(e, e.active_curves()) for e in engines]
            active = {k for _, a in per for k in a}
            if active:
                res = net.curves(sorted(active))
                stats["polls"] += 1
                now = time.time()
                if res is None:
                    stats["poll_fail"] += 1
                    delay = min(delay * 1.5, 10)
                else:
                    delay = cfg.poll_secs
                to_check = []
                with lock:
                    for engine, mine in per:
                        for key, mint in mine.items():
                            try:
                                if engine.on_curve(mint, (res or {}).get(key), now) == "check":
                                    to_check.append((engine, mint, engine.toks[mint].creator))
                            except Exception:
                                log.exception("engine error on %s", mint)
                for args in to_check:
                    threading.Thread(target=check, args=args, daemon=True).start()
            stop.wait(max(0.05, delay - (time.time() - t0)))

    def grad_recorder():
        while not stop.wait(cfg.grad_poll_secs):
            now = time.time()
            with lock:
                for m in [m for m, ts in grads.items() if now - ts > cfg.grad_track_secs]:
                    del grads[m]
                live = dict(grads)
            mints = list(live)
            for i in range(0, len(mints), 30):
                pairs = net.dex_pairs(mints[i:i + 30])
                rows = grad_samples(pairs, live, time.time()) if pairs else []
                if rows:
                    with lock:
                        gstore.db.executemany(f"INSERT INTO samples({SAMPLE_COLS}) VALUES({','.join('?' * 13)})", rows)
                        gstore.db.commit()
                        stats["grad_samples"] += len(rows)

    def send_grad_export():
        with lock:
            text = grads_csv(gstore, time.time() - cfg.scoreboard_hours * 3600 - 3600)
            n = gstore.q("SELECT COUNT(*) c FROM grads WHERE ts>?", (time.time() - cfg.scoreboard_hours * 3600,))[0]["c"]
        name = "grads_" + datetime.now(ZoneInfo(cfg.tz)).strftime("%Y%m%d_%H%M") + ".csv.gz"
        net.telegram_file(name, gzip.compress(text.encode()), f"Graduate recorder: {n} coins. Send this file to Claude.")

    def reporter():
        net.refresh_sol_usd()
        net.telegram(f"Meme paper sniper started. Paper only, {cfg.trade_sol} SOL per trade, SOL ${net.sol_usd:.2f}.\n"
                     + "\n".join(f"[{e.cfg.name}] {e.cfg.label}" for e in engines))
        last_board = last_px = time.time()
        while not stop.wait(30):
            with lock:
                state = " ".join(f"{e.cfg.name}:{len(e.toks)}/{e.n_open()}" for e in engines)
                done = " ".join("{}:{}t/{:+.3f}".format(e.cfg.name, *e.store.q(
                    "SELECT COUNT(*), COALESCE(SUM(pnl_sol),0) FROM trades WHERE status='closed'")[0]) for e in engines)
            log.info("creates=%s active/open %s | closed %s | polls=%s fail=%s reconnects=%s | grads=%s tracking=%s "
                     "samples=%s", stats["creates"], state, done, stats["polls"], stats["poll_fail"],
                     stats["ws_reconnects"], stats["grads"], len(grads), stats["grad_samples"])
            if time.time() - last_px > 600:
                net.refresh_sol_usd()
                last_px = time.time()
            if time.time() - last_board > cfg.scoreboard_hours * 3600:
                with lock:
                    text = full_board(engines, net.sol_usd)
                net.telegram(text)
                if cfg.record_grads:
                    send_grad_export()
                last_board = time.time()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def do_GET(self):
            with lock:
                if self.path.startswith("/trades.csv"):
                    buf = io.StringIO()
                    w, head = csv.writer(buf), False
                    for e in engines:
                        rows = e.store.q("SELECT * FROM trades ORDER BY id")
                        if rows and not head:
                            w.writerow(["strategy"] + list(rows[0].keys()))
                            head = True
                        w.writerows([(e.cfg.name,) + tuple(r) for r in rows])
                    body, ctype = buf.getvalue(), "text/csv"
                elif self.path.startswith("/grads.csv"):
                    body, ctype = grads_csv(gstore), "text/csv"
                else:
                    body, ctype = full_board(engines, net.sol_usd) + f"\n\n{stats}", "text/plain; charset=utf-8"
            data = body.encode()
            self.send_response(200)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

    threads = [threading.Thread(target=f, daemon=True) for f in (scanner, poller, reporter)]
    if cfg.record_grads:
        threads.append(threading.Thread(target=grad_recorder, daemon=True))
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
