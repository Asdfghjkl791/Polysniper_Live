"""
MM-LIVE v1.0  -  BTC 5-minute market maker, "pair-only + settlement fix" (the paper bot's "B5 f40 po .5s tw"), with real orders.

What it does, in one paragraph
    On every BTC 5-minute Up/Down market it rests one post-only BUY order on Up and one on Down, 3c below its fair price.
    Fair price = chance BTC's 60-second average at the end beats the 60-second average before the start (how Polymarket settles),
    from Binance's price and the last 10 minutes of volatility, nudged slowly toward the market's own price.
    New positions only in the first 40% of the market; after that it only bids on the side that pairs off what it holds.
    Orders are pulled for 3 seconds whenever BTC jumps 2bp within a second. Nothing is quoted in the first 15s or the last 60s.

Built for speed
    * reacts to every Binance tick and every order-book change (no fixed 250 ms loop like the paper bot)
    * one warm HTTP/2 connection to Polymarket, kept alive; orders are signed locally in ~4 ms
    * cancel and replace are sent at the same moment, in parallel
    * fills arrive over the user websocket; nothing in the hot path waits on a slow call
    * every order's timing is recorded (decision -> sent -> answered -> seen on the websocket) and reported

Safety
    * LIVE_ENABLED must be "on" for real orders. Anything else = dry run (no orders; fills are roughly simulated from real trades)
    * post-only orders: it can never take liquidity or pay a taker fee
    * daily loss limit, minimum balance, pause when orders get slow or keep failing, pause when the Binance feed is stale
    * Polymarket "heartbeat": if this process dies, Polymarket cancels its open orders by itself within ~15 s
    * on shutdown (SIGTERM) all its open orders are cancelled
    * no location check at start; /diag shows it on demand

Railway variables (same names as the 50secmaker bot where they overlap)
    POLY_PRIVATE_KEY, POLY_FUNDER, POLY_SIG_TYPE (default 1)      wallet. Never put these anywhere but Railway variables.
    LIVE_ENABLED         off (default) | on
    ORDER_SHARES         5      shares per order (Polymarket minimum is 5)
    CAP_SHARES           15     max lopsided shares in one market before it stops adding to that side (3 x ORDER_SHARES)
    DAILY_LOSS_LIMIT     50     dollars; new entries stop for the rest of the Toronto day once settled losses reach this
    MIN_BALANCE          15     dollars; no new entries below this cash balance
    LAT_STOP             0.9    seconds; if the median of the last 10 orders is slower than this, pause entries for 60 s
    HEARTBEAT            on     Polymarket dead-man switch (it covers ALL open orders made with this wallet's API key)
    SPEED_TEST           on     at start (live only): 3 real 5-share orders at 1c, cancelled at once, to prove the keys work and time them
    TELEGRAM_TOKEN, TELEGRAM_CHAT_ID   optional alerts and summaries (send-only; it never reads messages)
    TG_SUMMARY_MIN       120    minutes between Telegram summaries (0 = off)
    DB_PATH              /data/mm_live.db  (put it on a volume)
    FILL_PAUSE           0      seconds; after a fill, no NEW entry on that side for this long (0 = off; pairing off is never blocked)
    VARIANTS             on     paper versions base, edge4, edge5, edge6 run side by side (PAPER_VARIANTS picks which)
    PAPER_TOO            off    while real orders are on, also run a paper bot in the same markets; Telegram /paper on|off changes it
    CONNECTIONS          8      connections kept open to Polymarket, one per request in flight (0 = the library's single shared one)
    PROBE                on     automatic speed checks while no real orders go out; PROBE_MIN (3) minutes apart
    REPRICE              1      move a resting order only when the price it wants is this many cents away; Telegram /reprice changes it
    MAX_SHARES           50     the most Telegram /size allows
    BEHIND_BID           0      1 = never be the best bid (bid 1c under everyone else's best); Telegram /behind changes it
    BN_SECOND            on     second Binance connection; whichever delivers a price first is used
"""
import os, sys, time, json, math, sqlite3, threading, logging, signal, queue, re, subprocess, zlib
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from zoneinfo import ZoneInfo
import requests
import websocket

VERSION = "5.4"
COIN = os.environ.get("COIN", "BTC").strip().upper() or "BTC"      # set by the bot itself for its extra-coin processes; leave it unset in Railway
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] " + ("" if COIN == "BTC" else f"COIN {COIN} ") + "%(message)s", stream=sys.stdout)
log = logging.getLogger("mm")
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("py_clob_client_v2").setLevel(logging.CRITICAL)   # we log rejected orders ourselves, once

# ── settings ─────────────────────────────────────────────────────────────────
envf = lambda k, d: float(os.environ.get(k, d))
on_ = lambda k, d: os.environ.get(k, d).strip().lower() in ("1", "true", "yes", "on")
LIVE = on_("LIVE_ENABLED", "off")
LIVE_SET = LIVE          # what Railway says, even if a check at start later turns real orders off
POLY_PRIVATE_KEY = os.environ.get("POLY_PRIVATE_KEY", "").strip()
if COIN != "BTC":            # extra coins are paper only: no key, no real orders, whatever the settings say
    LIVE = LIVE_SET = False
    POLY_PRIVATE_KEY = ""
POLY_FUNDER = os.environ.get("POLY_FUNDER", "").strip()
POLY_SIG_TYPE = int(os.environ.get("POLY_SIG_TYPE", "1"))
SIZE = envf("ORDER_SHARES", 5)
CAP = envf("CAP_SHARES", 3 * SIZE)
CAP_SET = "CAP_SHARES" in os.environ     # a fixed cap from Railway; otherwise the cap follows /size (3 orders)
MAX_SHARES = envf("MAX_SHARES", 50)      # the most /size will allow
DAILY_LOSS_LIMIT = envf("DAILY_LOSS_LIMIT", 50)
MIN_BALANCE = envf("MIN_BALANCE", 15)
LAT_STOP = envf("LAT_STOP", 0.9)
HEARTBEAT = on_("HEARTBEAT", "on")
SPEED_TEST = on_("SPEED_TEST", "on")
TG_TOKEN = os.environ.get("TELEGRAM_TOKEN", "").strip()
TG_CHAT = os.environ.get("TELEGRAM_CHAT_ID", "").strip()
TG_SUMMARY_MIN = envf("TG_SUMMARY_MIN", 120)
DB_PATH = os.environ.get("DB_PATH", "/data/mm_live.db")
QUIET_SKIP_BP = envf("QUIET_SKIP_BP", 10)
# Paper versions that run side by side with the main bot in the same markets, each with its own pretend orders and positions.
# Their rules are fixed here, so each one stays exactly the version that was tested; "main" follows the Telegram switches.
VARIANT_DEFS = {
    "base":  dict(min_edge=0, behind=0, fill_pause=0, reprice=1, quiet=0),
    "edge4": dict(min_edge=4, behind=0, fill_pause=0, reprice=1, quiet=0),
    "edge5": dict(min_edge=5, behind=0, fill_pause=0, reprice=1, quiet=0),
    "edge6": dict(min_edge=6, behind=0, fill_pause=0, reprice=1, quiet=0),
    # the other paper bot's four strategies: pricing OLD (BTC price at that instant) or FIXED (60 s averages, as the market settles),
    # and after the first 2 minutes pair-only (keep pairing the short side) or survivor (stop bidding, hold to the result)
    # base with the other paper bot's fill rule: also filled by trades AT our price, once everything ahead of us in line has traded
    "baseq":   dict(min_edge=0, behind=0, fill_pause=0, reprice=1, quiet=0, fill="queue"),
    # exact copies of the other paper bot's pair-only FIXED engine (its own order handling, timing and fills), to find why its numbers differ:
    #   copy    = everything as it does: 50 shares, cap 150, a replaced bid goes live 0.5 s after the decision while the old one dies at the same moment
    #   copy5   = the same at our size: 5 shares, cap 15, and nothing under Polymarket's 5-share minimum can be posted
    #   copyser = copy, but with orders handled the way real ones must be: a bid can only be cancelled once it has landed, at the speed real orders have now
    "copy":    dict(engine="copy", size=50, cap=150, minsz=1, serial=False, quiet=0),
    "copy5":   dict(engine="copy", size=5, cap=15, minsz=5, serial=False, quiet=0),
    "copyser": dict(engine="copy", size=50, cap=150, minsz=1, serial=True, quiet=0),
    # the other paper bot's TAKER rule, on our fresh data: every 250 ms, buy a side at its best ask when fair - ask - taker fee >= margin;
    # 50 shares, at most 100 net on one side, at most one order per side per second, held to the result. The order "arrives" after the delay
    # and fills only against asks still shown then, at the decision's price or better; shares we took are not counted again until the book changes.
    "tk3":     dict(engine="taker", margin=3, lat=0.25, size=50, cap=100, quiet=0),
    "tk3s":    dict(engine="taker", margin=3, lat=0.5, size=50, cap=100, quiet=0),
    "tk5":     dict(engine="taker", margin=5, lat=0.25, size=50, cap=100, quiet=0),
    "tk7":     dict(engine="taker", margin=7, lat=0.25, size=50, cap=100, quiet=0),     # pickier: 7c edge
    "tk12":    dict(engine="taker", margin=12, lat=0.25, size=50, cap=100, quiet=0),    # 12c edge
    "tk15":    dict(engine="taker", margin=15, lat=0.25, size=50, cap=100, quiet=0),    # 15c edge
    "tk14m":   dict(engine="taker", margin=14, lat=0.25, size=50, cap=100, quiet=0, move=5),    # 14c edge, and the coin moved that way in the last 5 s
    "tk14m5":  dict(engine="taker", margin=14, lat=0.25, size=5, cap=10, quiet=0, move=5),     # the same with 5-share orders
    "tk14s":   dict(engine="taker", margin=14, lat=0.25, size=50, cap=100, quiet=0, move=5, hold=10, once=True),   # tk14m, one buy per market, sold again after 10 s
    "tk14s5":  dict(engine="taker", margin=14, lat=0.25, size=5, cap=10, quiet=0, move=5, hold=10, once=True),     # the same with 5-share orders
    "tk3r":    dict(engine="taker", margin=3, lat=None, size=50, cap=100, quiet=0),   # delay = how long real orders take right now
    # the same taker rule, but BTC's price comes from whichever exchange moved last (Binance, Coinbase or Kraken, the latter two
    # converted to Binance's level): if Coinbase or Kraken reach Amsterdam first, the fair price moves sooner
    "tkf":     dict(engine="taker", margin=3, lat=0.25, size=50, cap=100, quiet=0, feed="fast"),
    "tkf5":    dict(engine="taker", margin=5, lat=0.25, size=50, cap=100, quiet=0, feed="fast"),
    # the taker rule run both ways: it also SELLS shares it holds when bid - fair - fee >= margin (fair says the side is worth clearly less)
    "tk3x":    dict(engine="taker", margin=3, lat=0.25, size=50, cap=100, quiet=0, sell=True),
    # EXACT settlement pricing: these markets settle on Chainlink's 60-second average BTC/USD at the open vs at the close.
    # The start line is read straight from Polymarket's own Chainlink average feed, and in the last minute the part of the closing
    # average that is already locked in is counted exactly. No nudging toward the market's price.
    #   lx3 / lx1 = buy in the LAST minute (60 s to 2 s before the close) when exact fair - ask - fee >= 3c / 1c
    #   lx3r      = lx3 at the speed real orders have right now
    #   fx3       = the exact fair price earlier in the market (15 s after the open to 60 s before the close), 3c
    "lx3":     dict(engine="taker", margin=3, lat=0.25, size=50, cap=100, quiet=0, model="exact", win="late"),
    "lx1":     dict(engine="taker", margin=1, lat=0.25, size=50, cap=100, quiet=0, model="exact", win="late"),
    "lx3r":    dict(engine="taker", margin=3, lat=None, size=50, cap=100, quiet=0, model="exact", win="late"),
    "fx3":     dict(engine="taker", margin=3, lat=0.25, size=50, cap=100, quiet=0, model="exact", win="full"),
    "tk5x":    dict(engine="taker", margin=5, lat=0.25, size=50, cap=100, quiet=0, sell=True),
    "old":     dict(min_edge=0, behind=0, fill_pause=0, reprice=1, quiet=0, price="old", after="pair"),
    "surv":    dict(min_edge=0, behind=0, fill_pause=0, reprice=1, quiet=0, price="fixed", after="survivor"),
    "survold": dict(min_edge=0, behind=0, fill_pause=0, reprice=1, quiet=0, price="old", after="survivor"),
}
PAPER_VARIANTS = [v.strip() for v in os.environ.get("PAPER_VARIANTS", "tk3,tk5,tk7,tk12,tk15,tk14m,tk14m5,tk14s,tk14s5,tk3r,tk3x,tk5x,lx3,lx1,lx3r,fx3").split(",") if v.strip() in VARIANT_DEFS]    # sit out a market if BTC moved less than this (bp, high-low) in the 5 min before it opens; 0 = off
CANCEL_MODE = os.environ.get("CANCEL_MODE", "batch").strip().lower()   # batch | single (Telegram /cancelmode)
PAPER_TOO = on_("PAPER_TOO", "off")      # while real orders are on, also run a separate paper bot in the same markets (Telegram /paper on|off)
REPRICE = int(envf("REPRICE", 1))       # move a resting order only when the price it wants is this many cents away (1 = every cent, as before)
BEHIND_BID = int(envf("BEHIND_BID", 0))  # 1 = never be the best bid: bid at least 1c under the best bid of everyone else (0 = off)
FILL_PAUSE = envf("FILL_PAUSE", 0)        # seconds: after a fill, no NEW entry on that same side for this long (pairing off is never blocked). 0 = off
BN_SECOND = on_("BN_SECOND", "on")         # second Binance connection: whichever delivers a price first is used
SIM_LAT = envf("SIM_LAT", 0.25)            # dry run only: pretend an order / cancel takes this long

# the strategy (identical to the paper bot's "B5 f40 po .5s tw q10" / "TWIN q10"; change only after testing on paper)
ASSET, TF = COIN, 5
SLUG = f"{COIN.lower()}-updown-5m-"
LEN = TF * 60
MARGIN_C = 3            # bid this many cents under fair
STOP_AT = 0.4           # new entries only in the first 40% of the market
START_S, END_S = 15, 60 # no quotes in the first 15 s and the last 60 s
ZONE_LO, ZONE_HI = 15, 85
JUMP_BP, PULL_S = 2.0, 3.0
MIN_ORDER = 5.0         # fallback minimum order size (shares) when Polymarket does not say; each market's own minimum is read when it opens
FEED_STALE = 1.5        # seconds without a Binance price = stand aside
BOOK_STALE = 5.0
TAKER_FEE = envf("TAKER_FEE", 0.05)     # taker fee rate when a market does not state its own: fee per share = rate x p x (1 - p)

GAMMA = "https://gamma-api.polymarket.com"
DATA_API = "https://data-api.polymarket.com"
CLOB_BASE = "https://clob.polymarket.com"
PM_WS = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
USER_WS = "wss://ws-subscriptions-clob.polymarket.com/ws/user"
BN_WS = f"wss://data-stream.binance.vision/stream?streams={COIN.lower()}usdt@bookTicker/{COIN.lower()}usdt@aggTrade"
BN_WS2 = f"wss://stream.binance.com:9443/stream?streams={COIN.lower()}usdt@bookTicker/{COIN.lower()}usdt@aggTrade"
BN_LAG_WS = f"wss://data-stream.binance.vision/ws/{COIN.lower()}usdt@miniTicker"
TOR = ZoneInfo("America/Toronto")
day_of = lambda t: datetime.fromtimestamp(t, TOR).strftime("%Y-%m-%d")
hm = lambda t: datetime.fromtimestamp(t, TOR).strftime("%H:%M:%S")

STOP = threading.Event()
EV = threading.Event()                      # "something changed, re-check the quotes"
POOL = ThreadPoolExecutor(max_workers=6)        # slow side jobs: Telegram, order checks, diagnostics
POST_POOL = ThreadPoolExecutor(max_workers=6)   # new orders only
CX_POOL = ThreadPoolExecutor(max_workers=6)     # cancels only - never queued behind orders or side jobs
PAPER_POOL = ThreadPoolExecutor(max_workers=96)  # pretend orders and cancels of every paper version (each waits out its pretend time, so plenty of room): never in the live bot's way
JUMPQ = queue.Queue()                           # jump pulls: sent by their own threads the moment a jump is seen
_errs = {}


def secs(x):
    """a time in seconds as people read it: 0.04 s, 0.30 s, 2.50 s"""
    return f"{x:.2f} s"


def err(where, e):
    n = _errs.get(where, 0) + 1
    _errs[where] = n
    if n <= 5 or n % 100 == 0:
        log.warning(f"{where}: {type(e).__name__}: {str(e)[:300]} (#{n})")


def tg(msg):
    if not (TG_TOKEN and TG_CHAT):
        return
    def send():
        try:
            requests.post(f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage",
                          data={"chat_id": TG_CHAT, "text": ("MM-LIVE: " + msg)[:4000], "disable_web_page_preview": "true"}, timeout=15)
        except Exception as e:
            err("tg", e)
    POOL.submit(send)


def ncdf(x):
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


# ── database (written by its own thread, never in the hot path) ──────────────
DBQ = queue.Queue()
DB_FILE = [DB_PATH]


def db_worker():
    try:
        d = os.path.dirname(DB_PATH)
        if d:
            os.makedirs(d, exist_ok=True)
        con = sqlite3.connect(DB_PATH)
    except Exception as e:
        log.warning(f"database at {DB_PATH} not usable ({e}); using ./mm_live.db")
        con = sqlite3.connect("mm_live.db")
        DB_FILE[0] = "mm_live.db"
    con.execute("PRAGMA journal_mode=WAL")
    con.executescript("""
    create table if not exists orders(id text primary key, o int, side int, px int, size real, matched real default 0, status text, live int,
        t_dec real, t_sent real, t_resp real, t_ws real, t_cx_dec real, t_cx_resp real, fair real, mid real, bb int, ba int, sec_left real, net_before real, note text);
    create table if not exists fills(ts real, id text, o int, side int, px int, qty real, src text, live int, variant text);
    create table if not exists markets(o int, cond text, live int, up_sh real, up_cost real, dn_sh real, dn_cost real, result text, pnl real, day text, settled real,
        kt real, official_start real, official_end real, rules text, variant text default 'main', primary key (o, live, variant));
    create table if not exists calib(ts real, o int, secs_left int, fair_exact real, cl_start real, basis_bp real, btc real,
        up_bid int, up_ask int, dn_bid int, dn_ask int, up_bid_sz real, up_ask_sz real, dn_bid_sz real, dn_ask_sz real);
    create table if not exists events(ts real, kind text, note text);
    """)
    for sql in ("alter table orders add column t_jump real", "alter table markets add column rules text", "alter table fills add column live int",
                "alter table fills add column variant text", "alter table orders add column variant text"):
        try:
            con.execute(sql)
        except Exception:
            pass
    if sorted(r[1] for r in con.execute("pragma table_info(markets)") if r[5]) != ["live", "o", "variant"]:   # older database -> one row per market, mode and version
        have = [r[1] for r in con.execute("pragma table_info(markets)")]
        cols = [c for c in "o,cond,live,up_sh,up_cost,dn_sh,dn_cost,result,pnl,day,settled,kt,official_start,official_end,rules".split(",") if c in have]
        cl = ",".join(cols)
        con.executescript(f"""
        alter table markets rename to markets_old;
        create table markets(o int, cond text, live int, up_sh real, up_cost real, dn_sh real, dn_cost real, result text, pnl real, day text, settled real,
            kt real, official_start real, official_end real, rules text, variant text default 'main', primary key (o, live, variant));
        insert or ignore into markets({cl}, variant) select {cl}, 'main' from markets_old;
        drop table markets_old;
        """)
        log.info("database: markets now kept per market, mode (live / paper) and version")
    con.commit()
    last = time.time()
    while True:
        try:
            item = DBQ.get(timeout=1)
        except queue.Empty:
            item = None
        try:
            if item is not None:
                if isinstance(item, tuple) and item and item[0] == "__query__":
                    _, sql, params, box, done = item
                    try:
                        box.append(con.execute(sql, params).fetchall())
                    except Exception as e:
                        box.append(e)
                    done.set()
                else:
                    con.execute(*item)
            if time.time() - last > 1 or (item is None):
                con.commit()
                last = time.time()
        except Exception as e:
            err("db", e)


def db(sql, params=()):
    DBQ.put((sql, params))


def db_query(sql, params=(), timeout=10):
    box, done = [], threading.Event()
    DBQ.put(("__query__", sql, params, box, done))
    if not done.wait(timeout) or not box or isinstance(box[0], Exception):
        return []
    return box[0]


def event(kind, note=""):
    log.info(f"[{kind}] {note}")
    db("insert into events values(?,?,?)", (time.time(), kind, note[:500]))


# ── market tape: a recording of the real market, for replaying any rule on past days ──
# one gzip file per UTC hour in <database folder>/tape. Lines (times in ms):
#   M,recv,o,up_token,down_token                         a market we follow
#   S,recv,pm_ts,o,U|D,bids,asks                         full book snapshot (price:size;price:size... cents, best first)
#   C,recv,pm_ts,o,U|D,B|A,price,size,best_bid,best_ask  one price level changed (size 0 = gone)
#   X,recv,pm_ts,o,U,B|A,price,size,best_bid,best_ask    a change on Up together with its exact mirror on Down (Down price = 100 - price, other side)
#   K,recv,pm_ts,o,U|D,bids,asks                         our own copy of the book every 5 s, so a replay never drifts
# Levels more than TAPE_DEPTH cents from the best price are left out (no rule here ever trades there).
#   T,recv,pm_ts,o,U|D,BUY|SELL,price,size               a trade print (taker side, on the token named)
#   B,recv,mid                                           Binance BTCUSDT mid, when it changes (at most every 20 ms)
#   F,recv,o,rate                                        the market's taker fee rate
#   P,recv,o,price_to_beat                               official start price (Chainlink 60 s average at the open)
#   R,recv,o,UP|DOWN,price_to_beat,final_price           market result
import gzip, shutil
TAPE_ON = on_("TAPE", "on")
TAPE_DAYS = envf("TAPE_DAYS", 7)
TAPE_DEPTH = int(envf("TAPE_DEPTH", 15))
TAPE_KEEP_FREE_MB = envf("TAPE_KEEP_FREE_MB", 1000)      # the oldest hours are deleted to keep this much of the disk free


class TAPE:
    q = queue.Queue(maxsize=200000)
    dir = os.path.join(os.path.dirname(DB_PATH) or ".", "tape")
    status = "off" if not TAPE_ON else "starting"
    lines = 0
    dropped = 0
    bn_t = 0.0
    bn_mid = 0.0
    snap_t = {}           # o -> when our own book copy was last written
    markets = {}          # o -> (up token, down token), for the results


def tape(line):
    if TAPE.status in ("recording", "starting"):
        try:
            TAPE.q.put_nowait(line)
        except queue.Full:
            TAPE.dropped += 1


def tape_worker():
    if not TAPE_ON:
        return
    last_check = 0.0
    while not STOP.is_set():
        try:
            now = time.time()
            if now - last_check > 60:
                last_check = now
                os.makedirs(TAPE.dir, exist_ok=True)
                fs = sorted(f for f in os.listdir(TAPE.dir) if f.endswith(".csv.gz"))
                for f in fs[:-1]:              # keep TAPE_DAYS days, and never let the recording fill the disk: the oldest hours go first
                    p = os.path.join(TAPE.dir, f)
                    if now - os.path.getmtime(p) > TAPE_DAYS * 86400 or shutil.disk_usage(TAPE.dir).free < TAPE_KEEP_FREE_MB * 1e6:
                        os.remove(p)
                free = shutil.disk_usage(TAPE.dir).free
                if free < 500e6:
                    if TAPE.status != "paused (disk nearly full)":
                        log.info(f"tape PAUSED: only {free / 1e6:.0f} MB free")
                    TAPE.status = "paused (disk nearly full)"
                elif TAPE.status != "recording":
                    TAPE.status = "recording"
                    log.info(f"tape recording to {TAPE.dir} ({free / 1e9:.1f} GB free)")
            batch = []
            try:
                batch.append(TAPE.q.get(timeout=1.0))
                while len(batch) < 20000:
                    batch.append(TAPE.q.get_nowait())
            except queue.Empty:
                pass
            if not batch:
                continue
            name = datetime.fromtimestamp(time.time(), timezone.utc).strftime("%Y-%m-%d-%H") + ".csv.gz"
            # each batch is its own complete gzip piece, so a file can be read at any moment and a crash loses at most one batch
            with open(os.path.join(TAPE.dir, name), "ab") as f:
                f.write(gzip.compress(("\n".join(batch) + "\n").encode(), compresslevel=6))
            TAPE.lines += len(batch)
            time.sleep(0.5)                                  # bigger batches compress better
        except Exception as e:
            err("tape", e)
            time.sleep(2)


def tape_market(o, toks):
    if o not in TAPE.markets:
        TAPE.markets[o] = tuple(toks)
        tape(f"M,{int(time.time() * 1000)},{o},{toks[0]},{toks[1]}")


def tape_book(tag, r, ts, o, sd, bids, asks):
    bb, ba = max(bids, default=0), min(asks, default=100)
    b = ";".join(f"{p}:{bids[p]:g}" for p in sorted(bids, reverse=True) if bb - p <= TAPE_DEPTH)
    a = ";".join(f"{p}:{asks[p]:g}" for p in sorted(asks) if p - ba <= TAPE_DEPTH)
    return f"{tag},{r},{ts},{o},{sd},{b},{a}"


def tape_snap(m, now):
    """our own copy of the book, every 5 s"""
    if now - TAPE.snap_t.get(m.o, 0) < 5 or m.book[0].ts <= 0 or m.book[1].ts <= 0:
        return
    TAPE.snap_t[m.o] = now
    if len(TAPE.snap_t) > 20:
        for k in sorted(TAPE.snap_t)[:10]:
            TAPE.snap_t.pop(k, None)
    for i, sd in ((0, "U"), (1, "D")):
        tape(tape_book("K", int(now * 1000), "", m.o, sd, m.book[i].bids, m.book[i].asks))


def tape_msg(o, toks, msg, recv):
    """write one Polymarket market message to the tape"""
    et = msg.get("event_type")
    r = int(recv * 1000)
    ts = msg.get("timestamp") or ""
    if et == "book":
        tok = str(msg.get("asset_id"))
        if tok not in toks:
            return
        sd = "U" if tok == toks[0] else "D"
        bids = {round(float(x["price"]) * 100): float(x["size"]) for x in msg.get("bids") or [] if float(x["size"]) > 0}
        asks = {round(float(x["price"]) * 100): float(x["size"]) for x in msg.get("asks") or [] if float(x["size"]) > 0}
        tape(tape_book("S", r, ts, o, sd, bids, asks))
    elif et == "price_change":
        ups, downs = {}, []
        for ch in msg.get("price_changes") or []:
            tok = str(ch.get("asset_id"))
            if tok not in toks:
                continue
            bb = round(float(ch["best_bid"]) * 100) if ch.get("best_bid") not in (None, "") else ""
            ba = round(float(ch["best_ask"]) * 100) if ch.get("best_ask") not in (None, "") else ""
            k = "B" if str(ch.get("side", "")).upper() == "BUY" else "A"
            c = (k, round(float(ch["price"]) * 100), f"{float(ch['size']):g}", bb, ba)
            if tok == toks[0]:
                ups.setdefault(c, 0)
                ups[c] += 1
            else:
                downs.append(c)
        both = []
        rest = []
        for k, p, z, bb, ba in downs:
            mir = ("A" if k == "B" else "B", 100 - p, z, 100 - ba if ba != "" else "", 100 - bb if bb != "" else "")
            if ups.get(mir, 0) > 0:
                ups[mir] -= 1
                both.append(mir)
            else:
                rest.append((k, p, z, bb, ba))
        for tag, sd, cs in (("X", "U", both), ("C", "U", [c for c, n in ups.items() for _ in range(n)]), ("C", "D", rest)):
            for k, p, z, bb, ba in cs:
                ref = bb if k == "B" else ba
                if ref != "" and (ref - p if k == "B" else p - ref) > TAPE_DEPTH:
                    continue
                tape(f"{tag},{r},{ts},{o},{sd},{k},{p},{z},{bb},{ba}")
    elif et == "last_trade_price":
        tok = str(msg.get("asset_id"))
        if tok not in toks:
            return
        tape(f"T,{r},{ts},{o},{'U' if tok == toks[0] else 'D'},{str(msg.get('side', '')).upper()},{round(float(msg['price']) * 100)},{float(msg['size']):g}")


def tape_results_step(now, done):
    """results of every market we recorded, whether or not anything traded"""
    for o in sorted(TAPE.markets):
        if o in done or now < o + 300 + 60 or now - done.get(("t", o), 0) < 30:
            continue
        done[("t", o)] = now
        if now > o + 300 + 7200:
            done[o] = True
            continue
        try:
            arr = requests.get(f"{GAMMA}/events", params={"slug": f"{SLUG}{o}"}, timeout=6).json()
            op = [float(x) for x in json.loads(((arr[0].get("markets") or [{}])[0]).get("outcomePrices") or "[]")]
            meta = arr[0].get("eventMetadata") or {}
            if len(op) == 2 and max(op) >= 0.99:
                tape(f"R,{int(now * 1000)},{o},{'UP' if op[0] > op[1] else 'DOWN'},{meta.get('priceToBeat', '')},{meta.get('finalPrice', '')}")
                done[o] = True
        except Exception as e:
            err("tape result", e)
    if len(TAPE.markets) > 600:
        for o in sorted(TAPE.markets)[:300]:
            TAPE.markets.pop(o, None)


def tape_line():
    try:
        fs = [f for f in os.listdir(TAPE.dir)] if os.path.isdir(TAPE.dir) else []
        tot = sum(os.path.getsize(os.path.join(TAPE.dir, f)) for f in fs)
        free = shutil.disk_usage(TAPE.dir).free / 1e9 if os.path.isdir(TAPE.dir) else 0
    except Exception:
        fs, tot, free = [], 0, 0
    return (f"REPORT tape: {TAPE.status}, {TAPE.lines} lines written, {TAPE.dropped} dropped, {len(fs)} hour files, {tot / 1e6:.0f} MB on disk, "
            f"{free:.1f} GB free, kept {TAPE_DAYS:g} days")


class DIAG:
    """how old our data is by the time the bot has dealt with it (the exchange's own time stamp vs our clock), and how long the bot's loops stall"""
    bn = deque(maxlen=20000)       # Binance: seconds from Binance stamping a trade to our feed thread reaching it (same connection as the prices)
    pm = deque(maxlen=20000)       # Polymarket: seconds from its stamp on a book change / trade to our market thread reaching it
    loop_gap = 0.0                 # longest wait between two passes of the quote loop
    loop_dur = 0.0                 # longest single pass of the quote loop


def diag_line():
    def q(dq):
        v = sorted(dq)
        dq.clear()
        if not v:
            return "no data"
        return f"usual {v[len(v) // 2]:.2f} s, slow 1-in-20 {v[int(len(v) * 0.95)]:.2f} s, worst {v[-1]:.2f} s ({len(v)} checks)"
    g, d = DIAG.loop_gap, DIAG.loop_dur
    DIAG.loop_gap = DIAG.loop_dur = 0.0
    return f"REPORT data age: Binance {q(DIAG.bn)} | Polymarket {q(DIAG.pm)} | quote loop longest gap {g:.2f} s, longest pass {d:.2f} s | markets being run {len(MK)}"


# ── Binance price ────────────────────────────────────────────────────────────
class PX:
    mid = 0.0
    t = 0.0                      # when the last price arrived
    h1 = deque()                 # (t, mid) for the last second
    sec = deque(maxlen=1300)     # one sample a second
    sig = 0.0                    # volatility per sqrt(second), last 10 minutes
    pull_until = 0.0
    jump_t = 0.0                 # when the last 2bp jump arrived (bot's clock, same as COMBO's t0)
    jumps = 0
    msgs = 0
    lock = threading.Lock()
    last_u = 0                   # Binance's own update number: the same price arriving again on the other connection is dropped
    wins = {}                    # connection name -> how many prices it delivered first
    lag = deque(maxlen=4000)     # (t, seconds between Binance stamping a message and us receiving it)


def on_tick(name, d, now):
    """one Binance best-bid/ask update. Returns True if it was new (not already delivered by the other connection)."""
    mid = (float(d["b"]) + float(d["a"])) / 2
    jumped = False
    with PX.lock:
        u = d.get("u")
        if u is not None:
            if u <= PX.last_u:
                return False
            PX.last_u = u
        PX.msgs += 1
        PX.wins[name] = PX.wins.get(name, 0) + 1
        h = PX.h1
        h.append((now, mid))
        while h and now - h[0][0] > 1.0:
            h.popleft()
        PX.mid, PX.t = mid, now
        if now - TAPE.bn_t >= 0.02 and mid != TAPE.bn_mid or now - TAPE.bn_t >= 0.5:
            TAPE.bn_t, TAPE.bn_mid = now, mid
            tape(f"B,{int(now * 1000)},{mid:.8g}")
        with FX.lock:
            fx_jump("bn", now, mid)
        if not PX.sec or now - PX.sec[-1][0] >= 1.0:
            PX.sec.append((now, mid))
        if len(h) > 1:
            mv = (mid / h[0][1] - 1) * 1e4
            jb = JUMP_BP
            if RUN.slow_guard:
                L = lat_now()
                if L is not None and L >= 0.4:
                    jb = min(JUMP_BP, 1.0)
            if abs(mv) >= jb and now > PX.pull_until - PULL_S + 1.0:
                PX.jumps += 1
                PX.pull_until = now + PULL_S
                PX.jump_t = now
                jumped = True
    if jumped:
        fast_pull(now)
    EV.set()
    return True


class FX:
    """BTC from Coinbase and Kraken: only used by the 'fast feed' paper versions and to measure which exchange moves first"""
    lock = threading.Lock()
    mid = {"cb": 0.0, "kr": 0.0}
    t = {"cb": 0.0, "kr": 0.0}
    basis = {"cb": 0.0, "kr": 0.0}          # Binance price / that exchange's price, smoothed over about a minute (USDT vs USD)
    msgs = {"cb": 0, "kr": 0}
    h1 = {"bn": deque(), "cb": deque(), "kr": deque()}
    cool = {"bn": 0.0, "cb": 0.0, "kr": 0.0}
    jumps = {"bn": deque(maxlen=400), "cb": deque(maxlen=400), "kr": deque(maxlen=400)}   # (time, +1/-1) of each 2bp-in-1s move as seen here
    age = {"cb": deque(maxlen=20000)}
    leads = {"cb": deque(maxlen=3000), "kr": deque(maxlen=3000)}   # seconds by which that exchange showed a jump before Binance did (negative = after)


def fx_jump(src, now, mid):
    """note a 2bp-in-1s move on one exchange (as it reached us) and pair it with the same move on Binance, whichever came first;
    called with FX.lock held"""
    h = FX.h1[src]
    h.append((now, mid))
    while h and now - h[0][0] > 1.0:
        h.popleft()
    if len(h) < 2 or now < FX.cool[src]:
        return
    mv = (mid / h[0][1] - 1) * 1e4
    if abs(mv) < 2.0:
        return
    sg = 1 if mv > 0 else -1
    FX.cool[src] = now + 1.0
    rec = [now, sg, False]
    FX.jumps[src].append(rec)
    others = ("cb", "kr") if src == "bn" else ("bn",)
    for o in others:
        for r in reversed(FX.jumps[o]):
            if now - r[0] > 1.5:
                break
            if r[1] == sg and not (r[2] if src == "bn" else (len(r) > 3 and src in r[3])):
                if src == "bn":                     # the other exchange showed it first
                    r[2] = True
                    FX.leads[o].append(now - r[0])
                else:                               # Binance showed it first
                    r.append(set()) if len(r) == 3 else None
                    r[3].add(src)
                    rec[2] = True
                    FX.leads[src].append(r[0] - now)
                break


def fx_tick(src, mid, now):
    with FX.lock:
        FX.mid[src], FX.t[src] = mid, now
        FX.msgs[src] += 1
        if PX.mid > 0 and now - PX.t < 2.0:
            r = PX.mid / mid
            b = FX.basis[src]
            FX.basis[src] = r if b == 0 else b + 0.002 * (r - b)
        fx_jump(src, now, mid)


def fast_mid():
    """BTC at Binance's level, from whichever exchange updated last"""
    best, bt = PX.mid, PX.t
    with FX.lock:
        for k in ("cb", "kr"):
            if FX.basis[k] > 0 and FX.t[k] > bt and FX.t[k] - PX.t < 5.0:
                best, bt = FX.mid[k] * FX.basis[k], FX.t[k]
    return best


def coinbase_worker():
    back = 1.0
    while not STOP.is_set():
        ws = None
        try:
            ws = websocket.create_connection("wss://ws-feed.exchange.coinbase.com", timeout=10)
            ws.settimeout(10)
            ws.send(json.dumps({"type": "subscribe", "product_ids": ["BTC-USD"], "channels": ["ticker"]}))
            log.info("coinbase connected")
            back = 1.0
            while not STOP.is_set():
                d = json.loads(ws.recv())
                if d.get("type") != "ticker" or not d.get("best_bid"):
                    continue
                now = time.time()
                fx_tick("cb", (float(d["best_bid"]) + float(d["best_ask"])) / 2, now)
                try:
                    ts = datetime.fromisoformat(str(d["time"]).replace("Z", "+00:00")).timestamp()
                    FX.age["cb"].append(now - ts)
                except Exception:
                    pass
        except Exception as e:
            err("coinbase", e)
        try:
            if ws:
                ws.close()
        except Exception:
            pass
        time.sleep(back)
        back = min(60.0, back * 2)


def kraken_worker():
    back = 1.0
    while not STOP.is_set():
        ws = None
        try:
            ws = websocket.create_connection("wss://ws.kraken.com/v2", timeout=10)
            ws.settimeout(10)
            ws.send(json.dumps({"method": "subscribe", "params": {"channel": "ticker", "symbol": ["BTC/USD"], "event_trigger": "bbo"}}))
            log.info("kraken connected")
            back = 1.0
            while not STOP.is_set():
                d = json.loads(ws.recv())
                if d.get("channel") != "ticker":
                    continue
                for x in d.get("data") or []:
                    if x.get("bid") and x.get("ask"):
                        fx_tick("kr", (float(x["bid"]) + float(x["ask"])) / 2, time.time())
        except Exception as e:
            err("kraken", e)
        try:
            if ws:
                ws.close()
        except Exception:
            pass
        time.sleep(back)
        back = min(60.0, back * 2)


CHAINLINK_KEY = os.environ.get("CHAINLINK_API_KEY", "").strip()   # optional: a Chainlink Data Streams key ID for the live average feed


class PTB:
    """official start prices ('price to beat') read from Polymarket for each market: the start line without the live feed,
    and, compared with Binance over the same minute, the Binance -> Chainlink conversion"""
    got = {}                    # market start -> official start price
    first_seen = deque(maxlen=200)   # seconds after the open when it was first published
    basis = 0.0
    n = 0


def ptb_worker():
    tried = {}
    rdone = {}
    while not STOP.is_set():
        time.sleep(2.0)
        now = time.time()
        try:
            tape_results_step(now, rdone)
        except Exception as e:
            err("tape results", e)
        if len(rdone) > 3000:
            rdone.clear()
        for o in sorted({k[0] for k in list(MK)}):
            if o in PTB.got or now < o + 3 or now - tried.get(o, 0) < 5:
                continue
            tried[o] = now
            try:
                arr = requests.get(f"{GAMMA}/events", params={"slug": f"{SLUG}{o}"}, timeout=6).json()
                v = (arr[0].get("eventMetadata") or {}).get("priceToBeat")
                if v is None:
                    continue
                v = float(v)
                PTB.got[o] = v
                tape(f"P,{int(now * 1000)},{o},{v}")
                PTB.first_seen.append(now - o)
                a, n = bn_avg(o - 60, o)
                if a and n >= 45:
                    b = v / a
                    PTB.basis = b if PTB.basis == 0 else PTB.basis + 0.3 * (b - PTB.basis)
                    PTB.n += 1
            except Exception as e:
                err("price to beat", e)
        if len(PTB.got) > 400:
            for o in sorted(PTB.got)[:200]:
                PTB.got.pop(o, None)
        if len(tried) > 400:
            tried.clear()


def cur_basis():
    """Binance -> Chainlink: from the live average feed if it streams, otherwise from official start prices"""
    if TW.basis > 0 and TW.pts and time.time() - TW.pts[-1][0] < 30:
        return TW.basis
    return PTB.basis


class TW:
    """Polymarket's live Chainlink BTC/USD 60-second average (what these markets settle on)"""
    lock = threading.Lock()
    pts = deque(maxlen=3000)           # (timestamp s, value)
    msgs = 0
    basis = 0.0                        # Chainlink average / Binance 60 s average over the same window (USD vs USDT etc.)
    bsamp = deque(maxlen=600)
    status = "not started"
    raw_seen = 0


def bn_avg(t0, t1):
    pts = [p for t, p in list(PX.sec) if t0 < t <= t1]
    return (sum(pts) / len(pts), len(pts)) if pts else (None, 0)


def tw_point(ts, v):
    with TW.lock:
        if TW.pts and ts <= TW.pts[-1][0]:
            return
        TW.pts.append((ts, v))
        TW.msgs += 1
    a, n = bn_avg(ts - 60, ts)
    if a and n >= 45:
        b = v / a
        with TW.lock:
            TW.bsamp.append(b)
            TW.basis = b if TW.basis == 0 else TW.basis + 0.05 * (b - TW.basis)


def tw_at(ts):
    with TW.lock:
        best = None
        for t, v in reversed(TW.pts):
            if abs(t - ts) <= 1.5 and (best is None or abs(t - ts) < abs(best[0] - ts)):
                best = (t, v)
            if t < ts - 2:
                break
    return best[1] if best else None


def polybolt_worker():
    back = 2.0
    while not STOP.is_set():
        ws = None
        try:
            cr = clob().creds
            ws = websocket.create_connection("wss://ws-live-v2.polymarket.com/ws", timeout=10)
            ws.settimeout(10)
            au = {"apiKey": cr.api_key, "secret": cr.api_secret, "passphrase": cr.api_passphrase}
            if CHAINLINK_KEY:
                au["chainlink_api_key"] = CHAINLINK_KEY
            ws.send(json.dumps({"op": "auth", "rid": "a1", "auth": au}))
            ws.send(json.dumps({"op": "subscribe", "rid": "s1", "subscriptions": [
                {"channel": "price.crypto.twap", "filter": {"symbol": "btcusd", "window_seconds": 60}}]}))
            TW.status = "connected"
            log.info("Chainlink average feed (PolyBolt) connected")
            back = 2.0
            last_ping = time.time()
            while not STOP.is_set():
                if time.time() - last_ping > 20:
                    ws.send(json.dumps({"op": "ping"}))
                    last_ping = time.time()
                try:
                    raw = ws.recv()
                except websocket.WebSocketTimeoutException:
                    continue
                if not raw:
                    continue
                if TW.raw_seen < 4:                      # the first few replies, to see the feed's answers in the log
                    TW.raw_seen += 1
                    log.info(f"PolyBolt: {str(raw)[:300]}")
                try:
                    d = json.loads(raw)
                except ValueError:
                    continue
                if d.get("channel") != "price.crypto.twap" or d.get("op") == "error":
                    if d.get("op") == "error" or d.get("error"):
                        TW.status = f"refused ({d.get('code', '?')})" if d.get("code") else f"error: {str(d)[:120]}"
                        if d.get("code") == "chainlink_key_required" and not CHAINLINK_KEY:
                            break                      # no key: stop asking; official start prices are used instead
                    continue
                p = d.get("payload") or {}
                items = p.get("data") if isinstance(p.get("data"), list) else [p]
                for x in items:
                    try:
                        tw_point(float(x["timestamp"]) / 1000.0, float(x.get("full_accuracy_value") or x["value"]))
                    except (KeyError, TypeError, ValueError):
                        pass
                TW.status = "streaming"
        except Exception as e:
            TW.status = f"failed: {type(e).__name__}"
            err("polybolt", e)
        try:
            if ws:
                ws.close()
        except Exception:
            pass
        if TW.status.startswith("refused") and not CHAINLINK_KEY:
            time.sleep(3600)
            continue
        time.sleep(back)
        back = min(120.0, back * 2)


def exact_up(m, now):
    """chance Up wins, from the settlement rules themselves: Chainlink 60 s average at the close >= the one at the open"""
    if m.cl_start is None:
        v = tw_at(m.o) or PTB.got.get(m.o)
        if v is None:
            return None
        m.cl_start = v
    S, sg, b = PX.mid, PX.sig, cur_basis()
    r = m.end - now
    if S <= 0 or sg <= 0 or b <= 0 or r <= 0 or now - PX.t > 3:
        return None
    Sc = S * b                                         # BTC now, in Chainlink's terms
    if r >= 60:
        mean, sd = Sc, sg * Sc * math.sqrt(r - 40.0)   # the closing average of a random walk: variance (r - 40) s
    else:
        a, n = bn_avg(m.end - 60, now)
        if a is None or n < 0.6 * (60 - r):
            mean = Sc
        else:
            mean = ((60 - r) * a * b + r * Sc) / 60.0  # the locked-in part plus the part still to come
        sd = (r / 60.0) * sg * Sc * math.sqrt(r / 3.0)
    conv = 0.3e-4 if b is TW.basis or b == TW.basis else 1.0e-4   # conversion error: ~0.3bp with the live feed, ~1bp from start prices
    sd = math.sqrt(sd * sd + (conv * Sc) ** 2)
    return ncdf((mean - m.cl_start) / sd)


def fx_line():
    def lead(v):
        v = sorted(v)
        if not v:
            return "no matched moves yet"
        first = sum(1 for x in v if x > 0)
        return f"moved first in {first} of {len(v)} BTC jumps, usually by {v[len(v) // 2] * 1000:+.0f} ms"
    a = sorted(FX.age["cb"])
    FX.age["cb"].clear()
    age = f"{a[len(a) // 2]:.2f} s old usually" if a else "no data"
    with TW.lock:
        bs = sorted(TW.bsamp)
        lastt = TW.pts[-1][0] if TW.pts else 0
    fs = sorted(PTB.first_seen)
    ptb = (f"official start prices: {len(PTB.got)} read, usually published {fs[len(fs) // 2]:.0f} s after the open, Binance->Chainlink {1e4 * (PTB.basis - 1):+.2f}bp from {PTB.n}"
           if fs else "official start prices: none read yet")
    tw = (f"{ptb} | Chainlink average feed {TW.status}, {TW.msgs} points, last {time.time() - lastt:.1f} s ago, Binance->Chainlink {1e4 * (TW.basis - 1):+.2f}bp "
          f"(spread {1e4 * (bs[int(len(bs) * 0.9)] - bs[int(len(bs) * 0.1)]):.2f}bp)" if bs else f"{ptb} | Chainlink average feed {TW.status}, {TW.msgs} points")
    return (f"{tw} | REPORT fast feeds: Coinbase {FX.msgs['cb']} msgs ({age}), vs Binance it {lead(FX.leads['cb'])} | "
            f"Kraken {FX.msgs['kr']} msgs, vs Binance it {lead(FX.leads['kr'])}")


def binance_worker(name="vis", url=BN_WS):
    back = 0.5
    while not STOP.is_set():
        ws = None
        try:
            ws = websocket.create_connection(url, timeout=10)
            ws.settimeout(10)
            log.info(f"binance connected ({name})")
            back = 0.5
            while not STOP.is_set():
                raw = ws.recv()
                if not raw:
                    continue
                d = json.loads(raw).get("data")
                if d:
                    if d.get("e") == "aggTrade":          # a trade, with Binance's time stamp: only used to measure how far behind this thread is
                        DIAG.bn.append(time.time() - float(d["E"]) / 1000.0)
                        continue
                    on_tick(name, d, time.time())
        except Exception as e:
            err("binance_" + name, e)
        try:
            if ws:
                ws.close()
        except Exception:
            pass
        time.sleep(back)
        back = min(30.0, back * 2)


def binance_second_worker():
    binance_worker("spot", BN_WS2)


def feedlag_worker():
    """measures how old Binance's messages are when they reach us (Binance stamps one message a second with its own clock)"""
    while not STOP.is_set():
        ws = None
        try:
            ws = websocket.create_connection(BN_LAG_WS, timeout=10)
            ws.settimeout(10)
            while not STOP.is_set():
                raw = ws.recv()
                if not raw:
                    continue
                d = json.loads(raw)
                if d.get("E"):
                    now = time.time()
                    PX.lag.append((now, now - float(d["E"]) / 1000.0))
        except Exception as e:
            err("feedlag", e)
        try:
            if ws:
                ws.close()
        except Exception:
            pass
        time.sleep(5)


def vol_worker():
    while not STOP.is_set():
        time.sleep(1)
        try:
            sc = list(PX.sec)[-600:]
            if len(sc) < 120:
                PX.sig = 0.0
                continue
            q = 0.0
            for (t0, p0), (t1, p1) in zip(sc, sc[1:]):
                r = math.log(p1 / p0) / math.sqrt(max(0.5, t1 - t0))
                q += r * r
            PX.sig = math.sqrt(q / (len(sc) - 1))
        except Exception as e:
            err("vol", e)


# ── Polymarket trading client ────────────────────────────────────────────────
_clob = None
_clob_lock = threading.Lock()


class ConnPool:
    """Every request to Polymarket gets a connection of its own for as long as it is in flight.
    The library shares ONE connection between all threads; an order's answer can then sit behind another request's.
    Here a request takes the most recently used idle connection (the warmest) and gives it back when it is answered;
    if none is idle a new one is opened. A background thread keeps every idle connection open and warm."""

    def __init__(self, size):
        self.size = size
        self.idle = deque()                  # right end = used most recently
        self.lock = threading.Lock()
        self.made = 0
        self.busy = 0
        self.peak = 0

    def _new(self):
        import httpx
        self.made += 1
        return httpx.Client(http2=True, timeout=httpx.Timeout(15.0, connect=5.0))

    def _take(self, coldest=False):
        with self.lock:
            c = (self.idle.popleft() if coldest else self.idle.pop()) if self.idle else None
            self.busy += 1
            self.peak = max(self.peak, self.busy)
        return c

    def _give(self, c, front=False):
        with self.lock:
            self.busy -= 1
            if c is not None:
                (self.idle.appendleft if front else self.idle.append)(c)

    def request(self, **kw):                 # what the Polymarket library calls
        c = self._take()
        fresh = c is None
        if fresh:
            c = self._new()
        try:
            return c.request(**kw)
        except Exception:
            try:
                c.close()
            except Exception:
                pass
            c = None                         # a connection that failed is not reused
            raise
        finally:
            self._give(c)

    def fill(self):
        """open connections until `size` are idle, each warmed with one small request"""
        while True:
            with self.lock:
                if len(self.idle) + self.busy >= self.size:
                    return
                self.busy += 1
            c = None
            try:
                c = self._new()
                c.get(f"{CLOB_BASE}/ok")
            except Exception as e:
                err("pool-fill", e)
                c = None
            self._give(c, front=True)
            if c is None:
                return

    def warm_one(self):
        """a small request on the idle connection that has waited longest; returns how long it took (None if none idle)"""
        c = self._take(coldest=True)
        if c is None:
            self._give(None)
            return None
        t0 = time.time()
        try:
            c.get(f"{CLOB_BASE}/ok")
            dt_ = time.time() - t0
        except Exception:
            try:
                c.close()
            except Exception:
                pass
            self._give(None)
            return None
        self._give(c, front=True)            # stays the "coldest": requests keep using the hottest ones
        return dt_

    def reset(self):
        with self.lock:
            old = list(self.idle)
            self.idle.clear()
        for c in old:
            threading.Timer(15, c.close).start()
        self.fill()


CONNS = ConnPool(int(envf("CONNECTIONS", 8)))


def widen_timeout():
    """install the connection pool into the Polymarket library (it also waits 15 s for a slow answer, not the library's 5 s)"""
    try:
        import py_clob_client_v2.http_helpers.helpers as hh
        if not getattr(hh, "_mm_pool", False):
            if CONNS.size > 0:
                hh._http_client = CONNS
            else:                            # CONNECTIONS=0: the library's own single shared connection, as before
                import httpx
                hh._http_client = httpx.Client(http2=True, timeout=httpx.Timeout(15.0, connect=5.0))
            hh._mm_pool = True
    except Exception as e:
        err("pool", e)


def clob():
    global _clob
    with _clob_lock:
        if _clob is not None:
            return _clob
        if not POLY_PRIVATE_KEY:
            raise RuntimeError("POLY_PRIVATE_KEY is not set")
        if POLY_SIG_TYPE in (1, 2) and not POLY_FUNDER:
            raise RuntimeError("POLY_FUNDER (your Polymarket wallet address) is not set")
        widen_timeout()
        from py_clob_client_v2 import ClobClient
        c = ClobClient(CLOB_BASE, chain_id=137, key=POLY_PRIVATE_KEY, signature_type=POLY_SIG_TYPE, funder=POLY_FUNDER or None)
        c.set_api_creds(c.create_or_derive_api_key())
        _clob = c
        log.info("connected to Polymarket for trading")
        return c


def balance():
    from py_clob_client_v2 import BalanceAllowanceParams, AssetType
    r = clob().get_balance_allowance(BalanceAllowanceParams(asset_type=AssetType.COLLATERAL, signature_type=POLY_SIG_TYPE))
    return float(r.get("balance", 0)) / 1e6


def is_v2_id(token):
    """Polymarket's new-protocol outcome id (same test as the COMBO bot): top byte 1-3, bits 40-103 empty"""
    try:
        n = int(token)
    except (TypeError, ValueError):
        return False
    return (n >> 248) in (1, 2, 3) and ((n >> 40) & ((1 << 64) - 1)) == 0


def oargs(token, **kw):
    """order details: new-protocol markets are signed for the new exchange (position_id), old ones with token_id - as in COMBO"""
    from py_clob_client_v2 import OrderArgs
    if is_v2_id(token):
        return OrderArgs(position_id=str(token), **kw)
    return OrderArgs(token_id=str(token), **kw)


def api_error_text(e):
    m = getattr(e, "error_msg", None)
    if isinstance(m, dict):
        m = m.get("error") or m.get("errorMsg") or m.get("error_msg") or json.dumps(m)
    return str(m if m is not None else e)[:200]


# ── state ────────────────────────────────────────────────────────────────────
class Side:
    __slots__ = ("live", "posting", "next_try")

    def __init__(self):
        self.live = None        # the order we believe is resting on this side
        self.posting = False    # a new order is on its way
        self.next_try = 0.0


class Book:
    __slots__ = ("bids", "asks", "bb", "ba", "ts")

    def __init__(self):
        self.bids, self.asks, self.bb, self.ba, self.ts = {}, {}, 0, 100, 0.0


class Mkt:
    def __init__(self, o, cond, up, dn, live=None, variant="main"):
        self.o, self.end, self.cond = o, o + LEN, cond
        self.tok = (up, dn)
        self.book = (Book(), Book())
        self.sides = (Side(), Side())
        self.orders = {}                     # id -> order dict (every order we ever placed here)
        self.dying = {}                      # id -> time of the last cancel request, until confirmed gone
        self.sh = [0.0, 0.0]
        self.cost = [0.0, 0.0]
        self.kt = None                       # start line: Binance 60 s average before the open
        self.tk_pend, self.tk_last, self.tk_t, self.tk_fee = [], [0.0, 0.0], 0.0, 0.0
        self.tk_last_sell, self.tk_sold = [0.0, 0.0], [0.0, 0.0]
        self.tk_lots = []                     # "hold" rules: what was bought and when, until it is sold again
        self.tk_buys = 0                      # buys that filled in this market
        self.fee = RUN.market_fee             # this market's own taker fee rate, as Polymarket lists it
        self.pm_ts = 0.0                      # Polymarket's own time stamp on its latest message here (used by replays of the "fresh" rule)
        self.cl_start = None                  # Chainlink 60 s average at the open = the official start line
        self.taken = {}                      # (side, price) -> shares our paper taker already took there, until the book updates that level
        self.cq = [[], []]                   # the copy engine's own bids, per side
        self.cq_t = 0.0
        self.kt_old = None                   # OLD pricing's start line: BTC's price at the moment the market opened
        self.quiet = None                    # True = BTC was too quiet in the 5 min before the open: no new entries here
        self.rg5 = None                      # BTC high-low range of those 5 min, bp
        self.bias, self.bias_ok = 0.0, False
        self.fair = None
        self.lock = threading.RLock()
        self.closed = False
        self.ws = None
        self.live = (LIVE and RUN.live_on) if live is None else live   # set when the market is opened: /live on|off takes effect from the next market
        self.fills = 0
        self.min_size = MIN_ORDER              # Polymarket's minimum order size for this market (from the market's own listing)
        self.variant = variant
        self.cfg = VARIANT_DEFS.get(variant)   # None = "main": follows the Telegram switches
        self.rules = (f"behind={mcfg(self, 'behind')} fillpause={mcfg(self, 'fill_pause'):g} size={RUN.size:g} reprice={mcfg(self, 'reprice')} "
                      f"slowmargin={int(RUN.slow_margin)} slowguard={int(RUN.slow_guard)} minedge={mcfg(self, 'min_edge'):g} quiet={mcfg(self, 'quiet'):g} "
                      f"price={mcfg(self, 'price')} after={mcfg(self, 'after')} fill={mcfg(self, 'fill')}")
        if self.cfg and self.cfg.get("engine") == "taker":
            c = self.cfg
            self.rules = (f"engine=taker margin={c['margin']} delay={c['lat'] if c['lat'] is not None else 'real'} size={c['size']} cap={c['cap']} fee={self.fee:g}"
                          f" feed={c.get('feed', 'binance')} sells={int(bool(c.get('sell')))} model={c.get('model', 'nudged')} window={c.get('win', 'normal')}")
        if self.cfg and self.cfg.get("engine") == "copy":
            self.rules = f"engine=copy size={self.cfg['size']} cap={self.cfg['cap']} minsz={self.cfg['minsz']} serial={int(self.cfg['serial'])}"
        self.last_fill = [0.0, 0.0]         # when each side was last filled


def mcfg(m, k):
    """this market's rule value: a side-by-side paper version has its own fixed rules; the main bot follows the Telegram switches"""
    if m.cfg is not None and k in m.cfg:
        return m.cfg[k]
    return {"min_edge": RUN.min_edge, "behind": RUN.behind_bid, "fill_pause": RUN.fill_pause, "reprice": RUN.reprice, "quiet": QUIET_SKIP_BP,
            "price": "fixed", "after": "pair", "fill": "through", "feed": "binance"}[k]


def cur_mkt(t=None):
    """the market open now: the live bot's if there is one, else the main paper bot's, else any"""
    o = window(t or time.time())
    return MK.get((o, 1, "main")) or MK.get((o, 0, "main")) or next((m for k, m in list(MK.items()) if k[0] == o), None)


MK = {}                 # (o, 1 live / 0 paper, variant) -> Mkt (current and next)
PENDING = []            # closed markets waiting for their result
ORD = {}                # order id -> (Mkt, order)   (live mode: to route websocket events)
PLACED = {}             # order id -> when the user websocket said it was placed, for orders whose own answer has not arrived yet
ORPHAN = {}             # order id -> (time, size_matched)  websocket news that arrived before the order's own answer did
ST_LOCK = threading.Lock()


class RUN:
    started = time.time()
    entries_ok = False
    why = "starting"
    pause_until = 0.0
    manual_pause = False             # Telegram /pause: no new entries (positions are still paired off)
    halt = False                     # Telegram /stop: no orders at all, paper included
    market_fee = TAKER_FEE
    fee_known = False
    no_market = False
    live_on = True                   # Telegram /live off: no REAL orders; the bot keeps trading on paper (dry run)
    paper_pnl = 0.0                  # paper results while real orders are off (live bot only)
    paper_mk = 0
    bal = None
    bal_t = 0.0
    day = day_of(time.time())
    day_pnl = 0.0
    day_mk = 0
    day_fills = 0
    loss_alerted = ""
    post_lat = deque(maxlen=400)     # (t, decision->answer seconds, sign seconds)
    cx_lat = deque(maxlen=400)
    ws_lat = deque(maxlen=400)       # decision -> seen on the user websocket
    fills_n = 0
    fills_run = 0
    behind_bid = BEHIND_BID
    reprice = REPRICE
    paper_too = PAPER_TOO
    lat_stop = LAT_STOP              # pause entries when the median of the last 10 orders is slower than this (Telegram /maxlag)
    ws_lead = deque(maxlen=600)      # (t, seconds the websocket's 'placed' came BEFORE the order's own answer)
    ping = deque(maxlen=2400)         # (t, seconds) plain request to Polymarket's order server every 4 s: the connection itself
    hb_lat = deque(maxlen=600)       # (t, seconds) signed heartbeat request every 5 s: connection + Polymarket's account servers
    reconnects = 0
    last_reconnect = 0.0
    cancel_mode = CANCEL_MODE        # batch: one 'cancel these orders' request | single: one 'cancel this order' request per order, sent together
    slow_margin = on_("SLOW_MARGIN", "off")   # bid further under fair when orders are slow
    slow_guard = on_("SLOW_GUARD", "off")     # pull on a 1bp jump (not 2bp) when orders are slow
    paper_real_speed = on_("PAPER_REAL_SPEED", "on")   # the paper bot pretends orders take as long as real ones are taking now
    live_hours = os.environ.get("LIVE_HOURS", "").strip()   # e.g. "0-9": real orders only in these Toronto hours ("" = any hour)
    min_edge = envf("MIN_EDGE", 0)  # new entries only where fair - bid price is at least this many cents (0 = off: the usual 3c)
    variants_on = on_("VARIANTS", "on")   # run the side-by-side paper versions (Telegram /variants on|off)
    var_day = {}                     # variant -> [result today, markets today]
    real_lat = deque(maxlen=400)    # (t, seconds) REAL orders only: what the slow-time rules and paper's speed go by
    probes = deque(maxlen=200)        # (t, placing s, cancelling s) from the automatic speed checks
    probe_on = on_("PROBE", "on")   # automatic speed checks while no real orders are going out
    probe = None                     # (t, placing seconds) from the last speed test with real orders
    lat_cache = (0.0, None)
    min_tested = None                # smallest maker order Polymarket accepted in /mintest (overrides the listed minimum)
    kept = 0                         # times a resting order was left where it was instead of being moved by 1c
    size = SIZE
    cap = CAP
    market_min = None                # the latest market's minimum order size, as Polymarket lists it
    fill_pause = FILL_PAUSE
    jump_lat = deque(maxlen=400)     # (t, jump -> cancel sent, jump -> cancel confirmed): orders pulled because of a jump
    post_err = 0
    post_ok = 0
    post_rej = 0
    consec_err = 0
    cancels = 0
    blocked = None                   # geoblock answer
    block_note = ""                  # why real orders were refused at start (location)
    dry_n = 0
    hb_ok = 0
    hb_fail = 0
    user_ws_t = 0.0


def med(xs):
    xs = sorted(xs)
    return xs[len(xs) // 2] if xs else float("nan")


def pct(xs, p):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(len(xs) * p))] if xs else float("nan")


# ── fills ────────────────────────────────────────────────────────────────────
def apply_matched(m, od, new, src, exact=False):
    """set an order's filled quantity (cumulative). exact=True may also lower it (after a failed trade)."""
    with m.lock:
        old = od["matched"]
        new = min(float(new), od["size"])
        if new <= old + 1e-9 and not (exact and new < old - 1e-9):
            return
        d = new - old
        od["matched"] = new
        s = od["side"]
        m.sh[s] += d
        m.cost[s] += d * od["px"] / 100.0
        m.fills += 1
        RUN.day_fills += 1
        if d > 0 and counts(m):
            tnow = time.time()
            RUN.fills_n += 1
            if tnow - m.last_fill[s] < 2.0:
                RUN.fills_run += 1            # filled again on the same side within 2 s: the price is running through us
            m.last_fill[s] = tnow
        db("insert into fills(ts,id,o,side,px,qty,src,live,variant) values(?,?,?,?,?,?,?,?,?)", (time.time(), od["id"], m.o, s, od["px"], d, src, int(m.live), m.variant))
        db("update orders set matched=? where id=?", (new, od["id"]))
        log.info(f"FILL {'Up' if s == 0 else 'Down'} {d:+.2f} @ {od['px']}c ({src}) | market {hm(m.o)} now Up {m.sh[0]:.2f} / Down {m.sh[1]:.2f}")
    EV.set()


def register_order(m, od):
    with ST_LOCK:
        ORD[od["id"]] = (m, od)
        o = ORPHAN.pop(od["id"], None)
        tp = PLACED.pop(od["id"], None)
    if tp is not None and od.get("t_ws") is None:      # the websocket had already said "placed" before the answer reached us
        od["t_ws"] = tp
        RUN.ws_lat.append((tp, tp - od["t_dec"]))
        RUN.ws_lead.append((tp, od["t_resp"] - tp))    # positive: the order was live this long before we were told by the answer
        db("update orders set t_ws=? where id=?", (tp, od["id"]))
    if o:
        apply_matched(m, od, o[1], "ws-early")


# ── sending orders ───────────────────────────────────────────────────────────
def do_post(m, s, px, size, t_dec, ctx):
    side = m.sides[s]
    oid, note, ok, rejected = None, "", False, False
    t_sent = t_resp = time.time()
    try:
        if m.live:
            from py_clob_client_v2 import OrderArgs, OrderType, PartialCreateOrderOptions
            import py_clob_client_v2.client as cm
            c = clob()
            order = c.create_order(oargs(m.tok[s], price=px / 100.0, size=size, side="BUY"),
                                   PartialCreateOrderOptions(tick_size="0.01", neg_risk=False))
            owner = c.creds.api_key or ""
            payload = (cm.order_to_json_v2(order, owner, OrderType.GTC, True, False) if cm._is_v2_order(order)
                       else cm.order_to_json_v1(order, owner, OrderType.GTC, True, False))
            ser = json.dumps(payload, separators=(",", ":"), ensure_ascii=False)
            headers = c._l2_headers("POST", cm.POST_ORDER, body=payload, serialized_body=ser)
            t_sent = time.time()
            resp = c._post(f"{c.host}{cm.POST_ORDER}", headers=headers, data=ser) or {}
            t_resp = time.time()
            if isinstance(resp, dict) and resp.get("success") and resp.get("orderID") and not resp.get("errorMsg"):
                oid, ok = str(resp["orderID"]), True
                note = str(resp.get("status", ""))
            else:
                note = str((resp.get("errorMsg") or resp) if isinstance(resp, dict) else resp)[:200]
        else:
            time.sleep(paper_lat())
            t_resp = time.time()
            RUN.dry_n += 1
            oid, ok, note = f"dry-{int(t_resp * 1000)}-{RUN.dry_n}", True, "dry"
    except Exception as e:
        t_resp = time.time()
        note = api_error_text(e)
    low = note.lower()
    if not ok and any(w in low for w in ("post-only", "postonly", "post only", "cross", "not yet ready", "delayed", "minimum")):
        rejected = True          # the price moved under us (or the market is not open yet); not a fault
    if not ok and "balance" in low:
        RUN.bal_t = 0            # re-check the balance right away
    with m.lock:
        side.posting = False
        if ok:
            od = {"id": oid, "side": s, "px": px, "size": size, "matched": 0.0, "state": "live", "t_dec": t_dec, "t_resp": t_resp, "t_ws": None, "t_cx": None}
            if not m.live:                       # our place in line, measured when the order lands: what already rests at our price
                bk = m.book[s]
                od["ahead"] = 0.0 if px > bk.bb else float(bk.bids.get(px, 0.0))
            m.orders[oid] = od
            side.live = od
            if counts(m):
                RUN.post_ok += 1
            RUN.consec_err = 0
            if counts(m):
                RUN.post_lat.append((t_resp, t_resp - t_dec, t_sent - t_dec))
            if m.live:
                RUN.real_lat.append((t_resp, t_resp - t_dec))
            db("insert or replace into orders(id,o,side,px,size,matched,status,live,t_dec,t_sent,t_resp,fair,mid,bb,ba,sec_left,net_before,note,variant) values(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
               (oid, m.o, s, px, size, 0.0, "live", int(m.live), t_dec, t_sent, t_resp, ctx[0], ctx[1], ctx[2], ctx[3], ctx[4], ctx[5], note, m.variant))
        else:
            side.next_try = time.time() + (2.0 if "minimum" in low else 0.15 if rejected else 0.5)
            if rejected:
                if counts(m):
                    RUN.post_rej += 1
            else:
                RUN.post_err += 1
                RUN.consec_err += 1
                err("order", RuntimeError(note))
    if ok and m.live:
        register_order(m, od)
    if ok and (m.closed or STOP.is_set() or time.time() < PX.pull_until):   # landed after we stopped quoting, or during a jump: take it straight back
        with m.lock:
            if side.live is od:
                side.live = None
            od["state"] = "dying"
            m.dying[oid] = time.time()
            if time.time() < PX.pull_until and PX.jump_t:
                od["t_jump"] = PX.jump_t
        do_cancel(m, [od], time.time())
    EV.set()


def counts(m):
    """speed and order counters come from the live bot when real orders are on, so the paper bot's pretend times never mix in"""
    return m.live or (m.variant == "main" and not (LIVE and RUN.live_on))


def fast_pull(now):
    """called by the Binance thread the instant a 2bp jump is seen: every resting order is marked as going and handed
    to the jump-cancel threads at once (one request per market), without waiting for the quote loop or any queue"""
    for m in list(MK.values()):
        try:
            with m.lock:
                if m.closed:
                    continue
                ods = []
                for side in m.sides:
                    lv = side.live
                    if lv is not None and lv["state"] == "live":
                        lv["state"] = "dying"
                        lv["t_cx"] = now
                        lv["t_jump"] = now
                        m.dying[lv["id"]] = now
                        side.live = None
                        ods.append(lv)
            if ods:
                if m.live:
                    JUMPQ.put((m, ods, now))
                else:
                    PAPER_POOL.submit(do_cancel, m, ods, now)
        except Exception as e:
            err("fast_pull", e)


def jump_cancel_worker():
    while not STOP.is_set():
        try:
            m, ods, t = JUMPQ.get(timeout=1)
        except queue.Empty:
            continue
        try:
            do_cancel(m, ods, t)
        except Exception as e:
            err("jump_cancel", e)


SINGLE_POOL = ThreadPoolExecutor(max_workers=8)


def cancel_single(ids):
    """one 'cancel this order' request per order, all sent at the same moment"""
    from py_clob_client_v2 import OrderPayload
    c = clob()
    futs = {i: SINGLE_POOL.submit(c.cancel_order, OrderPayload(orderID=i)) for i in ids}
    canceled, notc = [], {}
    for i, fu in futs.items():
        try:
            r = fu.result(timeout=15) or {}
            canceled += list(r.get("canceled") or [])
            notc.update(r.get("not_canceled") or {})
        except Exception as e:
            notc[i] = api_error_text(e)
    return canceled, notc


def do_cancel(m, ods, t_dec):
    ids = [od["id"] for od in ods]
    canceled, notc = [], {}
    t_send = time.time()
    try:
        if m.live:
            if RUN.cancel_mode == "single" and len(ids) > 0:
                canceled, notc = cancel_single(ids)
            else:
                r = clob().cancel_orders(ids) or {}
                canceled = list(r.get("canceled") or [])
                notc = dict(r.get("not_canceled") or {})
        else:
            time.sleep(paper_lat())
            canceled = ids
    except Exception as e:
        err("cancel", e)
        return                                  # stays in m.dying; the quote loop asks again
    t = time.time()
    if counts(m):
        RUN.cancels += len(ids)
        RUN.cx_lat.append((t, t - min([od.get("t_cx") or t_dec for od in ods] + [t_dec])))
    resync = []
    with m.lock:
        for od in ods:
            i = od["id"]
            if i in canceled or i in notc:
                od["state"] = "gone"
                m.dying.pop(i, None)
                tj = od.pop("t_jump", None)
                if tj and i in canceled and counts(m):
                    RUN.jump_lat.append((t, t_send - tj, t - tj, od.get("t_resp", 0) > tj))
                db("update orders set status=?, t_cx_dec=?, t_cx_resp=?, t_jump=?, note=coalesce(note,'')||? where id=?",
                   ("cancelled" if i in canceled else "gone", od.get("t_cx") or t_dec, t, tj, (" | " + str(notc.get(i))[:80]) if i in notc else "", i))
                if i in notc:
                    resync.append(od)
    for od in resync:                           # "not cancelled" usually means it was filled: make sure we counted it
        POOL.submit(sync_order, m, od)


def sync_order(m, od):
    """ask Polymarket how much of this order is filled (the authoritative number)"""
    if not m.live:
        return
    try:
        r = clob().get_order(od["id"]) or {}
        sm = r.get("size_matched")
        if sm is not None:
            apply_matched(m, od, float(sm), "sync", exact=True)
    except Exception as e:
        err("sync_order", e)


# ── the quoting logic (same rules as the paper bot) ──────────────────────────
def line_pts(pts, t0, t1):
    """Binance prices for a market's start line: enough of them, and no long hole. A quiet coin's price changes less than once a second"""
    if len(pts) < 20 or pts[0][0] > t0 + 5 or pts[-1][0] < t1 - 5:
        return None
    if max(b[0] - a[0] for a, b in zip(pts, pts[1:])) > 6:
        return None
    if len(pts) >= 45:
        return sum(p for t, p in pts) / len(pts)
    ends = [t for t, p in pts[1:]] + [t1]                       # few points: each counts for as long as it was the price
    return sum(p * (e - t) for (t, p), e in zip(pts, ends)) / (t1 - pts[0][0])


def px_move(now, sec):
    """how far the Binance price is from where it was `sec` seconds ago (None: not known)"""
    for t, p in reversed(PX.sec):
        if t <= now - sec:
            return PX.mid - p if PX.mid and now - t <= sec + 6 else None
    return None


def model_up(m, now):
    S, sg, tau = PX.mid, PX.sig, m.end - now
    if m.cfg and m.cfg.get("feed") == "fast":
        S = fast_mid()
    if mcfg(m, "price") == "old":                 # OLD: BTC now vs BTC at the open, full time left (no allowance for the 60 s averages)
        if m.kt_old is None or S <= 0 or sg <= 0 or tau <= 0:
            return None
        return ncdf(math.log(S / m.kt_old) / (sg * math.sqrt(max(1.0, tau))))
    if m.kt is None or S <= 0 or sg <= 0 or tau <= 0:
        return None
    return ncdf(math.log(S / m.kt) / (sg * math.sqrt(max(20.0, tau - 40.0))))


def min_of(m):
    """the smallest order this market takes: what /mintest proved Polymarket accepts, else what the market lists"""
    return RUN.min_tested if RUN.min_tested else m.min_size


def paper_lat():
    """how long a paper order or cancel pretends to take: the speed real orders have now (/paperspeed real), else SIM_LAT"""
    if RUN.paper_real_speed:
        L = lat_now()
        if L is not None:
            return min(5.0, L)
    return SIM_LAT


def lat_now():
    """how long real orders take right now (seconds): the middle of the last 10 real orders of the past 10 minutes,
    else the last speed test with real orders (30 minutes), else None (not known)"""
    now = time.time()
    t, v = RUN.lat_cache
    if now - t < 1.0:
        return v
    recent = [x[1] for x in RUN.real_lat if now - x[0] < 600][-10:]
    pr = [max(x[1], x[2]) for x in RUN.probes if now - x[0] < 900]
    if len(recent) >= 5:
        v = med(recent)
    elif pr:
        v = med(pr)
    elif RUN.probe and now - RUN.probe[0] < 1800:
        v = RUN.probe[1]
    else:
        v = None
    RUN.lat_cache = (now, v)
    return v


def slow_extra():
    """extra cents under fair while orders are slow (/slowmargin): 0 under 0.25 s, 1 under 0.5 s, 2 under 0.8 s, 3 above"""
    if not RUN.slow_margin:
        return 0
    L = lat_now()
    if L is None or L < 0.25:
        return 0
    return 1 if L < 0.5 else (2 if L < 0.8 else 3)


def in_live_hours(t=None):
    h = (RUN.live_hours or "").strip()
    if not h:
        return True
    try:
        a, b = (int(x) for x in h.split("-"))
    except ValueError:
        return True
    hr = datetime.fromtimestamp(t or time.time(), TOR).hour
    return (a <= hr < b) if a < b else (hr >= a or hr < b)


def best_other_bid(b, lv, live):
    """the best bid of everyone else: our own resting order is taken out of the book first (live only; paper orders are not in it)"""
    mine = {}
    if live and lv is not None and lv["state"] == "live":
        mine[lv["px"]] = max(0.0, lv["size"] - lv["matched"])
    for p in sorted(b.bids, reverse=True):
        if b.bids[p] - mine.get(p, 0.0) > 1e-6:
            return p
    return 0


def book_ok(m, now):
    bu, bd = m.book
    return bu.bb > 0 and bu.ba < 100 and bd.bb > 0 and bd.ba < 100 and now - bu.ts < BOOK_STALE and now - bd.ts < BOOK_STALE


COPY_LAT = 0.5



def taker_arrive(m, o, now):
    """a paper taker order reaches the exchange: it takes asks still shown now, cheapest first, up to its price and size"""
    s, b, left = o["s"], m.book[o["s"]], o["size"]
    got = cost = fee = 0.0
    if o.get("sell"):                            # a sell takes bids still shown now, best first, down to its price, never more than we hold
        left = min(left, m.sh[s])
        for q in sorted((p for p in b.bids if p >= o["px"]), reverse=True):
            if left <= 1e-9:
                break
            avail = b.bids.get(q, 0.0) - m.taken.get(("b", s, q), 0.0)
            if avail <= 1e-9:
                continue
            f = min(left, avail)
            m.taken[("b", s, q)] = m.taken.get(("b", s, q), 0.0) + f
            left -= f
            got += f
            cost += f * q / 100.0
            fee += f * m.fee * (q / 100.0) * (1 - q / 100.0)
        if got <= 0:
            return
        m.sh[s] -= got
        if m.cfg.get("hold"):
            x = got
            for l in m.tk_lots:
                if l[0] == s and x > 0:
                    y = min(l[1], x)
                    l[1] -= y
                    x -= y
            m.tk_lots[:] = [l for l in m.tk_lots if l[1] > 1e-6]
        m.cost[s] -= cost - fee                  # money back, less the fee (cost can go below zero: it is "spent minus received")
        m.tk_fee += fee
        m.tk_sold[s] += got
        m.fills += 1
        db("insert into fills(ts,id,o,side,px,qty,src,live,variant) values(?,?,?,?,?,?,?,?,?)",
           (now, f"tks-{int(o['t'] * 1000)}-{s}", m.o, s, round(100 * cost / got, 2), -got, f"taker SELL fee {fee:.4f} decided {o['t']:.3f} bid {o['px']}", 0, m.variant))
        return
    for q in sorted(p for p in b.asks if p <= o["px"]):
        if left <= 1e-9:
            break
        avail = b.asks.get(q, 0.0) - m.taken.get((s, q), 0.0)
        if avail <= 1e-9:
            continue
        f = min(left, avail)
        m.taken[(s, q)] = m.taken.get((s, q), 0.0) + f
        left -= f
        got += f
        cost += f * q / 100.0
        fee += f * m.fee * (q / 100.0) * (1 - q / 100.0)
    if got <= 0:
        return
    m.sh[s] += got
    m.cost[s] += cost + fee                      # the fee is part of what the shares cost us
    m.tk_buys += 1
    if m.cfg.get("hold"):
        m.tk_lots.append([s, got, now])
    m.tk_fee += fee
    m.fills += 1
    db("insert into fills(ts,id,o,side,px,qty,src,live,variant) values(?,?,?,?,?,?,?,?,?)",
       (now, f"tk-{int(o['t'] * 1000)}-{s}", m.o, s, round(100 * cost / got, 2), got, f"taker fee {fee:.4f} decided {o['t']:.3f} ask {o['px']}", 0, m.variant))


def taker_quote(m, now):
    """the other paper bot's taker rule (called with m.lock held)"""
    c = m.cfg
    for o in [o for o in m.tk_pend if now >= o["due"]]:
        m.tk_pend.remove(o)
        taker_arrive(m, o, now)
    if now - m.tk_t < 0.25:
        return
    m.tk_t = now
    if c.get("hold") and m.tk_lots and now < m.end - 1 and book_ok(m, now):      # "hold": sell what was bought this many seconds ago, at the best bids
        for s in (0, 1):
            old = sum(l[1] for l in m.tk_lots if l[0] == s and now - l[2] >= c["hold"])
            bid = m.book[s].bb
            if old > 1e-6 and bid >= 1 and now - m.tk_last_sell[s] >= 1.0 and not any(o.get("sell") and o["s"] == s for o in m.tk_pend):
                lt = c["lat"] if c["lat"] is not None else 0.5
                m.tk_pend.append({"s": s, "px": max(1, bid - 3), "size": min(old, m.sh[s]), "due": now + lt, "t": now, "sell": True})
                m.tk_last_sell[s] = now
    if c.get("once") and (m.tk_buys or any(not o.get("sell") for o in m.tk_pend)):     # "once": one buy per market
        return
    if c.get("fresh") and now - m.pm_ts > c["fresh"]:      # "fresh": sit out while Polymarket's latest message is older than this
        return
    bu, bd = m.book
    win = c.get("win", "normal")
    if win == "late":
        t_ok = m.end - 60 <= now < m.end - 2
    else:
        t_ok = m.o + START_S <= now < m.end - END_S
    if not book_ok(m, now) or not t_ok:
        return
    mid = (bu.bb + bu.ba) / 2.0
    if win != "late" and not (ZONE_LO <= mid <= ZONE_HI):
        return
    if c.get("model") == "exact":
        fu = exact_up(m, now)
        if fu is None:
            return
        fu = max(0.001, min(0.999, fu))
    else:
        mod = model_up(m, now)
        if mod is None or not m.bias_ok:
            return
        fu = max(0.01, min(0.99, mod + m.bias))
    m.fair = fu
    mv = px_move(now, c["move"]) if c.get("move") else None      # "move": buy a side only if the coin's price has just moved its way
    if c.get("move") and not mv:
        return
    lat = c["lat"]
    if lat is None:
        L = lat_now()
        lat = min(5.0, L) if L is not None else 0.5
    for s in (0, 1):
        if now - m.tk_last[s] < 1.0:
            continue
        ask = m.book[s].ba
        if not (2 <= ask <= 97):
            continue
        if mv is not None and (mv > 0) != (s == 0):
            continue
        f = (fu if s == 0 else 1.0 - fu) * 100.0
        fee_c = 100.0 * m.fee * (ask / 100.0) * (1 - ask / 100.0)
        if f - ask - fee_c < c["margin"] - 1e-9:
            continue
        size = min(float(c["size"]), c["cap"] - (m.sh[s] - m.sh[1 - s]))
        if size < 1:
            continue
        m.tk_pend.append({"s": s, "px": ask, "size": size, "due": now + lat, "t": now})
        m.tk_last[s] = now
        if c.get("once"):
            break
    if c.get("sell"):
        for s in (0, 1):
            held = m.sh[s] - sum(o["size"] for o in m.tk_pend if o.get("sell") and o["s"] == s)
            if held < 1 or now - m.tk_last_sell[s] < 1.0:
                continue
            bid = m.book[s].bb
            if not (2 <= bid <= 97):
                continue
            f = (fu if s == 0 else 1.0 - fu) * 100.0
            fee_c = 100.0 * m.fee * (bid / 100.0) * (1 - bid / 100.0)
            if bid - f - fee_c < c["margin"] - 1e-9:
                continue
            m.tk_pend.append({"s": s, "px": bid, "size": min(float(c["size"]), held), "due": now + lat, "t": now, "sell": True})
            m.tk_last_sell[s] = now


def copy_quote(m, now):
    """the other paper bot's pair-only FIXED engine, line for line (called with m.lock held): a decision every 250 ms; when the target
    price changes the old bid stays fillable for the delay and the new one goes live after the delay; no 5-share rule unless minsz says so"""
    c = m.cfg
    if now - m.cq_t < 0.25:
        return
    m.cq_t = now
    bu, bd = m.book
    okb = book_ok(m, now)
    mid = (bu.bb + bu.ba) / 2.0 if okb else None
    zone = okb and ZONE_LO <= mid <= ZONE_HI
    in_time = m.o + START_S <= now < m.end - END_S
    elapsed = (now - m.o) / LEN
    pull = now < PX.pull_until
    mod = model_up(m, now)
    fu = max(0.01, min(0.99, mod + m.bias)) if (mod is not None and m.bias_ok) else None
    m.fair = fu
    lat = COPY_LAT
    if c["serial"]:
        L = lat_now()
        lat = min(5.0, L) if L is not None else COPY_LAT
    net = m.sh[0] - m.sh[1]
    for s in (0, 1):
        b, lst = m.book[s], m.cq[s]
        lst[:] = [o for o in lst if o["rem"] > 0 and now < o["until"]]
        if pull and PX.jump_t:                         # a jump: every bid dies one delay after it (after it has landed, if orders are serial)
            for o in lst:
                o["until"] = min(o["until"], (max(PX.jump_t, o["from"]) if c["serial"] else PX.jump_t) + lat)
        target, size = -1, float(c["size"])
        inv_ok = (net < c["cap"]) if s == 0 else (-net < c["cap"])
        deficit = (net < 0) if s == 0 else (net > 0)
        entry_ok = in_time and zone and inv_ok and not pull and elapsed <= STOP_AT
        pair_ok = (not entry_ok) and deficit and in_time and zone and not pull
        if (entry_ok or pair_ok) and fu is not None:
            f = (fu if s == 0 else 1.0 - fu) * 100.0
            target = min(int(math.floor(f - MARGIN_C + 1e-9)), b.ba - 1)
            if target < 2 or target > 97:
                target = -1
            if pair_ok:
                size = min(size, abs(net))
        act = next((o for o in lst if o["until"] == float("inf")), None)
        if act is not None and act["px"] == target:
            continue
        if act is not None:
            if c["serial"] and now < act["from"]:
                continue                               # a real order cannot be cancelled before it has landed: wait
            act["until"] = now + lat                   # the cancel takes effect after the delay
        if target > 0 and size >= c["minsz"]:
            lst.append({"px": target, "rem": size, "ahead": None, "from": now + lat, "until": float("inf"), "dec_ahead": 0.0 if target > b.bb else float(b.bids.get(target, 0.0))})


def copy_fill(m, hit, x, z, now):
    """the other paper bot's fill rule: a trade through our price fills us; a trade at our price fills us once the line ahead has traded"""
    for o in m.cq[hit]:
        if o["rem"] <= 0 or now < o["from"] or now >= o["until"]:
            continue
        if o["ahead"] is None:
            o["ahead"] = o["dec_ahead"]                # the line as it stood when the bid was decided, exactly as the other bot measures it
        f = 0.0
        if o["px"] > x:
            f = min(o["rem"], z)
        elif o["px"] == x:
            o["ahead"] -= z
            if o["ahead"] < 0:
                f = min(o["rem"], -o["ahead"])
                o["ahead"] = 0.0
        if f <= 0:
            continue
        o["rem"] -= f
        m.sh[hit] += f
        m.cost[hit] += f * o["px"] / 100.0
        m.fills += 1
        db("insert into fills(ts,id,o,side,px,qty,src,live,variant) values(?,?,?,?,?,?,?,?,?)", (now, f"copy-{int(o['from'] * 1000)}", m.o, hit, o["px"], f, "copy", 0, m.variant))


def quote(m, now):
    with m.lock:
        if m.closed:
            return
        if m.kt is None and now >= m.o:
            m.kt = line_pts([x for x in list(PX.sec) if m.o - 60 <= x[0] < m.o], m.o - 60, m.o)
        if m.kt_old is None and now >= m.o:
            if now - m.o < 2 and PX.mid > 0:
                m.kt_old = PX.mid
            else:                                # joined late: BTC's recorded price nearest the open
                near = [p for t, p in PX.sec if m.o - 1 <= t <= m.o + 2]
                if near:
                    m.kt_old = near[0]
        if m.quiet is None and now >= m.o:
            pts = [p for t, p in PX.sec if m.o - 300 <= t < m.o]
            if len(pts) >= 240:
                m.rg5 = (max(pts) / min(pts) - 1) * 1e4
                qb = mcfg(m, "quiet")
                m.quiet = qb > 0 and m.rg5 < qb
                if m.quiet and m.variant == "main":
                    log.info(f"QUIET {hm(m.o)[:5]} market: BTC moved only {m.rg5:.1f}bp in the 5 min before (rule: under {QUIET_SKIP_BP:g}bp) -> sitting this one out")
                    event("quiet_skip", f"{hm(m.o)[:5]} {m.rg5:.1f}bp")
            elif now >= m.o + 5:
                m.quiet = False                  # not enough price history (just started): trade as normal
        if m.cfg and m.cfg.get("engine") == "copy":
            copy_quote(m, now)
            return
        if m.cfg and m.cfg.get("engine") == "taker":
            taker_quote(m, now)
            return
        bu, bd = m.book
        okb = book_ok(m, now)
        mid = (bu.bb + bu.ba) / 2.0 if okb else None
        zone = okb and ZONE_LO <= mid <= ZONE_HI
        in_time = m.o + START_S <= now < m.end - END_S
        elapsed = (now - m.o) / LEN
        guard = now < PX.pull_until or now - PX.t > FEED_STALE
        mod = model_up(m, now)
        fu = max(0.01, min(0.99, mod + m.bias)) if (mod is not None and m.bias_ok) else None
        m.fair = fu
        net = m.sh[0] - m.sh[1]
        cancel = []
        for s in (0, 1):
            side, b = m.sides[s], m.book[s]
            target, size = -1, max(RUN.size, min_of(m))
            cap = RUN.cap if CAP_SET else max(RUN.cap, 3 * min_of(m))
            inv_ok = (net < cap) if s == 0 else (-net < cap)
            deficit = (net < 0) if s == 0 else (net > 0)
            entry_ok = in_time and zone and inv_ok and not guard and elapsed <= STOP_AT and not m.quiet and not (mcfg(m, 'fill_pause') > 0 and now - m.last_fill[s] < mcfg(m, 'fill_pause')) and (RUN.entries_ok or not counts(m)) and not RUN.halt and not RUN.manual_pause and not (m.live and not RUN.live_on) and not STOP.is_set()
            pair_ok = (not entry_ok) and deficit and (mcfg(m, "after") == "pair" or elapsed <= STOP_AT) and in_time and zone and not guard and not RUN.halt and not (m.live and not RUN.live_on) and not STOP.is_set()
            if (entry_ok or pair_ok) and fu is not None:
                f = (fu if s == 0 else 1.0 - fu) * 100.0
                target = min(int(math.floor(f - MARGIN_C - slow_extra() + 1e-9)), b.ba - 1)
                if mcfg(m, "behind") > 0:
                    top = best_other_bid(b, side.live, m.live)
                    if top > 0:
                        target = min(target, top - mcfg(m, "behind"))
                if target < 2 or target > 97:
                    target = -1
                if entry_ok and mcfg(m, 'min_edge') > MARGIN_C and target > 0 and f - target < mcfg(m, 'min_edge') - 1e-9:
                    target = -1          # /minedge: a new entry only where the market already sits well under our fair price
                if pair_ok:
                    size = math.floor(min(max(RUN.size, min_of(m)), abs(net)) * 100) / 100.0
                    if size < min_of(m):
                        target = -1          # what is left to pair is under Polymarket's minimum order
            lv = side.live
            if lv is not None and lv["state"] != "live":
                side.live = lv = None        # it was filled or cancelled behind our back
            if lv is not None and lv["matched"] >= lv["size"] - 1e-9:
                lv["state"] = "gone"
                side.live = lv = None
            if lv is not None and lv["px"] == target:
                continue
            if (lv is not None and target > 0 and mcfg(m, "reprice") > 1 and abs(lv["px"] - target) < mcfg(m, "reprice")
                    and abs(lv["size"] - size) < 1e-9
                    and not (mcfg(m, "behind") and lv["px"] >= best_other_bid(b, lv, m.live))):
                if not lv.get("kept"):      # close enough: leave it resting rather than cancel and send a new one
                    lv["kept"] = True
                    RUN.kept += 1
                continue
            if lv is not None:
                lv["state"] = "dying"
                lv["t_cx"] = now
                if now < PX.pull_until and PX.jump_t and now - PX.jump_t < PULL_S:
                    lv["t_jump"] = PX.jump_t       # pulled because of a jump: time it from the jump
                m.dying[lv["id"]] = now
                cancel.append(lv)
                side.live = None
            if target > 0 and not side.posting and now >= side.next_try:
                side.posting = True
                ctx = (round(f, 2), mid, b.bb, b.ba, round(m.end - now, 1), net if s == 0 else -net)
                (POST_POOL if m.live else PAPER_POOL).submit(do_post, m, s, target, size, now, ctx)
        for i, t0 in list(m.dying.items()):          # a cancel that never got an answer: ask again
            if now - t0 > 1.0:
                od = m.orders.get(i)
                if od is not None and od not in cancel:
                    m.dying[i] = now
                    cancel.append(od)
        if cancel:
            (CX_POOL if m.live else PAPER_POOL).submit(do_cancel, m, cancel, now)


CALIB_MARKS = (240, 180, 120, 90, 60, 45, 30, 20, 10, 5, 3)
CALIB_DONE = set()


def calib_step(now):
    """record, once per market and mark, the exact fair price next to the book, to measure later how often the market misprices"""
    seen = set()
    for k, m in list(MK.items()):
        if m.o in seen or now < m.o or now >= m.end:
            continue
        seen.add(m.o)
        left = m.end - now
        for cp in CALIB_MARKS:
            if (m.o, cp) in CALIB_DONE or left > cp or left < cp - 1.5:
                continue
            CALIB_DONE.add((m.o, cp))
            try:
                fe = exact_up(m, now)
                bu, bd = m.book
                db("insert into calib(ts,o,secs_left,fair_exact,cl_start,basis_bp,btc,up_bid,up_ask,dn_bid,dn_ask,up_bid_sz,up_ask_sz,dn_bid_sz,dn_ask_sz) "
                   "values(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                   (now, m.o, cp, fe, m.cl_start, 1e4 * (TW.basis - 1) if TW.basis else None, PX.mid, bu.bb, bu.ba, bd.bb, bd.ba,
                    bu.bids.get(bu.bb), bu.asks.get(bu.ba), bd.bids.get(bd.bb), bd.asks.get(bd.ba)))
            except Exception as e:
                err("calib", e)
    if len(CALIB_DONE) > 20000:
        CALIB_DONE.clear()


def bias_worker():
    """the slow nudge of our fair price toward the market's own level: one step every 250 ms, exactly like the paper bot"""
    while not STOP.is_set():
        time.sleep(0.25)
        now = time.time()
        try:
            calib_step(now)
        except Exception as e:
            err("calib", e)
        for m in list(MK.values()):
            try:
                with m.lock:
                    if m.closed or now < m.o or now >= m.end:
                        continue
                    mod = model_up(m, now)
                    if mod is None or not book_ok(m, now) or now < PX.pull_until:
                        continue
                    gap = (m.book[0].bb + m.book[0].ba) / 200.0 - mod
                    if not m.bias_ok:
                        m.bias, m.bias_ok = gap, True
                    else:
                        m.bias += 0.02 * (gap - m.bias)
                    m.bias = max(-0.1, min(0.1, m.bias))
            except Exception as e:
                err("bias", e)


def quote_worker():
    last = 0.0
    while not STOP.is_set():
        EV.wait(0.05)
        EV.clear()
        now = time.time()
        if last and now - last > DIAG.loop_gap:
            DIAG.loop_gap = now - last
        last = now
        for m in list(MK.values()):
            try:
                if now >= m.end:
                    close_market(m)
                elif now >= m.o:
                    quote(m, now)
            except Exception as e:
                err("quote", e)
        dur = time.time() - now
        if dur > DIAG.loop_dur:
            DIAG.loop_dur = dur
        time.sleep(0.004)


# ── market data ──────────────────────────────────────────────────────────────
def cents(x):
    return int(round(float(x) * 100))


def on_market_msg(m, msg):
    now = time.time()
    et = msg.get("event_type")
    if et == "book":
        tok = str(msg.get("asset_id"))
        if tok not in m.tok:
            return
        b = m.book[m.tok.index(tok)]
        b.bids = {cents(x["price"]): float(x["size"]) for x in (msg.get("bids") or []) if float(x["size"]) > 0}
        b.asks = {cents(x["price"]): float(x["size"]) for x in (msg.get("asks") or []) if float(x["size"]) > 0}
        b.bb = max(b.bids) if b.bids else 0
        b.ba = min(b.asks) if b.asks else 100
        b.ts = now
        if m.taken:
            s0 = m.tok.index(tok)
            for k in [k for k in m.taken if k[0] == s0 or (k[0] == "b" and k[1] == s0)]:
                del m.taken[k]
    elif et == "price_change":
        for ch in msg.get("price_changes") or []:
            tok = str(ch.get("asset_id"))
            if tok not in m.tok:
                continue
            b = m.book[m.tok.index(tok)]
            p, z = cents(ch["price"]), float(ch["size"])
            lv = b.bids if str(ch.get("side", "")).upper() == "BUY" else b.asks
            if m.taken:
                if lv is b.asks:
                    m.taken.pop((m.tok.index(tok), p), None)
                else:
                    m.taken.pop(("b", m.tok.index(tok), p), None)
            if z > 0:
                lv[p] = z
            else:
                lv.pop(p, None)
            b.bb = cents(ch["best_bid"]) if ch.get("best_bid") is not None else (max(b.bids) if b.bids else 0)
            b.ba = cents(ch["best_ask"]) if ch.get("best_ask") is not None else (min(b.asks) if b.asks else 100)
            if b.ba <= 0:
                b.ba = 100
            b.ts = now
    elif et == "last_trade_price":
        if not m.live:
            sim_fill(m, msg)
        return
    else:
        return
    EV.set()


def sim_fill(m, msg):
    """dry run only: an order counts as filled when a real trade prints THROUGH its price (cautious, no queue model)"""
    tok = str(msg.get("asset_id"))
    if tok not in m.tok:
        return
    ti = m.tok.index(tok)
    q, z = cents(msg["price"]), float(msg["size"])
    sell = str(msg.get("side", "")).upper() == "SELL"
    hit, x = (ti, q) if sell else (1 - ti, 100 - q)
    with m.lock:
        if m.cfg and m.cfg.get("engine") == "copy":
            copy_fill(m, hit, x, z, time.time())
            return
        for od in list(m.orders.values()):
            if od["side"] != hit or od["state"] not in ("live", "dying") or od["matched"] >= od["size"]:
                continue
            if od["px"] > x:
                apply_matched(m, od, od["matched"] + min(od["size"] - od["matched"], z), "sim")
            elif od["px"] == x and mcfg(m, "fill") == "queue":      # a trade at our price: first it eats the line ahead of us
                od["ahead"] = od.get("ahead", 0.0) - z
                if od["ahead"] < 0:
                    f = min(od["size"] - od["matched"], -od["ahead"])
                    od["ahead"] = 0.0
                    apply_matched(m, od, od["matched"] + f, "simq")


def market_ws(m):
    """market data for market m.o, handed to every version of the bot trading that market (live, main paper, the paper versions)"""
    o = m.o
    sub = json.dumps({"assets_ids": list(m.tok), "type": "market"})
    mine = lambda: [x for k, x in list(MK.items()) if k[0] == o and not x.closed]
    while mine() and not STOP.is_set():
        ws = None
        try:
            ws = websocket.create_connection(PM_WS, timeout=10)
            ws.settimeout(4)
            for x in mine():
                x.ws = ws
            ws.send(sub)
            last_ping = time.time()
            while not STOP.is_set():
                ms = mine()
                if not ms:
                    break
                if time.time() - last_ping > 8:
                    ws.send("PING")
                    last_ping = time.time()
                try:
                    raw = ws.recv()
                except websocket.WebSocketTimeoutException:
                    continue
                if not raw or raw[0] not in "{[":
                    continue
                data = json.loads(raw)
                recv = time.time()
                for msg in (data if isinstance(data, list) else [data]):
                    if isinstance(msg, dict):
                        try:
                            tape_market(o, m.tok)
                            tape_msg(o, m.tok, msg, recv)
                        except Exception as e:
                            err("tape msg", e)
                        try:
                            ts = float(msg.get("timestamp") or 0)
                            if ts > 1e12:
                                DIAG.pm.append(time.time() - ts / 1000.0)
                        except (TypeError, ValueError):
                            pass
                        for x in ms:
                            on_market_msg(x, msg)
                if ms:
                    try:
                        tape_snap(ms[0], recv)
                    except Exception as e:
                        err("tape snap", e)
        except Exception as e:
            if mine():
                err("market_ws", e)
        try:
            if ws:
                ws.close()
        except Exception:
            pass
        time.sleep(0.2)


def user_ws():
    """our own orders and fills, pushed by Polymarket"""
    while not STOP.is_set():
        try:
            cr = clob().creds
            ws = websocket.create_connection(USER_WS, timeout=10)
            ws.settimeout(4)
            ws.send(json.dumps({"auth": {"apiKey": cr.api_key, "secret": cr.api_secret, "passphrase": cr.api_passphrase}, "type": "user"}))
            log.info("user websocket connected")
            RUN.user_ws_t = time.time()
            # anything that happened while we were not listening
            for m in list(MK.values()):
                for od in list(m.orders.values()):
                    if od["state"] in ("live", "dying"):
                        POOL.submit(sync_order, m, od)
            last_ping = time.time()
            while not STOP.is_set():
                if time.time() - last_ping > 8:
                    ws.send("PING")
                    last_ping = time.time()
                try:
                    raw = ws.recv()
                except websocket.WebSocketTimeoutException:
                    continue
                RUN.user_ws_t = time.time()
                if not raw or raw[0] not in "{[":
                    continue
                data = json.loads(raw)
                for msg in (data if isinstance(data, list) else [data]):
                    if isinstance(msg, dict):
                        try:
                            on_user_msg(msg)
                        except Exception as e:
                            err("user_msg", e)
        except Exception as e:
            err("user_ws", e)
        try:
            ws.close()
        except Exception:
            pass
        time.sleep(0.5)


def on_user_msg(msg):
    now = time.time()
    et = msg.get("event_type")
    if et == "order":
        oid = str(msg.get("id"))
        sm = float(msg.get("size_matched") or 0)
        typ = str(msg.get("type", "")).upper()
        with ST_LOCK:
            hit = ORD.get(oid)
            if hit is None:
                if typ == "PLACEMENT":
                    PLACED[oid] = now
                    if len(PLACED) > 3000:
                        for k in [k for k, v in PLACED.items() if now - v > 120]:
                            PLACED.pop(k, None)
                if sm > 0:
                    ORPHAN[oid] = (now, sm)
                    if len(ORPHAN) > 2000:
                        for k in [k for k, v in ORPHAN.items() if now - v[0] > 120]:
                            ORPHAN.pop(k, None)
                return
        m, od = hit
        if typ == "PLACEMENT" and od.get("t_ws") is None:
            od["t_ws"] = now
            RUN.ws_lat.append((now, now - od["t_dec"]))
            RUN.ws_lead.append((now, od.get("t_resp", now) - now))      # negative: the websocket told us AFTER the answer
            db("update orders set t_ws=? where id=?", (now, oid))
        if sm > 0:
            apply_matched(m, od, sm, "ws")
        if typ == "CANCELLATION":
            with m.lock:
                od["state"] = "gone"
                m.dying.pop(oid, None)
            EV.set()
    elif et == "trade":
        st = str(msg.get("status", "")).upper()
        for mo in msg.get("maker_orders") or []:
            oid = str(mo.get("order_id"))
            with ST_LOCK:
                hit = ORD.get(oid)
            if hit is None:
                continue
            m, od = hit
            if st == "FAILED":
                event("trade-failed", f"a fill on order {oid[:12]} failed on-chain; re-checking the order")
                tg(f"a fill failed on-chain (market {hm(m.o)}); re-checking that order")
                POOL.submit(sync_order, m, od)


# ── markets: find, close, settle ─────────────────────────────────────────────
def window(now):
    return int(now // LEN) * LEN


def discover_worker():
    tried = {}
    while not STOP.is_set():
        try:
            now = time.time()
            cur = window(now)
            real = LIVE and RUN.live_on and in_live_hours()
            want = ([(1, "main")] if real else []) + ([(0, "main")] if (not real or RUN.paper_too) else [])
            if RUN.variants_on:
                want += [(0, v) for v in PAPER_VARIANTS]
            for o in ([cur, cur + LEN] if now - cur > LEN - 45 else [cur]):
                need = [k for k in want if (o,) + k not in MK]
                if not need or now - tried.get(o, 0) < 4:
                    continue
                tried[o] = now
                arr = requests.get(f"{GAMMA}/events", params={"slug": f"{SLUG}{o}"}, timeout=8).json()
                ev = arr[0] if isinstance(arr, list) and arr else {}
                mk0 = (ev.get("markets") or [{}])[0]
                toks = json.loads(mk0.get("clobTokenIds") or "[]")
                if len(toks) != 2:
                    if not RUN.no_market:
                        RUN.no_market = True
                        log.info(f"no {COIN} 5-minute market found at Polymarket ({SLUG}{o})")
                    continue
                RUN.no_market = False
                fs = mk0.get("feeSchedule") or {}
                try:
                    fee = float(fs.get("rate")) if mk0.get("feesEnabled", True) else 0.0
                    if not 0 <= fee <= 0.2:
                        raise ValueError(fee)
                except (TypeError, ValueError):
                    fee = TAKER_FEE
                if not RUN.fee_known or fee != RUN.market_fee:
                    log.info(f"{COIN} 5-minute markets: taker fee rate {fee:g} (Polymarket says feesEnabled={mk0.get('feesEnabled')}, feeSchedule={fs or 'not given, using the default'})")
                    RUN.fee_known = True
                RUN.market_fee = fee
                if not any(k[0] == o for k in list(MK)):
                    tape(f"F,{int(time.time() * 1000)},{o},{fee:g}")
                for md, var in need:
                    m = Mkt(o, mk0.get("conditionId"), str(toks[0]), str(toks[1]), live=bool(md), variant=var)
                    try:
                        ms = float(mk0.get("orderMinSize") or 0)
                        if 0 < ms <= 100:
                            m.min_size = ms
                    except (TypeError, ValueError):
                        pass
                    RUN.market_min = m.min_size
                    if m.live:
                        try:                              # sign a throwaway order (never sent) so the first real one is not slowed by look-ups
                            from py_clob_client_v2 import OrderArgs, PartialCreateOrderOptions
                            for t in m.tok:
                                clob().create_order(oargs(t, price=0.5, size=MIN_ORDER, side="BUY"), PartialCreateOrderOptions(tick_size="0.01", neg_risk=False))
                        except Exception as e:
                            err("warm", e)
                    first = not any(k[0] == o for k in list(MK))
                    MK[(o, md, var)] = m
                    if first:                         # one data connection per market, shared by every version
                        threading.Thread(target=market_ws, args=(m,), daemon=True).start()
                    db("insert or ignore into markets(o,cond,live,variant) values(?,?,?,?)", (o, m.cond, md, var))
                    db("update markets set rules=? where o=? and live=? and variant=?", (m.rules, o, md, var))
            if len(tried) > 500:
                tried.clear()
        except Exception as e:
            err("discover", e)
        time.sleep(1)


def close_market(m):
    with m.lock:
        if m.closed:
            return
        m.closed = True
        left = [od for od in m.orders.values() if od["state"] in ("live", "dying")]
    MK.pop((m.o, int(m.live), m.variant), None)
    if left and m.live:                                   # should be none (quotes stop 60 s before the end), but make sure
        (CX_POOL if m.live else PAPER_POOL).submit(do_cancel, m, left, time.time())
    try:
        if m.ws and not any(k[0] == m.o for k in list(MK)):     # the last version of this market closes the shared connection
            m.ws.close()
    except Exception:
        pass
    PENDING.append({"m": m, "tries": 0, "next": time.time() + 75})


def settle_worker():
    while not STOP.is_set():
        time.sleep(5)
        now = time.time()
        for p in list(PENDING):
            if now < p["next"]:
                continue
            m = p["m"]
            p["tries"] += 1
            p["next"] = now + (20 if p["tries"] < 12 else 300)
            if m.fills == 0 and not m.orders:
                PENDING.remove(p)
                continue
            if p["tries"] == 1 and m.live:                # one last authoritative check of any order we never saw end
                for od in [x for x in m.orders.values() if x["state"] in ("live", "dying")]:
                    sync_order(m, od)
            try:
                arr = requests.get(f"{GAMMA}/events", params={"slug": f"{SLUG}{m.o}"}, timeout=8).json()
                op = [float(x) for x in json.loads(((arr[0].get("markets") or [{}])[0]).get("outcomePrices") or "[]")]
                meta = arr[0].get("eventMetadata") or {}
            except Exception as e:
                err("settle", e)
                continue
            if len(op) != 2 or max(op) < 0.99:
                if p["tries"] > 40:
                    PENDING.remove(p)
                    event("unresolved", f"market {hm(m.o)} never showed a result; position Up {m.sh[0]:.2f} Down {m.sh[1]:.2f}")
                continue
            PENDING.remove(p)
            up = op[0] > op[1]
            pnl = (m.sh[0] if up else m.sh[1]) - m.cost[0] - m.cost[1]
            d = day_of(m.end)
            db("insert or replace into markets(o,cond,live,up_sh,up_cost,dn_sh,dn_cost,result,pnl,day,settled,kt,official_start,official_end,rules,variant) "
               "values(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", (m.o, m.cond, int(m.live), m.sh[0], m.cost[0], m.sh[1], m.cost[1], "UP" if up else "DN", pnl, d, now,
                                                         m.kt, meta.get("priceToBeat"), meta.get("finalPrice"), m.rules, m.variant))
            with ST_LOCK:
                for i in m.orders:
                    ORD.pop(i, None)
            if (m.sh[0] + m.sh[1] > 0 or sum(m.tk_sold) > 0) and m.variant != "main":
                roll_day(now)
                if d == RUN.day:
                    vd = RUN.var_day.setdefault(m.variant, [0.0, 0])
                    vd[0] += pnl
                    vd[1] += 1
                log.info(f"SETTLED {hm(m.o)} {'UP' if up else 'DOWN'} [paper {m.variant}] | Up {m.sh[0]:.2f} sh ${m.cost[0]:.2f}, Down {m.sh[1]:.2f} sh ${m.cost[1]:.2f} | "
                         f"pairs {min(m.sh):.2f}" + (f" | sold {sum(m.tk_sold):.2f}" if sum(m.tk_sold) > 0 else "") + f" | result {pnl:+.2f} | {m.variant} today {RUN.var_day.get(m.variant, [0, 0])[0]:+.2f} over {RUN.var_day.get(m.variant, [0, 0])[1]}")
            elif m.sh[0] + m.sh[1] > 0:
                roll_day(now)
                if d == RUN.day and m.live == LIVE:
                    RUN.day_pnl += pnl
                    RUN.day_mk += 1
                elif d == RUN.day:                                # paper market inside a live bot (real orders off, or the paper bot alongside)
                    RUN.paper_pnl += pnl
                    RUN.paper_mk += 1
                log.info(f"SETTLED {hm(m.o)} {'UP' if up else 'DOWN'} | Up {m.sh[0]:.2f} sh ${m.cost[0]:.2f}, Down {m.sh[1]:.2f} sh ${m.cost[1]:.2f} | "
                         f"pairs {min(m.sh):.2f} | result {pnl:+.2f} | today {RUN.day_pnl:+.2f} over {RUN.day_mk} markets{'' if m.live else ' (PAPER)'}" + (f" | paper today {RUN.paper_pnl:+.2f} over {RUN.paper_mk}" if LIVE and not m.live else ""))


def roll_day(now):
    d = day_of(now)
    if d != RUN.day:
        summary("end of day")
        RUN.day, RUN.day_pnl, RUN.day_mk, RUN.day_fills = d, 0.0, 0, 0
        RUN.paper_pnl, RUN.paper_mk = 0.0, 0
        RUN.var_day = {}
        db("delete from orders where matched=0 and t_dec<?", (now - 14 * 86400,))     # keep the database small: unfilled orders older than 2 weeks


# ── watchdogs ────────────────────────────────────────────────────────────────
def control_worker():
    while not STOP.is_set():
        try:
            now = time.time()
            roll_day(now)
            if LIVE and now - RUN.bal_t > 60:
                try:
                    RUN.bal, RUN.bal_t = balance(), now
                except Exception as e:
                    err("balance", e)
                    RUN.bal_t = now - 30
            why = ""
            if RUN.halt:
                why = "stopped from Telegram (/start to continue)"
            elif RUN.manual_pause:
                why = "paused from Telegram (/resume to continue)"
            elif RUN.day_pnl <= -DAILY_LOSS_LIMIT:
                why = f"daily loss limit reached ({RUN.day_pnl:+.2f})"
                if RUN.loss_alerted != RUN.day:
                    RUN.loss_alerted = RUN.day
                    event("loss-limit", why)
                    tg(why + " - no new entries until tomorrow (open positions are still paired off)")
            elif LIVE and RUN.bal is not None and RUN.bal < MIN_BALANCE:
                why = f"balance ${RUN.bal:.2f} is under the ${MIN_BALANCE:.0f} minimum"
            elif now < RUN.pause_until:
                why = RUN.why if RUN.why.startswith("paused") else "paused"
            else:
                recent = [x[1] for x in RUN.post_lat if now - x[0] < 120][-10:]
                if len(recent) >= 10 and med(recent) > RUN.lat_stop:
                    RUN.pause_until = now + 60
                    why = f"paused 60s: orders are slow (median {med(recent):.2f}s)"
                    event("slow", why)
                    tg(why)
                elif RUN.consec_err >= 5:
                    RUN.pause_until = now + 60
                    RUN.consec_err = 0
                    why = "paused 60s: 5 orders in a row failed"
                    event("errors", why)
                    tg(why)
            if why != RUN.why:
                log.info(f"entries {'ON' if not why else 'OFF: ' + why}")
            RUN.why, RUN.entries_ok = why, not why
        except Exception as e:
            err("control", e)
        time.sleep(2)


def heartbeat_worker():
    """Polymarket's dead-man switch: while these keep arriving our orders stay; if they stop, Polymarket cancels them."""
    hb = ""
    while not STOP.is_set():
        t0 = time.time()
        try:
            r = clob().post_heartbeat(hb) or {}
            RUN.hb_lat.append((time.time(), time.time() - t0))
            hb = str(r.get("heartbeat_id") or hb)
            RUN.hb_ok += 1
        except Exception as e:
            RUN.hb_fail += 1
            m = getattr(e, "error_msg", None)
            new = m.get("heartbeat_id") if isinstance(m, dict) else None
            if new:
                hb = str(new)
                continue                           # we were told the right id: send again straight away
            err("heartbeat", e)
            if "invalid" in api_error_text(e).lower():
                hb = ""
        time.sleep(max(0.5, 5.0 - (time.time() - t0)))


def reconnect(reason):
    """close every connection to Polymarket and open fresh ones"""
    try:
        t0 = time.time()
        if CONNS.size > 0:
            CONNS.reset()
            d = CONNS.warm_one()
            msg = (f"fresh connections to Polymarket ({reason}): {len(CONNS.idle)} opened in {secs(time.time() - t0)}, "
                   f"a request on one now takes {secs(d) if d is not None else '?'}")
        else:
            import httpx
            import py_clob_client_v2.http_helpers.helpers as hh
            old = hh._http_client
            new = httpx.Client(http2=True, timeout=httpx.Timeout(15.0, connect=5.0))
            new.get(f"{CLOB_BASE}/ok")
            hh._http_client = new
            threading.Timer(15, old.close).start()
            msg = f"fresh connection to Polymarket ({reason}), opened in {secs(time.time() - t0)}"
        RUN.reconnects += 1
        RUN.last_reconnect = time.time()
        event("reconnect", msg)
        return msg
    except Exception as e:
        err("reconnect", e)
        return f"could not open new connections: {str(e)[:120]}"


def keepwarm_worker():
    """keeps every idle connection to Polymarket open and warm (a cold one costs a handshake on the next order) and times it:
    that is the speed of the connection itself, with no order involved. Connections that stay slow are replaced."""
    try:
        clob()
        CONNS.fill()
        log.info(f"{len(CONNS.idle)} connections to Polymarket open (one per request in flight)")
    except Exception as e:
        err("keepwarm-start", e)
    while not STOP.is_set():
        time.sleep(1.0 if CONNS.size > 0 else 4.0)
        try:
            t0 = time.time()
            if CONNS.size > 0:
                d = CONNS.warm_one()
                if len(CONNS.idle) + CONNS.busy < CONNS.size:
                    CONNS.fill()
                if d is None:
                    continue
            else:
                clob().get_ok()
                d = time.time() - t0
            now = time.time()
            RUN.ping.append((now, d))
            last = [x[1] for x in RUN.ping if now - x[0] < 30][-8:]
            if len(last) >= 8 and min(last) > 0.4 and now - RUN.last_reconnect > 300:
                tg("connections to Polymarket are slow (last 8 plain requests all over 0.4 s). " + reconnect("slow connections"))
        except Exception as e:
            err("keepwarm", e)


def lat_line():
    now = time.time()
    p = [x[1] for x in RUN.post_lat if now - x[0] < 1800]
    sg = [x[2] for x in RUN.post_lat if now - x[0] < 1800]
    c = [x[1] for x in RUN.cx_lat if now - x[0] < 1800]
    w = [x[1] for x in RUN.ws_lat if now - x[0] < 1800]
    js = [x[1] for x in RUN.jump_lat if now - x[0] < 1800 and not x[3]]
    jf = [x[2] for x in RUN.jump_lat if now - x[0] < 1800 and x[3]]
    lg = [x[1] for x in PX.lag if now - x[0] < 1800]
    pg = [x[1] for x in RUN.ping if now - x[0] < 1800]
    wl = [x[1] for x in RUN.ws_lead if now - x[0] < 1800]
    pbp = [x[1] for x in RUN.probes if now - x[0] < 1800]
    pbc = [x[2] for x in RUN.probes if now - x[0] < 1800]
    hbl = [x[1] for x in RUN.hb_lat if now - x[0] < 1800]
    jc = [x[2] for x in RUN.jump_lat if now - x[0] < 1800]
    f = lambda xs: f"{med(xs):.2f}/{pct(xs, 0.9):.2f} s" if xs else "-"
    return f"order {f(p)} (of which our own work {f(sg)}), cancel {f(c)}, seen on websocket {f(w)} | speed checks (1c orders, n={len(pbp)}): placing {f(pbp)}, cancelling {f(pbc)} | websocket said 'placed' before the answer arrived by {f(wl)} (n={len(wl)}) | Polymarket connections ({len(CONNS.idle)} idle, most in use at once {CONNS.peak}, opened {CONNS.made}): plain request {f(pg)}, signed request {f(hbl)} | Binance price age {f(lg)} | jump -> pulled (confirmed) {f(jc)} (n={len(jc)}; resting orders: cancel sent {f(js)}; {len(jf)} were still on their way when the jump hit) [middle/slowest 10%, last 30 min, n={len(p)}]"


def summary(title="status"):
    mode = ("LIVE" if RUN.live_on else "LIVE ENABLED, real orders off - speeds below are the paper bot's pretend times") if LIVE else "DRY RUN"
    cur = cur_mkt()
    pos = f" | open market: Up {cur.sh[0]:.2f} / Down {cur.sh[1]:.2f}" if cur else ""
    s = (f"{title} [{mode}] today {RUN.day_pnl:+.2f} over {RUN.day_mk} markets, {RUN.day_fills} fills{pos} | "
         f"balance {('$%.2f' % RUN.bal) if RUN.bal is not None else 'n/a'} | entries {'on' if RUN.entries_ok else 'OFF (' + RUN.why + ')'} | "
         f"orders ok {RUN.post_ok}, rejected (price moved) {RUN.post_rej}, failed {RUN.post_err}, cancels {RUN.cancels} | "
         f"fills in a run (same side again within 2 s) {RUN.fills_run} of {RUN.fills_n} | orders left resting instead of moved {RUN.kept} | speed: {lat_line()}")
    log.info("REPORT " + s)
    return s


def report_worker():
    last_tg = time.time()
    while not STOP.is_set():
        time.sleep(600)
        try:
            s = summary()
            log.info(f"REPORT feeds: binance {PX.msgs} msgs (first to deliver: {dict(PX.wins)}), {PX.jumps} guard pulls, vol {PX.sig * math.sqrt(31536000) * 100:.0f}%/yr | heartbeat ok {RUN.hb_ok} fail {RUN.hb_fail} | pending results {len(PENDING)}")
            log.info(diag_line())
            log.info(fx_line())
            log.info(tape_line())
            if TG_SUMMARY_MIN > 0 and time.time() - last_tg >= TG_SUMMARY_MIN * 60:
                last_tg = time.time()
                tg(s)
        except Exception as e:
            err("report", e)


# ── Telegram commands ────────────────────────────────────────────────────────
# Only messages from TELEGRAM_CHAT_ID are obeyed. LIVE_ENABLED in Railway stays the master switch: Telegram can stop and
# restart trading, but it cannot turn real orders on for a bot that was started as a dry run.
STATE_PATH = os.path.join(os.path.dirname(DB_PATH) or ".", "mm_live_state.json")
HELP = ("commands:\n/status - where things stand\n/live off - no real orders; keeps trading on paper\n/live on - real orders again (only if LIVE_ENABLED=on in Railway)\n"
        "/live - show the switches\n/pause - no new entries (what is held is still paired off)\n/resume - continue after /pause\n"
        "/stop - stop everything, paper included\n/start - continue after /stop\n/balance - cash and positions in the wallet\n/diag - check location, connection, keys, balance and signing (sends no order)\n/db - send the database file (every order and fill, with timings)\n/livedata [today] - live results + live markets and fills as CSV files\n/paperdata [today] - the same for paper\n"
        "/live on|off - real orders on or off (off = paper only)\n/paper on|off - while real orders are on, also run a paper bot in the same markets\n"
        "/behind on|off|2 - never be the best bid (bid 1c, or 2c, under everyone else)\n/fillpause 2|off - after a fill, no new entry on that side for 2 s\n/reprice 2|off - move a resting order only when the price it wants is 2c away (fewer orders in flight)\n/size 10 - shares per order (never below the market's own minimum)\n/speedtest - how fast Polymarket is right now (3 real 1c orders, cancelled at once)\n/maxlag 0.5 - pause entries when orders take longer than this\n/reconnect - open a fresh connection to Polymarket\n/cancelmode batch|single - which way the bot cancels\n/slowmargin on|off - bid further under fair when real orders are slow\n/slowguard on|off - pull orders on a 1bp jump when real orders are slow\n/paperspeed real|fixed - paper orders take as long as real ones (real) or always the same (fixed)\n/livehours 0-9|off - real orders only in these Toronto hours\n/speedhours - real order speed by hour\n/minedge 5|off - new entries only where the bid is 5c+ under fair (pairing unchanged)\n/coins [today|all|2d] - the paper takers on BTC, ETH, SOL and XRP side by side\n/replay [coin] [hours] [rules] - test taker rules on the recording (/replay help)\n/tape [YYYY-MM-DD-HH] - market recording status, or send one hour of it\n/variants on|off - run the paper versions side by side (tk3, tk5, tk7, tk12, tk15, tk14m, tk14m5, tk14s, tk14s5, tk3r, tk3x, tk5x, lx3, lx1, lx3r, fx3; PAPER_VARIANTS picks)\n/variantdata [today|all|3d] - compare every version, with a CSV\n/probe on|off - automatic speed checks (one 1c order, cancelled at once) while not trading live\n/mintest 2 - try one real 2-share maker order at 1c, cancelled at once: does Polymarket take it?\n/rules - show the size and test rules\n/help")


def load_state():
    try:
        with open(STATE_PATH) as f:
            j = json.load(f)
        RUN.manual_pause, RUN.halt, RUN.live_on = bool(j.get("paused")), bool(j.get("stop")), bool(j.get("live_on", True))
        if "behind_bid" in j:
            RUN.behind_bid, RUN.fill_pause = int(j["behind_bid"]), float(j["fill_pause"])
        if "reprice" in j:
            RUN.reprice = int(j["reprice"])
        if "paper_too" in j:
            RUN.paper_too = bool(j["paper_too"])
        if j.get("min_tested"):
            RUN.min_tested = float(j["min_tested"])
        if j.get("lat_stop"):
            RUN.lat_stop = float(j["lat_stop"])
        for k in ("slow_margin", "slow_guard", "paper_real_speed"):
            if k in j:
                setattr(RUN, k, bool(j[k]))
        if "variants_on" in j:
            RUN.variants_on = bool(j["variants_on"])
        if "min_edge" in j:
            RUN.min_edge = float(j["min_edge"])
        if "probe_on" in j:
            RUN.probe_on = bool(j["probe_on"])
        if "live_hours" in j:
            RUN.live_hours = j["live_hours"] or ""
        if j.get("cancel_mode") in ("batch", "single"):
            RUN.cancel_mode = j["cancel_mode"]
        if "size" in j:
            RUN.size, RUN.cap = float(j["size"]), float(j["cap"])
        if RUN.manual_pause or RUN.halt or not RUN.live_on:
            log.info(f"kept from before the restart (Telegram): {'stopped' if RUN.halt else ''} {'paused' if RUN.manual_pause else ''} {'' if RUN.live_on else 'real orders off (paper only)'}")
    except Exception:
        pass


def save_state():
    try:
        with open(STATE_PATH, "w") as f:
            json.dump({"paused": RUN.manual_pause, "stop": RUN.halt, "live_on": RUN.live_on, "behind_bid": RUN.behind_bid, "fill_pause": RUN.fill_pause, "reprice": RUN.reprice, "paper_too": RUN.paper_too, "min_tested": RUN.min_tested, "lat_stop": RUN.lat_stop, "cancel_mode": RUN.cancel_mode, "slow_margin": RUN.slow_margin, "slow_guard": RUN.slow_guard, "paper_real_speed": RUN.paper_real_speed, "live_hours": RUN.live_hours, "probe_on": RUN.probe_on, "min_edge": RUN.min_edge, "variants_on": RUN.variants_on, "size": RUN.size, "cap": RUN.cap, "t": time.time()}, f)
    except Exception as e:
        err("state", e)


def rules_line():
    mm = RUN.min_tested or RUN.market_min
    used = max(RUN.size, mm) if mm else RUN.size
    note = f" - the minimum {'Polymarket accepted in /mintest' if RUN.min_tested else 'this market lists'} is {mm:g}, so it orders {used:g}" if mm and RUN.size < mm else ""
    L = lat_now()
    slow = (f"order speed now {secs(L)}" if L is not None else "order speed not known yet") + \
           f" ({'from real orders' if len([x for x in RUN.real_lat if time.time() - x[0] < 600]) >= 5 else ('from speed checks' if RUN.probes and time.time() - RUN.probes[-1][0] < 900 else 'no recent data')})" + \
           f" | speed checks {'ON every ' + format(PROBE_MIN, 'g') + ' min while not trading live' if RUN.probe_on else 'off'}" + \
           f" | slow-time margin {'ON (+' + str(slow_extra()) + 'c now)' if RUN.slow_margin else 'off'}" + \
           f" | slow-time 1bp guard {'ON' if RUN.slow_guard else 'off'}" + \
           f" | paper speed {'= real' if RUN.paper_real_speed else 'fixed ' + str(SIM_LAT) + ' s'}" + \
           f" | real orders {'only ' + RUN.live_hours + 'h Toronto' + ('' if in_live_hours() else ' (outside now: paper only)') if RUN.live_hours else 'any hour'}"
    slow += f" | paper versions alongside {'ON (' + ', '.join(PAPER_VARIANTS) + ')' if RUN.variants_on else 'off'}"
    return (f"{slow}\nnew entries: {'only where fair - price is ' + format(RUN.min_edge, 'g') + 'c or more' if RUN.min_edge > MARGIN_C else 'usual (3c under fair)'} | cancels: {RUN.cancel_mode} | pause when orders slower than {RUN.lat_stop:g} s | order size {RUN.size:g} shares (about ${used * 0.5:.2f} at 50c){note}, most lopsided {RUN.cap:g} | "
            f"test rules: reprice {'only when ' + str(RUN.reprice) + 'c away' if RUN.reprice > 1 else 'every 1c'} | behind best bid {'ON (' + str(RUN.behind_bid) + 'c under)' if RUN.behind_bid else 'off'} | "
            f"pause after a fill {str(RUN.fill_pause) + 's' if RUN.fill_pause else 'off'}")


def switch_line():
    if not LIVE:
        real = f"real orders OFF ({RUN.block_note or 'LIVE_ENABLED is off in Railway'}) - paper only"
    else:
        real = "real orders ON" if RUN.live_on else "real orders OFF (/live off) - paper only"
    st = "STOPPED (/start)" if RUN.halt else ("PAUSED (/resume)" if RUN.manual_pause else "running")
    pp = (" | paper bot alongside: " + ("ON" if RUN.paper_too else "off")) if (LIVE and RUN.live_on) else ""
    pp += f" | paper today {RUN.paper_pnl:+.2f} over {RUN.paper_mk} markets" if LIVE and RUN.paper_mk else ""
    return f"{real} | {st}{pp}\n{rules_line()}"


def wallet_line():
    """read-only: cash in the wallet (needs the keys) and its Polymarket positions (public data). Places nothing."""
    parts = []
    try:
        b = balance()
        RUN.bal, RUN.bal_t = b, time.time()
        parts.append(f"cash ${b:.2f}")
    except Exception as e:
        parts.append(f"cash n/a ({api_error_text(e)[:80]})")
    if POLY_FUNDER:
        try:
            v = requests.get(f"{DATA_API}/v2/value", params={"user": POLY_FUNDER}, timeout=10).json().get("data") or {}
            ps = requests.get(f"{DATA_API}/v2/positions", params={"user": POLY_FUNDER, "limit": 200}, timeout=10).json().get("data") or []
            red = [x for x in ps if x.get("redeemable")]
            opn = [x for x in ps if not x.get("redeemable") and float(x.get("current_size") or 0) > 0]
            parts.append(f"positions worth ${float(v.get('value') or 0):.2f} ({len(opn)} open, {len(red)} finished worth "
                         f"${sum(float(x.get('current_value') or 0) for x in red):.2f} waiting to be redeemed)")
        except Exception as e:
            parts.append(f"positions n/a ({str(e)[:60]})")
    else:
        parts.append("positions n/a (POLY_FUNDER not set)")
    return "wallet: " + " | ".join(parts)


def diag_text():
    """read-only check of every step up to placing an order. Sends no order."""
    L = []
    t0 = time.time()
    try:
        r = requests.get("https://polymarket.com/api/geoblock", timeout=10)
        L.append(f"1 location check: {r.text.strip()[:200]} ({secs(time.time() - t0)})")
    except Exception as e:
        L.append(f"1 location check: FAILED {str(e)[:120]}")
    for name, url in (("2 order server", f"{CLOB_BASE}/ok"), ("3 order server clock", f"{CLOB_BASE}/time")):
        t1 = time.time()
        try:
            r = requests.get(url, timeout=10)
            L.append(f"{name}: HTTP {r.status_code} {r.text.strip()[:60]} ({secs(time.time() - t1)})")
        except Exception as e:
            L.append(f"{name}: FAILED {str(e)[:120]}")
    try:
        c = clob()
        L.append(f"4 keys: OK, API key derived for wallet {POLY_FUNDER[:6]}...{POLY_FUNDER[-4:]} (sig type {POLY_SIG_TYPE})" if POLY_FUNDER else "4 keys: OK")
        try:
            L.append(f"5 balance: ${balance():.2f}")
        except Exception as e:
            L.append(f"5 balance: FAILED {api_error_text(e)}")
        try:
            cur = cur_mkt()
            if cur:
                from py_clob_client_v2 import OrderArgs, PartialCreateOrderOptions
                import py_clob_client_v2.client as cm
                t1 = time.time()
                o = c.create_order(oargs(cur.tok[0], price=0.01, size=MIN_ORDER, side="BUY"), PartialCreateOrderOptions(tick_size="0.01", neg_risk=False))
                L.append(f"6 order signing: OK, {'v2' if cm._is_v2_order(o) else 'v1'} order signed locally in {secs(time.time() - t1)} (NOT sent)")
            else:
                L.append("6 order signing: skipped (no market open yet)")
        except Exception as e:
            L.append(f"6 order signing: FAILED {api_error_text(e)}")
    except Exception as e:
        L.append(f"4 keys: FAILED {api_error_text(e)}")
    L.append(f"7 bot: {'LIVE' if LIVE else 'paper'} | {switch_line()}")
    L.append("nothing was sent to the exchange")
    return "diagnosis:\n" + "\n".join(L)


def send_mode_data(live, which="all"):
    """/livedata or /paperdata: a short summary, plus the markets and the fills of that mode as two CSV files (open in any spreadsheet app)"""
    import csv, io
    mode = "live" if live else "paper"
    try:
        con = sqlite3.connect(DB_FILE[0], timeout=30)
        since = 0.0
        if which == "today":
            since = datetime.now(TOR).replace(hour=0, minute=0, second=0, microsecond=0).timestamp()
        mk = con.execute("select o, result, pnl, up_sh, up_cost, dn_sh, dn_cost, rules from markets where live=? and coalesce(variant,'main')='main' and pnl is not null and up_sh+dn_sh>0 and o>=? order by o",
                         (int(live), since)).fetchall()
        if not mk:
            tg(f"no settled {mode} markets {'today' if which == 'today' else 'yet'}")
            return
        nf = dict(con.execute("select f.o, count(*) from fills f join markets m on f.o=m.o and m.live=coalesce(f.live, m.live) and m.variant=coalesce(f.variant, 'main') "
                              "where m.live=? and m.variant='main' and f.qty>0 and f.o>=? group by f.o", (int(live), since)).fetchall())
        fl = con.execute("select f.ts, f.o, f.side, f.px, f.qty, f.src, o.fair, o.bb, o.ba, o.sec_left from fills f join markets m on f.o=m.o and m.live=coalesce(f.live, m.live) "
                         "and m.variant=coalesce(f.variant, 'main') left join orders o on o.id=f.id where m.live=? and m.variant='main' and f.o>=? order by f.ts", (int(live), since)).fetchall()
        con.close()
        tor = lambda t: datetime.fromtimestamp(t, TOR).strftime("%Y-%m-%d %H:%M:%S")
        b1 = io.StringIO(); w = csv.writer(b1)
        w.writerow(["market start (Toronto)", "winner", "result $", "fills", "up shares", "up cost $", "down shares", "down cost $", "pairs", "pair cost (c)", "rules"])
        tot = sh = 0.0; wins = 0; pcs = []
        for o, res, pnl, us, uc, ds, dc, rules in mk:
            pc = round((uc / us + dc / ds) * 100, 1) if us and ds else ""
            if pc != "":
                pcs.append(pc)
            w.writerow([tor(o), "Up" if res == "UP" else "Down", round(pnl, 2), nf.get(o, 0), round(us, 2), round(uc, 2), round(ds, 2), round(dc, 2), round(min(us, ds), 2), pc, rules or "old"])
            tot += pnl; sh += us + ds; wins += pnl > 0
        b2 = io.StringIO(); w = csv.writer(b2)
        w.writerow(["fill time (Toronto)", "market start", "side", "price (c)", "shares", "source", "fair when placed (c)", "best bid (c)", "best ask (c)", "seconds left"])
        for ts, o, sd, px, q, src, fair, bb, ba, sl in fl:
            w.writerow([tor(ts), tor(o), "Up" if sd == 0 else "Down", px, round(q, 2), src, "" if fair is None else round(fair, 1), bb, ba, sl])
        pcs.sort()
        tg(f"{mode.upper()} data ({'today' if which == 'today' else 'all'}): {len(mk)} markets, {money(tot)} | {100 * tot / sh:+.2f}c per share bought | "
           f"{100 * wins / len(mk):.0f}% of markets made money | median pair cost {pcs[len(pcs) // 2] if pcs else '-'}c | {sum(1 for x in fl if x[4] > 0)} fills")
        stamp = datetime.now(TOR).strftime("%b%d_%H%M")
        for name, buf in ((f"{mode}_markets_{stamp}.csv", b1), (f"{mode}_fills_{stamp}.csv", b2)):
            requests.post(f"https://api.telegram.org/bot{TG_TOKEN}/sendDocument", data={"chat_id": TG_CHAT},
                          files={"document": (name, buf.getvalue().encode())}, timeout=120)
    except Exception as e:
        tg(f"{mode} data not sent: {str(e)[:150]}")


def money(x):
    return f"{'+' if x >= 0 else '-'}${abs(x):.2f}"


def variant_report(which="today", path=None):
    """every version side by side: the main paper bot, each fixed paper version, and the live bot"""
    import csv, io
    con = sqlite3.connect(path or DB_FILE[0], timeout=30)
    since = datetime.now(TOR).replace(hour=0, minute=0, second=0, microsecond=0).timestamp() if which == "today" else (
        time.time() - 86400 * float(which[:-1]) if which.endswith("d") and which[:-1].replace(".", "").isdigit() else 0)
    rows = con.execute("select live, coalesce(variant,'main'), o, result, pnl, up_sh, up_cost, dn_sh, dn_cost, rules from markets "
                       "where pnl is not null and (up_sh+dn_sh>0 or abs(pnl)>1e-9) and o>=? order by o", (since,)).fetchall()
    sold = {(v, o): -q for v, o, q in con.execute("select variant, o, sum(qty) from fills where o>=? and qty<0 group by 1, 2", (since,))}     # shares sold again before the end
    con.close()
    first = {}
    for lv, v, o, *_ in rows:
        if v != "main":
            first[v] = min(first.get(v, o), o)
    start = min(first.values()) if first else since          # compare over the same stretch: since the versions started
    by = {}
    for lv, v, o, res, pnl, us, uc, ds, dc, rules in rows:
        if o < start:
            continue
        k = "LIVE" if lv else ("paper main" if v == "main" else "paper " + v)
        by.setdefault(k, []).append((pnl, us + ds + (0 if lv else sold.get((v, o), 0)), (uc / us + dc / ds) * 100 if us and ds else None))
    if not by:
        return "no settled markets for the versions yet", None
    order = ["LIVE", "paper main"] + ["paper " + v for v in PAPER_VARIANTS]
    L = [f"versions side by side ({'today' if which == 'today' else which}, since {datetime.fromtimestamp(start, TOR).strftime('%b %d %H:%M')}): "
         f"markets | result | per share | % up | median pair cost"]
    for k in order + [k for k in by if k not in order]:
        if k not in by:
            continue
        x = by[k]
        tot, sh = sum(a for a, b, c in x), sum(b for a, b, c in x)
        pcs = sorted(c for a, b, c in x if c)
        L.append(f"{k}: {len(x)} | {money(tot)} | {100 * tot / max(sh, 1e-9):+.2f}c | {100 * sum(a > 0 for a, b, c in x) / len(x):.0f}% | "
                 f"{pcs[len(pcs) // 2]:.1f}c" if pcs else f"{k}: {len(x)} | {money(tot)} | {100 * tot / max(sh, 1e-9):+.2f}c | {100 * sum(a > 0 for a, b, c in x) / len(x):.0f}% | -")
    L.append("base = pair-only FIXED, copy = exact copy of the other bot (50 shares), copy5 = the same at 5 shares, tk3/tk3s/tk5/tk3r = the other bot's taker rule (3c at 0.25 s / 3c at 0.5 s / 5c at 0.25 s / 3c at real order speed), tkf/tkf5 = the same on the fastest BTC feed, tk3x/tk5x = the same that also sells when the bid is above fair, lx3/lx1/lx3r = exact settlement pricing in the last minute, fx3 = exact pricing earlier, fees included, baseq = base with the other bot's fill rule, old = pair-only OLD, surv = survivor FIXED, survold = survivor OLD, edgeN = base but only enters N c+ under fair; main = your Telegram settings")
    b = io.StringIO(); w = csv.writer(b)
    w.writerow(["version", "market start (Toronto)", "winner", "result $", "up shares", "up cost $", "down shares", "down cost $", "pair cost (c)", "rules"])
    for lv, v, o, res, pnl, us, uc, ds, dc, rules in rows:
        if o >= start:
            w.writerow(["LIVE" if lv else v, datetime.fromtimestamp(o, TOR).strftime("%Y-%m-%d %H:%M"), "Up" if res == "UP" else "Down", round(pnl, 2),
                        round(us, 2), round(uc, 2), round(ds, 2), round(dc, 2), round((uc / us + dc / ds) * 100, 1) if us and ds else "", rules])
    return "\n".join(L), b.getvalue().encode()


def send_db():
    """a consistent copy of the database, zipped, sent as a Telegram file"""
    try:
        import gzip, tempfile
        tmp = os.path.join(tempfile.gettempdir(), "mm_live_copy.db")
        src = sqlite3.connect(DB_FILE[0], timeout=30)
        dst = sqlite3.connect(tmp)
        src.backup(dst)
        dst.close()
        src.close()
        with open(tmp, "rb") as f:
            data = gzip.compress(f.read())
        r = requests.post(f"https://api.telegram.org/bot{TG_TOKEN}/sendDocument", data={"chat_id": TG_CHAT, "caption": f"MM-LIVE database, {len(data) / 1e6:.1f} MB"},
                          files={"document": ("mm_live.db.gz", data)}, timeout=180)
        if not (r.status_code == 200 and r.json().get("ok")):
            tg(f"database not sent: {r.text[:150]}")
    except Exception as e:
        tg(f"database not sent: {str(e)[:150]}")


# ── replay: run taker rules over the recorded market (a separate low-priority process, so trading is never slowed) ──
REPLAY_RULES = "tk3 tk5 tk3x tk5x 3c+fresh 5c+fresh 7c 3c@0.5 5c@0.5 lx3 fx3"
REPLAY_HELP = ("/replay [coin] [hours] [rules] - test taker rules on the recorded market, e.g. /replay 24, /replay eth 12 or /replay 12 tk5 5c@0.5+fresh+sell\n"
               "rule = tk3, tk5, tk3x, tk5x, lx3, lx1, fx3 or your own: 4c@0.3 = 4c edge, 0.3 s delay; add +move (coin moved that way in the last 5 s), +hold10 (sell after 10 s), +once (one buy per market), +fresh (+fresh0.1), +sell, +late (last minute), +exact")


def replay_rule(name):
    """'tk5' or '4c@0.3+fresh+sell' -> the rule's settings; None if not understood"""
    if name in VARIANT_DEFS:
        c = dict(VARIANT_DEFS[name])
        if c.get("engine") != "taker" or c.get("feed") == "fast":
            return None                     # Coinbase / Kraken prices are not on the tape
        if c["lat"] is None:
            c["lat"] = 0.5
        return c
    head, *adds = name.split("+")
    mt = re.fullmatch(r"(\d+(?:\.\d+)?)c(?:@(\d+(?:\.\d+)?))?", head)
    if not mt:
        return None
    c = dict(engine="taker", margin=float(mt.group(1)), lat=float(mt.group(2) or 0.25), size=50, cap=100, quiet=0)
    for a in adds:
        f = re.fullmatch(r"fresh(\d*\.?\d+)?", a)
        if f:
            c["fresh"] = float(f.group(1) or 0.25)
        elif a == "move":
            c["move"] = 5
        elif a == "once":
            c["once"] = True
        elif re.fullmatch(r"hold\d+", a):
            c["hold"] = int(a[4:])
        elif a == "sell":
            c["sell"] = True
        elif a == "late":
            c["win"], c["model"] = "late", "exact"
        elif a == "exact":
            c["model"] = "exact"
        else:
            return None
    return c


def tape_read(path):
    """lines of one hour file; the last piece may still be being written"""
    try:
        with gzip.open(path, "rt") as fh:
            for ln in fh:
                yield ln
    except (EOFError, OSError, zlib.error):
        return


class RepMkt:
    """one market during a replay: one book, one Mkt per rule"""
    def __init__(self, o, rules):
        self.o, self.end = o, o + LEN
        self.ms = []
        for name, cfg in rules:
            m = Mkt(o, "", "U", "D", live=False)
            m.variant, m.cfg = name, cfg
            if self.ms:
                m.book = self.ms[0].book
            self.ms.append(m)
        self.book = self.ms[0].book
        self.due = 0.0                       # earliest order on its way (0 = none)
        self.next = 0.0
        self.bad = False
        self.seen = 0.0                      # first line seen


def replay_step(k, t):
    """one decision, every 250 ms: the nudge toward the market first, then every rule"""
    m0 = k.ms[0]
    if m0.kt is None:
        kt = line_pts([x for x in PX.sec if k.o - 60 <= x[0] < k.o], k.o - 60, k.o)
        if kt is None:
            k.bad = True                     # recording started too late for this market's start line
            return
        for m in k.ms:
            m.kt = kt
    mod = model_up(m0, t)
    if mod is not None and book_ok(m0, t) and t >= PX.pull_until:
        gap = (m0.book[0].bb + m0.book[0].ba) / 200.0 - mod
        b = gap if not m0.bias_ok else m0.bias + 0.02 * (gap - m0.bias)
        b = max(-0.1, min(0.1, b))
        for m in k.ms:
            m.bias, m.bias_ok = b, True
    due = 0.0
    for m in k.ms:
        taker_quote(m, t)
        for od in m.tk_pend:
            if not due or od["due"] < due:
                due = od["due"]
    k.due = due


def replay_run(files, after, rules, t_from):
    """returns (finished markets [(o, 'UP'/'DOWN', RepMkt)], info)"""
    live, wait, done = {}, {}, []
    fees = {}
    lines = 0
    last = 0.0
    next_sig = 0.0
    gaps = skipped = 0
    side = {"U": 0, "D": 1}
    todo = []                                           # markets whose 250 ms decision is waiting for the rest of the same message

    def result(o, res):
        k = wait.pop(o, None) or live.pop(o, None)
        if k is not None and not k.bad:
            done.append((o, res, k))

    for fi, path in enumerate(files + after):
        tail = fi >= len(files)                         # later files: only for results still missing
        if tail and not wait:
            break
        for ln in tape_read(path):
            c = ln.rstrip("\n").split(",")
            tag = c[0]
            if tail:
                if tag == "R":
                    result(int(c[2]), c[3])
                    if not wait:
                        break
                continue
            lines += 1
            try:
                t = int(c[1]) / 1000.0
                if last and t - last > 5.0:             # a hole in the recording: every market open in it is left out
                    gaps += 1
                    for k in live.values():
                        k.bad = True
                    PX.h1.clear()
                if t > last:
                    last = t
                    if todo:                            # everything that arrived together is in the books now: decide, before anything newer is read
                        for k2, t2 in todo:
                            replay_step(k2, t2)
                        todo.clear()
                else:
                    t = last
                if tag in ("C", "X", "S", "K"):
                    o = int(c[3])
                    k = live.get(o)
                    if k is None:
                        if t >= o + LEN or o in wait:
                            continue
                        k = live[o] = RepMkt(o, rules)
                        for m in k.ms:
                            m.fee = fees.get(o, fees.get("last", TAKER_FEE))
                        k.seen = t
                        if t > o + 5:
                            k.bad = True                # not recorded from its start
                    if t >= k.end:
                        continue
                    if k.due and t >= k.due:            # orders that reach the exchange before this update
                        nd = 0.0
                        for m in k.ms:
                            for od in [x for x in m.tk_pend if x["due"] <= t]:
                                m.tk_pend.remove(od)
                                taker_arrive(m, od, od["due"])
                            for od in m.tk_pend:
                                if not nd or od["due"] < nd:
                                    nd = od["due"]
                        k.due = nd
                    if tag == "C" or tag == "X":
                        i, isb, p, z = side[c[4]], c[5] == "B", int(c[6]), float(c[7])
                        ups = [(i, isb, p, c[8], c[9])]
                        if tag == "X":
                            ups.append((1 - i, not isb, 100 - p, 100 - int(c[9]) if c[9] else "", 100 - int(c[8]) if c[8] else ""))
                        for i, isb, p, bb, ba in ups:
                            b = k.book[i]
                            lv = b.bids if isb else b.asks
                            if z > 0:
                                lv[p] = z
                            else:
                                lv.pop(p, None)
                            b.bb = int(bb) if bb != "" else max(b.bids, default=0)
                            b.ba = (int(ba) if ba != "" else min(b.asks, default=100)) or 100
                            b.ts = t
                            key = ("b", i, p) if isb else (i, p)
                            for m in k.ms:
                                if m.taken:
                                    m.taken.pop(key, None)
                    else:
                        i = side[c[4]]
                        b = k.book[i]
                        b.bids = {int(x.split(":")[0]): float(x.split(":")[1]) for x in c[5].split(";") if x}
                        b.asks = {int(x.split(":")[0]): float(x.split(":")[1]) for x in c[6].split(";") if x}
                        b.bb, b.ba = max(b.bids, default=0), min(b.asks, default=100)
                        b.ts = t
                        if tag == "S":
                            for m in k.ms:
                                for key in [x for x in m.taken if x[0] == i or (x[0] == "b" and x[1] == i)]:
                                    del m.taken[key]
                    if c[2]:
                        pm = int(c[2]) / 1000.0
                        for m in k.ms:
                            m.pm_ts = pm
                    if t >= k.next and t >= o and not k.bad:
                        k.next = t + 0.25
                        todo.append((k, t))
                elif tag == "B":
                    mid = float(c[2])
                    h = PX.h1
                    h.append((t, mid))
                    while h and t - h[0][0] > 1.0:
                        h.popleft()
                    PX.mid, PX.t = mid, t
                    if not PX.sec or t - PX.sec[-1][0] >= 1.0:
                        PX.sec.append((t, mid))
                    if len(h) > 1 and abs(mid / h[0][1] - 1) * 1e4 >= JUMP_BP and t > PX.pull_until - PULL_S + 1.0:
                        PX.pull_until = t + PULL_S
                    if t >= next_sig:
                        next_sig = t + 1.0
                        sc = list(PX.sec)[-600:]
                        if len(sc) >= 120:
                            q = 0.0
                            for (t0, p0), (t1, p1) in zip(sc, sc[1:]):
                                r = math.log(p1 / p0) / math.sqrt(max(0.5, t1 - t0))
                                q += r * r
                            PX.sig = math.sqrt(q / (len(sc) - 1))
                        for o in [o for o in live if t >= o + LEN]:
                            wait[o] = live.pop(o)
                elif tag == "F":
                    fees[int(c[2])] = fees["last"] = float(c[3])
                elif tag == "P":
                    o, v = int(c[2]), float(c[3])
                    PTB.got[o] = v
                    a, n = bn_avg(o - 60, o)
                    if a and n >= 45:
                        PTB.basis = v / a if PTB.basis == 0 else PTB.basis + 0.3 * (v / a - PTB.basis)
                elif tag == "R":
                    result(int(c[2]), c[3])
            except (ValueError, IndexError):
                skipped += 1
    done = [x for x in done if x[0] >= t_from]
    done.sort(key=lambda x: x[0])
    return done, dict(lines=lines, gaps=gaps, skipped=skipped, noresult=len(wait))


def replay_report(done, rules, info, took):
    if not done:
        return (f"replay: no complete market in the recording ({info['lines']} lines read, {info['gaps']} holes, "
                f"{info['noresult']} markets without a result yet)")
    half = done[len(done) // 2][0]
    tl = lambda o: datetime.fromtimestamp(o, TOR).strftime("%b %d %H:%M")
    L = [f"REPLAY {COIN} {tl(done[0][0])} to {tl(done[-1][0])} Toronto: {len(done)} markets, {info['lines'] / 1e6:.0f}M lines in {took / 60:.1f} min"
         + (f", {info['gaps']} holes in the recording left out" if info["gaps"] else "")
         + (f", {info['skipped']} damaged lines" if info["skipped"] else ""),
         "rule: markets traded | result after fees | per share | luck range | 1st half / 2nd half"]
    mine = {}
    try:                                                     # what the bot's own paper versions made in the same markets
        con = sqlite3.connect(f"file:{DB_PATH}?mode=ro", uri=True, timeout=30)
        for v, o, p in con.execute("select variant, o, pnl from markets where live=0 and pnl is not null and o>=? and o<=?", (done[0][0], done[-1][0])):
            mine.setdefault(v, {})[o] = p
        con.close()
    except Exception as e:
        log.info(f"replay: could not read the bot's own results: {e}")
    chk = []
    for i, (name, cfg) in enumerate(rules):
        x = []
        for o, res, k in done:
            m = k.ms[i]
            if m.fills:
                x.append((o, m.sh[0 if res == "UP" else 1] - m.cost[0] - m.cost[1], m.sh[0] + m.sh[1] + sum(m.tk_sold)))
        if not x:
            L.append(f"{name}: no trades")
            continue
        tot, sh = sum(a[1] for a in x), sum(a[2] for a in x)
        mean = tot / len(x)
        sd = math.sqrt(sum((a[1] - mean) ** 2 for a in x) / max(1, len(x) - 1))
        L.append(f"{name}: {len(x)} | {money(tot)} | {100 * tot / max(sh, 1e-9):+.1f}c | +/-${2 * sd * math.sqrt(len(x)):.0f} | "
                 f"{money(sum(a[1] for a in x if a[0] < half))} / {money(sum(a[1] for a in x if a[0] >= half))}")
        if name in mine and VARIANT_DEFS[name].get("lat") is not None:
            os_ = {o for o, _, _ in done}
            chk.append(f"{name} replay {money(tot)} vs bot {money(sum(p for o, p in mine[name].items() if o in os_))}")
    if chk:
        L.append("check against the bot's own paper results in the same markets: " + "; ".join(chk))
    L.append("A result inside its luck range proves nothing. With many rules tested, the best one is partly luck: retest it on later days.")
    return "\n".join(L)


def replay_main(hours, names):
    """the separate process"""
    global db
    try:
        os.nice(19)
    except OSError:
        pass
    db = lambda *a, **k: None
    t0 = time.time()
    names = names or REPLAY_RULES.split()
    rules = [(n, replay_rule(n)) for n in names]
    bad = [n for n, c in rules if c is None]
    rules = [(n, c) for n, c in rules if c is not None]
    if not rules:
        print("REPLAYOUT " + json.dumps("no usable rule. " + REPLAY_HELP), flush=True)
        return
    t_from = t0 - hours * 3600
    stamp = lambda t: datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%d-%H") + ".csv.gz"
    fs = sorted(f for f in os.listdir(TAPE.dir) if f.endswith(".csv.gz") and f >= stamp(t_from - 900)) if os.path.isdir(TAPE.dir) else []
    done, info = replay_run([os.path.join(TAPE.dir, f) for f in fs], [], rules, t_from)
    txt = replay_report(done, rules, info, time.time() - t0)
    if bad:
        txt += "\nnot understood or not on the recording: " + ", ".join(bad)
    print("REPLAYOUT " + json.dumps(txt), flush=True)


COINS = [c for c in (x.strip().upper() for x in os.environ.get("COINS", "ETH,SOL,XRP").split(",")) if re.fullmatch(r"[A-Z]{2,6}", c) and c not in ("BTC", "OFF")]


def coin_db(c):
    return DB_PATH if c == COIN else os.path.join(os.path.dirname(DB_PATH) or ".", c.lower(), "mm.db")


def coins_worker():
    """the same paper takers on other coins' 5-minute markets, each in its own process, with no keys and no real orders"""
    if COIN != "BTC" or not COINS:
        return
    ps, again = {}, {}
    last = time.time()
    time.sleep(20)
    while not STOP.is_set():
        for c in COINS:
            p = ps.get(c)
            if (p is None or p.poll() is not None) and time.time() >= again.get(c, 0):
                if p is not None:
                    log.warning(f"the {c} paper process stopped (code {p.returncode}); starting it again")
                again[c] = time.time() + 60
                env = {k: v for k, v in os.environ.items() if not k.startswith(("POLY_", "TELEGRAM_", "CHAINLINK_"))}
                env.update(COIN=c, DB_PATH=coin_db(c), LIVE_ENABLED="off", COINS="off", TG_SUMMARY_MIN="0",
                           PAPER_VARIANTS=os.environ.get("COIN_VARIANTS", "tk3,tk3s,tk5,tk7,tk12,tk15,tk14m,tk14m5,tk14s,tk14s5,tk3x,fx3,base"),
                           TAPE_DEPTH=os.environ.get("COIN_TAPE_DEPTH", "6"), TAPE_KEEP_FREE_MB="2000", TAPE_DAYS="4")
                try:
                    os.makedirs(os.path.dirname(coin_db(c)) or ".", exist_ok=True)
                    ps[c] = subprocess.Popen([sys.executable, os.path.abspath(__file__)], env=env)
                    log.info(f"paper trading {c} 5-minute markets too (own process, no real orders)")
                except Exception as e:
                    err("coin start", e)
        if time.time() - last > 1800:
            last = time.time()
            for l in coin_report("today").splitlines():
                log.info("COINS | " + l)
        STOP.wait(5)
    for p in ps.values():
        try:
            p.terminate()
        except Exception:
            pass


def coin_report(which="today"):
    L = []
    for c in ["BTC"] + COINS:
        try:
            if not os.path.exists(coin_db(c)):
                L.append(f"{c}: nothing yet")
                continue
            t, _ = variant_report(which, coin_db(c))
            ls = t.splitlines()
            L += [f"{c} {ls[0]}"] + ["  " + x for x in ls[1:-1]] if len(ls) > 1 else [f"{c}: {ls[0]}"]
        except Exception as e:
            L.append(f"{c}: could not read ({type(e).__name__})")
    return "\n".join(L)


REPLAY_BUSY = threading.Lock()


def replay_start(args):
    """runs the replay in its own process and sends the table to Telegram and the log"""
    if not REPLAY_BUSY.acquire(blocking=False):
        tg("a replay is already running")
        return
    try:
        hours, names = 24.0, list(args)
        coin = names.pop(0).upper() if names and names[0].upper() in ["BTC"] + COINS else "BTC"
        if names and re.fullmatch(r"\d+(\.\d+)?h?", names[0]):
            hours = float(names.pop(0).rstrip("h"))
        tg(f"replay of the last {hours:g} h started; the table comes here when it is done (a full day can take 10 minutes or more)")
        env = {k: v for k, v in os.environ.items() if not k.startswith(("POLY_", "TELEGRAM_", "CHAINLINK_"))}      # it needs no keys
        env.update(COIN=coin, DB_PATH=coin_db(coin))
        r = subprocess.run([sys.executable, os.path.abspath(__file__), "--replay", str(hours)] + names[:16], env=env, capture_output=True, text=True, timeout=5400)
        out = [json.loads(l[10:]) for l in r.stdout.splitlines() if l.startswith("REPLAYOUT ")]
        txt = out[-1] if out else f"replay failed: {(r.stderr or r.stdout or 'no output').strip()[-600:]}"
        for l in txt.splitlines():
            log.info("REPLAY | " + l)
        tg(txt)
    except subprocess.TimeoutExpired:
        tg("replay stopped after 90 minutes: ask for fewer hours")
    except Exception as e:
        err("replay", e)
        tg(f"replay failed: {type(e).__name__}: {e}")
    finally:
        REPLAY_BUSY.release()


def handle_cmd(text):
    parts = text.strip().lower().split()
    cmd, arg = parts[0].split("@")[0], (parts[1] if len(parts) > 1 else "")
    if cmd == "/status":
        tg(summary() + "\n" + switch_line() + "\n" + wallet_line())
    elif cmd in ("/diag", "/check"):
        tg("running checks, about 10 seconds...")
        POOL.submit(lambda: tg(diag_text()))
    elif cmd in ("/livedata", "/paperdata"):
        tg(("live" if cmd == "/livedata" else "paper") + " data coming...")
        POOL.submit(send_mode_data, cmd == "/livedata", "today" if arg == "today" else "all")
    elif cmd in ("/db", "/export"):
        tg("sending the database...")
        POOL.submit(send_db)
    elif cmd in ("/balance", "/wallet"):
        tg(wallet_line())
    elif cmd == "/pause":
        RUN.manual_pause = True; save_state(); EV.set(); event("tg-pause")
        tg("paused: no new entries. What is already held is still paired off. /resume to continue.")
    elif cmd == "/resume":
        RUN.manual_pause = False; save_state(); EV.set(); event("tg-resume")
        tg("resumed." + (" (still stopped: send /start)" if RUN.halt else ""))
    elif cmd == "/live" and arg == "off":
        RUN.live_on = False; save_state(); EV.set(); event("tg-live-off")
        if LIVE:
            time.sleep(1.0)
            cancel_everything("telegram /live off")
            tg("real orders OFF: every open real order is cancelled. Real shares already bought are held to the result. "
               "The bot keeps trading on paper from the next market. /live on for real orders again.")
        else:
            tg("real orders were already off (LIVE_ENABLED is off in Railway). Paper trading keeps going.")
    elif cmd == "/live" and arg == "on":
        RUN.live_on = True; save_state(); EV.set(); event("tg-live-on")
        tg(("real orders ON from the next market." if LIVE else ("noted, but " + (RUN.block_note + ", so it stays on paper." if RUN.block_note else "LIVE_ENABLED is off in Railway, so it stays on paper. Set LIVE_ENABLED=on there for real orders.")))
           + (" (still stopped: send /start)" if RUN.halt else "") + (" (still paused: send /resume)" if RUN.manual_pause else ""))
    elif cmd == "/stop":
        RUN.halt = True; save_state(); EV.set(); event("tg-stop")
        if LIVE:
            time.sleep(1.0)
            cancel_everything("telegram /stop")
        tg("STOPPED: no orders at all, paper included. Shares already held are kept to the result. /start to continue.")
    elif cmd == "/start" and RUN.halt:
        RUN.halt = False; save_state(); EV.set(); event("tg-start")
        tg("started again. " + switch_line())
    elif cmd == "/paper" and arg in ("on", "off"):
        RUN.paper_too = arg == "on"; save_state(); EV.set(); event("tg-paper", arg)
        tg(("paper bot ON alongside real orders, from the next market: same markets, its own pretend orders and positions. "
            "/livedata and /paperdata give each one's results." if RUN.paper_too else "paper bot alongside real orders OFF from the next market.")
           + ("" if (LIVE and RUN.live_on) else "\n(real orders are off right now, so the bot trades on paper anyway)"))
    elif cmd == "/behind":
        if arg in ("off", "0"):
            RUN.behind_bid = 0
        elif arg.isdigit() and 1 <= int(arg) <= 5:
            RUN.behind_bid = int(arg)
        elif arg == "on":
            RUN.behind_bid = 1
        else:
            tg("use /behind on, /behind off, or /behind 2 (cents under the best bid)\n" + rules_line())
            return
        save_state(); EV.set(); event("tg-behind", str(RUN.behind_bid))
        tg("from now: " + rules_line())
    elif cmd == "/size":
        try:
            v = float(arg)
            if not 1 <= v <= MAX_SHARES:
                raise ValueError
        except ValueError:
            tg(f"use /size 10 (shares per order, 1 to {MAX_SHARES:g}; MAX_SHARES in Railway raises the top)\n" + rules_line())
            return
        RUN.size = v
        if not CAP_SET:
            RUN.cap = 3 * v
        save_state(); EV.set(); event("tg-size", f"{v:g}")
        tg("from now: " + rules_line() + ("\nnote: real orders are ON" if LIVE and RUN.live_on else ""))
    elif cmd == "/reprice":
        if arg in ("off", "1"):
            RUN.reprice = 1
        elif arg.isdigit() and 2 <= int(arg) <= 5:
            RUN.reprice = int(arg)
        else:
            tg("use /reprice 2 (move an order only when the price it wants is 2c away), up to 5, or /reprice off\n" + rules_line())
            return
        save_state(); EV.set(); event("tg-reprice", str(RUN.reprice))
        tg("from now: " + rules_line())
    elif cmd == "/speedtest":
        tg("testing the speed to Polymarket, about 10 seconds...")
        POOL.submit(speed_report)
    elif cmd == "/reconnect":
        POOL.submit(lambda: tg(reconnect("asked from Telegram")))
    elif cmd in ("/slowmargin", "/slowguard"):
        k = "slow_margin" if cmd == "/slowmargin" else "slow_guard"
        if arg in ("on", "off"):
            setattr(RUN, k, arg == "on"); save_state(); EV.set(); event("tg-" + cmd[1:], arg)
        tg(rules_line())
    elif cmd == "/paperspeed":
        if arg in ("real", "fixed"):
            RUN.paper_real_speed = arg == "real"; save_state(); event("tg-paperspeed", arg)
        tg(rules_line() + "\n/paperspeed real = paper orders take as long as real ones are taking now · /paperspeed fixed = always " + str(SIM_LAT) + " s")
    elif cmd == "/livehours":
        if arg == "off":
            RUN.live_hours = ""
        elif arg:
            try:
                a, b = (int(x) for x in arg.split("-"))
                if not (0 <= a <= 23 and 1 <= b <= 24 and a != b):
                    raise ValueError
                RUN.live_hours = f"{a}-{b}"
            except ValueError:
                tg("use /livehours 0-9 (Toronto hours when real orders are allowed; outside them the bot trades on paper) or /livehours off")
                return
        save_state(); event("tg-livehours", RUN.live_hours or "off")
        tg(rules_line() + "\n(takes effect from the next market)")
    elif cmd == "/variants":
        if arg in ("on", "off"):
            RUN.variants_on = arg == "on"; save_state(); event("tg-variants", arg)
        tg(f"paper versions side by side: {'ON' if RUN.variants_on else 'off'} ({', '.join(PAPER_VARIANTS)}) - from the next market. /variantdata to compare")
    elif cmd == "/coins":
        POOL.submit(lambda a=arg: tg(coin_report(a or "today")))
    elif cmd == "/replay":
        if arg == "help":
            tg(REPLAY_HELP)
        else:
            threading.Thread(target=replay_start, args=(parts[1:],), daemon=True).start()
    elif cmd == "/tape":
        if not arg:
            tg(tape_line().replace("REPORT ", "") + "\n/tape YYYY-MM-DD-HH sends that hour's file (UTC)")
        else:
            def go(a=arg):
                p = os.path.join(TAPE.dir, a + ".csv.gz")
                if not os.path.exists(p):
                    tg(f"no tape file {a}.csv.gz")
                    return
                if os.path.getsize(p) > 48e6:
                    tg(f"{a}.csv.gz is {os.path.getsize(p) / 1e6:.0f} MB, too big for Telegram")
                    return
                with open(p, "rb") as fh:
                    requests.post(f"https://api.telegram.org/bot{TG_TOKEN}/sendDocument", data={"chat_id": TG_CHAT},
                                  files={"document": (f"tape_{a}.csv.gz", fh.read())}, timeout=300)
            POOL.submit(go)
    elif cmd == "/variantdata":
        def go(a=arg):
            txt, data = variant_report(a or "today")
            tg(txt)
            if data:
                requests.post(f"https://api.telegram.org/bot{TG_TOKEN}/sendDocument", data={"chat_id": TG_CHAT},
                              files={"document": (f"versions_{datetime.now(TOR).strftime('%b%d_%H%M')}.csv", data)}, timeout=120)
        POOL.submit(go)
    elif cmd == "/minedge":
        try:
            v = 0.0 if arg in ("off", "") else float(arg)
            if not (v == 0 or MARGIN_C < v <= 20):
                raise ValueError
        except ValueError:
            tg("use /minedge 5 (new entries only where the bid is 5c or more under fair; 4 to 20) or /minedge off")
            return
        RUN.min_edge = v; save_state(); EV.set(); event("tg-minedge", f"{v:g}")
        tg("from the next quote: " + rules_line().split("\n")[1].split(" | ")[0])
    elif cmd == "/probe":
        if arg in ("on", "off"):
            RUN.probe_on = arg == "on"; save_state(); event("tg-probe", arg)
        tg(rules_line())
    elif cmd == "/speedhours":
        POOL.submit(lambda: tg(speed_hours_text()))
    elif cmd == "/cancelmode":
        if arg in ("batch", "single"):
            RUN.cancel_mode = arg
            save_state(); event("tg-cancelmode", arg)
        tg(f"cancels are sent as: {RUN.cancel_mode} ('batch' = one request for all, 'single' = one request per order, sent together). /cancelmode batch or single")
    elif cmd == "/maxlag":
        try:
            v = float(arg)
            if not 0.15 <= v <= 5:
                raise ValueError
        except ValueError:
            tg(f"use /maxlag 0.5 (seconds, 0.15 to 5): entries pause for 60 s when the middle one of the last 10 orders took longer. Now {RUN.lat_stop:g} s")
            return
        RUN.lat_stop = v
        save_state(); event("tg-maxlag", f"{v:g}")
        tg(f"from now: entries pause for 60 s whenever the middle one of the last 10 orders took longer than {v:g} s")
    elif cmd == "/mintest":
        try:
            v = float(arg or 2)
            if not 1 <= v <= 5:
                raise ValueError
        except ValueError:
            tg("use /mintest 2 (shares, 1 to 5): places one real 1c maker order of that size and cancels it at once")
            return
        tg(f"testing a {v:g}-share maker order at 1c (cancelled straight away)...")
        POOL.submit(min_test, v)
    elif cmd == "/fillpause":
        try:
            v = 0.0 if arg in ("off", "") else float(arg)
            if not 0 <= v <= 30:
                raise ValueError
        except ValueError:
            tg("use /fillpause 2 (seconds) or /fillpause off\n" + rules_line())
            return
        RUN.fill_pause = v
        save_state(); EV.set(); event("tg-fillpause", str(v))
        tg("from now: " + rules_line())
    elif cmd == "/rules":
        tg(rules_line())
    elif cmd == "/live":
        tg(switch_line())
    elif cmd in ("/help", "/start"):
        tg(HELP)


def telegram_worker():
    off, warned = None, False
    base = f"https://api.telegram.org/bot{TG_TOKEN}/getUpdates"
    try:                                     # skip anything sent while the bot was not running
        r = requests.get(base, params={"timeout": 0, "offset": -1}, timeout=15).json()
        if r.get("result"):
            off = r["result"][-1]["update_id"] + 1
    except Exception:
        pass
    while not STOP.is_set():
        try:
            r = requests.get(base, params={"timeout": 25, "offset": off}, timeout=35).json()
            if not r.get("ok"):
                if r.get("error_code") == 409 and not warned:
                    warned = True
                    log.warning("Telegram commands are OFF: another bot is listening with the same Telegram bot token. Give MM-LIVE its own token (BotFather) to use commands.")
                time.sleep(60)
                continue
            for u in r.get("result", []):
                off = u["update_id"] + 1
                m = u.get("message") or u.get("edited_message") or {}
                if str((m.get("chat") or {}).get("id")) != TG_CHAT or not (m.get("text") or "").startswith("/"):
                    continue
                try:
                    handle_cmd(m["text"])
                except Exception as e:
                    tg(f"command error: {str(e)[:200]}")
        except requests.exceptions.ReadTimeout:
            pass
        except Exception as e:
            err("telegram", e)
            time.sleep(5)


# ── start / stop ─────────────────────────────────────────────────────────────
def cancel_everything(reason):
    """cancel every order this process placed that may still be open (used on shutdown)"""
    try:
        ids = []
        for m in list(MK.values()) + [p["m"] for p in PENDING]:
            if not m.live:
                continue
            with m.lock:
                ids += [od["id"] for od in m.orders.values() if od["state"] in ("live", "dying")]
        if ids:
            r = clob().cancel_orders(ids)
            log.info(f"{reason}: cancelled {len((r or {}).get('canceled') or [])} of {len(ids)} open orders")
        else:
            log.info(f"{reason}: no open orders")
    except Exception as e:
        err("cancel_everything", e)


def on_term(sig, frm):
    if STOP.is_set():
        return
    STOP.set()
    EV.set()
    log.info("stopping: cancelling open orders")
    if LIVE:
        time.sleep(0.3)                      # let any order that is on its way get its answer, so we know its id
        cancel_everything("shutdown")
        time.sleep(0.3)
        cancel_everything("shutdown (second pass)")
    try:
        DBQ.put(("insert into events values(?,?,?)", (time.time(), "stop", "")))
        time.sleep(1.5)
    except Exception:
        pass
    os._exit(0)


def startup_checks():
    global LIVE
    raw_le = os.environ.get("LIVE_ENABLED", "")
    log.info(f"LIVE_ENABLED in Railway = {raw_le!r} -> {'on' if LIVE else 'OFF (needs exactly on / true / yes / 1)'}")
    if not RUN.live_on:
        log.warning("Telegram /live off was saved from before the restart: real orders stay OFF until you send /live on")
        tg("note: /live off is still saved from before the restart, so real orders are off. Send /live on to turn them back on.")
    # no location check at start (/diag still shows it on demand)
    if not LIVE:
        log.info("DRY RUN: no real orders. Set LIVE_ENABLED=on to trade.")
        return
    try:
        c = clob()
        RUN.bal, RUN.bal_t = balance(), time.time()
        log.info(f"cash balance ${RUN.bal:.2f}")
        # orders a previous run may have left in the market that is open right now
        try:
            o = window(time.time())
            arr = requests.get(f"{GAMMA}/events", params={"slug": f"{SLUG}{o}"}, timeout=8).json()
            mk0 = (arr[0].get("markets") or [{}])[0] if arr else {}
            cond = mk0.get("conditionId")
            toks = json.loads(mk0.get("clobTokenIds") or "[]")
            if cond:
                from py_clob_client_v2 import OrderMarketCancelParams
                r = c.cancel_market_orders(OrderMarketCancelParams(market=cond)) or {}
                n = len(r.get("canceled") or [])
                if n:
                    log.info(f"cancelled {n} orders left over in the current market")
        except Exception as e:
            err("startup-cancel", e)
            toks = []
        if SPEED_TEST and len(toks) == 2:
            try:                                   # a slow or failed speed test is reported, but no longer turns real orders off
                p, x = speed_test(str(toks[0]))
                msg = f"speed test with real (far-away, cancelled) orders: placing an order takes {secs(p)}, cancelling {secs(x)}"
            except Exception as e:
                msg = f"speed test at start did not finish ({api_error_text(e)}) - Polymarket may be slow; real orders stay as set. Try /speedtest"
            event("speed-test", msg)
            tg(msg)
    except Exception as e:
        LIVE = False
        event("no-trading", f"could not connect for trading ({api_error_text(e)}); running as DRY RUN")
        tg(f"could not connect to Polymarket for trading: {api_error_text(e)} - running as dry run")


def speed_hours_text(days=7):
    """real order speed by Toronto hour, from the database (last `days` days)"""
    con = sqlite3.connect(DB_FILE[0], timeout=30)
    rows = con.execute("select t_sent, t_resp from orders where live=1 and id not like 'dry%' and t_sent is not null and t_resp is not null and t_sent>?",
                       (time.time() - days * 86400,)).fetchall()
    con.close()
    by = {}
    for a, b in rows:
        by.setdefault(datetime.fromtimestamp(a, TOR).hour, []).append(b - a)
    if not by:
        return "no real orders in the database yet"
    L = [f"real order speed by hour (Toronto), last {days} days - middle / slowest 10% / orders:"]
    for h in sorted(by):
        x = by[h]
        tag = "fast" if med(x) < 0.25 else ("ok" if med(x) < 0.5 else "SLOW")
        L.append(f"{h:02d}:00  {med(x):.2f} s / {pct(x, 0.9):.2f} s / {len(x)}  {tag}")
    return "\n".join(L)


def speed_report():
    """/speedtest: how fast is Polymarket right now? Times plain requests, signed requests and (if real orders are possible) 3 real 1c orders."""
    L = []
    try:
        ts = []
        for _ in range(5):
            t0 = time.time()
            requests.get(f"{CLOB_BASE}/time", timeout=10)
            ts.append(time.time() - t0)
            time.sleep(0.2)
        L.append(f"a brand-new connection each time (slowest way): {secs(med(ts))}")
    except Exception as e:
        L.append(f"new connection: FAILED {str(e)[:80]}")
    if not (LIVE_SET and POLY_PRIVATE_KEY):
        tg("speed now:\n" + "\n".join(L) + "\n(order test needs LIVE_ENABLED=on and the keys in Railway)")
        return
    try:
        c = clob()
        ts = []
        for _ in range(5):
            t0 = time.time()
            c.get_ok()
            ts.append(time.time() - t0)
            time.sleep(0.2)
        L.append(f"plain request on an open connection: {secs(med(ts))} (fastest {secs(min(ts))})")
        t0 = time.time()
        balance()
        L.append(f"signed request (balance): {secs(time.time() - t0)}")
        cur = cur_mkt()
        if cur:
            res = cancel_compare(cur.tok[0])
            for name, (p, x) in res.items():
                L.append(f"{name}: placing {secs(p)}, cancelling {secs(x)}")
            best = min(res, key=lambda k: res[k][1])
            pl = med([v[0] for v in res.values()])
            cx = res[best][1]
            L.append(f"fastest cancel: {best} - the bot uses '{RUN.cancel_mode}' (/cancelmode batch or single to change)")
            worst = max(pl, cx)
            L.append("FAST - good to trade" if worst < 0.25 else ("OK - tradeable, watch it" if worst < 0.5 else
                     "SLOW - Polymarket is taking long with orders right now; better to wait"))
        else:
            L.append("order test skipped: no market open yet")
    except Exception as e:
        L.append(f"FAILED: {api_error_text(e)}")
    wl = [x[1] for x in RUN.ws_lead if time.time() - x[0] < 1800]
    if wl:
        L.append(f"last {len(wl)} real orders: Polymarket's websocket said 'placed' {secs(med(wl))} before the answer reached the bot (middle)")
    recent = [x[1] for x in RUN.post_lat if time.time() - x[0] < 1800]
    if recent:
        L.append(f"the bot's own last {len(recent)} orders: middle {secs(med(recent))}")
    tg("speed now:\n" + "\n".join(L))


def min_test(n):
    """one real maker order of n shares at 1c (post-only, so it can never take), cancelled at once: does Polymarket accept that size?"""
    if not (LIVE_SET and POLY_PRIVATE_KEY):
        tg("the size test needs real-order access (LIVE_ENABLED=on and keys in Railway)")
        return
    cur = cur_mkt()
    if not cur:
        tg("no market open yet - try again in a minute")
        return
    try:
        from py_clob_client_v2 import OrderType, PartialCreateOrderOptions
        import py_clob_client_v2.client as cm
        c = clob()
        order = c.create_order(oargs(cur.tok[0], price=0.01, size=n, side="BUY"), PartialCreateOrderOptions(tick_size="0.01", neg_risk=False))
        owner = c.creds.api_key or ""
        payload = (cm.order_to_json_v2(order, owner, OrderType.GTC, True, False) if cm._is_v2_order(order) else cm.order_to_json_v1(order, owner, OrderType.GTC, True, False))
        ser = json.dumps(payload, separators=(",", ":"), ensure_ascii=False)
        headers = c._l2_headers("POST", cm.POST_ORDER, body=payload, serialized_body=ser)
        try:
            r = c._post(f"{c.host}{cm.POST_ORDER}", headers=headers, data=ser) or {}
        except Exception as e:
            r = {"errorMsg": api_error_text(e)}
        if isinstance(r, dict) and r.get("success") and r.get("orderID") and not r.get("errorMsg"):
            x = c.cancel_orders([r["orderID"]]) or {}
            gone = r["orderID"] in (x.get("canceled") or [])
            RUN.min_tested = n if n < cur.min_size else None
            save_state(); EV.set(); event("min-test", f"{n:g} accepted")
            tg(f"ACCEPTED: Polymarket took a {n:g}-share maker order (1c, ${n * 0.01:.2f}) and it was {'cancelled' if gone else 'NOT confirmed cancelled - check the open orders'}. "
               + (f"The bot now orders down to {n:g} shares. " if RUN.min_tested else "") + rules_line())
        else:
            msg = str((r.get("errorMsg") or r.get("error") or r) if isinstance(r, dict) else r)[:200]
            event("min-test", f"{n:g} refused: {msg}")
            tg(f"REFUSED: Polymarket did not take a {n:g}-share maker order. Its answer: {msg}")
    except Exception as e:
        tg(f"size test failed: {api_error_text(e)}")


PROBE_MIN = envf("PROBE_MIN", 3)


def probe_once(tok):
    """one real 5-share order at 1c (post-only, cannot fill), cancelled at once: how long Polymarket takes right now"""
    from py_clob_client_v2 import OrderType, PartialCreateOrderOptions
    import py_clob_client_v2.client as cm
    c = clob()
    order = c.create_order(oargs(tok, price=0.01, size=MIN_ORDER, side="BUY"), PartialCreateOrderOptions(tick_size="0.01", neg_risk=False))
    owner = c.creds.api_key or ""
    payload = (cm.order_to_json_v2(order, owner, OrderType.GTC, True, False) if cm._is_v2_order(order) else cm.order_to_json_v1(order, owner, OrderType.GTC, True, False))
    ser = json.dumps(payload, separators=(",", ":"), ensure_ascii=False)
    headers = c._l2_headers("POST", cm.POST_ORDER, body=payload, serialized_body=ser)
    t0 = time.time()
    r = c._post(f"{c.host}{cm.POST_ORDER}", headers=headers, data=ser) or {}
    t1 = time.time()
    if not (isinstance(r, dict) and r.get("success") and r.get("orderID")):
        raise RuntimeError(f"check order not accepted: {str(r)[:150]}")
    x = c.cancel_orders([r["orderID"]]) or {}
    t2 = time.time()
    if r["orderID"] not in (x.get("canceled") or []):
        err("probe", RuntimeError(f"check order cancel answer: {str(x)[:150]}"))
    RUN.probes.append((t2, t1 - t0, t2 - t1))
    RUN.probe = (t2, t1 - t0)
    RUN.lat_cache = (0.0, None)
    return t1 - t0, t2 - t1


def probe_worker():
    """while no real orders are going out (real orders off, outside /livehours, or paused), check Polymarket's speed every
    PROBE_MIN minutes with one 1c order that is cancelled at once, so the slow-time rules and paper's speed stay current"""
    time.sleep(30)
    while not STOP.is_set():
        try:
            now = time.time()
            recent = [x for x in RUN.real_lat if now - x[0] < 300]
            if RUN.probe_on and LIVE_SET and POLY_PRIVATE_KEY and len(recent) < 5:
                cur = cur_mkt(now)
                if cur:
                    p, x = probe_once(cur.tok[0])
                    log.info(f"[probe] Polymarket speed check: placing {secs(p)}, cancelling {secs(x)}")
        except Exception as e:
            err("probe", e)
        time.sleep(max(30.0, PROBE_MIN * 60))


def cancel_compare(tok):
    """real 5-share orders at 1c (post-only, cannot fill), each cancelled at once, by each way of cancelling. 2 rounds each."""
    from py_clob_client_v2 import OrderType, PartialCreateOrderOptions, OrderPayload
    import py_clob_client_v2.client as cm
    c = clob()
    ways = {"cancel these orders (batch)": lambda oid: c.cancel_orders([oid]),
            "cancel this order (single)": lambda oid: c.cancel_order(OrderPayload(orderID=oid))}
    out = {}
    for name, fn in ways.items():
        ps, xs = [], []
        for _ in range(2):
            order = c.create_order(oargs(tok, price=0.01, size=MIN_ORDER, side="BUY"), PartialCreateOrderOptions(tick_size="0.01", neg_risk=False))
            owner = c.creds.api_key or ""
            payload = (cm.order_to_json_v2(order, owner, OrderType.GTC, True, False) if cm._is_v2_order(order) else cm.order_to_json_v1(order, owner, OrderType.GTC, True, False))
            ser = json.dumps(payload, separators=(",", ":"), ensure_ascii=False)
            headers = c._l2_headers("POST", cm.POST_ORDER, body=payload, serialized_body=ser)
            t0 = time.time()
            r = c._post(f"{c.host}{cm.POST_ORDER}", headers=headers, data=ser) or {}
            t1 = time.time()
            if not (isinstance(r, dict) and r.get("success") and r.get("orderID")):
                raise RuntimeError(f"test order was not accepted: {str(r)[:150]}")
            fn(r["orderID"])
            t2 = time.time()
            ps.append(t1 - t0); xs.append(t2 - t1)
            time.sleep(0.3)
        out[name] = (med(ps), med(xs))
        RUN.probe = (time.time(), med(ps))
    return out


def speed_test(tok):
    """three tiny real orders far from the market (5 shares at 1c, post-only), each cancelled at once: proves the keys work and measures real speed"""
    from py_clob_client_v2 import OrderArgs, OrderType, PartialCreateOrderOptions
    import py_clob_client_v2.client as cm
    c = clob()
    posts, cxs = [], []
    for i in range(3):
        t0 = time.time()
        order = c.create_order(oargs(tok, price=0.01, size=MIN_ORDER, side="BUY"), PartialCreateOrderOptions(tick_size="0.01", neg_risk=False))
        owner = c.creds.api_key or ""
        payload = (cm.order_to_json_v2(order, owner, OrderType.GTC, True, False) if cm._is_v2_order(order) else cm.order_to_json_v1(order, owner, OrderType.GTC, True, False))
        ser = json.dumps(payload, separators=(",", ":"), ensure_ascii=False)
        headers = c._l2_headers("POST", cm.POST_ORDER, body=payload, serialized_body=ser)
        r = c._post(f"{c.host}{cm.POST_ORDER}", headers=headers, data=ser) or {}
        t1 = time.time()
        if not (isinstance(r, dict) and r.get("success") and r.get("orderID")):
            raise RuntimeError(f"test order was not accepted: {str(r)[:200]}")
        x = c.cancel_orders([r["orderID"]]) or {}
        t2 = time.time()
        if r["orderID"] not in (x.get("canceled") or []):
            log.warning(f"speed test: cancel answer was {str(x)[:200]}")
        if i > 0:                                  # the first one also pays for look-ups; it is not typical
            posts.append(t1 - t0)
            cxs.append(t2 - t1)
        time.sleep(0.3)
    RUN.probe = (time.time(), med(posts))
    return med(posts), med(cxs)


def main():
    signal.signal(signal.SIGTERM, on_term)
    signal.signal(signal.SIGINT, on_term)
    threading.Thread(target=db_worker, daemon=True).start()
    log.info(f"MM-LIVE v{VERSION} starting | {'LIVE' if LIVE else 'DRY RUN'} | {RUN.size:g} shares per order, cap {RUN.cap:g} | daily loss limit ${DAILY_LOSS_LIMIT:g} | min balance ${MIN_BALANCE:g}")
    load_state()
    startup_checks()
    for row in db_query("select coalesce(sum(pnl),0), count(*) from markets where day=? and pnl is not null and live=? and coalesce(variant,'main')='main' and (up_sh+dn_sh)>0", (RUN.day, int(LIVE))):
        RUN.day_pnl, RUN.day_mk = float(row[0] or 0), int(row[1] or 0)       # carry today's result over a restart
    workers = [binance_worker, vol_worker, bias_worker, quote_worker, discover_worker, settle_worker, control_worker, report_worker,
               jump_cancel_worker, jump_cancel_worker, jump_cancel_worker, feedlag_worker]
    if BN_SECOND:
        workers.append(binance_second_worker)
    if LIVE:
        workers += [user_ws, keepwarm_worker] + ([heartbeat_worker] if HEARTBEAT else [])
    if LIVE_SET and POLY_PRIVATE_KEY:
        workers.append(probe_worker)
    if TG_TOKEN and TG_CHAT:
        workers.append(telegram_worker)
    workers += ([coinbase_worker, kraken_worker, coins_worker] if COIN == "BTC" else []) + [ptb_worker, tape_worker] + ([polybolt_worker] if POLY_PRIVATE_KEY else [])
    for w in workers:
        threading.Thread(target=w, daemon=True, name=w.__name__).start()
    event("start", f"v{VERSION} {'LIVE' if LIVE else 'DRY RUN'} size {RUN.size:g} cap {RUN.cap:g}")
    tg(f"started v{VERSION} [{'LIVE' if LIVE else 'DRY RUN'}] {RUN.size:g} shares per order, cap {RUN.cap:g}, daily loss limit ${DAILY_LOSS_LIMIT:g}. "
       f"It needs about 3 minutes of prices before its first quote. " + switch_line() + " | /help for commands")
    while not STOP.is_set():
        time.sleep(1)


if __name__ == "__main__":
    if len(sys.argv) > 2 and sys.argv[1] == "--replay":
        replay_main(float(sys.argv[2]), sys.argv[3:])
    else:
        main()
