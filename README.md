# MM-LIVE v1.4 — BTC 5-minute market maker (pair-only + settlement fix)

Real-order version of the paper bot's `B5 f40 po .5s tw` (with the quiet-market skip, `q10`). The bot is `bot_live.py`.

The old memecoin paper bot is kept as `meme_paper.py` (not run; to switch back, set the start command to `python meme_paper.py`).

## Files to put in the repo
- `bot_live.py` (MM-LIVE)
- `meme_paper.py` (old memecoin paper bot, not run)
- `requirements.txt`
- `Procfile`
- `.python-version`

## Railway setup
1. Region: keep the service in **europe-west4 (Amsterdam)**, the same as 50secmaker. Polymarket's servers are in London; this is the closest Railway region.
2. Attach a volume at `/data`.
3. Variables:

| Variable | Value | Notes |
|---|---|---|
| `POLY_PRIVATE_KEY` | your key | set it in Railway only, never in chat or in the repo |
| `POLY_FUNDER` | your Polymarket wallet address | same as 50secmaker |
| `POLY_SIG_TYPE` | `1` | same as 50secmaker |
| `LIVE_ENABLED` | `off` first, then `on` | `off` = dry run, no orders |
| `ORDER_SHARES` | `5` | Polymarket's minimum |
| `CAP_SHARES` | `15` | 3 x ORDER_SHARES |
| `QUIET_SKIP_BP` | `10` | sit out a market when BTC moved less than 10bp in the 5 min before it; `0` = off |
| `DAILY_LOSS_LIMIT` | `50` | dollars |
| `MIN_BALANCE` | `15` | dollars |
| `DB_PATH` | `/data/mm_live.db` | |
| `TELEGRAM_TOKEN`, `TELEGRAM_CHAT_ID` | optional | alerts and a summary every 2 hours |

## First start
1. Deploy with `LIVE_ENABLED=off`. Check the logs: "binance connected", then after about 5 minutes orders and `SETTLED ... (DRY RUN)` lines.
2. Set `LIVE_ENABLED=on`. At start it places three real 5-share orders at 1c and cancels them at once. The log line `speed-test` shows your real order and cancel speed. If the keys are wrong it falls back to dry run and says so.
3. It needs about 3 minutes of prices before its first quote, and it skips the market that is open when it starts.

## Reading the logs
- `FILL Up +5.00 @ 43c` — a real fill.
- `SETTLED 17:00:00 DOWN | ... | result +3.15 | today +3.15 over 1 markets` — one market's result.
- `REPORT status ...` every 10 minutes: today's result, balance, and speed (`order 180/240ms` = median / 90th percentile from decision to Polymarket's answer).
- `entries OFF: ...` — it stopped opening new positions and says why (loss limit, low balance, slow orders, repeated errors).

## Stopping it
Set `LIVE_ENABLED=off` (or remove the service). On shutdown it cancels its open orders. If the process dies, Polymarket's heartbeat cancels them within about 15 seconds.

## Things to know
- The heartbeat covers **every** open order made with this wallet's API key. If another bot keeps resting orders on the same wallet, they would also be cancelled whenever this bot stops. Set `HEARTBEAT=off` if that is a problem.
- It tracks only its own orders, so another bot trading the same markets on the same wallet does not confuse its numbers, but they share the cash balance.
- Post-only orders: it never pays a taker fee.
- Everything is recorded in the database: `orders` (with timings), `fills`, `markets` (result per market), `events`.

## Location rule (v1.3)
At start the bot asks Polymarket whether this server's location is allowed. If the answer is "restricted", or the check cannot be completed,
real orders stay **off** and the bot runs on paper only, whatever `LIVE_ENABLED` or Telegram say. It says so in the log and on Telegram.

## Telegram commands (v1.2)
Only messages from `TELEGRAM_CHAT_ID` are obeyed. `LIVE_ENABLED` in Railway stays the master switch: Telegram can never turn real orders on by itself.

| Command | What it does |
|---|---|
| `/status` | today's result, open market, balance, order speed, the switches |
| `/live off` | no real orders: open real orders are cancelled, the bot keeps trading **on paper** from the next market |
| `/live on` | real orders again from the next market (only if `LIVE_ENABLED=on` in Railway) |
| `/live` | show the switches |
| `/pause` | no new entries (what is already held is still paired off) |
| `/resume` | continue after `/pause` |
| `/stop` | stop everything, paper included |
| `/start` | continue after `/stop` |
| `/balance` | cash in the wallet and its Polymarket positions (read-only, places nothing) |

The switches are saved next to the database, so they survive a restart.
MM-LIVE needs its **own** Telegram bot token: two bots listening on one token steal each other's commands.
