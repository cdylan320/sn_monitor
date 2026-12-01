# Working notes for Claude (sn_monitor + sn_trader)

Two projects, two repos, worked on together. Sessions start in `/root/draven/sn_monitor`.

| | Repo | Path | Runs where |
|---|---|---|---|
| **sn_monitor**: Bittensor subnet monitor → Discord | `cdylan320/sn_monitor` | `/root/draven/sn_monitor` | the dev VPS, pm2 app `sn-monitor` (`./start.sh`, `pm2 logs sn-monitor`) |
| **sn_trader**: auto staking bot (package `sntrader`) | `cdylan320/trading` (private; was `trading-bot`, GitHub redirects the old name) | `/root/draven/sn_trader` | **LIVE on the user's other machine** (`/root/.bittensor/trading-bot`), one screen per coldkey: `./bot.sh g2`, `./bot.sh funfun` |

## How we work
- **Push everything to GitHub.** The trading machine only gets changes by `git pull` + restart. Always `git fetch` first:
  the user's other machine (Cursor) also commits to the trader repo.
- **`.env.example` must mirror the values actually run.** After any setting change, update `.env.example` and the code
  default and tell the user which lines to change in `.env.g2` / `.env.funfun` (their files override the defaults).
- **Never print secrets** (`.env` values, webhook URLs, tokens, keys). **Never send a real transaction** from here:
  verify read-only (state_call / validate) or in paper mode (`DRY_RUN=true`, throwaway env, delete it after).
- **Stakes are ALWAYS sealed by MEV shield; no fallback to the open mempool, ever.** Unstakes go in the open. (The user lost
  TAO to a sandwich on an unsealed stake.)
- Speed and clear UX first. Explain in plain, short English; the user is not a native speaker.
- When the chain behaves unexpectedly: read the chain source (`RaoFoundation/subtensor`, node code in
  `RaoFoundation/polkadot-sdk`) and check read-only on chain before guessing.
- `sntrader/sandwich.py` / sandwich mode was written by others and is not ours to extend. Its 2 tests in
  `tests/test_sandwich.py` fail on their code — that is the known baseline.

## Tests
- Monitor: `for f in tests/test_*.py; do .venv/bin/python $f; done` (no pytest in its venv).
- Trader: `cd ../sn_trader && .venv/bin/python -m pytest -q` (all pass except the 2 sandwich tests).

## The manager UI (trader repo, `snui/`)
`./ui.sh` on the trading machine: a local web board (port 8790) that starts / stops the bots, toggles trades, edits
settings, adds / removes wallets' bots, and keeps the global skip list (`data/skip_netuids.json`, re-read by every bot).

## The link between the two
The monitor serves its news to the bots: `GET http://<monitor host>:8795/news` (SSE, `NEWS_FEED_PORT` /
`NEWS_FEED_TOKEN` in the monitor's `.env`). The bots' `NEWS_FEED_URL` holds this host's IP, so **if the monitor moves to
another host, the bots' `NEWS_FEED_URL` must be changed** (same token).

## Price channel (and big trades)
- Pump / dump alerts and pending (mempool) trades. Big trades (29 Oct, user's call) in their own channel
  (`BIG_TRADES_HOOK_URL`): every landed sell ≥ 20 τ and buy ≥ 50 τ (`BIG_TRADE_SELL_TAO` / `BIG_TRADE_BUY_TAO`), one
  message a block, ~30 an hour (60 when busy).

## News channels
- `Important_news_HOOK_URL` (`IMPORTANT_NEWS_HOOK_URL`): news the judge calls important + all of const's posts, with
  the news check and the market reaction (6 Nov, user's call). `NEWS_WEB_HOOK_URL`: the rest, WITHOUT news check and
  market reaction (`NewsMonitor._send` routes by the verdict). The bots' feed is unchanged.

## Chain updates channel
- `CHAIN_UPDATE_HOOK_URL` (the user's .env spells it `Chain_Update_Hook_URL`; any case works, old name
  `SUBNET_WEB_HOOK_URL`): every on-chain card — new subnet, start call, rename, owner coldkey swap announced / pending /
  done, owner change, removal (`snmon/lifecycle.py`). The news channel has only Discord + X news (6 Nov, user's call).
- `Buy_HOOK_URL` (`BUY_HOOK_URL`): 💰 buybacks + 🏦 exchange buys only. `Only_Announced_HOOK_URL`: announced on chain, not
  done yet — swap announced / ⏰ executable, new subnet before its start call, registration queued, dissolve scheduled —
  posted there AND in the chain channel (`_post(..., to=ANNOUNCED)`). All keys read in any case (`config._env_any`).
  Announced cards show the EXPECTED time (`lifecycle.expected`: a Discord <t:…> timestamp + block; a swap 36,000 blocks =
  5 days after its announcement); a new subnet's card says "Start call: pending". After a restart the events of the
  blocks missed are read (`data/lifecycle_block`, ≤ 600 blocks — 6 Nov: SN99 was pruned during a restart, no card), and
  each slot's last real name is kept (`names` in data/subnets.json) so a new subnet names the one it replaced.
- #only_announced (10 Nov, user's call): a LIVE BOARD (`snmon/announced_board.py`), one message edited every minute and
  moved below each new card — the price to register (chart over 10 days + the next 2), pending owner swaps with when each
  can be executed, subnets waiting for their start call. Its cards are edited ✅ done / ❌ not happening when their wait
  ends (`SubnetWatch.announced`, saved in data/subnets.json). ⏳ / 🆕 cards show "Registration price: last one X τ → this
  one Y τ". The price (`snmon/regcost.py`, from subtensor's `get_network_lock_cost`): 2 × last lock − last lock / I ×
  blocks since; I = 28,800 × block emission — the halving at #9471021 (9 Nov) made it 14,400: the price fell ~296 → ~87 τ
  in one block, SN78 registered 77 blocks later for 85.94 τ. History seeded from chain (`regcost.seed`, data/regcost.json).
  26 Nov fix: the board READS the chain's state every minute (`Meta.registration_state` → `RegCost.sync`): last
  registration (NetworkLastLockCost + LastRateLimitedBlock[NetworkLastRegistered] — catches DIRECT registrations into a
  free slot, which have no queued event: SN129 at #9588339 was missed), the interval from TotalIssuance exactly as
  `calculate_block_emission` (NOT the `BlockEmission` item, which says 1 τ), NetworkRateLimit (10,800 = 1.5 days now).
  Never infer the interval from the price (that added 91 bogus "halvings" in 4 days).
  Chain reads on the Meta worker thread, the chart in a thread (~0.2 s, every 5 min): the news path is not touched.
  `Meta` methods must go through `self._w.run` (10 Nov: `block_hash` used `self.run` — the restart catch-up had failed
  silently since 6 Nov).

## News sources
- Subnet X accounts: fxtwitter (one account per request, each ~every 6 s). A private X list read with the user's X
  login (`snmon/xlist.py`, `NEWS_X_LIST`, account @cdylan321) exists but is OFF: X adds posts to a list 6-14 s late
  (median ~9.5 s); fxtwitter was first 10 of 12 times (~5 s), measured 21-22 Oct.
  Founders' / owners' accounts too (10 Nov, user's call — SN71's CEO @gavinzaentz was seen 11 min late via Discord):
  candidates = accounts a subnet's own account reposts / quotes / replies to / mentions + other X links on its website;
  kept when the bio has a role word (founder, CEO, CTO, owner, building …) AND names the subnet (@account, SN71, name,
  same website) — `xsubnets.founder_of`, ≤3 a subnet, profiles re-read weekly, half the looks of an official account,
  posts sent as `x_subnet` (AI-judged). `NEWS_X_FOUNDER_HANDLES` adds by hand (default 71:gavinzaentz).
  A team's account (@MacrocosmosAI = SN1, SN9, SN13) → the subnet the post names, ordinary word or not ("IOTA" → SN9;
  4 Nov a bot bought SN1 for it). Same rule in the trader (`match.named_among`) and when const quotes / replies to it.
- Subnet sales: X search with that login (`acquisition_loop`, every 6 s, ~12 s index lag): a post that says "acquired"
  and names a subnet → AI check → 🤝 card, `acquisition` event (the bots trade it like a rename), the buyer's account
  becomes the subnet's X account (kept until its identity changes on chain). News / analytics accounts that cover every
  subnet (`xsubnets.NOT_SUBNET`: @subnetradarcom, @TAO_Planet_) are never a buyer or a subnet's account (4 Nov: Subnetradar
  had been SN16's "account" since its report of an SN16 owner change). An identity / owner change on chain also
  re-finds the subnet's X account at once.
- Buybacks (`snmon/buyback.py`, on chain, every block): add_stake_burn (event AddStakeBurn), the owner's coldkey
  buying its own subnet, a named buyback wallet (`NEWS_BUYBACK_WALLETS`), or buy + burn in one block → 💰 card and a
  `buyback` event (the bots' own buyback trade, run like a rename). Also a hidden buyback: one wallet's buy ≥ 50 τ (new
  money) by a new quiet wallet (≤ 50 transactions, no sell of that subnet in 24 h) paid by the owner (directly / one hop).
  Paid straight from an exchange / bridge (named, or 5,000+ transactions paying 20+ wallets) → only a 🏦 EXCHANGE BUY card
  ("it may be the owner buying back"), NOT sent to the bots (user's call, 23 Oct) — `snmon/funding.py`, transfers and
  sells kept 7 days in `data/transfers.db`.
- Discord: a user account's token (`NEWS_DISCORD_TOKEN`, now vic_x.; the first one was removed from the server on 21 Oct).
  Every DM of that account (new / edited / deleted, reactions, files) is kept in `data/dms.jsonl` + `data/dm_files/`
  (`snmon/dmlog.py`, read with `./dms.sh`; private, never pushed). 6 Nov: a DM was sent and deleted, nothing kept it.
- Every post is judged before it goes to the bots (`snmon/judge.py`): gpt-6.1-sol ×2 raced + google/gemini-3.1-flash-lite (mercury-3
  until 1 Dec — it left OpenRouter; luna until 29 Oct), whose "important" goes out at once (the user wants the speed; strict wording: 1 of 13 old false
  positives important, 11/11 real news, 0.5 s). STRICT since 24 Oct (user: "really important news only"): a launch live now, funding,
  revenue / named customer, a well-known partner, a new deal with another subnet (SN25's competition on SN1 Apex, 28 Oct), a major listing, buyback / burn / emission cut, a sale, a BIG update of the subnet's flagship product with numbers that beat the best (self-reported counts, release may follow: SN38 ChronoLLM-16B, 4 Nov); the subnet itself changing course (new direction / new IM, details may come later: SN11 TrajectoryRL, 5 Nov — not a tweak of the current IM);
  NOT ads for existing products, usage figures, a subnet's own competition rounds / results, testnet, "coming soon", uploads. const is never left to the AI: everything he writes in a subnet's Discord channel (by his
  user id, `NEWS_CONST_DISCORD_IDS`), his X posts / reposts / replies, and a subnet quoting or sharing him = important.
  Not in SN120 / SN3's channels (`NEWS_CONST_CHAT_NETUIDS`, 28 Oct): he chats there, so he is scored like the team, AI-judged.
  A subnet's own X account's post / quote (its owner) is judged by the AI like any other (the user's call, 23 Oct;
  `NEWS_X_SUBNET_IMPORTANT=true` would make it always important).
- Mark Jeffrey (@markjeffrey, 9 Nov, user's call) = const on X: in `NEWS_X_ACCOUNTS` (always important, a subnet quoting /
  sharing him too; verdicts name him "@markjeffrey …" — `news.x_who`). The trader trades him like const: its own watcher,
  const's size and exits, switch `MARK_TRADE`, `MARK_ACCOUNT`, `MARK_POLL_SECONDS` (1 s; const 0.5 s).

## Trading rules (the user's decisions; `README.md` and `.env.example` of sn_trader are the reference)
- New subnet (start call): sells everything, stakes all (`LAUNCH_MAX_STAKE_TAO=0`), sent in the block after the start call
  is seen (same block when the start call is visible in the mempool). Exit: no floor; not acted on in the start call's
  block and the next 5 (`LAUNCH_GRACE_BLOCKS`; SN59: ×3, then −21%, −17%, −17%, +3%, +8%); then a trail from the high of
  8% from +6, 5% from +10, 2% from +12 (`LAUNCH_TRAIL_STEPS`); after those 5 blocks, pending unstakes in the mempool that
  would break the trail sell it at once, in the same block (`LAUNCH_MEMPOOL_EXIT`); the owner unstaking any alpha
  sells it at once, every other rule aside (`LAUNCH_OWNER_EXIT`).
- Coldkey swap (subnet sale): all-in like a new subnet (`SWAP_MAX_STAKE_TAO=0`). SPEED (23 Oct): announcements are read
  every 25 blocks and an announced, runnable swap has its sell-and-stake pre-signed every block — a mempool sighting is
  a broadcast alone, NO chain read after it (checked against the announcement in memory; none in memory = traded
  unchecked). SN113: seen 3 s before its block, built on the spot, the stake landed a block late. Exit 1%.
- const post, rename (name change, or a new/changed GitHub link or website — `RENAME_LINKS`; also a subnet SOLD, its
  buyer's X post found by the monitor's X search — news kind `acquisition`, bought like a rename): up to 10 τ from the free
  balance (everything sold first only if short). Exit 1%; also after 20 blocks with no new high (10 once it rose) — every trade has this, swap / new subnet / rename too (23 Oct). A const post older than 15 s is never acted on (old posts came back as new: SN97, 11 trades). const's first 3 blocks after the stake are not acted on (`CONST_GRACE_BLOCKS`).
- Reversal, dump (≥70 τ × pool / 7,000 τ SOLD in 3 blocks (1% of the pool, about −2%, 23 Oct) — sales only, other coldkeys' buys don't cancel them, a coldkey's own stake does — moving the price ≥1% by themselves, or ≥5% drop alone; a dump is bought like const — up to 10 τ, stakes the bot did not open sold first when short; a running trade is never sold for it —; dump and pump trades are SHORT (23 Oct): sold at once when up 1% on any pool size (`DUMP_` / `PUMP_TAKE_PROFIT_PCT`), and at the first block without a new high (`DUMP_EXIT_BLOCKS` = 1; a pump the second, `PUMP_EXIT_BLOCKS` = 2 — but after a new high one block, like a dump, `PUMP_NEW_HIGH_EXIT_BLOCKS` = 1, 24 Oct); a news trade keeps its 1% trail / stop, sold after 10 blocks without a new high, 3 once it made one (`NEWS_EXIT_BLOCKS`, `NEWS_NEW_HIGH_EXIT_BLOCKS`); a CROWD (pumps: 3+ buys of ≥5 τ in one block or 3+ wallets buying in the 3-block window; dumps: 2+ sales in one block or 2+ wallets selling in the window — 26 Oct; buybacks: no crowd check): SAFEGUARDS (25 Oct, SN35 farmed: −2.78 τ): no pump / dump trade in a pool under 1,000 τ; a subnet a bot lost ≥0.2 τ on in 24 h goes on the global skip list by itself (`AUTO_SKIP_LOSS_TAO`); a buyback / rename TAKES OVER a short trade (pump, dump, news, reversal) held on its subnet — its own exits, topped up; every buyback counts (no repeat check), 25 Oct; a crowd pump is not bought, a crowd dump is bought once a block passes without a seller; pumps are judged on the LANDED block only (`PUMP_MEMPOOL=false`: a pending open stake hides the sealed buyers around it — SN120, a sandwich) (≤10 blocks) — `PUMP_MAX_BUYERS`, `DUMP_MAX_SELLERS`, 23 Oct; a PUMP (≥70 τ × pool / 7,000 τ BOUGHT in 3 blocks — 1% of the pool, about +2% on any pool, 23 Oct, net per coldkey, +1% by the buys, or +5% alone — `PUMP_*`, 23 Oct) is the mirror: bought right behind the buyer, sized, sold and taking its small-pool profit like a dump (a subnet opened < 1 h ago is not a pump; most stakes are sealed, so most pumps are seen when they land); every trade sells at once when unstakes pending in the open would break its selling level (`MEMPOOL_EXIT`, its unstake lands in the same block), a bigger pool is left to run; into a pool under `SMALL_POOL_TAO` a dump / news / const / rename trade stakes at most 3 τ × pool / 7,000 τ, never under 0.5 τ (`SMALL_POOL_MIN_STAKE_TAO`); also from the mempool), news (from the monitor's feed, incl. `x_subnet`: a subnet's own X post, and `buyback`: a team buying its token back on chain; only news the monitor's
  judge calls important — `snmon/judge.py`, an AI via OpenRouter (or Claude directly) or keyword rules; important news is bought like const — up to 10 τ, stakes the bot did not open sold first when short; a running trade is never sold for it —; news already traded (same X post or same text, same subnet) is not traded again for 24 h; never a share of an X post over 10 min old): free balance; dump, news, const and rename take ≤2 τ in pools
  under 5,500 τ (traded, not skipped; launches not capped, coldkey swaps capped too since 23 Oct); exit 1% stop, 1% trail, or no new high for 20 blocks (10 once it made a new high — `NEW_HIGH_EXIT_BLOCKS`).
- const: a post naming no subnet but replying to / mentioning someone is matched through that person's X profile (a
  subnet owner's bio names the subnet: @0xarrash → SN8).
- Never buy the 3 subnets the chain would remove first (`PRUNE_RISK_COUNT`). Buys: tolerance 16% → 32%; all-in buys
  `URGENT_TOLERANCE_PCT=1000`; unstakes have no price limit. Tips buy nothing (the chain orders by arrival).

## Chain facts learned the hard way
- MEV shield: the wrapper's era must be anchored ≥2 blocks behind the head, or the author includes it undecrypted.
  Sealed late in a slot (>6 s) → sealed for the block after (a PendingKey miss locks the nonce ~8 blocks).
- Every normal transaction has the same priority; a block orders them by arrival.
- A stake transfer WITHIN one subnet (transfer_stake / move_stake to another wallet or hotkey, a lease payout:
  `transfer_stake_within_subnet`) emits StakeRemoved + StakeAdded back to back, the same τ and alpha, fee 0 — no swap,
  no price move. Not a trade: both repos drop such pairs (30 Oct: a wallet gave SN8's owner 39,000 α → a fake buyback).
- Removal: the non-immune (60 days) subnet with the lowest moving price goes at the next registration (one per 48 h).
- All node requests share one connection: a failover cancels the others' requests — `node._try` retries them, and every
  trader loop is supervised.
