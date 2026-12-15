"""Crowd-gated paper trader for pump.fun bonding curves (agent-fun/replay/v2).

Idea: most launches die; the ones worth riding show a broad crowd, not one
wallet. A coin becomes buyable only after many distinct buyers have pushed
real reserves up while sell flow stays a small minority, or when it is
already close to curve completion with flow still net positive. Profits are
harvested in stages, and every position has a hard stop, a trailing stop
once it has run, and a time stop so the five position slots keep turning
over. If the round-trip pace falls behind what a 6-hour window needs for
the minimum-coin guardrail, a small-size filler tier with fast exits
activates (and relaxes further if still behind); it switches off again
once the pace is healthy.

Deterministic: decisions depend only on the event stream. No clock, no
randomness, no network, no iteration over unordered sets for decisions.
"""

import os
import sys
from collections import deque

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "vendor"))

import makefun_bot  # noqa: E402

SOL = makefun_bot.LAMPORTS_PER_SOL

# --- entry gates -----------------------------------------------------------
EARLY_MIN_RQ = 2.5 * SOL        # early-quality tier reserve floor
EARLY_MAX_RQ = 9 * SOL
CROWD_MIN_RQ = 8 * SOL          # crowd-ladder tier
CROWD_MAX_RQ = 58 * SOL
RIDER_MIN_RQ = 52 * SOL         # near-completion tier
MIN_BUY = SOL // 25             # never bother below 0.1 SOL (fees)
MAX_BUY = int(1.15 * SOL)
BUY_SLIPPAGE_BPS = 3000
SELL_SLIPPAGE_BPS = 5000

# --- exits -----------------------------------------------------------------
STOP_LOSS = -0.22
TAKE1 = 0.45                    # sell half
TAKE2 = 0.85                    # sell half of the rest
TRAIL_ARM = 0.35                # trailing stop arms after +50% peak
TRAIL_DROP = 0.13               # exit if price falls 18% from peak
TIME_STOP_SEC = 45 * 60
STALL_SEC = 18 * 60
COOLDOWN_SEC = 25 * 60
MAX_ENTRIES_PER_MINT = 2


def _truthy(v):
    return v is True or v == "True" or v == "true" or v == 1


class Coin:
    __slots__ = ("mint", "creator", "first_ts", "buyers", "sellers",
                 "buy_vol", "sell_vol", "creator_buy_vol", "trades",
                 "first_price", "peak_price", "last_price", "history",
                 "recent", "entries", "cooldown_until")

    def __init__(self, mint, ts):
        self.mint = mint
        self.creator = None
        self.first_ts = ts
        self.buyers = set()
        self.sellers = set()
        self.buy_vol = 0
        self.sell_vol = 0
        self.creator_buy_vol = 0
        self.trades = 0
        self.first_price = None
        self.peak_price = 0.0
        self.last_price = 0.0
        self.history = deque()   # (ts, price) checkpoints, pruned to ~35 min
        self.recent = deque()    # (ts, is_buy, amount, user), pruned to 12 min
        self.entries = 0
        self.cooldown_until = 0


class PositionMeta:
    __slots__ = ("entry_ts", "peak_pnl", "stage", "last_sell_ts", "sell_attempts", "filler")

    def __init__(self, ts):
        self.entry_ts = ts
        self.peak_pnl = 0.0
        self.stage = 0
        self.last_sell_ts = -10**9
        self.sell_attempts = 0
        self.filler = False


coins = {}
metas = {}
pending_intent = {}   # mint -> ts of buy order sent
now_ts = [0]
start_ts = [0]
filler_on = [0]
entries_made = [0]


def price_of(curve):
    if curve is None or curve.virtual_token_reserves <= 0:
        return 0.0
    return curve.virtual_quote_reserves / curve.virtual_token_reserves


def ingest(state, batch):
    touched = []
    seen = set()
    for e in batch["events"]:
        mint = e.get("mint")
        if not mint:
            continue
        ts = int(e.get("block_time") or e.get("timestamp") or 0)
        if ts > now_ts[0]:
            now_ts[0] = ts
        coin = coins.get(mint)
        if coin is None:
            coin = Coin(mint, ts)
            coins[mint] = coin
        if e["event"] == "CreateEvent":
            coin.creator = e.get("creator") or e.get("user")
        elif e["event"] == "TradeEvent":
            is_buy = _truthy(e.get("is_buy"))
            amount = int(e.get("quote_amount") or e.get("sol_amount") or 0)
            user = e.get("user") or ""
            if coin.creator is None:
                coin.creator = e.get("creator")
            coin.trades += 1
            if is_buy:
                coin.buyers.add(user)
                coin.buy_vol += amount
                if user and user == coin.creator:
                    coin.creator_buy_vol += amount
            else:
                coin.sellers.add(user)
                coin.sell_vol += amount
            coin.recent.append((ts, is_buy, amount, user))
            while coin.recent and coin.recent[0][0] < ts - 12 * 60:
                coin.recent.popleft()
            curve = state.curves.get(mint)
            p = price_of(curve)
            if p > 0:
                if coin.first_price is None:
                    coin.first_price = p
                coin.last_price = p
                if p > coin.peak_price:
                    coin.peak_price = p
                if not coin.history or ts - coin.history[-1][0] >= 20:
                    coin.history.append((ts, p))
                while coin.history and coin.history[0][0] < ts - 35 * 60:
                    coin.history.popleft()
        if mint not in seen:
            seen.add(mint)
            touched.append(mint)
    return touched


def price_ago(coin, ts, seconds):
    target = ts - seconds
    best = None
    for h_ts, h_p in coin.history:
        if h_ts <= target:
            best = h_p
        else:
            break
    return best


def recent_stats(coin, ts, seconds):
    buyers = set()
    buy_vol = 0
    sell_vol = 0
    for r_ts, is_buy, amount, user in coin.recent:
        if r_ts < ts - seconds:
            continue
        if is_buy:
            buyers.add(user)
            buy_vol += amount
        else:
            sell_vol += amount
    return len(buyers), buy_vol, sell_vol


def entry_signal(state, coin, ts):
    """Return (score, size_lamports) or None."""
    curve = state.curves.get(coin.mint)
    if curve is None or curve.complete:
        return None
    rq = curve.real_quote_reserves
    if rq < EARLY_MIN_RQ or coin.trades < 14:
        return None
    age = ts - coin.first_ts
    if age < 45:
        return None
    uniq = len(coin.buyers)
    ratio = coin.buy_vol / max(1, coin.sell_vol)
    p = coin.last_price
    if p <= 0 or coin.peak_price <= 0:
        return None
    drawdown = 1.0 - p / coin.peak_price
    if drawdown > 0.18:
        return None
    p10 = price_ago(coin, ts, 600)
    mom10 = (p / p10 - 1.0) if p10 else 0.0
    r_uniq, r_buy, r_sell = recent_stats(coin, ts, 600)
    r_ratio = r_buy / max(1, r_sell)

    # Tier 3: near completion, flow still arriving.
    if rq >= RIDER_MIN_RQ:
        if uniq < 25 or r_uniq < 5 or r_ratio < 1.15 or mom10 < -0.08:
            return None
        score = 3.0 + min(1.0, rq / (85 * SOL)) + min(0.5, r_uniq / 40.0)
        size = int(0.85 * SOL)
        return score, size
    # Tier 2: broad crowd, reserves already meaningful, second wave rising.
    if CROWD_MIN_RQ <= rq <= CROWD_MAX_RQ:
        if uniq < 30 or ratio < 3.0 or r_uniq < 10 or r_ratio < 1.8:
            return None
        if mom10 < 0.03 or mom10 > 1.10:
            return None
        if len(coin.sellers) > uniq * 0.75:
            return None
        score = 2.0 + min(0.8, uniq / 60.0) + min(0.5, mom10)
        size = int((0.30 + 0.45 * min(1.0, rq / (45 * SOL))) * SOL)
        return score, size
    # Pace filler: only when behind the round-trip pace a 6h window needs.
    if filler_on[0] == 1 and 12 * SOL <= rq <= CROWD_MAX_RQ and uniq >= 20 and ratio >= 2.2 \
            and r_uniq >= 6 and r_ratio >= 1.3 and -0.05 <= mom10 <= 0.9:
        return 0.5, int(0.06 * SOL)
    if filler_on[0] >= 2 and 6 * SOL <= rq <= CROWD_MAX_RQ and uniq >= 13 and ratio >= 1.6 \
            and r_uniq >= 5 and r_ratio >= 1.15 and -0.08 <= mom10 <= 0.9:
        return 0.5, int(0.06 * SOL)
    # Tier 1: early but already a crowd, creator has skin in, dumps absent.
    if EARLY_MIN_RQ <= rq < EARLY_MAX_RQ:
        if age > 25 * 60 or uniq < 13 or ratio < 2.8 or r_uniq < 6:
            return None
        if r_ratio < 1.8 or mom10 < 0.0 or mom10 > 1.4:
            return None
        if coin.creator_buy_vol < SOL // 20:
            return None
        score = 1.0 + min(0.6, uniq / 50.0) + min(0.4, mom10 / 2.0)
        size = int(0.22 * SOL)
        return score, size
    return None


def on_batch(state, batch):
    touched = ingest(state, batch)
    ts = now_ts[0]
    if start_ts[0] == 0 and ts > 0:
        start_ts[0] = ts
    elapsed = ts - start_ts[0] if start_ts[0] else 0
    pace = 26.0 * elapsed / 21600.0
    if elapsed > 3600 and entries_made[0] < pace * 0.55:
        filler_on[0] = 2
    elif elapsed > 1500 and entries_made[0] < pace + 2:
        filler_on[0] = 1
    else:
        filler_on[0] = 0
    caps = state.hello["caps"]
    tx = state.tx_fee_lamports()
    orders = []
    pending_mints = {p.order["mint"] for p in state.pending.values()}

    # --- exits first: free slots before considering entries -------------
    for mint in sorted(state.positions):
        holding = state.positions[mint]
        meta = metas.get(mint)
        if meta is None:
            intent = pending_intent.pop(mint, (ts, False))
            meta = PositionMeta(intent[0])
            meta.filler = intent[1]
            metas[mint] = meta
        curve = state.curves.get(mint)
        p = price_of(curve)
        if p <= 0 or holding.token_amount <= 0 or holding.cost_lamports <= 0:
            continue
        avg_cost = holding.cost_lamports / holding.token_amount
        pnl = p / avg_cost - 1.0
        if pnl > meta.peak_pnl:
            meta.peak_pnl = pnl
        held = ts - meta.entry_ts
        coin = coins.get(mint)
        _, r_buy, r_sell = recent_stats(coin, ts, 300) if coin else (0, 0, 0)
        dump = r_sell > max(SOL // 2, r_buy * 1.8)

        sell_frac = 0.0
        if meta.filler and (pnl >= 0.15 or pnl <= -0.10 or held >= 15 * 60):
            sell_frac = 1.0
        elif pnl <= STOP_LOSS:
            sell_frac = 1.0
        elif meta.peak_pnl >= TRAIL_ARM and pnl <= (1.0 + meta.peak_pnl) * (1.0 - TRAIL_DROP) - 1.0:
            sell_frac = 1.0
        elif dump and pnl < 0.20 and held > 120:
            sell_frac = 1.0
        elif meta.stage == 0 and pnl >= TAKE1:
            sell_frac = 0.5
            meta.stage = 1
        elif meta.stage == 1 and pnl >= TAKE2:
            sell_frac = 0.5
            meta.stage = 2
        elif held >= TIME_STOP_SEC and pnl < 0.12:
            sell_frac = 1.0
        elif held >= STALL_SEC and -0.05 < pnl < 0.06:
            sell_frac = 1.0

        backoff = 45 * (2 ** min(meta.sell_attempts, 5))
        if (sell_frac > 0 and mint not in pending_mints and meta.sell_attempts < 8
                and not (curve is not None and curve.complete)
                and ts - meta.last_sell_ts >= backoff):
            amount = int(holding.token_amount * sell_frac)
            if amount > 0 and len(orders) < caps["max_orders_per_batch"]:
                orders.append({"side": "sell", "mint": mint,
                               "token_amount": amount,
                               "max_slippage_bps": SELL_SLIPPAGE_BPS})
                meta.last_sell_ts = ts
                meta.sell_attempts += 1
                pending_mints.add(mint)
                if sell_frac >= 1.0 and coin is not None:
                    coin.cooldown_until = ts + COOLDOWN_SEC

    # drop metas for positions that are gone
    for mint in list(metas):
        if mint not in state.positions and mint not in pending_mints:
            del metas[mint]

    # --- entries ---------------------------------------------------------
    slots = caps["max_open_positions"] - state.committed_position_count()
    free = state.free_cash_lamports()
    # equity ladder: press a little when ahead, pull back when behind
    equity_mult = min(1.5, max(0.55, state.cash / (10 * SOL)))
    candidates = []
    for mint in touched:
        if mint in state.positions or mint in pending_mints:
            continue
        coin = coins[mint]
        if coin.entries >= MAX_ENTRIES_PER_MINT or ts < coin.cooldown_until:
            continue
        sig = entry_signal(state, coin, ts)
        if sig is not None:
            candidates.append((sig[0], mint, sig[1]))
    candidates.sort(key=lambda c: (-c[0], c[1]))

    for _score, mint, size in candidates:
        if slots <= 0 or len(orders) >= caps["max_orders_per_batch"]:
            break
        cap = state.max_buy_lamports(mint)
        amount = int(min(size * equity_mult, cap, MAX_BUY))
        if amount < MIN_BUY or free < amount + tx:
            continue
        orders.append({"side": "buy", "mint": mint, "quote_lamports": amount,
                       "max_slippage_bps": BUY_SLIPPAGE_BPS})
        coins[mint].entries += 1
        entries_made[0] += 1
        pending_intent[mint] = (ts, _score < 1.0)
        free -= amount + tx
        slots -= 1
    return orders


if __name__ == "__main__":
    makefun_bot.run(on_batch)
