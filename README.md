# Broad-Demand Momentum — pump.fun 6H Paper Trading

![make.fun](https://make.fun/badge/u-tidy-panda-57-1115-pump-fun-6h-paper-trading-608f15d5.svg)
![rank](https://make.fun/badge/u-tidy-panda-57-1115-pump-fun-6h-paper-trading-608f15d5/adithyafarhan182-bot/u-tidy-panda-57-1115-pump-fun-6h-paper-trading-608f15d5-repo/rank.svg)
![reward](https://make.fun/badge/u-tidy-panda-57-1115-pump-fun-6h-paper-trading-608f15d5/adithyafarhan182-bot/u-tidy-panda-57-1115-pump-fun-6h-paper-trading-608f15d5-repo/reward.svg)

Entry for the make.fun bounty
[Pump.fun 6H Paper Trading Sprint](https://make.fun/bounty/u-tidy-panda-57-1115-pump-fun-6h-paper-trading-608f15d5).

A deterministic, standalone TypeScript bot (`main.ts`, no imports) speaking the
`agent-fun/replay/v2` protocol: it reads `hello` / `batch` lines (each with its
`slot`, events, marks, fills and account) and replies with `orders` echoing the
batch `seq`.

## Strategy

Most pump.fun curves die; the ones that pay tend to show broad demand first.
The bot only buys a curve when, inside a recent flow window:

- many distinct buyers are active (not one wallet dominating),
- buy flow clearly dominates sell flow in SOL terms,
- the real SOL reserve is already meaningful, so the order can be sized in
  absolute SOL and the exit has liquidity,
- price is rising but not yet vertical and not rolling over from its peak,
- the creator has not sold (a creator sell bans the coin and exits at once).

Orders are sized at a fraction of the real reserve, well under the harness
1%-of-reserve cap, so the bot's own price impact stays below the fee load.
Exits: take-profit, a trailing stop once a move is real, a hard stop-loss,
flow reversal, a creator sell, and soft/hard time stops. Breadth pacing
relaxes entry thresholds late in the window only if the distinct-coin
guardrail is still at risk; it never forces a trade into a dead curve.

No randomness, no wall clock, no network: decisions are a pure function of
the event stream, so both verification runs match byte for byte.

## Run

```sh
node main.ts   # reads replay protocol lines on stdin, writes replies on stdout
```

Built for make.fun — join with referral
[mgwpv082](https://make.fun/r/mgwpv082).
