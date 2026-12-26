---
title: Total functions and deferred panics
date: 2026-12-26
description: In Ibex 0.7, a call that may have no answer must say what happens then, and a panic only fires if something needs the value.
draft: true
---

What is the average of no rows? Some tools say null, some say NaN, some raise
an error. Ibex asks you. Take three trades:

```ibex
let trades = Table {
    symbol   = ["A", "B", "C"],
    notional = [1000, 500, 900],
    qty      = [10, 0, 30]
};
```

A filter may leave nothing to average, so this is refused before it runs:

```ibex
trades[filter qty > 100][select { m = mean(qty) }];
```

```text
error: mean(qty) may have no answer: its input may have no rows; add
`default = <value>`, `default = null` or `default = panic("...")`
```

With a `default`, the call is total: it has an answer for every input.

```ibex
trades[filter qty > 100][select { m = mean(qty, default = 0.0) }];  // 0
trades[filter qty > 100][select { m = mean(qty, default = null) }]; // null
trades[filter qty > 100][select { m = mean(qty, default = panic("no trades")) }];
```

```text
error: panic: no trades
```

## A panic waits until it matters

You can also write `panic` yourself, for a row that should not exist. Trade B
has no quantity, so it has no price:

```ibex
let priced = trades[update {
    price = case { qty > 0 => notional / qty, else => panic("no quantity") }
}];
```

This line succeeds. The panic is recorded in B's `price`, and nothing has asked
for that value yet. What happens next depends on what you read:

```ibex
priced[select { symbol, qty }];        // fine: price is not used
priced[filter qty > 0];                // fine: B is gone
priced[select { n = count() }];        // 3: counting needs no prices
priced[select { total = sum(price) }]; // error: panic: no quantity
```

So you can put a check next to the calculation it protects. Queries that never
touch the bad row still work, and those that need its value cannot miss it.

## Null is not a panic

A null is an answer: "there is no value here". You can replace it. A panic says
that something is wrong, and a fallback does not hide it:

```ibex
priced[select { p = coalesce(price, 0.0) }]; // error: panic: no quantity
```

The [design notes](../../deferred-panics.html) go through filters, sorts, joins
and windows.
