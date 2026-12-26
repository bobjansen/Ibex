---
title: Total functions and deferred panics
date: 2026-12-26
description: In Ibex, every call must have an answer, or you must explicitly say what happens when it does not.
draft: true
---

What is the sound of one hand clapping? What is the average of no rows? Some
say `null`, some say `NaN`, some raise an error. Ibex forces you to decide.
Consider this example:

```ibex
let trades = Table {
    symbol   = ["A", "B", "C"],
    notional = [1000, 500, 900],
    qty      = [10, 0, 30]
};
```

A filter may leave nothing to average, so this is refused before it runs. This
is helpful because it stops pipelines from failing after doing a lot of work
(which you had to wait for), and prevents surprises:

```ibex
trades[filter qty > 100][select { m = mean(qty) }];
```

```text
error: mean(qty) may have no answer: its input may have no rows; add
`default = <value>`, `default = null` or `default = panic`
```

With a `default`, the call is total: a program has an answer for every input, or it
stops:

```ibex
trades[filter qty > 100][select { m = mean(qty, default = 0.0) }];  // 0
trades[filter qty > 100][select { m = mean(qty, default = null) }]; // null
trades[filter qty > 100][select { m = mean(qty, default = panic) }];
```

```text
error: panic: mean(qty) has no answer
```

## A panic is deferred

You can also write `panic` yourself, for a row that should not exist. Trade B
has no quantity, so it has no price:

```ibex
let priced = trades[update {
    price = case { qty > 0 => notional / qty, else => panic("no quantity") }
}];
```

This succeeds. The panic is recorded in B's `price`, but nothing has used that
value yet. What happens next depends on whether anything eventually does:

```ibex
priced[select { symbol, qty }];        // fine: price is not used
priced[filter qty > 0];                // fine: the second row is filtered out
priced[select { n = count() }];        // 3: counting needs no prices
priced[select { total = sum(price) }]; // panic
```

So you can put a check next to the calculation it protects. Queries that never
touch the bad row still work, and those that need its value cannot miss it.

## Null is not a panic

The null value means "there is nothing here". If you have a sensible
default, you can replace it. A panic says that something is wrong, and a
fallback does not hide it:

```ibex
priced[select { p = coalesce(price, 0.0) }]; // error: panic: no quantity
```

The [design notes](../../deferred-panics.html) go through filters, sorts, joins
and windows.
