---
title: Total functions and deferred panics
date: 2026-12-26
description: In Ibex, every call must have an answer, or you must explicitly say what happens when it does not.
draft: false
---

What is the sound of one hand clapping? What is the average of no rows? Some
say `null`, some say `NaN`, some say error. Ibex forces a decision from the
programmer. Consider this example:

```ibex
let trades = Table {
    symbol   = ["A", "B", "C"],
    notional = [100, 200, 300],
    qty      = [10, 0, 20]
};
```

A filter may leave nothing to average, so this code is refused before it runs.
This is helpful because it stops pipelines from failing after doing a lot of
work (which you had to wait for), and prevents surprises:

```ibex
trades[filter qty > 100][select { m = mean(qty) }];
```

```text
error: mean(qty) may have no answer: its input may have no rows; add
`default = <value>`, `default = null` or `default = panic`
```

With a `default`, the call is total: a function has an answer for every input, or it
panics and stops the program:

```ibex
trades[filter qty > 100][select { m = mean(qty, default = 0.0) }];  // 0
trades[filter qty > 100][select { m = mean(qty, default = null) }]; // null
trades[filter qty > 100][select { m = mean(qty, default = panic) }];
```

```text
error: panic: mean(qty) has no answer
```

Forcing the decision early pays off later. With a given value or a `panic`,
Ibex can prove that `p` is never null, so the next step needs no default of its
own:

```ibex
let prices = trades[filter qty > 0][select {
    symbol,
    p = case { qty > 0 => notional / qty, else => panic("zero quantity") }
}];
prices[select { top = max(p) }, by symbol];
```

With `null` instead of the `panic`, `p` may be null, and you have to decide
again:

```ibex
let prices = trades[filter qty > 0][select {
    symbol,
    p = case { qty > 0 => notional / qty, else => null }
}];
prices[select { top = max(p) }, by symbol];
```

```text
error: max(p) may have no answer: p may be null in every row
of a group; ...
```

At scale, this makes programs easier to reason about, for the compiler as well
as the programmer (human or not).

## A panic is deferred

Without the filter, the panic will be reached. Since, Trade B has no quantity,
so it has no price:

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

In this regard Ibex is explictly lazy: a panic only fires when a final result
needs the value. During execution keeps exact track of which values resulted
from a panic calculation (these are poisoned) and if and only if these are
shown or written the panic will occur.

So you can put a check next to the calculation it protects. Queries that never
touch the bad row still work, and those that need its value cannot miss it.

## A panic is not a `null`

The null value means "there is nothing here". If you have a sensible
default, you can replace it. A panic says that something is wrong, and you
have to deal with it:

```ibex
priced[select { p = coalesce(price, 0.0) }]; // error: panic: no quantity
```

The [design notes](../../deferred-panics.html) go through filters, sorts, joins
and windows.
