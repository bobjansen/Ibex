# Ibex Language Specification

**Version 0.1.0 — Draft**

Ibex is a statically typed domain-specific language for columnar DataFrame and
TimeFrame manipulation. It transpiles to C++23 and supports typed C++ interop
via extern function declarations.

This document specifies the surface syntax, semantics, and type rules of the
Ibex language. It does not describe the runtime, build system, or transpilation
strategy.

---

## 1. Core Syntax Philosophy

### 1.1 Named Clauses over Positional Arguments

R's `data.table` uses positional slots — `DT[i, j, by]` — where `i` filters
rows, `j` computes columns, and `by` groups. Positional semantics create three
problems for a statically typed, compiled language:

1. **Parsing ambiguity.** The meaning of an expression depends on its slot
   position, not its syntactic form. An integer in position `i` is a row index;
   the same integer in position `j` is a column index.
2. **Non-standard evaluation.** `data.table` uses R's metaprogramming to
   capture unevaluated expressions, making static analysis impossible.
3. **Implicit defaults.** Omitting `j` means "return all columns." Omitting `i`
   means "no filter." These defaults require the parser to handle ambiguous
   comma placement.

Ibex replaces positional slots with **named clauses**:

```
df[filter price > 100.0, select { symbol, avg = mean(price) }, by symbol]
```

Every clause is self-identifying. No position is significant. As a projection
convenience, a field list with no clause keyword defaults to `select`:

```
trades[price]            // trades[select price]
trades[{ symbol, price }] // trades[select { symbol, price }]
```

### 1.2 Clause Ordering

Clause order within a block is **semantically insignificant**. For a legal
combination of clauses (Section 5.2), the stages below run in this order.

1. `filter` reads the input columns and restricts the rows.
2. `rename` changes the names visible to subsequent stages.
3. `select`, `distinct`, or `update` reads the surviving columns under those
   names and produces the next schema. A `by` clause supplies grouping keys to
   the stage it groups.
4. `order` or `index` sorts the rows using the columns available at this stage. With
   `resample`, the sort instead runs on the emitted bars.
5. `window`, `resample`, `melt`, `dcast`, matrix clauses and `model` run at
   their respective stages, in that order. When `select` specifies a rolling
   or resample result, or supplies columns to `melt` or `dcast`, the consuming
   stage interprets that list as part of its own operation.
6. `head` or `tail` limits the final rows, using the final row order and,
   when grouped, the applicable `by` keys.

A standalone `map { ... }` block has one stage.

The following two expressions are equivalent:

```
df[select { symbol }, filter price > 0.0]
df[filter price > 0.0, select { symbol }]
```

The canonical order is recommended for readability but not enforced.

### 1.3 Mapping to Relational Algebra

| Clause              | Relational Operator       | IR Node         |
|---------------------|---------------------------|-----------------|
| `filter`            | σ (selection)             | `FilterNode`    |
| `select`            | π (projection)            | `ProjectNode`   |
| `distinct`          | δ (duplicate removal)     | `DistinctNode`  |
| `rename`            | ρ (renaming)              | `RenameNode`    |
| `order`             | τ (ordering)              | `OrderNode`     |
| `index`             | τ (ordering)              | `IndexNode`     |
| `head`              | first-`n` row slice       | `HeadNode`      |
| `tail`              | last-`n` row slice        | `TailNode`      |
| `select` + `by`     | γ (aggregation)           | `AggregateNode` |
| `update`            | ε (extended projection)   | `UpdateNode`    |
| `update` + `by`     | grouped ε (window-like)   | `UpdateNode`    |
| `window`            | ω (temporal window)       | `WindowNode`    |
| `melt`              | unpivot (wide → long)     | `MeltNode`      |
| `dcast`             | pivot (long → wide)       | `DcastNode`     |
| `cov`               | covariance matrix         | `CovNode`       |
| `corr`              | correlation matrix        | `CorrNode`      |
| `transpose`         | row/column swap           | `TransposeNode` |
| `matmul(a, b)`      | matrix multiply           | `MatmulNode`    |
| `rbind(a, b, …)`    | vertical concatenation    | `RbindNode`     |
| `Table { … }`       | literal construction      | `ConstructNode` |

Every valid block expression maps to a composition of these operators. The
compiler emits the corresponding IR node tree.

### 1.4 Immutability

All `let` bindings are immutable by default. The `let mut` form permits
reassignment of the binding (not mutation of the underlying data). DataFrame
and TimeFrame values are logically immutable; `select`, `update`, and `filter`
produce new values rather than modifying existing ones.

### 1.5 REPL Model

In interactive mode:

- An expression statement (without `let`) is evaluated and its result is
  displayed.
- A `let` statement binds a name and produces no output.
- Trailing semicolons are optional for single-line inputs. In script files,
  semicolons are required.
- All bindings persist for the duration of the session.
- `:load <file>` loads and executes a script in the current REPL context.
- A table expression statement is planned and streamed as a script is: a lazy
  source (`parquet::read(...)`) is read unit by unit with its filters and
  column demand pushed down, never decoded whole first.
- A `let` of a table expression binds its **plan** and runs nothing. It is
  lowered and checked at the `let` (an unknown column is reported there, and
  `:schema` answers without running it, writing `T?` for a column the plan
  does not prove free of nulls, and naming a column that holds poisoned rows),
  and inlined into every statement that
  reads the name, so `let t = h[filter ...]; t[select ...]` is planned and
  streamed as one query. Each read runs it again; nothing is kept between
  statements. One exception, as a script shares it: when the rest of the same
  input (one `execute`, one pasted block) reads the name at least twice and
  the plan joins, aggregates, sorts or otherwise does work that re-running
  would repeat, it is evaluated once, at the `let`. The plan reads what its names meant at the `let`: rebinding a
  table it reads, or a scalar it reads as `^name`, later does not change it.
  Evaluated at the `let` instead, as a table: a value drawing on `rand_*` or
  calling an extern or a user `fn` in a table position (the effect may be the
  point), a model fit, one that reads a bound scalar or Series by its bare
  name, and `collect(...)` (Section 12.5.1), which materializes a value once
  for statements that should not re-run it. `:head t n` runs the plan with the
  row limit on top.

---

## 2. Lexical Structure

### 2.1 Comments

```
// Line comment (to end of line)
/* Block comment (may span lines) */
```

Block comments do not nest.

### 2.2 Identifiers

```
IDENT = IDENT_START { IDENT_CONT } ;
IDENT_START = LETTER | "_" ;
IDENT_CONT  = LETTER | DIGIT | "_" ;
LETTER = "a".."z" | "A".."Z" ;
DIGIT  = "0".."9" ;
```

Identifiers are case-sensitive. Leading underscores are permitted but reserved
by convention for internal use.

Column names may also be written as **quoted identifiers** using backticks,
which allows arbitrary characters (including dots and spaces):

```
`Sepal.Length`
`foo bar`
```

Backtick-quoted identifiers can be used wherever a column name is expected
(field lists, `by` keys, schema fields, and column references in expressions).

### 2.3 Keywords

The following identifiers are reserved and may not be used as binding names,
column names, or function names:

```
let    mut    extern  fn      from
filter select update  distinct order head tail by window
rename resample melt  dcast  cov  corr  transpose
join   left   right   outer   asof   on
cross  semi   anti    suffix
case   else    NULL    panic
import Stream
asc    desc    as
true   false
Int32  Int64  Float32 Float64
Bool   String Date    Timestamp
Int    Series DataFrame TimeFrame
```

`cov` and `corr` are the one exception to "may not be used as function
names": followed by `(` in an expression they are the paired aggregates
`cov(x, y)` and `corr(x, y)` (Section 7.1), while the bare words remain the
matrix clauses (`df[cov]`, `df[corr]`). No user function can take either name.

`by` may also be the name of a parameter of an `extern fn`, and so of an argument:
`parquet::write(t, "trades", by = ["year"])`. No built-in function takes it.

Built-in function names are **soft-reserved**: they cannot be shadowed by user
bindings but are not syntactic keywords. Built-ins are intentionally minimal;
prefer `extern fn` hooks for functionality implemented in C++.

### 2.4 Literals

**Integers:**

```
INT_LIT = DIGIT { DIGIT | "_" } ;
```

Underscores are permitted as visual separators and carry no semantic meaning.
Examples: `42`, `1_000_000`, `0`.

**Floating-point:**

```
FLOAT_LIT = DIGIT { DIGIT } "." DIGIT { DIGIT } [ EXPONENT ] ;
EXPONENT  = ( "e" | "E" ) [ "+" | "-" ] DIGIT { DIGIT } ;
```

A digit is required on both sides of the decimal point. Examples: `3.14`,
`0.5`, `1.0e10`, `2.5E-3`.

**Strings:**

```
STRING_LIT  = '"' { STRING_CHAR } '"' ;
STRING_CHAR = <any UTF-8 codepoint except '"' and '\'> | ESCAPE_SEQ ;
ESCAPE_SEQ  = '\' ( '"' | '\' | 'n' | 'r' | 't' | '0' ) ;
```

Single-quoted strings are not supported. Double-quoted strings are plain
literals (no interpolation).

**Interpolated strings (backtick templates):** a backtick string containing
`${expr}` is a runtime template — each `${...}` is evaluated and its value
formatted in place, and the whole thing yields a `String`:

```
let r2 = 0.97;
print(`R-squared = ${r2}`);            // R-squared = 0.97
t[update { label = `row ${id}: ${g}` }];  // a String column, per row
```

`${expr}` accepts any expression (columns, scalars, arithmetic). Values format
the same way they print (floats via the mixed float formatter, dates/timestamps
via their formatters). A backtick string with **no** `${...}` is still a quoted
*identifier* (a column name like `` `Sepal.Length` ``), not a template — the
`${` is what distinguishes a template from a quoted identifier. This is distinct
from the compile-time `${name}` expansion in `map` column-name aliases (§11).

**Booleans:**

```
BOOL_LIT = "true" | "false" ;
```

**Durations:**

```
DURATION_LIT  = INT_LIT DURATION_UNIT ;
DURATION_UNIT = "ns" | "us" | "ms" | "s" | "m" | "h" | "d" | "w" | "mo" | "y" ;
```

No whitespace is permitted between the integer and the unit suffix. Examples:
`5m`, `100ms`, `1h`, `30s`, `7d`.

**Dates:**

```
DATE_LIT = date"YYYY-MM-DD" ;
```

Dates are parsed as calendar days in the proleptic Gregorian calendar and are
stored as signed days since `1970-01-01`.

**Decimals:**

```
DECIMAL_LIT = decimal"[+|-]DIGITS[.DIGITS][(e|E)[+|-]DIGITS]" ;
```

An exact decimal constant, never converted through a binary float. Its type is
read off its own digits: the scale is the number of digits after the point and
the precision is the significant integral digits plus the scale (at least 1).
`decimal"12.30"` is `Decimal(4, 2)`, `decimal"0.05"` is `Decimal(2, 2)`, and
`decimal"1.5e3"` is `Decimal(4, 0)`. More than 38 digits or a scale above 38
is a parse error; exact literals are never rounded to fit.

**Timestamps:**

```
TIMESTAMP_LIT = ("timestamp" | "ts") "\"" YYYY "-" MM "-" DD ( "T" | " " )
                HH ":" MM ":" SS [ "." FRACTION ] [ "Z" ] "\"" ;
FRACTION = DIGIT { DIGIT } ;  // 1..9 digits, interpreted as fractional seconds
```

Timestamps are parsed as instants in UTC and stored as signed nanoseconds since
`1970-01-01T00:00:00Z`. Fractional seconds are truncated to nanosecond
precision.

A `Timestamp` carries no time zone. It is an instant, and every calendar-boundary
operation over it — `resample` above all — therefore cuts on UTC boundaries. A
zone is a property of a *column*, not of a row, so where per-row zones are needed
the zone belongs in an ordinary column beside the instant.

A column may nonetheless *carry* a zone, as metadata beside the instants. The
value needs no adjustment for it — the stored number is an instant either way —
and it records which wall clock a reader should render the column on, so that
data crossing a boundary is not handed back relabelled UTC. Absent means UTC.

The zone travels with the column, not with the table: any operator that copies,
gathers, or projects a column preserves it, because none of those change what a
value means.

These operations set or read it.

**`in_timezone(ts, "Zone")`** tags a Timestamp column with `Zone` and leaves
every value untouched. It is the cast for data that is already correct and merely
unlabelled — instants imported without a zone, or computed ones. The label is not
cosmetic: once a zone is present, `resample` cuts on that zone's calendar, so
relabelling moves a column's day boundaries without moving any of its data.

**`with_timezone(ts, "Zone")`** reinterprets a Timestamp column's values as wall
clocks in `Zone`, converts them to the instants they denote, and tags the result
with the zone. It is the cast for data that was never UTC: the numbers are right
and the reading was wrong. The shift uses the offset in force *at that local
time*, so it stays correct across a DST boundary where a fixed offset does not.
A local time that occurs twice (clocks going back) resolves to the earlier
instant; one that never occurs (clocks going forward) yields null, since there is
no instant it names.

**`with_timezone(d, "Zone")`** of a Date column is the first instant of each day
in `Zone`. That is local midnight, the earlier one where it occurs twice, or the
transition where the clocks skipped it. A day the zone skipped entirely, as
Kwajalein did 1993-08-21, yields null, and a date outside the range of a
Timestamp is an error.

The first argument of both may be any expression of its type, not only a column.

**`local_time(ts, "Zone")`** goes the other way: the result is what the clock in
`Zone` reads at each instant, as a Timestamp without a zone. The functions that
take a time apart read UTC, so this is how to ask them about another zone:
`hour(local_time(ts, "America/New_York"))`. `with_timezone` with the same zone
leads back, as in
`with_timezone(date_trunc(local_time(ts, "Zone"), "day"), "Zone")`, the start of
the local day. An instant in the repeated hour comes back as the earlier one.

`in_timezone` and `with_timezone` are easy to confuse, so: `in_timezone` changes the label,
`with_timezone` changes the values. If the column already holds the right
instants, it is always `in_timezone`. Only `with_timezone` can produce nulls,
because only it has to name an instant for a wall clock that may not have one.

**`resample`** cuts on local boundaries when its time index carries a zone, and
on the UTC grid when it does not. A day is not 86400 seconds everywhere — the
two DST days are 23 and 25 hours long, and several zones sit at :30 or :45
offsets, so even an hourly grid differs from the UTC one. Where local midnight
does not exist, the bucket begins at the transition instant. Where the clocks go
back, an hour is read twice: if whole buckets fill it, as with `1m` or `1h`, each
reading has buckets of its own, and a longer bucket, as `1d`, holds both. An
`aligned` window cuts at the same boundaries, and `window 1mo` counts its months on
the local clock. A window of a fixed length, as `window 1d`, is that many hours in
any zone.

This fixes what crossing the Arrow boundary means. Arrow timestamps come at four
resolutions and may carry an IANA zone (`ts{s|m|u|n}:{zone}`); all four are
accepted and rescaled to nanoseconds, and the zone is kept on the column and
re-emitted on export. No adjustment of the instant is needed in either
direction: an Arrow timestamp value is UTC-relative whenever a zone is present.
A zone-*less* Arrow timestamp is nominally a naive wall clock, and Ibex reads it
as UTC, which is the same rule stated above. Only nanosecond input can be
adopted zero-copy; the other three resolutions must be rescaled into owned
storage.

### 2.5 Operators

**Binary (in precedence order, lowest first):**

| Precedence | Operators                    | Associativity |
|------------|------------------------------|---------------|
| 1          | `\|\|`                       | Left          |
| 2          | `&&`                         | Left          |
| 3          | `==`  `!=`                   | Left          |
| 4          | `<`  `<=`  `>`  `>=`         | Left          |
| 5          | `+`  `-`                     | Left          |
| 6          | `*`  `/`  `%`                | Left          |

Equality and relational chains associate left. For example,
`a < b < c` means `(a < b) < c`, with the usual type checks on both
comparisons. Use `a < b && b < c` to test an interval. A trailing `is null`
or `is not null` applies to the whole relational expression and binds more
tightly than equality (Section 3.5).

Arithmetic operators are defined for numeric operands, and on dates in whole
days and timestamps in nanoseconds:

| Expression | Result |
|---|---|
| `Date - Date` | `Int64`, the number of days from the right date to the left |
| `Date + Int64`, `Int64 + Date`, `Date - Int64` | `Date`, moved by that many days |
| `Timestamp - Timestamp` | `Int64`, the nanoseconds from the right timestamp to the left |
| `Timestamp + Int64`, `Int64 + Timestamp`, `Timestamp - Int64` | `Timestamp`, moved by that many nanoseconds |

A duration literal (Section 9.2) is an `Int64` count of nanoseconds, so it moves
a timestamp and compares with a difference of two:

```
orders[update { due = placed + 30, waited = shipped - placed }]
orders[filter shipped - placed > 7]
visits[update { gap = day - lag(day, 1, default = null) }, by { patient }]
quotes[update { expires = sent + 5m, hours = (filled - sent) / 1h }]
quotes[filter filled - sent > 250ms]
```

A null operand gives null. The count must be an integer: `Date + 1.5` is a type
error, as are `Int64 - Date`, a `Date` with a `Timestamp`, and any other operator
on either. As for integer overflow (Section 3.1), a result outside the type's
range is unspecified.

**Unary prefix (highest precedence among operators):**

| Operator | Meaning              |
|----------|----------------------|
| `-`      | Arithmetic negation  |
| `!`      | Logical negation     |
| `^`      | Scope escape (Section 6.2) |

`^` binds only to a following `IDENT` and is not a general-purpose operator.

**Postfix (highest precedence overall):**

| Form          | Meaning              |
|---------------|----------------------|
| `name(args)`  | Function call        |
| `expr[clauses]` | DataFrame block   |
| `expr as schema` | Schema ascription |

Postfix operators bind tighter than all prefix and infix operators.
Join expressions (`A join B on key`, etc.) have **lower precedence** than all
binary operators and associate **left**.

A `?` directly after a scalar type in a schema field (`px: Float64?`) marks the
column nullable (Section 3.6). It is not an operator and appears nowhere else.

### 2.6 Case Expressions

`case` chooses the value from the first matching arm. A searched case uses a
boolean condition for each arm:

```
case {
    price < 0  => "loss",
    price == 0 => "flat",
    else       => "gain",
}
```

With an expression after `case`, each arm is an equality test against that
selector. The two forms are therefore equivalent:

```
case side { "BUY" => 1, "SELL" => -1, else => NULL }
case { side == "BUY" => 1, side == "SELL" => -1, else => NULL }
```

`else` is required. Arms are evaluated in order and evaluation stops after the
first true condition; a null condition does not match. A row's later
conditions and the values of arms it does not take are not evaluated for it,
so they cannot fail on it; nor can the arguments of `coalesce` after the first
non-null one, or the fallback of `fill_null(x, v)` where `x` is not null. `NULL` is a typed null
value and may be used for a value arm when another arm establishes the result
type. All non-`NULL` value arms must have the same type, apart from the usual
`Int`/`Float` widening.

Anywhere else, give `NULL` its type with a cast: `Int64(NULL)`, `Float64(NULL)`,
`Date(NULL)`, `String(NULL)`, `Decimal(NULL, p, s)` are typed nulls, usable as a
column value (`update { y = Int64(NULL) }`), an argument, or an element of a
`Table { }` column literal, where an all-null column takes the typed null's
type (`[Float64(NULL), Float64(NULL)]` is a Float64 column of nulls).

### 2.7 `panic`

`panic("message")` marks a value that must never be used. A row that reaches
it gets a **poisoned** value instead of a result, and the query fails with the
runtime error `panic: message` when a poisoned value is **collected**. It is
the way to say "this cannot happen" where Ibex cannot prove it, and to choose
failure over a silent null or infinity:

```
trades[update { ret = case { prev == 0.0 => panic("zero previous price"),
                             else       => px / prev - 1.0 } }]
quotes[update { mid = coalesce(mid, panic("quote without a mid")) }]
```

- **Where it may stand.** Like `NULL`, `panic` has no type of its own; it takes
  the type of the other alternatives. It is accepted as a `case` value arm
  (`else` included) and as the **last** argument of `coalesce`. Anywhere else
  it is a type error, checked before any row runs. At least one `case` arm must
  give a value that is not `NULL` or `panic`.
- **What it yields.** A row reaches a `case` arm when it takes that arm, and the
  last argument of `coalesce` when every other argument is null for that row.
  Those rows, and only those, are poisoned. A query whose rows never reach a
  `panic`, including one over no rows, runs as if it were not there, and the
  result is never null on its account (`coalesce(x, panic("..."))` is a
  never-null column).
- **Propagation.** A value computed from a poisoned value is poisoned, unless
  the computation does not depend on it: `false && p` is `false` and
  `true || p` is `true`; an untaken `case` arm, a `coalesce` argument after
  the first non-null one and the fallback of `fill_null(x, v)` where `x` is
  not null are not used. Every pure row-local function propagates poison this
  way; only the exceptions under *Collection* collect it. A filter keeps a row whose predicate is
  poisoned, as a poisoned row.
- **Collection.** The query fails when a poisoned value (or a poisoned row)
  reaches the result, a sink, an extern call, an export, a place a value must
  be present (`scalar`, a row count, a window size), or a key (see *Keys*
  and *Sort keys* below). A poisoned value that is filtered away, projected
  away, or never read does not fail the query.
- **The message** is a string literal. When several poisoned values are
  collected, the one reported is the first in result order. Whether a query
  fails does not depend on the plan (see *Plan rewrites*); which of several
  poisoned values it reports may.
- **Where poison travels.** A poisoned value is carried, not collected, by the
  operators below; every other use of one is a collection point.
  - *Row-local expressions* (`update` fields, and `filter` predicates). A
    field may read a poisoned column through any pure row-local expression:
    arithmetic, comparisons, `&&` / `||` / `!`, `is null`, `coalesce`,
    `case`, `fill_null` and every built-in scalar function, nested in one
    another and holding `panic` at any depth; and, at the top of the field,
    `lag`, `lead`, `cumsum`, `cumprod`, `cummax`, `cummin`, `fill_forward` and
    `fill_backward`.
    A guarded update's field is `case { guard => value, else => old }`: a
    poisoned guard poisons the cell, and a row the guard rejects keeps its
    old cell, poison and all. What its guard and fields read of other rows
    (ordered, rolling and aggregate calls, `rank`) is computed first, over
    every row (per group under `by`), and carries as a grouped `update`
    does; the field then reads it row-locally. A tuple field (`(a, b) = expr`, and
    `update = expr`) binds its source's columns with their poison; since it
    binds them by position, a source row that may not exist or whose place
    is unknown is collected. Under a guard, each column it assigns is a
    guarded field reading the source's column, so the two forms carry
    poison alike and as any guarded field does.
  - *`filter`.* The predicate may read poison or hold a `panic`. A row whose
    predicate is poisoned is kept, as a poisoned row; one the rest of the
    predicate decides is not (`x != 2 && y > 0` drops the row with x == 2
    whether or not its `y` is poisoned), whatever operator comes next.
    `select`, `rename`,
    `order`, `rbind`, an ungrouped row-local `update`, a later `filter` (one that is
    false or null for the row drops it, its poison with it) and joins carry
    a poisoned row: an inner join's either side, the preserved side of a
    left, right, semi, anti or asof join (a row without a match is dropped
    with its poison). `head`, `tail` and top-k collect it when they keep it
    (were the row missing, the next one would take its place), and only
    then: `t[filter p][head 2][filter x == 3]` fails when a row with a
    poisoned `p` is among the two taken. Any other operator collects it
    where it reads it.
  - *Aggregates* (`select`, `update`, `resample` buckets). An
    aggregate that reads a poisoned value produces a poisoned result; in an
    `update`, that result is broadcast to every row of its group, and an
    expression around the aggregate reads it row by row with the usual
    propagation: in `(sum(y) > 0) && x > 2` a row with `x <= 2` is `false`
    whatever the sum. The
    values it reads are its argument's, a row expression with the usual
    propagation: in `sum(case { x == 2 => 0, else => y })` a poisoned `y`
    on a row taking `0` is not read. A poisoned row likewise poisons its
    group's result of each aggregation that reads it: `count()` does not
    read it; `first` and `last` read only rows up to the one they return;
    `first_null` and `last_null` only the group's first and last row. An
    order-dependent call (`lag`, `lead`, `cumsum`, `cumprod`,
    `fill_forward`, `fill_backward`), grouped or not, reads its argument
    the same way, and poisons the rows of its result that read a poisoned
    value of it: every row from it on for `cumsum` and its kin, the row
    it shifts to for `lag` and `lead`, and for the fills the poisoned row
    and the nulls it would fill. Under `by`, only rows of its group. Under
    `where` or a `window` clause the call still runs over every row (§5.3),
    so a row the guard takes may read a poisoned row it does not. In a
    `filter` predicate it runs over every row of the filter's input, before
    the predicate decides any. The
    expression around the call then reads the call's result. This
    holds when the poisoned column is written by an earlier field of the
    same `update`: in `update { y = case { x == 2 => panic(".."), else => x },
    s = sum(y) }, by g`, `s` is poisoned on every row of the group holding
    `x == 2`. Dropping both `y` and `s` or keeping only other groups succeeds.
    Dropping only `s` leaves the poisoned cell in `y`. Filtering out the row
    with `x == 2` leaves `s` poisoned on the remaining rows of its group. A
    later field that reads the earlier field's column through a call with no
    carrying rule (`rank`, an extern call's argument) collects that column
    right before it runs, as if the two fields were two `update`s: in
    `update { y = case { x == 2 => 0, else => z }, r = rank(y) }` a poisoned
    `y` fails the query, and a poisoned `z` on the row the `case` maps to
    `0` does not.
  - *Windows.* Rolling calls (`rolling_sum(r, 3)`, `rolling_mean(r, 5s)`) and
    `window` clauses poison a row when its window holds a poisoned row (an
    aligned window: its bucket; a call with no window of its own in a
    `window` clause uses the clause's). As with an aggregate, an expression
    around a rolling call reads its result row by row: `false &&
    rolling_sum(r, 3) > 0` is `false`.
  - *Row movers.* `order`, `head`, `tail`, top-k (`order` then `head`) and
    `rbind` move each row's poison with it.
  - *Sort keys.* A row whose `order` key is poisoned has no known place: it
    is *unplaced*, put before the other rows (in their input order), which
    are sorted. `select`,
    `rename`, `filter` (which may drop it), `rbind`, an `update` (grouped or
    guarded too) whose results do not depend on the rows' order, and a
    later `order` (its place among the rows its new keys tie with is still
    unknown) keep it unplaced. An aggregate whose results do not depend on
    the rows' order takes it like any other row; one with `first`, `last`,
    `first_null`, `last_null` or `ewma` collects it, as do `head`, `tail`,
    top-k, an `update` with an order-dependent call (`lag`, `cumsum`, a
    rolling call, `rank`, an extern) in its guard or a field, every other
    operator and the result. So `t[order y][filter x != 2]` and
    `t[order y][update { s = sum(x) }, by g][filter x != 2]` succeed when
    only the row with `x == 2` has a poisoned `y`, and
    `t[order y][update { s = sum(x) }, by g][head 1]` fails.
  - *Keys.* The group keys of a grouped `update`, of `head`/`tail` and of
    top-k, top-k's sort keys, and `distinct`'s columns are collected where
    that operator reads them, so only for the rows that reach it: a
    `filter` between the `panic` and the key that drops the poisoned rows
    lets the query succeed. A row whose `select ... by` key is poisoned is
    in an unknown group: any group that agrees with it on its other keys
    (each result of those groups is poisoned), or a group of its own, which
    may not exist. That group is a poisoned row with its unknown keys and
    its results poisoned; it is unplaced, put before the other groups. So
    `t[select { n = count() }, by { y, g }][filter g == 2]` succeeds when
    the row with a poisoned `y` has `g == 1`, and fails when it has
    `g == 2`, whatever a later operator reads: each poisoned value is
    collected where that operator reads it. The keys of `resample` are
    collected where it reads them; join keys, see *Joins*.
  - *Joins.* An output row takes the poison of the input rows it is built
    from. A row whose key is poisoned, on a side whose rows an inner, left,
    semi or anti equijoin keeps (with no predicate, match selection,
    assertion or suffix clause, and null keys matching nothing), may match
    any row of the other side that agrees with it on its other keys: it
    becomes one row that may not exist per such distinct key, with that key
    (the matches); a left join also keeps it unmatched, a poisoned row unless
    nothing agrees; a semi join keeps it once, poisoned, if anything agrees;
    an anti join keeps it, poisoned if anything agrees. Its key cell stays
    poisoned where the key is not known. Two rows of an inner join whose
    keys are both poisoned and agree where both are known give one output
    row that may not exist, its unknown keys poisoned, unplaced (see *Sort
    keys*). So `(s join k on y)[filter x != 2]` succeeds when only the row
    with `x == 2` has a poisoned `y`. Every other join collects a poisoned
    key where it reads it, as it does the columns a join predicate reads.
  - *Bindings.* A `let` binding and a function's table argument hold their
    table's poison; each later read collects only the poison it reaches,
    through the operators above. A read that is not a table expression
    (such as `scalar(...)` or printing the binding) collects what it reads.
- **Consequences.** A poisoned row that such a `filter` drops, a column
  `select` drops, or a group a later `filter` drops does not fail the query,
  and `filter y != 0 && case { y == 0 => panic("..."), else => x / y > 1 }`
  keeps exactly the rows where `y != 0`. Collection points include an
  extern call's argument, a grouping, top-k or join key (see *Keys*), `distinct` (it
  compares every column it keeps), an unplaced row reaching an operator that
  depends on where rows are, and a poisoned row reaching an operator not
  listed above. A `filter` followed by `head n` (`tail n`) collects a row
  whose predicate is poisoned only when it would be among the `n` rows
  taken, fused or not, even when a later operator would drop it.
- **Plan rewrites.** An optimization must preserve the result and whether the
  query fails. Moving a filter must preserve the dependencies of surviving
  results and the poison observed at collection points. For a pure row-local
  update, removing a row can remove the poison carried only by that row.
  Aggregates, ordered calls, windows and joins can carry poison from a
  discarded row to a surviving result. For example,
  `t[update { s = sum(case { x == 2 => panic("x is 2"), else => x }) }][filter x == 3]`
  fails if both rows exist. Moving the filter before the update would remove
  a row the surviving sum reads. Fusing a filter with `head` or `tail` must
  preserve which poisoned rows the limit collects. Where an operator collects
  a column is decided by that operator alone, never by what consumes its
  result: a column a later operator reads (a key, a join predicate's
  column, a `filter`'s) is collected where that operator reads it, so a
  `filter` between them that drops the poisoned rows lets the query
  succeed.
- **Operator contracts.** Each operator decides from its inputs and its own
  arguments alone, never from what reads its result, what it *carries* (cell
  poison by column, poisoned rows, unplaced rows), what it needs *present
  before* it (collected over the rows that reach it) and what it collects
  *after* itself. Adding an operator above another never changes how the
  one below treats its input.

  | Operator | Carries | Collects before it | Collects after it |
  |---|---|---|---|
  | Row-local `update`, `filter` | Cells through its expressions; a `filter`'s undecided rows as poisoned rows; all three kinds through | An extern call's arguments, at the call, on the rows that reach it | — |
  | `select`, `rename`, `rbind`, `order` | All three kinds, each with its row; `order` makes a row with a poisoned key unplaced | — | — |
  | `head`, `tail`, top-k | Cells of the rows kept | Unplaced rows; group keys; top-k's sort keys | Poisoned rows it keeps |
  | `distinct` | — | Every column it keeps (it compares them all); poisoned and unplaced rows | — |
  | `select ... by` | Cells into the results that read them; poisoned rows into their group's results; a poisoned key as candidate groups (see *Keys*) | Unplaced rows, for an order-dependent result | — |
  | Grouped `update`, `window`, rolling calls, `resample` | Cells and poisoned rows into the rows whose group, prefix, offset or frame reads them | Group keys; `resample`'s keys; unplaced rows, where order matters | — |
  | Joins | Payload cells and poisoned rows of the kept sides; a carried key as candidate matches (see *Joins*) | Its predicate's columns, each on its side; keys it does not carry | — |
  | Any other operator (`as`, `melt`, `dcast`, `map`, a guarded update reading other rows through a call no stage describes (an extern), table functions, models, streams) | — | Every cell its input may hold poisoned; poisoned and unplaced rows | — |
  | Result, sink, export, extern argument, `scalar`, row count, window size | — | What it reads | — |

  A poisoned value the table does not list as collected travels on; this
  is why a `filter` placed anywhere between it and the operator that reads
  it can save the query.

---

## 3. Type System

### 3.1 Scalar Types

| Type        | Description                  | C++ Mapping       |
|-------------|------------------------------|--------------------|
| `Int`       | Alias for `Int64`            | `std::int64_t`     |
| `Int32`     | 32-bit signed integer        | `std::int32_t`     |
| `Int64`     | 64-bit signed integer        | `std::int64_t`     |
| `Float32`   | 32-bit IEEE 754 float        | `float`            |
| `Float64`   | 64-bit IEEE 754 float        | `double`           |
| `Bool`      | Boolean                      | `bool`             |
| `String`    | UTF-8 string                 | `std::string`      |
| `Date`      | Calendar day                 | `std::int32_t`     |
| `Timestamp` | Nanosecond-precision instant | `std::int64_t`     |
| `Decimal(p, s)` | Exact fixed-point number, `p` digits, `s` after the point | `ibex::Decimal` (int128) |

Integer literals default to `Int64`. Float literals default to `Float64`.
Implicit narrowing conversions are prohibited; explicit widening is permitted
(`Int32` → `Int64`, `Float32` → `Float64`). Implicit `Int`↔`Float` coercion
is also rejected — use explicit cast constructors instead (Section 3.1.1).

`Date` values are stored as signed days since `1970-01-01` (Unix epoch).
`Timestamp` values are stored as signed nanoseconds since
`1970-01-01T00:00:00Z`.

`Decimal(p, s)` values are stored as a signed 128-bit count of `10^-s` units,
with `1 <= p <= 38` and `0 <= s <= p`. Precision and scale belong to the
*column* (and to a scalar's type), never to a row, so every value in a column
shares them and they travel with it through every operator. Arbitrary
precision, 256-bit decimals and negative scales are not supported; a source
that carries them is rejected by name rather than read approximately.

Decimal arithmetic is exact and **checked**: a result that does not fit its
type is a runtime error (`decimal overflow`), never a wrap and never a silent
null. Wherever a value loses scale — a narrowing cast, text with more
fractional digits than the target scale — it rounds **half away from zero**
(`1.005 → 1.01`, `-1.005 → -1.01`, `2.5 → 3`).

A decimal meets only exact operands. An `Int64` combines as the exact
`Decimal(19, 0)`; a float *literal* is read back from its own text (`price >
10.5` compares against exactly 10.5); a `Float64` column is a type error, since
silently rounding every exact value it touches is the failure this type exists
to prevent. Comparisons are exact across scales (`decimal"1.0" ==
decimal"1.00"`).

#### 3.1.1 Explicit Cast Constructors

A scalar type name followed by `(expr)` is an explicit cast:

```
Int64(x)    Float64(x)
Int32(x)    Float32(x)
Int(x)      -- alias for Int64(x)
Date(x)
String(x)
```

**Float → Int casts** succeed only when the value is already a whole number
(i.e. `trunc(x) == x`). Passing a value with a fractional part — e.g.
`Int64(3.9)` — is a runtime error. Use `round(x, mode)` (Section 12.6) to
convert to the nearest integer before casting.

**Int → Float casts** always succeed (subject to precision loss for very large
`Int64` values converted to `Float32` or `Float64`).

**String → Int / Float casts** parse the whole string (leading and trailing
ASCII whitespace is ignored). `Int64("42")`, `Float64(" 3.5 ")`. A string that
is not entirely a number — `Int64("4x")`, `Int64("")` — is a runtime error, as
is a fractional value for a `String → Int` cast (`Int64("3.9")`). Null stays
null. This is the idiom for reading a typed value out of a text column, such as
the `value` column of `args::parse` (Section 12.1).
A number beyond the range of `Float64` is rounded into it: `Float64("1e400")` is
infinite, and `Float64("1e-400")` is zero.

**`default =` on a cast.** `Int64`, `Int32`, `Int`, `Float64`, `Float32`,
`Decimal` and `Date` take a named argument `default` (after the precision
and scale for `Decimal`), the value where the cast has no answer: a string
that does not parse, a `Float` or `Decimal` that is not whole for an `Int`
cast, a value that does not fit a `Decimal(p, s)`, an `Int` day count out of
`Date`'s range. A null input is not a failure and stays null. The default is
an expression of the cast's type, evaluated per row, so it may read other
columns (an integer widens to `Float64` or `Decimal`); `null` (the failures
become null); or `panic("message")`, which poisons only the rows that fail
(§2.7). A row that parses never reads the default, so a panic or poison in
the default reaches only the rows that fail:

```
csv[update { qty = Int64(qty_text, default = 0) }]
csv[update { px = Float64(px_text, default = panic("bad price")) }]
csv[update { fee = Decimal(fee_text, 10, 2, default = 0) }]
csv[update { qty = Int64(qty_text, default = Int64(alt_qty_text, default = panic("no qty"))) }]
```

**Bool → Int casts** map `false` to `0` and `true` to `1`, which is what makes a
predicate countable: `sum(Int64(price > vwap))` counts the rows above VWAP. (A
null stays null, as with every scalar function.)

**Date casts** accept a `Timestamp`, a `Date` (identity), or an `Int64` read as
days since the epoch. Casting a `Timestamp` truncates the instant to the
calendar day containing it, and — like every calendar-boundary operation over a
zone-less `Timestamp` — it cuts on **UTC**. The truncation floors, so an instant
before the epoch lands on its own day rather than rounding toward the epoch.
Other input types are a compile-time error; there is no `Date("2024-01-15")`
parse (use the `date"..."` literal).

**String casts** accept any type and yield its text exactly as the value
prints, so `String(x)` is the same as the template `` `${x}` ``:
`String(8)` is `"8"`, `String(2.0)` is `"2"`, `String(date"2024-01-15")` is
`"2024-01-15"`. A null stays null. It is the way to turn a number into a label,
for example a `dcast` pivot column: `by { at = String(cores) }`.

No other type name is a cast: `Bool(x)` and `Timestamp(x)` are compile errors
that list the casts above.

**Decimal casts** name the target type in the call:
`Decimal(x, precision, scale)`, with integer-literal precision and scale. They
accept an `Int64` (exact), a `Decimal` (rescaled), a `String` (parsed exactly,
like `Int64("42")`) or a `Float64` (taken as its shortest round-trip text, so
`Decimal(0.1, 10, 2)` is `0.10`). Extra fractional digits round half away from
zero; a value that does not fit is an error. In the other direction
`Float64(d)` is the nearest double (correctly rounded) and `Int64(d)` succeeds
only for a whole value, like the `Float → Int` rule above.

**Column casts** apply element-wise: `Int64(price_col)` produces a
`Series<Int64>` from a `Series<Float64>`, checking every element.

```
// Scalar cast
let n: Int64 = Int64(3.0);     // ok — 3.0 is a whole number
let bad = Int64(3.9);           // runtime error: 3.9 is not a whole number

// Column cast
prices[update { vol_int = Int64(volume_f) }];

// Round first, then cast
prices[update { vol_int = Int64(round(volume_f, Nearest)) }];

// Instant -> UTC calendar day, e.g. to group by day
flights[select { n = count() }, by { day = Date(time_hour) }];
```

#### Arithmetic Type Rules

Mixed `Int64`/`Float64` arithmetic promotes to `Float64`. Division is the one
operator with a fixed result type: `a / b` yields `Float64` regardless of
operand types — `20 / 8` is `2.5`, and division by zero follows IEEE 754
(`inf` / `-inf` / `nan`), never a trap. Only `%` stays integral for `Int64`
operands; it truncates, so its result takes the dividend's sign (`-7 % 3` is
`-1`). An integer `x % 0` has no value: the row is null, as in Polars, so
`filter x % d == 0` never keeps a row where `d` is `0`, and
`coalesce(x % d, fallback)` names the answer for one. `%` is therefore nullable
unless its divisor is a non-zero literal (or a `Float64`, whose `%` is `fmod`
and gives `nan`). `INT_MIN % -1` is `0`.

For integer division use `floordiv(a, b)`, and `floormod(a, b)` for the
remainder that goes with it, as Python's and Polars' `//` and `%`: the quotient
rounds toward minus infinity and the remainder takes the divisor's sign, so
`floordiv(-7, 3)` is `-3`, `floormod(-7, 3)` is `2`, and
`a == b * floordiv(a, b) + floormod(a, b)`. They are exact over the whole
`Int64` range, unlike a `Float64` round trip through `/`. A zero divisor gives
null, as for `%`, and `floordiv(min, -1)` wraps to `min`. (`//` itself is not an
operator: it starts a comment.) These rules hold
identically on every evaluation path, including aggregate-broadcast
expressions such as `sum(x*x) / sum(x)`.

Ordinary integer `+`, `-`, `*` and unary negation produce `Int64`,
including for `Int32` operands. When the mathematical result fits, that is
the result. Overflow behavior is unspecified. The same limit applies to integer
accumulation in `sum`, `sum_or_null`, `cumsum` and `cumprod`. The specific
`floordiv` and remainder edge cases above have defined results.

Decimal result types are fixed statically from the operand types
(`Decimal(p1, s1)` and `Decimal(p2, s2)`; an `Int64` operand counts as
`Decimal(19, 0)`), capped at 38 digits:

| Expression | Result |
|------------|--------|
| `a + b`, `a - b` | `Decimal(min(38, max(p1-s1, p2-s2) + max(s1, s2) + 1), max(s1, s2))` |
| `a * b` | `Decimal(min(38, p1 + p2), s1 + s2)`; an error if `s1 + s2 > 38` |
| `a / b` | `Float64`, as for every `/` |
| `a % b` | not defined for `Decimal` |
| `-a` | same type |

The value of every result is exact; only its magnitude is checked.

### 3.2 Compound Types

```
Series<T>         — a column of scalar values of type T
DataFrame<S>      — a relation with schema S
TimeFrame<S>      — a time-indexed relation with schema S
```

`Series<Bool>` is a first-class column type (boolean mask). It is produced by
`rep(true)` / `rep(false)` and can appear in `update`/`select` field lists.
Boolean column values are stored as bytes (0 = false, non-zero = true) and are
not implicitly convertible to `Int64` in arithmetic expressions.

Series literals use bracket syntax:

```
let ids = [1, 2, 3];                   // Series<Int64>
let px = [10.5, 11.0, 12.25];          // Series<Float64>
let symbols = ["AAPL", "GOOG"];        // Series<String>
let mask = [true, false, true];        // Series<Bool>
let empty: Series<Float64> = [];       // typed empty Series
```

All elements must be literals of the same scalar kind. Empty series literals
require a `Series<T>` annotation outside `Table { ... }`; inside a table
constructor, `col = []` produces a zero-row `Int64` series by default.
Duration literals (`1m`, `30s`) are not valid series elements.

`null` is also a valid element, but only inside a `Table { ... }` column: a
standalone Series binding is a bare column with no validity bitmap, so it has
nowhere to record the null. See Section 8.2.

An expression over Series bindings means what it means over a table's columns:
operators, `case`, casts, `round` and the scalar built-ins apply element-wise,
a scalar operand broadcasts, and the Series must have equal lengths. An
aggregate reduces the result (`sum(px * 2)`). A result with a null element is
an error, for the reason above.

```
let qty = [1, 5, 3];
qty * 2 - 1;                // [1, 9, 5]
round(px, Bankers);         // Series<Int64>
case { qty > 2 => qty, else => 0 };   // [0, 5, 3]
```

`TimeFrame<S>` is a `DataFrame<S>` with the additional invariant that exactly
one column of type `Timestamp` or `Date` is designated as the time index, and
rows are sorted by that index in ascending order.

DataFrame values may carry an **ordering constraint**: an optional declaration
that rows are ordered by a list of keys with directions (e.g. `{ symbol asc,
time desc }`). Ordering constraints are **not part of the static type**; they
are metadata used for optimization and for validating operations that require
ordering. A `TimeFrame` always carries the ordering constraint on its time
index column in ascending order.

When a `DataFrame` or `TimeFrame` type omits its schema argument (e.g.
`DataFrame`), the schema is inferred by the implementation (for example, from
`csv::read`). This form is intended for external I/O and does not change the
language’s static typing rules.

### 3.3 Schema Types

A schema describes the typed column layout of a DataFrame or TimeFrame:

```
schema_type = "{" [ schema_field { "," schema_field } [ "," "*" ] ] "}" ;
schema_field = IDENT ":" scalar_type ;
```

Example:

```
{ symbol: String, price: Float64, volume: Int64, timestamp: Timestamp }
```

Schemas are structural: two schemas with the same fields in the same order are
the same type. Field order is significant.

A trailing `*` marks the schema **open**: it lists the columns that must be
present but permits additional, unlisted columns. Without `*` a schema is
**exact (closed)** — exactly the listed columns, no more. The distinction
governs validation where a declared schema meets actual data (Section 6.6).
Schema ascription, a typed `let` and a function's return type are
deliberately a minimum-required contract regardless of this marker, and narrow
the table to the listed columns either way (Section 3.6):

```
{ a: Int64 }       // exact: the table has exactly column a
{ a: Int64, * }    // open: at least column a, extras allowed
```

The `*` is **anonymous**: the extra columns it permits are not part of the
static schema and therefore cannot be referenced by name downstream. A column
covered only by `*` is indistinguishable, to the type checker, from a column
that is absent — both are simply "not in the schema." This is what keeps column
access sound: every statically nameable column traces back to an assertion (a
reader return schema, an ascription, or a literal) that guarantees its presence
and type at runtime, so a name reference can never fault. To *use* an extra
column you must assert it (e.g. ascribe a wider schema to the source,
Section 3.6); the assertion is what pays for the runtime guarantee. Consequently, passing a value
of type `{ a, * }` to a context requiring column `c` is a type error even when
`c` happens to be present in the underlying data — the type system cannot
distinguish a present-but-unlisted `c` from an absent one, and must reject both.

### 3.4 Local Type Inference and Annotation Validation

`let` bindings may omit the type annotation. When omitted, the binding type is
inferred from the right-hand side expression. The language remains statically
typed; inference is local and does not alter function signatures (parameters
and return types remain required).

When a type annotation **is** present, it is validated at the point of binding
or call:

- **Scalar annotations** (`Int64`, `Float64`, etc.) require an exact type
  match. Passing an `Int64` where `Float64` is expected — or vice versa — is
  an error.
- **DataFrame/TimeFrame schema annotations** require that all declared columns
  are present with the correct types. Extra columns in the value are allowed
  (structural subtyping) but dropped: the bound table, and a function's
  returned table, carry exactly the declared columns, as an ascription does
  (Section 3.6). Missing or mistyped declared columns are errors. Function
  **parameters** are the exception: there extra columns pass through (Section
  10.3).
- **Bare `DataFrame`** (no schema fields) skips validation and accepts any
  DataFrame value.

```
let x: Int64 = 42;                // ok
let y: Float64 = 42;              // error — Int64 is not Float64
let y: Float64 = Float64(42);     // ok — explicit cast

fn compute(n: Int64) -> Float64 { ... }
compute(3.0);                      // error — Float64 argument for Int64 param
compute(Int64(3.0));               // ok
```

### 3.5 Nullable Columns and Three-Valued Logic

Every column carries an **Arrow-style validity bitmap** alongside its value
buffer. A cell is either *valid* (non-null) or *null* (no value). Ibex uses
SQL-style **three-valued logic (3VL)**: every predicate can evaluate to `true`,
`false`, or `null`.

#### Null Propagation

Null propagates through arithmetic, comparisons, and every value function —
the rule is **null in → null out**:

```
null + x       = null
null * x       = null
null > x       = null     // not false — the result is unknown
null = null    = null     // equality with null is never true
abs(null)      = null     // scalar functions propagate
is_nan(null)   = null     // NaN is a property of a present value
`px=${null}`   = null     // string interpolation propagates too
```

The only functions that *consume* null — because handling null is their
purpose — are `is null` / `is not null`, `coalesce`, `fill_null`, and
`null_if_nan` / `null_if_not_finite`.

A `filter` clause keeps only rows where the predicate evaluates to `true`.
Rows where the predicate is `null` are **silently dropped** (not an error).

#### IS NULL / IS NOT NULL

The special predicates `is null` and `is not null` test the validity bitmap
directly and always return a valid `Bool` — never null:

```
expr is null        // true iff expr's validity bitmap is false
expr is not null    // true iff expr's validity bitmap is true
```

These are the only predicates that can reliably detect null values:

```
enriched[filter { dept_name is null }]      // rows with no matched department
enriched[filter { dept_name is not null }]  // rows with a known department
```

#### 3VL Boolean Logic

Boolean operators follow SQL 3VL rules, where null means "unknown":

| Expression            | Result  |
|-----------------------|---------|
| `true  OR  null`      | `true`  |
| `false OR  null`      | `null`  |
| `true  AND null`      | `null`  |
| `false AND null`      | `false` |
| `NOT null`            | `null`  |

Known-true wins in OR; known-false wins in AND.

#### Null Sources

Nulls arise from:
- **Left join** — unmatched right-side columns for a row with no join partner
- **`dcast`** — missing pivot combinations are filled with null
- **`melt`** — a null measure value in the input produces a null `value` cell
- **Aggregate functions** — every value-bearing aggregate returns null for a
  group with no valid observations (`mean`, `min`, `first`, `last`, …, plus
  `std` on fewer than 2 non-null values); `count` and `sum` never do

#### Aggregate Functions and Null

Aggregate functions skip null rows by default:

```
sum(col)    // sums only non-null values; 0 (not null) for a group with none
count()     // counts all rows regardless of null
count(col)  // counts only the non-null values of col; 0 (not null) if there are none
count_distinct(col)  // counts the distinct non-null values of col; 0 (not null) if there are none
mean(col)   // averages only non-null values
median(col) // ignores null rows; NaN ranks above every number
min(col)    // ignores null rows; skips NaN unless every value is NaN (Float64)
max(col)    // as min
sql_min(col) // min with NaN ranked above every number, as in SQL: the same result as min
sql_max(col) // max with NaN ranked above every number, as in SQL: NaN if any value is NaN
first(col)  // first non-null value; null for an all-null group
last(col)   // last non-null value; null for an all-null group
first_null(col) // value of the first row, including null; null for empty input
last_null(col)  // value of the last row, including null; null for empty input
std(col)    // ignores null rows; returns null if fewer than 2 non-null values
ewma(col, alpha)  // ignores null rows; returns null for an empty group
cov(x, y)   // only rows where both x and y are non-null; null if fewer than 2 such rows
corr(x, y)  // as cov, and null when either column is constant over those rows
corr_or_nan(x, y)  // as corr, but NaN where corr is undefined; null only without a complete pair
join_text(col, separator)  // joins the non-null texts; null for an all-null group
```

Over a `Decimal(p, s)` column, `sum` is `Decimal(38, s)` (exact, and an error
past 38 digits); `min`, `max`, `sql_min`, `sql_max`, `first`, `last`, `first_null` and `last_null` keep the column's type;
`mean` divides the exact sum in decimal (without capping the quotient's scale at 38) and only then
converts to `Float64`, so `mean` of `0.10, 0.20, 0.30` is exactly `0.2`; `count` and
`count_distinct` are `Int64`. The statistical aggregates (`median`, `std`,
`quantile`, `ewma`, `skew`, `kurtosis`, `cov`, `corr`, `corr_or_nan`) are not defined for `Decimal` — convert
explicitly with `Float64(x)`, which states the rounding rather than hiding it.

A null aggregate result behaves like any other null downstream: it broadcasts
as null in an `update ... by` field (including compound expressions such as
`max(x) / count()`), and extracting it with `scalar()` yields a **null scalar**
(Section 6.7, Section 12.2).

IEEE floating-point `NaN`, `+Inf`, and `-Inf` values are **not** null. They are
stored as ordinary `Float64` payloads and are therefore not skipped
automatically by aggregate functions, with one exception: `min` and `max` skip
`NaN` unless every present value in the group is `NaN`, which is Polars' rule.
`sql_min` and `sql_max` rank `NaN` above every number, as DuckDB and PostgreSQL
do, so `sql_max` is `NaN` when any value is and `sql_min` agrees with `min`.
`corr` follows SQL's `CORR` and is null wherever the correlation is undefined;
`corr_or_nan` follows Polars and NumPy and is `NaN` there instead (one complete
pair, a constant side, or a `NaN` input), keeping null for a group without any
complete pair.

#### Null Keys

A null in a key column is its own value, never the zero its cell physically
holds:

- **`by` and `distinct`**: nulls are equal to each other and different from
  every present value. They form one null group and one null distinct row.
  With a composite key, `{0, null}`, `{null, 0}` and `{0, 0}` are three
  different keys. The same rule applies to `update ... by`, `head`/`tail ... by`
  and `dcast` row keys.
- **NaN in a Float64 key**: every NaN is one value for `by`, `distinct`,
  `count_distinct`, and `dcast` row keys, whatever its payload or sign, and
  `-0.0` and `0.0` are one value. This matches Polars, DuckDB and PostgreSQL.
  NaN is not null: a NaN group and a null group are different. Joins
  compare keys with IEEE `==`, so a NaN join key matches nothing.
- **`order`**: nulls sort last under both `asc` and `desc`. Their position does
  not flip with the direction. `asc_nulls_first` and `desc_nulls_first` put them
  first instead, under either direction (Polars' default). This holds for
  `order` and `order ..., head`/`tail`; `rank` places nulls with `na_option`.
- **NaN in a Float64 sort key**: every NaN, whatever its payload or sign, ties
  with every other NaN and sorts above `+inf`, so it comes last under `asc` and
  first under `desc`; nulls still come after it. `-0.0` ties with `0.0`. This holds
  for `order`, `order ..., head`/`tail` and `rank`, and matches Polars, DuckDB
  and PostgreSQL. The `median` and `quantile` aggregates rank NaN the same way
  (a selected position among the NaNs is NaN), as Polars and DuckDB do.
- **Joins**: a null key matches nothing, not even another null, unless the
  join says `nulls equal` (Section 5.6).

Grouping and joining disagree on purpose. SQL makes the same split, and so do
Polars and pandas by default.

#### Null-Fill Functions

Three built-in functions replace or propagate null values within a column.
They are valid in both `select` and `update` blocks and require no `window`
clause.

| Function                 | Description                                                        |
|--------------------------|--------------------------------------------------------------------|
| `fill_null(col, value)`  | Replace every null cell with the constant `value`                 |
| `fill_forward(col)`      | LOCF — carry the last valid value forward; leading nulls stay null |
| `fill_backward(col)`     | NOCB — carry the next valid value backward; trailing nulls stay null |

All three functions accept any column type and return the same type as `col`.
`fill_forward` and `fill_backward` read neighbouring rows; their argument may
be any row expression, evaluated first: `fill_forward(px * fx)`.

**`fill_null(col, value)`** — constant fill:

```
// Replace null prices with 0
df[update { price = fill_null(price, 0) }]

// Replace null labels with "unknown"
df[update { label = fill_null(label, "unknown") }]
```

`value` may be any expression of the column's type (an `Int64` fill value
widens for a `Float64` column). After filling, the result column has no
validity bitmap (all rows are valid).

The fill functions, the NaN cleaners below, and `coalesce` (Section 12.6) are
ordinary row-wise functions: they compose inside larger expressions —
`fill_null(price, 0) * qty`, `abs(null_if_nan(px))` — and inside guarded
`where ... update` blocks.

**`fill_forward(col)`** — last observation carried forward (LOCF):

```
// Carry the previous valid price into any null gaps
df[update { price = fill_forward(price) }]
```

Fills each null cell with the most recent preceding valid value. Leading nulls
(rows before the first valid value) cannot be filled and remain null.

**`fill_backward(col)`** — next observation carried backward (NOCB):

```
// Fill null prices from the next available price
df[update { price = fill_backward(price) }]
```

Fills each null cell with the nearest following valid value. Trailing nulls
(rows after the last valid value) cannot be filled and remain null.

**Combining fill strategies:**

Chain operations using multiple `update` blocks to combine strategies:

```
// Fill forward first, then replace any remaining leading nulls with 0
df[update { price = fill_forward(price) }]
  [update { price = fill_null(price, 0) }]
```

#### NaN / Infinity Cleanup

Floating-point cleanup uses a separate set of `Float64`-only built-ins:

| Function | Description |
|----------|-------------|
| `is_nan(x)` | Returns a `Bool` column: `true` where a valid cell stores `NaN`, `false` for other valid cells; a null cell stays null (null in → null out — "NaN or missing?" is `is_nan(x) \|\| x is null`) |
| `null_if_nan(x)` | Preserves finite values and turns `NaN` cells into null; existing nulls stay null |
| `null_if_not_finite(x)` | Preserves finite values and turns `NaN`, `+Inf`, and `-Inf` cells into null; existing nulls stay null |

The argument may be any `Float64` expression, not just a bare column.

Typical workflow:

```
let clean = quotes[update {
    px_bad   = is_nan(px),
    px_clean = null_if_not_finite(px)
}];

clean[select { avg_px = mean(px_clean), sum_px = sum(px_clean) }, by symbol];
```

For grouped aggregates, any scalar expression can be used directly as the
aggregate input. Ibex lowers that expression to a hidden pre-aggregate column:

```
quotes[select { avg_notional = mean(price * volume) }, by symbol];
quotes[select { avg_px = mean(null_if_nan(px)) }, by symbol];
```

#### Column Storage

Null is represented as a validity bit in an Arrow-compatible bitmap, not as a
sentinel value in the data buffer. The stored value in a null cell is
unspecified and must not be read directly. This design avoids ambiguity between
the value zero / empty string and "no value".

### 3.6 Schema Ascription (`as`)

A table expression may be ascribed a schema with the postfix `as` operator:

```
<table_expr> as DataFrame<{ field: Type, ... }>
<table_expr> as { field: Type, ... }              (* shorthand for the above *)
```

The ascribed type must be a `DataFrame` or `TimeFrame` type. As a shorthand, a
bare schema after `as` — `expr as { ... }` — is sugar for
`expr as DataFrame<{ ... }>` (the wildcard `*` is accepted too). Use the
explicit `TimeFrame<{ ... }>` form to ascribe a TimeFrame. The ascription is a
**runtime-checked** minimum-required-columns contract that **narrows** its
input: every listed column must be present with a matching type, additional
columns are allowed in the input, and the result carries exactly the listed
columns, in the input's order. A missing or wrong-type column is an error. The
trailing `*` has no additional effect for an ascription: extras are always
permitted in the input and never kept. An ascription with no fields
(`as DataFrame`) asserts and narrows nothing.

```
let trades = csv::read("trades.csv") as DataFrame<{ date: Date, px: Float64 }>;
```

**Nullability.** A field type may end in `?` (`px: Float64?`): the column may
hold nulls. A field written **without** `?` asserts that the column holds no
null, and the assertion is checked: a null in such a column is an error that
names the column and the first row (`schema ascription: column 'px' is declared
non-null but row 17 is null`), the same as a missing or wrong-type column. A
source whose metadata already counts no nulls in the column (a Parquet footer's
`null_count`) settles the check without reading the data, and an input that is
already proved null-free needs no check. What the check buys is a proof: a
column declared without `?` is never null for everything downstream, so a call
over it that would otherwise need `default =` does not (Section 7.1). Write `?`
for a column that really can be null, and for one you do not want checked.

```
let trades = csv::read("trades.csv") as DataFrame<{ date: Date, px: Float64? }>;
trades[select { hi = max(px, default = null) }, by date];   // px may be null
```

The same applies wherever a table type is declared: a typed `let`, a function's
parameter and return types, and a reader's declared return schema. Of these a
reader's declaration is checked like an ascription: its columns are checked
against the data at the call unless the source's metadata settles it.

The purpose is to recover a statically known schema at a boundary where it would
otherwise be unknown. Sources such as `csv::read` produce a `DataFrame` with an
implementation-inferred (statically unknown) schema; ascribing a schema lets the
compiler treat the result as a known schema from that point onward, so
downstream column references can be checked statically. Only the named columns
are part of that static schema, and only they are kept: a column the type
system could not let you name is not printed, joined or written either. It is
also the way to
re-establish a known schema after a data-dependent operator (e.g. `dcast`).

A typed `let` (`let t: DataFrame<{ ... }> = expr;`, Section 3.4) and a function's
declared return type (`-> DataFrame<{ ... }>`, Section 10.3) mean exactly this
ascription. `DataFrame<Schema>` function **parameters** check the same contract
but keep the caller's extra columns (Section 10.3): the caller can still name
them.

When the input's schema is **statically known and closed** (for example a
`Table { ... }` literal, or any pipeline built on one or on another
ascription), an ascription the input provably cannot satisfy — a missing
required column or a column with a provably different type — is reported as a
**compile-time (lowering) error**. When
the input schema is statically unknown (e.g. an I/O source) or open, the check is
deferred to the runtime validation described above.

Declared **reader return schemas** remain exact/open schema declarations: an
`extern fn read_typed(path: String) -> DataFrame<{ ... }>` declaration is taken
as the reader's exact output schema (add `*` if the reader may yield more
columns), so a call like `read_typed(...)[select { typo }]` is checked
statically against the declared columns. Like an ascription, the declaration
also **narrows** the call's result to the listed columns, `*` or not: a column
the reader yields beyond its declaration cannot be named, so it is not kept.
The declaration's column names and types are trusted rather than checked
against the data; its nullability is not: a column declared without `?` is
checked for nulls, as in an ascription.

The runtime check and the narrowing are enforced on every execution path: the
REPL statement by statement, the whole-script planner, and generated C++ (the
`ibex_compile` path emits a validating, narrowing `ibex::ops::ascribe` call).

### 3.7 Built-in Enums

Some function parameters take one of a fixed set of named choices rather than a
value. Ibex defines these as **built-in enums**; scripts cannot declare their
own. Each has a PascalCase type name and PascalCase members:

| Enum        | Members                                   | Used by                    |
|-------------|-------------------------------------------|----------------------------|
| `RoundMode` | `Nearest`, `Bankers`, `Floor`, `Ceil`, `Trunc` | `round(x, mode)` (Section 12.6) |

A member is written **qualified**, `RoundMode::Nearest`, or **bare**,
`Nearest`, wherever a parameter of that enum type is expected:

```
round(price, RoundMode::Bankers)
round(price, Bankers)            // same: the parameter's type says which enum
```

**Resolution of a bare member.** In an argument whose parameter has enum type
`E`, a bare identifier is looked up among `E`'s members, and among columns and
`let` bindings *of type `E`*. A name found in exactly one place resolves there;
a name found in both is an ambiguity error that asks for the qualified form.
Columns and bindings of other types are not candidates: a `Float64` column
named `Nearest` cannot be passed where a `RoundMode` is expected, so in that
position `Nearest` is the member. No column or binding can hold an enum value
today, so a bare member never actually competes with one.

An enum-typed parameter accepts only a member, bare or qualified: a string, a
number, a `^name`, or any other expression is a compile-time error, as is an
unknown member (`round(x, nearest)` suggests `Nearest`). A qualified member is
an error anywhere other than an argument of its enum type, and
`RoundMode::Bogus` is a parse error.

Enum values are not first-class: they cannot be stored in a column, bound with
`let`, or returned from a function.

---

## 4. Formal Grammar

```ebnf
(* ================================================================ *)
(* Ibex Formal Grammar — EBNF                                      *)
(* Operator precedence is resolved by a Pratt parser (Section 2.5). *)
(* This grammar defines surface forms only.                         *)
(* ================================================================ *)

(* --- Programs --- *)

program         = { statement } ;

statement       = let_stmt
                | assign_stmt
                | fn_decl
                | extern_decl
                | namespace_decl
                | using_decl
                | import_decl
                | expr_stmt ;

(* Section 11.7. "namespace" and "using" are contextual: keywords only at the
   start of a statement and followed by a name. *)
qualified_name  = IDENT { "::" IDENT } ;
namespace_decl  = "namespace" qualified_name "{"
                  { fn_decl | extern_decl | namespace_decl } "}" ;
using_decl      = "using" qualified_name ";" ;
import_decl     = "import" ( STRING_LIT | IDENT ) ";" ;

let_stmt        = "let" [ "mut" ] IDENT [ ":" type ] "=" expr ";" ;
assign_stmt     = IDENT "=" expr ";" ;
extern_decl     = "extern" "fn" qualified_name "(" [ param_list ] ")"
                  "->" type [ effect_decl ] "from" STRING_LIT ";"
                | "extern" "type" qualified_name "from" STRING_LIT ";" ;
fn_decl         = "fn" qualified_name "(" [ param_list ] ")" "->" type
                  [ effect_decl ]
                  "{" { fn_stmt } "}" ;
expr_stmt       = expr ";" ;

fn_stmt         = let_stmt
                | expr_stmt ;

(* --- Types --- *)

type            = scalar_type
                | type_ctor [ "<" type_arg ">" ]
                | [ "::" ] qualified_name ;  (* resource type (Section 11.5): fn
                                                and extern fn signatures only *)

scalar_type     = "Int" | "Int32" | "Int64" | "Float32" | "Float64"
                | "Bool"  | "String" | "Date" | "Timestamp"
                | "Decimal" "(" INT_LIT "," INT_LIT ")" ;

type_ctor       = "Series" | "DataFrame" | "TimeFrame" ;

type_arg        = scalar_type
                | schema_type ;

schema_type     = "{" [ "*" | schema_field { "," schema_field } [ "," [ "*" ] ] ] "}" ;
schema_field    = col_name ":" scalar_type [ "?" ] ;
table_type      = ( "DataFrame" | "TimeFrame" ) [ "<" schema_type ">" ] ;

(* --- Expressions --- *)

expr            = primary
                | unary_op expr
                | expr binary_op expr
                | expr "[" clause_list "]"
                | expr "as" ( table_type | schema_type )
                | expr "is" [ "not" ] "null"
                | expr pair_join expr "on" join_keys join_options [ join_take ]
                | expr membership_join expr "on" join_keys join_options
                | expr time_join expr "on" join_keys [ "strict" ] [ "ties" "all" ] join_options [ join_take ]
                | expr "cross" "join" expr [ join_suffix ]
                | expr ( pair_join | membership_join ) expr "on" expr [ join_suffix ] ;

pair_join       = [ "left" | "right" | "outer" ] "join" ;
membership_join = ( "semi" | "anti" ) "join" ;
time_join       = [ "forward" ] "asof" "join" | "nearest" "join" ;
join_options    = [ join_suffix ] [ join_nulls ] [ join_expect ] ;

(* Collision renaming — Section 5.6. Both suffixes are always named; an empty
   string leaves that side alone, and two empty strings are rejected. *)
join_suffix     = "suffix" "{" STRING_LIT "," STRING_LIT [ "," ] "}" ;

(* Null key matching — Section 5.6. Governs equijoin keys, so it is available
   only on the `on join_keys` forms; on a cross join or a pure predicate join
   it is an error rather than a clause that does nothing. `nulls`, `equal` and
   `never` are matched in this position only and are not reserved words. *)
join_nulls      = "nulls" ( "equal" | "never" ) ;

(* Declared cardinality — Section 5.6. The left term is how many LEFT rows may
   match one right row, the right term how many RIGHT rows may match one left
   row. Section 5.6 defines which matches are counted.
   `expect`, `n` and the sides are matched in this position only and are not
   reserved words. *)
join_expect     = "expect" multiplicity ":" multiplicity ;
multiplicity    = "1" | "n" ;

(* Match selection — Section 5.6. Keeps one of a left row's matches. `first`
   and `last` read the right value's own ordering claim and are an error when
   it carries none; `any` needs no order. Matched in this position only and not
   reserved. *)
join_take       = "take" ( "first" | "last" | "any" ) ;

primary         = IDENT [ "(" [ arg_list ] ")" ]
                | [ "::" ] qualified_name "(" [ arg_list ] ")"  (* Section 11.7 *)
                | IDENT "::" IDENT                 (* enum member, Section 3.7 *)
                | "Table" "{" [ table_col_def { "," table_col_def } [ "," ] ] "}"
                | QUOTED_IDENT
                | stream_expr
                | case_expr
                | panic_expr                     (* Section 2.7 *)
                | "^" IDENT                      (* scope escape *)
                | outer_capture
                | join_side_ref
                | literal
                | array_lit
                | "{" expr "}"
                | "(" expr ")" ;

(* Correlated scalar subquery — Section 5.7. The subquery is the one-argument
   form of `scalar`; the two-argument `scalar(table, column)` is the one-row
   value extractor of Section 12. `outer` is a hard keyword, so the capture
   form is the only way a call named `outer` can exist. *)

scalar_subquery = "scalar" "(" expr ")" ;

(* Existence subquery — Section 5.8. An ordinary call by name, yielding Bool;
   valid anywhere inside a `filter` predicate. *)

exists_subquery = "exists" "(" expr ")" ;

outer_capture   = "outer" "(" IDENT ")" ;

(* Side-qualified column reference — Section 5.6. Valid only inside a join
   predicate. `left` and `right` are hard keywords (the `left join` / `right
   join` operators), so this call form is the only way a call named `left` or
   `right` can exist. *)

join_side_ref   = ( "left" | "right" ) "(" IDENT ")" ;

table_col_def   = IDENT "=" expr ;

array_lit       = "[" [ expr { "," expr } [ "," ] ] "]" ;

case_expr       = "case" [ expr ] "{" [ case_match { "," case_match } "," ]
                  "else" "=>" expr [ "," ] "}" ;
case_match      = expr "=>" expr ;

panic_expr      = "panic" "(" STRING_LIT ")"      (* Section 2.7 *)
                | "panic" ;   (* only as `default = panic`, Section 7.1 *)

arg_list        = arg { "," arg } [ "," ] ;

arg             = expr
                | ( IDENT | "by" ) "=" expr ;    (* named argument *)

stream_expr     = "Stream" "{" stream_field { "," stream_field } [ "," ] "}" ;
stream_field    = ( "source" | "sink" ) "=" expr
                | "transform" "=" "[" clause_list "]" ;

(* --- Block Clauses --- *)

clause_list     = clause { "," clause } [ "," ] ;

clause          = filter_clause
                | select_clause
                | implicit_select_clause
                | distinct_clause
                | update_clause
                | rename_clause
                | map_clause
                | order_clause
                | index_clause
                | head_clause
                | tail_clause
                | by_clause
                | window_clause
                | resample_clause
                | melt_clause
                | dcast_clause
                | cov_clause
                | corr_clause
                | transpose_clause
                | model_clause ;

filter_clause   = "filter" expr ;

select_clause   = "select" field_or_list ;

implicit_select_clause = field_or_list ;

distinct_clause = "distinct" plain_fields ;
rename_clause   = "rename" plain_fields ;
map_clause      = "map" "{" assignment { "," assignment } [ "," ] "}" ;

guard           = "where" expr ;   (* row guard: scopes the update to matching rows *)

order_clause    = "order"
                | "order" order_keys ;

index_clause    = "index" order_keys [ "," "time" col_name ] ;
                                         (* contextual words; at least one key *)

head_clause     = "head" expr ;
tail_clause     = "tail" expr ;

order_keys      = order_key
                | "{" [ order_key { "," order_key } [ "," ] ] "}" ;

order_key       = col_name [ "asc" | "desc" | "asc_nulls_first" | "desc_nulls_first" ] ;

by_clause       = "by" col_name
                | "by" "{" field { "," field } [ "," ] "}" ;

window_clause   = "window" ( DURATION_LIT [ "aligned" ] | INT_LIT ( "rows" | "row" ) ) ;
resample_clause = "resample" DURATION_LIT [ "aligned" ] ;

melt_clause     = "melt" plain_fields ;

dcast_clause    = "dcast" col_name ;

cov_clause      = "cov" ;

corr_clause     = "corr" ;

transpose_clause = "transpose" ;

model_clause    = "model" "{" formula { "," model_param } [ "," ] "}" ;

formula         = [ col_name ] "~" formula_rhs ;

formula_rhs     = formula_terms ;

formula_terms   = formula_atom { "+" formula_atom }
                | formula_atom { "+" formula_atom } "-" "1" ;

formula_atom    = formula_term
                | formula_term { "*" formula_term } ;

formula_term    = IDENT { ":" IDENT }
                | "." ;

model_param     = IDENT "=" expr ;

field_or_list   = field | "{" [ field_list ] "}" ;
plain_fields    = field | "{" field { "," field } [ "," ] "}" ;
field_list      = field_item { "," field_item } [ "," ] ;

field_item      = field | tuple_field | map_field ;
field           = assignment | col_name ;
assignment      = col_name "=" expr ;
map_field       = "map" map_binding { "," map_binding } [ guard ] "=>" assignment ;
map_binding     = ( IDENT | "(" IDENT "," IDENT [ "," ] ")" ) "in" IDENT ;

tuple_field     = "(" col_name { "," col_name } [ "," ] ")" "=" expr ;

col_name        = IDENT | QUOTED_IDENT ;

update_clause   = [ guard ] "update" field_or_list
                | [ guard ] "update" "=" expr ;      (* merge-all form *)

join_keys       = IDENT
                | "{" join_key { "," join_key } [ "," ] "}" ;

join_key        = IDENT [ "=" IDENT ] ;

(* A mapped brace-list entry `left_key = right_key` pairs differently named
   columns from the left and right inputs. Unmapped identifiers use the same
   name on both sides. When `on` is followed by a brace-list, its entries are
   equijoin keys.
   When `on` is followed by a bare identifier, that identifier is an equijoin key.
   When `on` is followed by any other expression (comparison, logical, arithmetic),
   the expression is a non-equijoin predicate (theta join). *)

(* --- Parameters --- *)

param_list      = param { "," param } [ "," ] ;
param           = [ param_effect ] IDENT ":" type [ "=" expr ] ;
                (* In an `extern fn` the name may also be "by". *)
param_effect    = "const" | "mutable" | "consume" ;

effect_decl     = "effects" "{" [ effect_spec { "," effect_spec } [ "," ] ] "}" ;

effect_spec     = "io_read" [ "(" STRING_LIT ")" ]
                | "io_write" [ "(" STRING_LIT ")" ]
                | "nondet"
                | "state"
                | "blocking"
                | "may_fail" ;

(* --- Operators --- *)

unary_op        = "-" | "!" ;

(* Note: "^" IDENT is a scope-escape primary, not a unary_op.          *)
(* It is restricted to bare identifiers and does not compose with       *)
(* arbitrary expressions. See Section 6.2.                              *)

binary_op       = "+" | "-" | "*" | "/" | "%"
                | "==" | "!=" | "<" | "<=" | ">" | ">="
                | "&&" | "||" ;

(* --- Literals --- *)

literal         = INT_LIT | FLOAT_LIT | STRING_LIT
                | BOOL_LIT | DURATION_LIT | "NULL" ;
```

An optional trailing comma is shown as `[ "," ]` where the production
allows one.

### 4.1 Disambiguation Rules

The grammar above is intentionally flat for readability. The following rules
resolve all ambiguities in a recursive-descent or Pratt parser:

1. **Statement start.** If the first token is `let`, parse `let_stmt`. If it
   is `extern`, parse `extern_decl`. Otherwise, tentatively parse `expr`. If
   the expression is a bare `IDENT` followed by `=` (not `==`), reinterpret
   as `assign_stmt`.

2. **Call vs. identifier.** After parsing `IDENT` as a primary, if the next
   token is `(`, consume it and parse `arg_list`. Otherwise the primary is a
   bare identifier.

3. **Braces.** A brace group in expression position groups one expression.
   After `as`, braces introduce a schema. In clause positions, braces can
   introduce a field list, including an implicit projection.

4. **`by` clause form.** After `by`, if the next token is `{`, parse a field
   list. Otherwise, parse a single column name.

5. **Block vs. other postfix.** `[` after an expression always begins a
   clause list. There is no array indexing in Ibex.

6. **Scope escape.** `^` followed by `IDENT` is a scope-escape primary
   (Section 6.2). `^` cannot appear before a non-identifier token; `^(expr)`
   and `^42` are parse errors.
7. **Join precedence.** Join forms parse after all binary operators and bind
   left: `a join b on k join c on k` parses as `(a join b on k) join c on k`.

8. **Named arguments.** Within a call's argument list, `IDENT "=" expr` is a
   named argument. The `IDENT` must be immediately followed by a single `=`
   (not `==`). Named arguments may be mixed with positional arguments, but all
   positional arguments must precede named arguments.

9. **Default parameters.** Function and extern parameter lists may attach a
   default expression to trailing parameters only. A required parameter may not
   follow a defaulted one.

---

## 5. DataFrame Block Syntax

### 5.1 General Form

A **block expression** applies relational operations to a DataFrame or
TimeFrame value:

```
<expr> "[" <clause>, ... "]"
```

The expression before `[` must evaluate to a `DataFrame<S>` or
`TimeFrame<S>`. The result is a new DataFrame or TimeFrame whose schema is
determined by the clauses.

Block expressions may be chained:

```
df[filter price > 100.0][select { symbol, price }]
```

Each block consumes the preceding block's result, including its schema and
row order. This example is equivalent to
`df[filter price > 100.0, select { symbol, price }]`. Merging blocks preserves
behavior only when the combined clauses are legal and their canonical order
preserves the original operations' semantics. For example, `df[head 1][filter p]`
tests the first row, while `df[head 1, filter p]` takes the first matching row.

### 5.2 Clause Constraints

Within a single block:

| Rule | Constraint |
|------|-----------|
| C1 | At most **one** `filter` clause. |
| C2 | At most **one** `select` clause. |
| C3 | At most **one** `distinct` clause. |
| C4 | At most **one** `update` clause. |
| C5 | `select`, `distinct`, and `update` are **mutually exclusive**. |
| C5b | A `where <predicate>` row guard may prefix only an `update` clause (Section 5.3). The predicate must be `Bool`. Unlike `filter`, it does not change cardinality — non-matching rows are retained unchanged. |
| C6 | At most **one** `order` or `index` clause. |
| C7 | At most **one** `head` clause and at most **one** `tail` clause. |
| C8 | `head` and `tail` are **mutually exclusive**. |
| C9 | At most **one** `by` clause. |
| C10 | At most **one** `window` clause. |
| C11 | `by` requires `select`, `update`, `head`, `tail`, `resample`, or `dcast`. |
| C12 | `window` with a duration requires the operand to be a `TimeFrame`. `window N rows` does not. |
| C13 | At most **one** `rename` clause. |
| C14 | `rename` is mutually compatible with `filter`, `select`, `update`, `distinct`, `order`, `head`, `tail`, and `by`. |
| C15 | At most **one** `melt` clause. |
| C16 | At most **one** `dcast` clause. |
| C17 | `melt` and `dcast` are **mutually exclusive**. |
| C18 | `melt` and `dcast` are mutually exclusive with `distinct`, `update`, `rename`, `window`, and `resample`. `melt` is also mutually exclusive with `by`. |
| C19 | `melt` may combine with `select` (to specify measure columns). |
| C20 | `dcast` requires `select` (to specify the value column) and `by` (to specify row keys). |
| C21 | At most **one** of `cov`, `corr`, `transpose` per block. |
| C22 | `cov`, `corr`, and `transpose` are mutually exclusive with each other and with `select`, `update`, `by`, `distinct`, `rename`, `melt`, `dcast`, `window`, and `resample`. |
| C23 | `cov` and `corr` silently drop non-numeric columns; at least one numeric column must remain. |
| C24 | `transpose` requires all data columns to share the same type (error on mixed types). |
| C25 | At most **one** `map { }` clause, and it must be the **only** clause of the block. |

Violation of any constraint is a **compile-time error**.

### 5.3 Clause Semantics

**`filter <expr>`**

The expression must have type `Bool` after column resolution (Section 6). Rows
for which the expression evaluates to `false` are excluded. The output schema
is identical to the input schema.

```
trades[filter price > 100.0 && volume > 0]
```

Pure row-preserving functions may appear inside `filter` predicates. For
example, positional shifts can be used directly without first materializing
temporary columns:

```
logs[filter num == lag(num, 1) && num == lag(num, 2)]
```

Aggregate expressions that collapse cardinality are not valid in plain
`filter` predicates.

**`select { field, ... }`**

Produces a new DataFrame containing only the listed fields. Each field is
either a **pass-through** (bare identifier naming an input column) or a
**computed field** (`name = expr`).

```
trades[select { symbol, notional = price * volume }]
```

If a block clause starts directly with a field or field list, Ibex treats it
as `select` shorthand:

```
trades[price]             // equivalent to trades[select price]
trades[{ symbol, price }] // equivalent to trades[select { symbol, price }]
```

Every computed field must be named. Bare non-identifier expressions are a
compile-time error:

```
trades[select { price * 2 }]    // ERROR: computed field must be named
trades[select { doubled = price * 2 }]  // OK
```

A computed field that only names a column, `new = old`, renames it. When `old`
is the time index of a `TimeFrame`, `new` becomes the time index of the result,
as with the `rename` clause. The index is lost if the same `select` copies it
more than once without also keeping it under its own name:

```
ticks[select { time = ts, price }]        // TimeFrame indexed by `time`
ticks[select { ts, time = ts }]           // TimeFrame indexed by `ts`
ticks[select { open = ts, close = ts }]   // DataFrame
```

The same holds for `distinct { time = ts }`.

**Compile-time `map` field generation**

Inside braced `select` and `update` blocks, a `map` item expands to one or
more ordinary named fields at compile time:

```
let measures = ["price", "fee"];

trades[select {
    symbol,
    map m in measures => `avg_${m}` = mean(get(m))
}, by symbol];
```

This is equivalent to:

```
trades[select {
    symbol,
    avg_price = mean(price),
    avg_fee = mean(fee)
}, by symbol];
```

Rules:

- `map` is only valid inside braced `select { ... }` and `update { ... }`
  field lists.
- Each `map` item expands to one or more named fields; the body must have the
  form ``alias_template = expr``.
- The source after `in` must be an earlier `let` binding whose RHS is a string
  array literal (for example `let cols = ["a", "b"];`) or a
  `columns(table_expr)` call whose output names are statically known at lower
  time.
- Bindings may be unindexed (`c in cols`) or indexed (`(i, c) in cols`).
- Multiple bindings form a Cartesian product.
- An optional `where` clause filters expansions using compile-time binding
  variables.
- Backtick aliases may interpolate compile-time variables with `${name}`.
- `get(name)` is only special inside a `map` body; it resolves a compile-time
  string variable to an input column reference.

Example:

```
let price_cols = ["ask_price", "bid_price", "wap"];

book[update {
    map (i, a) in price_cols, (j, b) in price_cols
        where i > j
        => `${a}_${b}_imb` = (get(a) - get(b)) / (get(a) + get(b))
}];
```

**`columns(table_expr)`**

`columns(table_expr)` returns a one-column `DataFrame` whose single column is
named `name` and whose rows list the output column names of `table_expr` in
schema order:

```
columns(trades)
```

For example, if `trades` has columns `symbol`, `price`, and `qty`, the result is
equivalent to:

```
Table { name = ["symbol", "price", "qty"] }
```

`columns(...)` is a normal table expression, so it can be filtered, selected,
and bound with `let`. When used in an earlier `let` binding whose output names
are statically known, it can also feed compile-time `map` expansion:

```
let cols = columns(Table { ask = [1.0], bid = [2.0] });

quotes[update {
    map c in cols => `copy_${c}` = get(c)
}];
```

**Tuple-LHS assignment in `select`**

When the RHS of an assignment evaluates to a multi-column DataFrame, the
result can be destructured into multiple named columns using a parenthesised
tuple on the left-hand side:

```
trades[select { (x, y) = compute_xy() }]
```

The RHS must return exactly as many columns as there are names in the tuple.
Each name is bound to the corresponding column by position.

The output schema contains exactly the fields listed (including all tuple
names), in the order listed.

**`distinct { field, ... }`**

`distinct` projects the listed fields (same rules as `select`), then removes
duplicate rows. Two rows are considered equal if all projected field values
are equal. The output schema contains exactly the fields listed, in the order
listed.

**`update { field, ... }`**

Adds or replaces columns in the DataFrame while retaining all existing columns.
Every field in `update` must be a computed field (`name = expr`). Bare
identifiers are a compile-time error (they would be no-ops).

```
trades[update { log_price = log(price) }]
```

If `name` matches an existing column, it is replaced. If `name` is new, it is
appended. The output schema is the input schema with the specified
modifications.

Fields are evaluated in order, each over the columns as the fields before it
left them: in `update { y = x * 2, z = y + 1 }` the field `z` reads the `y` the
first field adds, and in `update { x = Float64(x) / 2, w = x + 1 }` the field
`w` reads the new, `Float64` `x`. This holds with `by` and `window` too. A
guarded update (`where … update`, below) is the exception: its fields all read
the rows as they arrived.

`update` supports the same compile-time `map` form as `select`:

```
let cols = ["bid", "ask"];

quotes[update {
    map c in cols => `abs_${c}` = abs(get(c))
}];
```

`update` also supports ranking expressions that depend on row order within the
current table or current group:

```
scores[update { dense_rank = rank(score, method = dense, ascending = false) }]
scores[update { tie_break = rank(order { score desc, ts asc }, method = first) }]
scores[update { dept_rank = rank(score, method = dense, ascending = false) }, by department]
```

`rank(...)` is not row-local: it observes the full table (or full group when
combined with `by`) before assigning output values.

**Tuple-LHS assignment in `update`**

When an expression returns a multi-column DataFrame, multiple new columns can
be added in a single assignment using a tuple on the left-hand side:

```
trades[update { (delta, gamma) = compute_greeks() }]
```

The RHS must return exactly as many columns as there are names in the tuple,
and one row per row of the table. Each name is bound to the corresponding
column by position, and each source row to the row in the same position; a
source with another column or row count is an error. Mixed regular and
tuple fields are allowed in the same block:

```
trades[update { log_price = log(price), (delta, gamma) = compute_greeks() }]
```

**Guarded `update` — `where <predicate> update { ... }`**

A `where <predicate>` prefix scopes an `update` to a subset of rows. Rows for
which the predicate is `true` receive the field assignments; every other row —
including rows where the predicate is `false` or `null` — keeps its existing
value in every column. Cardinality is unchanged: no rows are dropped.

```
trades[where symbol == "AAPL" update { price = price * 1.1, tier = "A" }]
```

The predicate must have type `Bool` after column resolution (Section 6) — the
same rule as a `filter` predicate. It is stated **once** and applies to every
assignment in the block, which is what makes a multi-column subset update
concise (the condition and the "keep the rest" behaviour are not repeated per
field).

**`where` keeps rows; `filter` drops them.** This is the essential contrast and
the reason `where … update` is not just `filter, update`:

| Form | Non-matching rows |
|------|-------------------|
| `t[filter C, update { ... }]` | **dropped**, then the survivors are updated |
| `t[where C update { ... }]`   | **retained unchanged**; only matching rows are updated |

Reach for `where … update` to modify a subset in place; reach for `filter` only
when you actually want to discard the rest.

**Semantics.** For every assigned column the result is: matching rows get the
expression's value, non-matching rows keep their prior value (a new column is
`null` off the mask). The result is identical to a per-column conditional
value-selection — `a` becomes `ea` where `C` holds and its prior value
otherwise — but the assignment expression is **evaluated only where it is
needed**, which makes the guard both efficient and protective:

- A **row-local** field expression (`out[i]` depends only on row `i` — scalar
  arithmetic, casts, math, …) is evaluated on the **matching rows only**. So a
  guard meant to protect an expression from bad inputs actually does:
  `where x > 0 update { y = log(x) }` never evaluates `log` on a non-positive
  `x`, and an expensive expression runs only on the subset it updates.
- A **non-row-local** field expression (`lag`/`lead`, `rolling_*`, `rank`,
  aggregates — anything that reads other rows) is evaluated over the **full
  table** so its neighbours/window/order are correct, and the result is then
  assigned to the matching rows. This is what makes "update the last row of each
  group with `lag(x, 1)`" well-defined — `lag` sees the real previous row, not
  the previous *matching* row.

A guarded update introduces no mutation; it lowers, plans, and pushes down like
an ordinary `update`. Consequences that follow directly:

- **Replacing an existing column** preserves the old value on non-matching rows.
  When the old and new values are Decimals of different types, the column takes
  the narrowest Decimal type that holds both, as a `case` choosing between them
  would.
- **Introducing a new column** under a guard yields `null` on non-matching rows,
  since there is no prior value: `where C update { c = ec }` sets
  `c := (ec if C else null)`.
- A row where `C` evaluates to `null` is treated as **non-matching** (not
  updated), consistent with SQL `UPDATE … WHERE` and with `filter`'s 3VL rules
  (Section 3.5).
- **Tuple fields and `update = expr`** under a guard assign each column of
  their source as a guarded field that reads that column: the source has one
  row per row of the table — every row, not only those the guard selects —
  and a matching row takes the source's cell in its own position. So
  `t[where p update { (a, b) = u }]` and `t[where p update = u]`, `u` holding
  exactly `a` and `b`, give the same table, nulls, errors and poison, and an
  existing column widens or keeps its kind as under any guarded field.

**Composition.** The guard binds to exactly the `update` it prefixes and does
not affect other clauses in the pipeline. `where … update` combines with `by`
(and `window`) like an ordinary update — assignments and any grouped or
windowed expressions they contain are evaluated within each group, while the
guard selects rows within that group:

```
trades[where price > rolling_mean(price) update { above = true }, by symbol, window 5m]
```

The keyword `where` is also used inside compile-time `map` bodies (earlier in
this section) to filter generated items. The two are disambiguated by position:
a clause-leading `where … update` is a runtime row guard, while a `where` inside
a `map { ... }` body filters expansions at compile time.

*Current implementation status:* the guarded update supports plain field
assignments (including non-row-local fields like `lag`/`rolling_*`) and `by`:
the groups are decided once, from the input, and what reads other rows — in the
guard or a field, `rank` and aggregates inside an expression included — reads
its whole group. Under `window`, aggregates and rolling calls read each
row's range (Section 9.3). Tuple fields and the `update = expr` merge form
combine with a guard (and `by`). An extern call that reads other rows under
a guard with `by` or `window`, tuple fields under `window`, and tuple fields
with `by` but no guard are not yet implemented and are a compile/run error.

**`update = expr`**

When the RHS is a table-returning expression, the unkeyed form merges **all**
columns of that result into the base DataFrame:

```
prices[update = gen_prices(symbols)]
```

Every column in the result of `gen_prices(symbols)` is added to (or replaces a
column in) `prices`. No column enumeration is required. This is useful when the
set of new columns is determined by the called function rather than statically
known at the call site.

**`map { name = expr, ... }`**

A row-wise application block. Unlike `update`/`select` — which evaluate each
field expression once over a whole column vector — `map` evaluates its field
expressions **once per input row**, with that row's columns bound as scalars in
the expression scope (shadowing any outer scalar `let`). The result is a new
DataFrame with exactly the named columns, one row per input row. Each field
expression must produce a **scalar**; a field that yields a column or a table is
an error. A field column's type is that of its first non-null value (an integer
column widens to Float64 if a later row yields a float); genuinely mixed types
are a runtime error.

Because evaluation is per-row and scalar, `map` field expressions may call
**effectful** externs — including a table-returning reader feeding a
table-consuming writer:

```
import "csv";
import "fs";
import "parquet";

fs::list("data/csv", "*.csv")[map {
    source = path,
    target = `data/parquet/${stem}.parquet`,
    rows   = parquet::write(csv::read(path), `data/parquet/${stem}.parquet`)
}]
```

Rows are processed in input order and fields left-to-right, so side effects
occur in a defined order. An error in any row aborts the block (effects from
earlier rows are not rolled back). `map` must be the only clause of its block
(C25); chain further work as `let out = base[map { ... }]; out[...]`.

The interpreter, whole-script planner, and C++ transpiler use the same
row-major `Map` semantics. The distinction from the compile-time
`map v in list => ...` expansion (valid only **inside** `select`/`update`
braces, Section 5.3) is grammatical position.

**`rename { new_name = old_name, ... }`**

Renames one or more columns while keeping all other columns intact. Each
mapping is of the form `new_name = old_name`, where `old_name` must be an
existing column and `new_name` is the desired output column name.

Single-rename shorthand (no braces required):

```
trades[rename p = price]
```

Multi-rename form (braces required):

```
trades[rename { p = price, q = volume }]
```

The output schema is identical to the input schema except that the named
columns are relabelled. Column order is preserved; renamed columns remain in
their original positions.

It is a **runtime error** if any `old_name` does not exist in the input
schema. Renaming a column to a name already in the schema is a compile-time
error.

See Section 5.2 for clause compatibility. The canonical evaluation order
(Section 1.2) applies `rename` before `select`, so the projection uses the
new names:

```
trades[filter price > 15, rename p = price, select p]
```

**`by <keys>`**

Specifies grouping columns for aggregation or grouped update. Two forms:

```
by symbol                             // single key (bare identifier)
by { symbol, yr = year(timestamp) }   // one or more keys, possibly computed
```

The bare-identifier form groups by a single existing column. The braced form
allows multiple keys and computed grouping keys (which must be named).

Interaction with `select` and `update`:

- `select` + `by` → **aggregation**. One output row per group, so every field
  must be a group key or contain an aggregate. Any other field is an error —
  `t[select { d, l = lag(s, 1) }, by d]` has no single `l` per group; compute it
  per row with `update { l = lag(s, 1) }, by d`. A `select` + `by` holding only
  group keys is an error too: that is `distinct`. (A `by` that groups a `head`
  or `tail` limit is not affected.)
- `update` + `by` → **grouped update**. The update expression is evaluated per
  group, and the result is broadcast back to every row in that group (similar
  to SQL window functions without explicit framing).

**`order [keys]`**

Sorts rows by one or more keys in ascending order by default. Keys are column
names, optionally followed by `asc` or `desc`, or by `asc_nulls_first` or
`desc_nulls_first` to sort that key's nulls before its values rather than after
(Section 3.5, Null Keys). The two are contextual words, not keywords: a column
may still be named either. Examples:

```
trades[order symbol]
trades[order { symbol desc, price asc }]
trades[order { price desc_nulls_first, symbol asc }]
```

If no keys are provided (`order` or `order {}`), all columns in schema order
are used as keys with ascending order.

**Ordering constraints**

An ordering constraint is a property of a DataFrame value, not a distinct type.
The `order` clause **establishes** the ordering constraint to match its key
list. Implementations may exploit ordering for optimized joins, windowing, and
scans, but are not required to do so.

Preservation rules (normative minimums):

- `filter` preserves ordering.
- `select` preserves the leading ordering keys: those before the first key that
  is not passed through unchanged (dropped, or replaced by a computed column).
  Rows ordered by `(symbol, ts)` stay ordered by `(symbol)` without `ts`, and
  have no ordering constraint without `symbol`.
- `update` preserves the leading ordering keys likewise: those before the first
  key it updates.
- An ordering that lost later keys this way is **shortened**, and stays so until
  `order` states a new one. It may be exploited like any other, but it does not
  count as a stated order for `take first` and `take last` (Section 5.6).
- An ordering read back from a file (`parquet::read`, Section 12.1) may be
  exploited but does not count as a stated order either: whether a script is
  accepted never depends on which file it reads.
- `distinct`, `by` (aggregation or grouped update), and any `join` drop ordering
  unless the implementation can prove a specific order. For `join` this is not a
  gap to be closed later: row order is deliberately outside the join contract
  (Section 5.6), so that an implementation stays free to pick its execution
  strategy. An implementation that *can* prove its chosen strategy preserves an
  input's ordering constraint may propagate it, and may satisfy a following
  `order` from within the join instead of sorting; neither is required, and
  neither is observable except as a missing sort.
- `order` always sets the ordering constraint to its key list (or schema order
  if no keys are provided).

For a `TimeFrame`, ordering by the time index ascending establishes global
time order. It may skip the sort when the input already has that order. A sort
with non-time keys retains the time index. When the index is absent from the
explicit key list, the sort uses it ascending as the final tiebreaker. When
the index is explicit, its stated position and direction apply. The resulting
`TimeFrame` carries the actual ordering constraint (Section 9.5). A bare `order` (no keys) on a `TimeFrame`
remains a compile-time error, since an all-column sort has no meaning under the
time-sorted invariant.

**`index <keys>`**

Sorts rows as `order` does, and says that the result is a table clustered on
those keys:

```
let ticks = trades[index { symbol, ts }];     // TimeFrame<...>, time index ts
let stock = parts[index sku];                 // DataFrame<...>
```

It establishes the same ordering constraint as `order` with the same keys. It
differs in the type of the result:

- When one of the keys is an ascending `Date` or `Timestamp` column, that column
  is the time index and the result is a `TimeFrame` (Section 9.1). Its position
  does not matter. `index { ts, symbol }` ascends in time over the whole table;
  `index { symbol, ts }` ascends in time within each symbol, which is what
  `by symbol` needs (Section 9.5). As for `as_timeframe`, the time index may not
  contain nulls.
- When several are, `time <column>` after the keys names the time index:
  `index { symbol, recv, ts }, time recv`. It must be an ascending `Date` or
  `Timestamp` key. Without it the time index is ambiguous and `index` is an
  error.
- When none is, the result is a `DataFrame`, also when the operand was a
  `TimeFrame`. An `Int` column is not converted, unlike in `as_timeframe`.

At least one key is required. `index` runs where `order` would: before `window`,
so one block can index and compute rolling values, and on the bars that
`resample` returns, so a table to be resampled is indexed in a preceding block.

```
trades[index { symbol, ts }, window 5m, update { m = rolling_mean(price) }, by symbol]
trades[index ts][resample 1m, select { close = last(price) }]
```

**Naming the time index.** `, time <column>` directly after the keys says which
key is the time index. It is needed when several keys could be, as with the time
an exchange stamped a trade (`ts`) and the time it was received (`recv`):

```
trades[index { symbol, recv, ts }]             // ERROR: both could be the time index
trades[index { symbol, recv, ts }, time recv]  // TimeFrame on recv

// Trades received in the last minute, per symbol
trades[index { symbol, recv, ts }, time recv,
       window 1m, update { n = rolling_count() }, by symbol]
```

Only the keys decide how the rows are sorted: here by `symbol`, then `recv`,
with `ts` breaking ties. `time` changes which column windows, `resample` and
as-of joins measure time by. The position of the named key therefore still
matters. `index { symbol, ts, recv }, time recv` sorts on `ts` first, so `recv`
may go backwards within a symbol, and a duration window `by symbol` is then an
error (Section 9.5). Put the time index directly after the keys to group by.

A time column that is not a key needs no `time`: `index { symbol, recv }` keeps
`ts` as an ordinary column. With one possible time index, naming it is allowed
and changes nothing.

`index` and `time` are contextual words. `index` is a clause only when keys
follow it: `t[index]` and `t[index = x]` select a column of that name. `time`
names the time index only between the keys and a column name, so
`index { symbol, time }, time time` is valid.

**`head <n>`**

Keeps the first `n` rows of the current result. When combined with `order`,
this gives the usual “top-k” behaviour:

```
trades[order { score desc }, head 10]
trades[head n]
```

When combined with `by`, `head` keeps the first `n` rows **per group** in the
current row order:

```
trades[order { score desc }, head 3, by symbol]
```

Rules:

- `n` may be an integer literal or any scalar expression that evaluates to
  `Int64`.
- `head 0` returns the same schema with zero rows.
- negative `n` is a runtime error.
- Without `order`, “first” means encounter order of the input/result rows.
- With `by`, the implementation counts rows per group while scanning the
  current row order; rows that exceed the per-group quota are dropped.
- `head` is applied after other clauses in the block have produced their
  result table.

**`tail <n>`**

Keeps the last `n` rows of the current result. When combined with `order`,
this gives the usual “bottom-k” behaviour:

```
trades[order { score desc }, tail 10]
trades[tail n]
```

When combined with `by`, `tail` keeps the last `n` rows **per group** in the
current row order:

```
trades[order { score desc }, tail 3, by symbol]
```

Rules:

- `n` may be an integer literal or any scalar expression that evaluates to
  `Int64`.
- `tail 0` returns the same schema with zero rows.
- negative `n` is a runtime error.
- Without `order`, “last” means the trailing encounter order of the input/result rows.
- With `by`, the implementation keeps the trailing `n` rows per group while
  preserving their encounter order within each group.
- `tail` is applied after other clauses in the block have produced their
  result table.

**`window <duration>`** and **`window <n> rows`**

Specifies the window of rolling computations, in time or in rows. A window of
time is only valid when the operand is a `TimeFrame`. See Section 9.3.

**`melt { id_cols }`**

Reshapes a wide DataFrame to long format (unpivot). The fields listed in `melt`
are the **id columns** — they are repeated for each measure column. All columns
*not* listed as id columns become measure columns by default.

The output has three kinds of columns:
1. The id columns (preserved from the input).
2. A `variable` column (`String`) containing the original measure column names.
3. A `value` column containing the corresponding values.

```
// Wide format: symbol, open, high, low, close
ohlc[melt symbol]
// → symbol | variable | value
//   AAPL   | open     | 150.0
//   AAPL   | high     | 155.0
//   AAPL   | low      | 148.0
//   AAPL   | close    | 152.0
//   ...
```

When combined with `select`, the select clause specifies which **measure
columns** to include (instead of using all non-id columns):

```
ohlc[melt symbol, select { open, close }]
// Only unpivots the open and close columns
```

Multiple id columns use the braced form:

```
ohlc[melt { symbol, date }]
```

Null handling: if a measure value is null in the input (validity bitmap is
`false`), the corresponding `value` cell in the output is also null.

**`dcast <pivot_column>`**

Reshapes a long DataFrame to wide format (pivot). The named column is the
**pivot column** — its distinct values become new column names in the output.

The output schema is:
1. The row key columns (specified via `by`, or inferred as all columns except
   the pivot and value columns).
2. One new column for each distinct value in the pivot column, filled with the
   corresponding value column data.

```
// Long format: symbol, variable, value
long[dcast variable, select value, by symbol]
// → symbol | open  | high  | low   | close
//   AAPL   | 150.0 | 155.0 | 148.0 | 152.0
//   ...
```

When `select` is present, it specifies the **value column** (must be a single
bare identifier). When `by` is present, it specifies the **row key columns**.
If `by` is omitted, all columns except the pivot and value columns are used as
row keys.

Missing cells (combinations of row keys and pivot values not present in the
input) are filled with null (validity bitmap set to `false`).

`melt` and `dcast` are inverses:

```
// Roundtrip: wide → long → wide
let wide  = ohlc;
let long  = wide[melt symbol];
let wide2 = long[dcast variable, select value, by symbol];
// wide2 has the same data as wide (column order may differ)
```

### Matrix Operation Clauses

#### `cov` — Covariance Matrix

```
df_expr [ cov ]
```

Computes the sample covariance matrix of all numeric columns in `df_expr`.
Non-numeric columns (String, Categorical, Bool, Date, Timestamp) are **silently
dropped** before computation. Int64 columns are **widened to Float64**.

The result has shape N×N (where N = number of numeric columns) plus a leading
`column: String` label column that names each row.

```
// Given: prices[select { open, high, low, close }]
prices[select { open, high, low, close }][cov]
// Result schema: column: String, open: Float64, high: Float64, low: Float64, close: Float64
// Result rows:   one per input numeric column
```

Uses sample covariance (denominator n−1). Requires at least 2 rows; returns an
error if the input has fewer than 2 rows.

#### `corr` — Pearson Correlation Matrix

```
df_expr [ corr ]
```

Computes the Pearson correlation matrix of all numeric columns. Same
preprocessing rules as `cov` (non-numeric dropped, Int64 widened). Diagonal
values are exactly 1.0. Off-diagonal values lie in [−1, 1].

The result schema is identical to `cov`: a leading `column: String` label column
followed by N Float64 columns.

```
prices[select { open, close }][corr]
// Result:
//   column | open | close
//   open   |  1.0 |  0.98
//   close  |  0.98|  1.0
```

#### `transpose` — Transpose Rows and Columns

```
df_expr [ transpose ]
```

Swaps rows and columns. **All data columns must share the same type** (homogeneous);
mixed-type input is an error. One optional String or Categorical column may be
present as a **label column** — its values become the output column names. If no
label column is present, output columns are named `r0`, `r1`, …

Unlike `cov`/`corr`, `transpose` does **not** drop non-numeric columns. It works
on any homogeneous DataFrame (Float64, Int64, String, etc.).

```
// Float64 table with a String label column
let t = prices[select { symbol, open, close }]
t[transpose]
// Result schema: column: String, AAPL: Float64, MSFT: Float64, ...
//   (where AAPL, MSFT, ... are the values from the symbol column)

// Numeric table, no label column — output columns r0, r1, ...
prices[select { open, close }][transpose]
// Result schema: column: String, r0: Float64, r1: Float64, ...
```

`transpose` is mutually exclusive with `select`, `update`, `by`, `melt`,
`dcast`, `window`, `resample`, and `rename` in the same clause block.

#### `matmul(a, b)` — Matrix Multiply

```
matmul( df_expr_a , df_expr_b )
```

Multiplies two DataFrames as matrices. Non-numeric columns are silently dropped;
Int64 columns are widened to Float64. `a` and `b` must have the same number of
numeric columns after dropping (the inner dimension k). The result has `nrow(a)`
rows and `ncol(b)` numeric columns; output column names are taken from `b`.

```
// (30×2) portfolio weights × (2×1) factor exposures → (30×1)
let w = Table { col1 = [0.6, 0.4] }
matmul(returns[select { open, close }], w)
```

Constraint C22 (see §5.2): the inner dimensions of `a` and `b` must match.

#### `rbind(a, b, …)` — Vertical Concatenation

```
rbind( df_expr_a , df_expr_b [ , df_expr_c … ] )
```

Stacks two or more DataFrames row-wise into a single frame. Every operand must
expose **exactly the same set of columns** as the first — matching on both name
and type. There are no wildcards and no implicit column coercion: a missing
column, an extra column, or a type that differs from the first operand's is an
error. Columns are bound by name, so operands may list them in any order; the
result carries the first operand's column order with the rows of every operand
appended in sequence. Nulls are preserved, and Categorical columns are remapped
into a single combined dictionary.

```
// Combine three monthly slices into one frame.
rbind(jan, feb, mar)

// Project + ascribe each operand to pin the shared schema explicitly.
rbind(
  trades_a[{ price, symbol }] as DataFrame<{ price: Float64, symbol: String }>,
  trades_b[{ price, symbol }] as DataFrame<{ price: Float64, symbol: String }>
)
```

`rbind` takes at least two operands. When **every** operand is a `TimeFrame`
indexed on the same column, the result is a `TimeFrame` on that column: because
TimeFrames are already sorted (SPEC §9.1), their rows are **k-way merged** in a
single pass — interleaving the inputs into ascending time order without a
separate sort. The merge is stable: rows with equal timestamps keep their
operand order. If the operands carry mixed or differing time indices —
including the case where only some are TimeFrames — the time index and ordering
are dropped and the result is a plain `DataFrame` preserving the operand-append
order.

### 5.4 Result Type Rules

| Clauses Present       | Output Type | Schema Derivation |
|----------------------|-------------|-------------------|
| `filter` only         | Same as input | Identical schema |
| `select` only         | `DataFrame<S'>` | S' = listed fields |
| `distinct` only       | `DataFrame<S'>` | S' = listed fields |
| `update` only         | `DataFrame<S'>` | S' = S ∪ new fields |
| `rename` only         | Same type as input | S' = S with specified columns relabelled |
| `order` only          | Same as input | Identical schema |
| `index` only          | `TimeFrame<S>` or `DataFrame<S>` | A `TimeFrame` when a key is the time index (Section 5.3) |
| `select` + `by`       | `DataFrame<S'>` | S' = listed fields (one row per group) |
| `update` + `by`       | `DataFrame<S'>` | S' = S ∪ new fields (same row count) |
| `window` + `update`   | `TimeFrame<S'>` | S' = S ∪ new fields |
| `window` + `select`   | `TimeFrame<S'>` | S' = listed fields |
| `melt`                | `DataFrame<S'>` | S' = id_cols + {variable: String, value: T} |
| `dcast`               | `DataFrame<S'>` | S' = row_keys + one column per pivot value |
| `cov`                 | `DataFrame<S'>` | S' = {column: String} + N Float64 (N = numeric cols) |
| `corr`                | `DataFrame<S'>` | S' = {column: String} + N Float64 (N = numeric cols) |
| `transpose`           | `DataFrame<S'>` | S' = {column: String} + one col per input row |
| `matmul(a, b)`        | `DataFrame<S'>` | S' = numeric cols of b; nrow = nrow(a) |
| `rbind(a, b, …)`      | `DataFrame<S>` / `TimeFrame<S>` | S = schema of first operand (all must match); nrow = Σ nrow(operands). `TimeFrame` (merged + sorted by the index) iff all operands share one time index |
| `model { ... }`       | `ModelResult`   | Coefficients table: {term: String, estimate: Float64} |

If the input is a `TimeFrame` and no clause removes the time index column,
the output remains a `TimeFrame`. Renaming the column does not remove it,
whether `rename` or `select` does it (Section 5.3).

### 5.5 Model Specification

The `model` clause fits a statistical model using an R-style formula syntax.

```
df[model { response ~ predictors }]
df[filter cond, model { y ~ x1 + x2, method = ridge, lambda = 0.1 }]
df[model { y ~ x1 * x2, method = wls, weights = w }]
import "lightgbm";
df[model { y ~ x1 + x2, method = lightgbm, iterations = 300, learning_rate = 0.03 }]
df[model { y ~ . }]
df[model { y ~ x - 1 }]
df[model { y ~ x }, by symbol]
```

#### Formula Syntax

- `y ~ x1 + x2` — response `y`, predictors `x1` and `x2`
- `y ~ .` — response `y`, all other columns as predictors
- `y ~ x1:x2` — interaction term (element-wise product)
- `y ~ x1 * x2` — crossing: expands to `x1 + x2 + x1:x2`
- `y ~ x - 1` — remove intercept (no constant term)

#### Design Matrix Construction

| Column Type | Treatment |
|-------------|-----------|
| Float64 / Int64 | Passed through as numeric predictor |
| String | Dummy-encoded (treatment coding: first level dropped when intercept present) |
| Intercept | Column of 1.0 prepended by default; suppressed with `- 1` |
| Interaction `a:b` | Element-wise product of numeric columns |

A row with a null in a column the model reads (the response, a predictor, the
weights) is left out of the fit. `model_fitted` and `model_residuals` still have
one row for each row of the input, null for the rows left out.

The `method` parameter is optional; when omitted, Ibex uses `ols`.

#### Built-in Methods

| Method | Parameters | Description |
|--------|-----------|-------------|
| `ols` | — | Ordinary least squares via Cholesky decomposition |
| `ridge` | `lambda: Float64` | L2-penalized regression (intercept not penalized) |
| `wls` | `weights: column` | Weighted least squares; weights may not be negative, and a row of weight 0 is not an observation |

#### ModelResult

The `model` clause produces a `ModelResult` — an opaque type wrapping the
fitted model. When used as a `Table` (e.g. in `let m = df[model {...}]`),
linear methods return the coefficients table with schema
`{term: String, estimate: Float64}`. Tree-model plugins (e.g. `lightgbm`) have
no linear coefficients, so they return the feature-importance table
`{term: String, gain: Float64}` instead.

Accessor functions extract sub-tables from a `ModelResult`:

| Accessor | Returns |
|----------|---------|
| `coef(m)` / `model_coef(m)` | `Table`: term, estimate (empty for tree models) |
| `summary(m)` / `model_summary(m)` | `Table`: term, estimate, std_error, t_stat, p_value (two-sided, Student's t with n − p degrees of freedom) |
| `fitted(m)` / `model_fitted(m)` | `Table`: fitted (in-sample predicted values) |
| `residuals(m)` / `model_residuals(m)` | `Table`: residual (y − ŷ) |
| `importance(m)` / `model_importance(m)` | `Table`: term, gain (tree models; empty otherwise) |
| `r_squared(m)` / `model_r_squared(m)` | `Float64`: coefficient of determination |
| `model_stats(m)` | `Table`: r_squared, adj_r_squared, n_obs, n_params; one row for each fit |
| `predict(m, newdata)` / `model_predict(m, newdata)` | `Table`: prediction, one row for each row of `newdata` |

`model_predict` applies the fitted coefficients, or the trained native handle of
a plugin's model, to `newdata`. The design matrix is rebuilt from `newdata` with
the model's stored formula and the text levels it was fitted on, so the columns
line up with training (same order, intercept, and encodings). A text value the
model was not fitted on is an error. A row with a null predictor has a null
prediction.

#### One Model per Group

With `by`, each group gets a fit of its own, as if its rows were the whole table:

```
let m = returns[model { stock ~ market }, by symbol];
model_coef(m);      // symbol, term, estimate
model_stats(m);     // symbol, r_squared, adj_r_squared, n_obs, n_params
model_predict(m, new_returns);
```

- Every table an accessor gives starts with the key columns, the groups in order
  of first appearance. `model_fitted` and `model_residuals` have the rows of the
  input, in its order.
- `.` in the formula leaves the keys out. A key cannot be in the formula, since it
  is the same in every row of its group, nor have the name of a column of the
  result, such as `term`.
- A group that cannot be fitted (too few complete rows, a constant predictor) does
  not stop the others: its terms are there with null estimates, and `n_obs` in
  `model_stats` says how many rows it had. Without `by` that is an error.
- `model_predict` scores each row by the fit of its group, so `newdata` needs the
  key columns. The prediction is null for a group the model was not fitted on, or a
  text value its group did not have.
- `model_r_squared` gives one number, so it refuses such a model; use `model_stats`.
- The built-in methods take `by`; those of plugins do not.

#### Plugin Model Methods

In addition to built-ins (`ols`, `ridge`, `wls`), plugins register model methods
by name with `ExternRegistry::register_model("<method>", ModelOps{fit, predict})`.
`method = lightgbm` resolves to the bundled `lightgbm` plugin, which trains a real
Microsoft LightGBM gradient-boosted tree model (linked statically into the plugin)
and supports `iterations` and `learning_rate` parameters.

Plugin model contract (`ModelOps`):

- **fit** receives the design matrix (feature columns plus the response column,
  named `"__response"`, all `Float64`) and the parsed model parameters as
  `(name, value)` pairs (excluding `method`). It returns a `FittedModel`:
  - `native` — an opaque, self-freeing handle to the plugin's trained model
    (`shared_ptr<void>` whose deleter lives in the plugin). The runtime stores it
    in the `ModelResult` and never dereferences it.
  - `fitted` — the per-row in-sample output. For supervised methods this is a
    single `Float64` column `"fitted"` (predictions); for unsupervised methods it
    is the natural per-row output, which may be a single column (e.g. cluster
    ids) or multiple columns (e.g. PCA scores `pc1..pck`).
  - `importance` — a `{term: String, gain: Float64}` table (may be empty).
  - `summary` — a free-form table with any schema/row count (e.g. cluster
    centroids, PCA loadings), surfaced via `model_summary` (may be empty).
- **predict** receives the `native` handle and a design matrix of feature columns
  (no response) and returns a table of scored output. Supervised methods return a
  single `"prediction"` column; transform methods may return multiple columns
  (e.g. PCA returns `pc1..pck`). The schema matches the method's `fitted` output.

Unsupervised methods are written with a response-less formula, e.g.
`model { ~ x1 + x2, method = kmeans, k = 3 }` (clustering) or
`model { ~ x1 + x2 + x3 - 1, method = pca, k = 2 }` (transform). The `- 1`
suppresses the design-matrix intercept, which is meaningless for a centered
transform like PCA. When a model exposes neither coefficients nor importance,
the clause's result table is the per-row `fitted` output (cluster ids, PCA
scores, etc.).

The runtime derives residuals and R² from the fitted values and the response.

If no built-in or plugin method exists, model evaluation returns an unknown
method error.

#### Constraints

| ID | Constraint |
|----|-----------|
| C24 | `model` is mutually exclusive with `select`, `update`, `distinct`, `melt`, `dcast`, `window`, `resample`, `rename`, `cov`, `corr`, `transpose` |
| C25 | `model` requires a `method` parameter |
| C26 | Response column must be numeric (Int64 or Float64) |
| C27 | Number of observations must exceed number of parameters (with `by`: or the group has null estimates) |

### 5.6 Join Expressions

Join expressions combine two DataFrames or TimeFrames using one or more key
columns (equijoin) or an arbitrary boolean predicate (non-equijoin / theta join).
The supported surface forms are:

```
A join B on key
A left join B on key
A right join B on key
A outer join B on key
A semi join B on key
A anti join B on key
A cross join B
A asof join B on time
A forward asof join B on time
A nearest join B on time
A nearest join B on { time, symbol } strict
A join B on { key1, key2 }
A left join B on { key1, key2 }
A right join B on { key1, key2 }
A outer join B on { key1, key2 }
A semi join B on { key1, key2 }
A anti join B on { key1, key2 }
A asof join B on { time }
A join B on { left_id = right_id }
A join B on { tenant, left_id = right_id }

(* Non-equijoin / theta join — any comparison or boolean expression *)
A join B on a < b
A left join B on lo <= val && val < hi
A semi join B on a != b
A anti join B on score > threshold
A join B on left(ts) >= right(start) && left(ts) < right(end)
```

Semantics:

- `A join B on key` is an inner join (rows must match on `key`).
- `A left join B on key` is a left outer join (all rows from `A` are preserved).
  Unmatched left rows receive null values for all right-side non-key columns.
- `A right join B on key` is a right outer join (all rows from `B` are preserved).
  Unmatched right rows receive null values for all left-side non-key columns.
- `A outer join B on key` is a full outer join (rows from both sides are preserved).
  Unmatched left rows receive null values for all right-side non-key columns.
  Unmatched right rows receive null values for all left-side non-key columns.
- `A semi join B on key` keeps left rows that have at least one right match.
- `A anti join B on key` keeps left rows that have no right match.
- `A cross join B` returns the Cartesian product of rows from `A` and `B`.
- `A asof join B on time` is an as-of join on the TimeFrame index column.

**Mapped equality keys.** Inside a braced `on` list, `left_key = right_key`
matches `A.left_key` to `B.right_key`. Unmapped entries remain shorthand for a
same-name pair: `tenant` is equivalent to `tenant = tenant`. A same-name key is
emitted once in the result. A differently named pair retains both key columns,
with the left column in left-schema position and the right column in
right-schema position. Because a mapped pair keeps both columns, it can itself
collide with a column of the other input, and is subject to the collision rules
below.

**Output columns.** Every join kind produces its result columns by the same
rules:

- `semi join` and `anti join` return the left columns only; the right input
  contributes no columns.
- Every other kind emits all left columns first, in left-input order and under
  their own names, followed by the right columns in right-input order.
- A same-name equality key contributes one output column; a mapped pair keeps
  both (see above).
- Any other name held by both inputs is a **collision**, and a collision is an
  error unless the join carries a `suffix` clause. The message names the column
  and both sides. This is a static error where both schemas are known and a
  runtime one otherwise.

**The `suffix` clause.** A join may name the suffixes that resolve its
collisions:

```ibex
prices_2023 join prices_2024 on symbol suffix { "_old", "_new" }
```

- The clause always names both suffixes. The first applies to colliding left
  columns, the second to colliding right ones.
- An empty string leaves that side under its original name, so
  `suffix { "", "_right" }` renames only the right side of each collision.
- Suffixes apply to collisions only, never to every column. A column held by
  one input alone keeps its name.
- A same-name equality key folds into a single output column, so it is not a
  collision and is never suffixed. `semi join` and `anti join` emit no right
  columns and so cannot collide at all.
- If a suffixed name still collides — because it lands on an existing column,
  or because both suffixes are equal — that is an error in turn. Names are
  never adjusted a second time to find a free one.
- `suffix { "", "" }` is rejected at parse time: it cannot separate anything.

Renaming is never silent. Earlier versions suffixed a colliding right column
with `_right`, repeating until the name was free, which meant an accidental
collision between two unrelated tables was resolved by the same mechanism as a
deliberate wide-table comparison, and produced names like `val_right_right`.

**Null equality keys.** A null key matches nothing by default — not even
another null. This is the same three-valued rule the rest of the language uses:
`filter x == y` does not match a null to a null, and a join that quietly did
would be inconsistent in a way nothing in the query says out loud. It is
deliberately unlike `by`, where nulls do group together.

Callers that want the other behaviour ask for it:

```ibex
old join new on id nulls equal
```

- `nulls equal` makes a null key match exactly the nulls on the other side. It
  never matches a present value, including the zero the null's cell physically
  holds.
- `nulls never` spells the default out; it changes nothing.
- For a composite key every component must match under the same rule, so
  `(1, null)` pairs with `(1, null)` and not with `(1, 0)`.
- The clause governs equality keys only. A theta comparison in a join predicate
  keeps ordinary three-valued semantics under either setting — `nulls equal` is
  a statement about key identity, not a redefinition of `==`.
- Because it governs equality keys, it is an error on a join that has none: a
  `cross join`, or a join whose `on` is a bare predicate. The message says so
  rather than accepting a clause that would do nothing.
- `nulls`, `equal` and `never` are matched in this position only and remain
  usable as ordinary identifiers — `csv::read` has a `nulls` parameter.

**Declared cardinality.** A join may state how its rows are expected to line
up, and the executor checks it:

```ibex
orders join customers on cust_id expect n:1
```

The left term is how many **left** rows may match one right row; the right term
how many **right** rows may match one left row. So `n:1` reads "many orders, one
customer": any number of orders may share a customer, and each order matches at
most one. The four forms are `n:n` (the default, asserting nothing), `n:1`,
`1:n` and `1:1`.

- For inner and outer equijoins, count the matched pairs before `take`.
  Unmatched rows and their null padding contribute zero pairs. For time-indexed
  joins, count the pairs selected by the time-matching rule, before any
  `take` clause. A violation names the offending row and its side.
- Semi and anti joins accept `expect`, but their membership result contains no
  matched pairs to count. The declaration is vacuous for these two join kinds.
- Because it is checked, the optimizer may rely on it. `expect n:1` says each
  left row appears at most once in the output, which is what keeps a left-side
  uniqueness proof valid there — the same standing as a schema ascription, and
  for the same reason: a run whose data disagrees fails rather than producing
  rows the proof describes wrongly.
- It describes how the keys line up, so it is an error on a join that has no
  keys.

**Match selection.** When a row has several matches and only one is wanted,
`take` says which to keep:

```ibex
trades join quotes[order { ts asc }] on symbol take first
```

- `first` and `last` are meaningful only against a stated order, so they read
  the **right value's own ordering claim** — the one `order` establishes. The
  claim travels with the value, so ordering a binding once is enough; `filter`,
  `select`, `rename`, `head` and `tail` carry it forward, while an operator that
  rebuilds rows (another join, an aggregate) clears it.
- A right input carrying no ordering claim is an **error** under `first` and
  `last`. Without one, "first" could only mean whichever match the executor
  happened to reach, which changes with the build side and is not something a
  query should depend on.
- A **shortened** ordering claim (Section 5.3) is an error in the same way. After
  `quotes[order { symbol, ts }][select { symbol, px }]` the first match would
  still be the earliest quote, but by a column the value no longer has.
- `any` keeps one match and states that the caller does not care which. Which
  one is **unspecified and must not be relied on**. The current implementation
  chooses the lowest-indexed match, so the same input rows give the same output
  row — that is a property of this implementation, not a promise.
- A row with no match has nothing to choose between, so an outer join's padded
  rows are unaffected.
- `take` chooses pairs; it never changes which rows a join preserves. On a
  `right` or `outer` join, a right row whose every match was taken by other left
  rows is emitted null-padded, exactly as an unmatched right row is.
- `expect` uses the match counts defined above. For example, a left row with
  two right matches violates `expect n:1` even with `take first`.
- `take` is an error where there is nothing to choose: a join with no keys, or
  a `semi`/`anti` join, which emits each left row at most once already.

**Non-equijoin / theta join.** When the expression after `on` is a comparison or
boolean expression (not a bare column name or brace-list), it is treated as a
join predicate rather than an equality key. A pair of rows `(a, b)` is included
in the output when the predicate evaluates to true for that pair. All join
semantics (left outer, semi, anti, etc.) apply — unmatched left rows are
null-padded in the same way as equijoins.

**Column name resolution in predicates.** Inside a non-equijoin predicate, a
bare column name is resolved against both inputs:

- present in exactly one input — it names that input's column;
- present in both — it is an error, because the predicate would otherwise
  depend on an invisible tie-break. Say which side you mean;
- present in neither — it resolves as an ordinary name outside column scope,
  i.e. a scalar binding (Section 6.2), and is an error if no such binding
  exists.

`left(name)` and `right(name)` name a side explicitly:

```ibex
ticks join windows on right(start) <= left(ts) && left(ts) < right(end)
```

Both forms take a plain column name, and both are errors if that input has no
such column. They are only meaningful in a join predicate; anywhere else,
`left(...)` and `right(...)` are a compile-time error.

A predicate never sees the join's *output* names: the two inputs keep their own
namespaces, so a collision between them affects the result schema (see **Output
columns** above) but not how the predicate reads.

Non-equijoin joins use a nested-loop algorithm (O(N×M)) and are therefore
suited for smaller tables or selective predicates.

**Equality predicates run as equijoins.** A predicate made only of equalities
between a left and a right column (`on a == b`, `on a == b && c == d`) means
what the brace form `on { a = b, c = d }` means, and runs as that hash join,
with the same result: null keys match nothing either way, and a pair with
different names keeps both columns either way. This holds when both columns'
types are known when the query is planned and are the same type (String and a
dictionary-encoded string count as one), other than floating-point (`==` never
matches NaN) and decimals of differing scale. Such a predicate that does not
qualify — differing or unknown types, floating-point, or `left(k) == right(k)`
with one name on both sides, where a key would fold the two columns into one —
keeps its nested loop and is reported with a warning naming the reason and the
brace form. A predicate with any other term (`a == b && x < y`) is an ordinary
theta join.

**Row ordering.** A join makes no promise about the row order of its output.
Implementations choose an execution strategy freely — which side is built into
the hash index, whether the input is streamed in chunks — and those choices are
observable in the row order. The same join may therefore emit a different order
for different input sizes, or between the interpreter and generated code.

Ask for an order when you need one:

```ibex
(trades join symbols on symbol)[order { ts asc }]
```

An implementation is free to satisfy such an `order` from within the join when
its chosen strategy already produces that order, rather than sorting afterwards
(Section 5.3, ordering constraints).

The time-indexed joins (`asof join`, `forward asof join`, and `nearest join`)
preserve the left input's order and return a `TimeFrame` in ascending time-index
order. Both inputs must already be globally ordered by their time indexes.
For other joins, `as_timeframe` establishes global time order by sorting its
input when necessary.

The `on` list must contain one or more unqualified key entries. An unmapped
entry must be present under that name in both inputs; a mapped entry's left name
must be present in the left input and its right name in the right input.
The two columns of a key must be of the same kind: integer widths count as one
kind, and so do floating-point widths. Ibex never picks a common type for keys
of different kinds — cast one side. The check runs as soon as both input
schemas are known, before any data is read, and the error names the side, the
key and both types.
All three time-indexed joins require `TimeFrame` operands with globally
nondecreasing time indexes. An input with a decreasing timestamp is a runtime
error, even if its timestamps increase within each equality-key group. The
`on` list must pair the two time-index columns. Additional pairs are equality
keys.
By default each left row selects at most one right row within its group:

| Form | Right row selected |
|---|---|
| `asof join` | Last row at or before the left time |
| `forward asof join` | First row at or after the left time |
| `nearest join` | Closest time, choosing the later time on a tie and the last row at the chosen time |

Exact times match by default. Append `strict` immediately after the `on` key
or key list to exclude all rows at the left time. A left row with no eligible
right row has null right payloads.

Add `ties all` after the key list or after `strict` to return every right
row at the chosen timestamp in its equality group. The chosen timestamp
follows the same direction and strictness rules, including the later
timestamp preference for an equidistant nearest match. For each left row,
tied right rows appear in encounter order. The join retains an unmatched
left row once, with null right payloads. Cardinality declarations count the
expanded pairs. `ties all` requires all selected matches to be retained.

---

### 5.7 Scalar Subqueries

A `filter` predicate may compare a value against `scalar(<table expression>)`:
a subquery evaluated per *group of* outer rows, not per outer row.

```ibex
partsupp[
    filter ps_supplycost == scalar(
        supply[filter ps_partkey == outer(p_partkey), select { m = min(ps_supplycost) }]
    )
]
```

Read it as: keep an outer row only when its `ps_supplycost` equals the minimum
supply cost among the inner rows whose `ps_partkey` matches *that row's*
`p_partkey`.

**`outer(column)`** captures a column from the immediately enclosing query. It
is a correlation boundary, not a table alias and not a re-read of the outer
table. A bare column name inside a subquery resolves only in the subquery's own
scope — names never fall through to the enclosing query implicitly, so an inner
and an outer column may share a name without ambiguity.

**Shape.** The subquery is a block with a `select` clause and an optional
`filter` clause. The `select` must produce exactly one column, and that column
must be an aggregate. A `filter` may hold *capture equalities* —
`inner_column == outer(outer_column)`, in either order — alongside any number of
ordinary local predicates.

Captures need not name distinct columns. Two may share the outer column
(`a == outer(x) && b == outer(x)`: inner rows where both columns equal that
outer row's `x`) or the inner one (`a == outer(x) && a == outer(y)`: matching
only where the two outer values agree). An exactly repeated capture is
redundant and ignored.

**Correlated or not.** A subquery that captures with `outer(...)` is evaluated
per captured key. One that captures nothing is *uncorrelated*: a single value,
the same for every row, evaluated once and broadcast.

```ibex
// Uncorrelated: rows above the overall mean.
t[filter v > scalar(t[select { m = mean(v) }])]
```

Because the subquery must be an aggregate with no `by`, it collapses to exactly
one row, so an uncorrelated subquery can never multiply the rows it filters.

**Evaluation.** The subquery is *decorrelated*, never run once per outer row. A
correlated one becomes an aggregate grouped by the captured column, left-joined
back onto the outer rows; an uncorrelated one becomes a cross join against its
single row. That is also why a source used by both the outer query and the
subquery should be bound once (`let partsupp = parquet::read(...)`) and named
twice — one binding is one read.

**Empty inputs.** A subquery over no rows has the value its selected
expression has over no rows (Section 7.1), each aggregate in it taking its
own: `0` for `count()`, `count(col)`, `count_distinct(col)` and `sum(col)`,
its `default =` where it has one, and null otherwise. So
`select { m = max(w, default = 0) + 1 }` is `1` and
`select { m = max(w) + 1 }` is null. That holds both for an uncorrelated
subquery whose input is empty and for an outer row whose captured key matches
no inner row. A comparison against null is never true, so such a row is
dropped. A comparison against a count of `0` is an ordinary comparison:

```ibex
// Parts nobody supplies: kept, because their count is 0, not null.
part[filter 0 == scalar(supply[filter ps_partkey == outer(p_partkey), select { n = count() }])]
```

This is SQL's scalar-subquery behaviour, except that a sum over no rows is `0`
(SQL's is null). A key with no inner rows reaches the decorrelated plan as a
missing group, so its value is computed from the expression: arithmetic,
comparisons and null-propagating functions over a null are null, `coalesce`
takes its first argument that is not, and `is_null` answers. An expression
whose value over no rows this cannot decide (an `&&` or `||` over a null, a
function that handles null itself, a column read outside an aggregate) is
rejected; give each aggregate a `default =` instead.

**Result schema.** The subquery's value is not a column of the result. A filter
yields the rows it kept, never a wider table. Naming the columns that stay is
how that is enforced, so the enclosing query's schema must be statically known:
over a source with no schema, ascribe one (`src as DataFrame<{...}>`).

Not yet supported, each rejected with a diagnostic:

```ibex
outer(p_partkey);                             // no enclosing subquery
scalar(part[select { a, b }]);                // more than one result column
scalar(t[filter x > outer(y), select {...}]); // capture must be an equality
update { x = scalar(...) };                   // only filter comparisons, for now
t[filter b == 1 + scalar(...)];               // must be one whole side of the comparison
```

Only one level of correlation is supported: an `outer(...)` inside a subquery
refers to the query enclosing it, and subqueries do not nest.

`scalar` keeps its two-argument form — `scalar(table, column)` extracts a value
from a one-row table (Section 12). Arity tells the two apart.

A subquery whose aggregate is null (no rows, or only null values, for anything
but a count) yields a **null scalar** (Section 6.7); in `filter … == scalar(…)`
the comparison is then null and the row is dropped (Section 3), matching SQL.

Per outer row the subquery is one ungrouped aggregate, so it always has one
row: over no matching inner rows a count is 0 and an aggregate with
`default = d` (§7.1) is `d`, as it would be on its own. `scalar()` here
takes no `default` of its own; put it on the aggregate:

```
t[filter v >= scalar(u[filter k == outer(k), select { m = max(w, default = 0) }])]
```

### 5.8 Exists Subqueries

A `filter` predicate may test whether *any* inner row relates to the outer row:

```ibex
orders[filter exists(lineitem[filter l_orderkey == outer(o_orderkey) && l_commitdate < l_receiptdate])]
customer[filter !exists(orders[filter o_custkey == outer(c_custkey)])]
```

Read the first as: keep an order when at least one of its line items arrived
late. `!exists(...)` keeps exactly the rows `exists(...)` drops. `outer(...)`
captures work as in Section 5.7.

**Shape.** The subquery is a block with exactly one `filter` clause and no
`select` — it asks only whether a matching row exists, so there is nothing to
select. The filter must hold at least one capture equality
(`inner_column == outer(outer_column)`, in either order) and may hold any
number of local predicates over the subquery's own columns. Captures may share
an outer or an inner column, as in Section 5.7.

`exists(...)` is a Bool, so it composes like one — under `||`, negated
inside a larger expression, or as a whole `&&` conjunct:

```ibex
orders[filter o_orderpriority == "1-URGENT" || exists(lineitem[filter l_orderkey == outer(o_orderkey)])]
```

**Evaluation.** The subquery is decorrelated, never run per outer row; the
local predicates filter the inner side first. How it is joined depends on
where it stands:

- As a **whole `&&` conjunct**, `exists` is a **semi join** on the captured
  columns and `!exists` an **anti join** — the same plan as writing the join by
  hand:

  ```ibex
  orders semi join lineitem[filter l_commitdate < l_receiptdate] on { o_orderkey = l_orderkey }
  ```

- **Anywhere else** in the predicate it is a **mark join**: the inner rows are
  counted per captured key, that count is left-joined onto the outer rows, and
  `exists` reads as "the count is not null".

Either way an outer row is kept at most once however many inner rows match
it, and nothing is added to the result's schema. A semi join adds no column at
all, so a whole-conjunct `exists` works over any enclosing query. A mark join
adds one that is projected back off, which — as for `scalar(...)` (Section
5.7) — requires the enclosing query's schema to be statically known.

**Nulls.** `exists` is never null: it is true or false. An outer row whose
captured key is null matches no inner row (`k == null` is never true), so
`exists` is false for it and `!exists` true. This differs deliberately from
`scalar(...)`, which is null when nothing matches.

Not yet supported, each rejected with a diagnostic:

```ibex
exists(t[filter k == outer(j), select { k }]);    // no select clause
exists(t[filter x > 0]);                          // no capture: uncorrelated
exists(t[filter k == outer(j) && x != outer(y)]); // every capture must be an equality
t[filter a > scalar(...) || exists(...)];         // split scalar and a non-conjunct exists with &&
update { flag = exists(...) };                    // only in filters, for now
```

---

## 6. Column Resolution Rules

### 6.1 Resolution Order

Inside a DataFrame block `E[clauses]`, identifiers within clause expressions
are resolved as follows:

1. **Column scope.** The identifier is matched against the schema of `E`. If a
   column with that name exists, the identifier resolves to a column reference.

2. **Lexical scope.** If no column matches, the identifier is matched against
   enclosing `let` bindings, from innermost to outermost.

3. **Built-in scope.** If no lexical binding matches, the identifier is matched
   against built-in function names.

4. **Error.** If no match is found in any scope, it is a compile-time error.

A qualified name (`csv::read(...)`) is the exception: it is looked up only
among declarations, never in column or lexical scope, so no column or binding
can shadow it. A call to a bare name may resolve through `using` at the lexical
level. See Section 11.7.

```
let threshold = 100.0;
let result = trades[filter price > threshold];
//                         ^^^^^   ^^^^^^^^^
//                         col     lexical
```

### 6.2 Shadowing and the Scope-Escape Operator `^`

A column name may shadow a lexical binding. When this occurs, bare identifiers
resolve to the column. The **scope-escape operator** `^` bypasses column scope
and resolves the identifier directly in lexical scope:

```
let price = 50.0;
let result = trades[
    filter price > ^price,      // 'price' = column; '^price' = lexical (50.0)
];
```

`^` is a prefix restricted to bare identifiers. It is **not** a general unary
operator — `^(expr)`, `^42`, and `^f(x)` are parse errors. Only `^IDENT` is
valid.

**Resolution of `^IDENT`:**

1. The identifier is matched against enclosing `let` bindings (lexical scope).
2. If no lexical binding matches, it is matched against built-in function names.
3. Column scope is **never** consulted.
4. If no match is found, it is a compile-time error.

Using `^` outside a DataFrame block is permitted but redundant — it resolves
identically to the bare identifier since there is no column scope to bypass.

Shadowing without `^` does **not** generate a warning. The resolution rule is
deterministic: bare identifiers prefer column scope; `^` identifiers skip it.

### 6.3 Qualified Access

Qualified column access (`df.price`) is **not supported**. Column references
are only valid inside a block whose operand defines that column. This prevents
ambiguity when multiple DataFrames are in scope and eliminates the need for
join-qualified column resolution in v0.1.

### 6.4 Nested Blocks

Block expressions may appear inside clause expressions:

```
let result = outer[
    filter price > inner[select { threshold = max(price) }],
];
```

Each block introduces its own column scope. Inside the inner block, identifiers
resolve against the inner DataFrame's schema. Inside the outer block (but
outside the inner block), identifiers resolve against the outer DataFrame's
schema.

Nested blocks are allowed but discouraged for readability. Prefer `let`
bindings:

```
let threshold = inner[select { threshold = max(price) }];
let result = outer[filter price > threshold];
```

### 6.5 Field-List Name Binding

In `select` and `update` field lists, the left-hand side of `=` introduces a
new column name. This name is in scope within the same field list, left to
right, so the below is valid

```
trades[select { x = price * 2, y = x + 1 }]
```

but the reverse order is not:

```
// error: update: column 'x' not found in input
trades[select { y = x + 1, x = price * 2 }]
```

### 6.6 Static Validation of Column References

When the schema of a block's operand is **statically known and closed** (a
`Table { ... }` literal, an exact `as`-ascribed expression — Section 3.6 — a
typed reader, a `let`-bound table built from any of these, or a pipeline over
one), a reference to a column the operand does not provide is reported as a
**compile-time (lowering) error** rather than a runtime one. A `let`-bound
table carries its schema into the statements that follow it.

The **column-only** positions — `select`/`order`/`rename` targets, `by` group
keys, and aggregate source columns — are always validated this way: a name there
can only be a column.

In `filter` predicates and computed `select`/`update` expressions a bare name
may instead resolve to a lexical binding (per the resolution order above). These
positions are validated when the complete set of in-scope binding names is
available (as in the REPL): a reference is rejected only when it is neither a
column of the operand nor any in-scope binding. A reference that resolves to a
binding (e.g. `filter price > threshold`) is accepted.

When the operand's schema is not statically known (e.g. an I/O source without an
ascription), or is **open** (a `*` wildcard schema, which permits unlisted
columns), these references are validated at run time as before — an absent name
is not provably missing when extra columns may exist.

### 6.7 Null Scalars

A scalar binding may be null. It carries a value of its scalar type together
with a validity bit, exactly as a column cell does; a null binding is one whose
validity bit is clear.

Null scalars arise from `scalar()` on a null cell or an empty one-argument
subquery (Section 12.2), from a scalar-context aggregate over no valid
observations (`scalar(t[select { m = mean(x) }])` on an empty `t`), and from an
extern whose declared return type admits null.

A null scalar **propagates** through arithmetic, comparison, scalar functions,
and `${}` interpolation under the ordinary null rules of Section 3
(`null + x = null`, `null > x = null`, `abs(null) = null`,
`` `px=${null}` `` evaluates to null). `is null` / `is not null`, `coalesce`, and
`fill_null` consume it. A cast of null is null of the target type, which is
how a typed null is written: `Int64(NULL)`.

A null scalar's type is the type of what produced it: the column `scalar()`
read, the aggregate, the cast, the other arms of a `case`, the declared return
type of a function or extern. A bare `NULL` has none, so a declaration gives it
one: `let x: Int64 = NULL;` binds a null Int64, as does passing `NULL` to an
`Int64` parameter or returning it from a function declared `-> Int64`; a
`case` arm's `NULL` takes its sibling arms' type. A `NULL` nothing types --
`NULL;`, `let x = NULL;` -- is an error: there is no untyped null value. The type is checked like a value's (`let s: String =
Int64(NULL);` is an error), and a null binding behaves as its type in an
expression (`t[update { y = n + 1 }]` is an Int64 column of nulls).

A null scalar is a **runtime error** only where a value must be present:

- a row-count expression — `take`, `head`, `tail`, `rep`'s length, a `Table(n)` /
  `Series(n)` dimension, an RNG shape argument;
- a per-call rolling window size (`__window_n` / `__window_ns`);
- an argument to an extern parameter that is not declared nullable — checked
  statically where provable, otherwise at the call.

It is **not** an error as the right-hand side of a `filter` comparison: the
comparison is then null and the row is dropped (Section 3), which matches SQL's
scalar-subquery behaviour.

---

## 7. Aggregation Rules

### 7.1 Aggregate Functions

The following built-in functions are **aggregate functions**. They consume a
`Series<T>` (the full column or a per-group slice) and produce a scalar:

| Function              | Input              | Output     | Notes |
|-----------------------|--------------------|------------|-------|
| `sum(col)`            | `Series<Numeric>`  | Same numeric type | Sums the **non-null** values; `0` of the result type (not null) for a group with none, as an empty sum is. |
| `sum_or_null(col)`    | `Series<Numeric>`  | Same numeric type | As `sum`, but returns null when the group has no non-null values, including an empty ungrouped input. |
| `mean(col)`           | `Series<Numeric>`  | `Float64`  | |
| `min(col)`            | `Series<T>`        | `T`        | `T` is numeric, `Date`, `Timestamp` or `String` (including categorical). Strings compare byte-wise, i.e. by UTF-8 code point, so `"Z" < "a"`; dates and timestamps chronologically. |
| `max(col)`            | `Series<T>`        | `T`        | As `min`. Over Float64 both skip NaN unless every value is NaN. |
| `sql_min(col)`        | `Series<T>`        | `T`        | `min` with NaN ranked above every number, as in SQL; always the same result as `min`. |
| `sql_max(col)`        | `Series<T>`        | `T`        | `max` with NaN ranked above every number, as in SQL: NaN when any value is NaN. Otherwise as `max`. |
| `count()`             | (none)             | `Int64`    | Counts rows in the group, nulls included. |
| `count(col)`          | `Series<T>`        | `Int64`    | Counts the **non-null** values of `col`; `0` (not null) for a group with none. The argument must be a column name. |
| `count_distinct(col)` | `Series<T>`        | `Int64`    | Counts the number of **distinct non-null** values of `col` in the group; `0` (not null) for a group with none. `T` may be any scalar type. |
| `first(col)`          | `Series<T>`        | `T`        | Any of `min`'s types, and `Bool`. |
| `last(col)`           | `Series<T>`        | `T`        | As `first`. |
| `median(col)`         | `Series<Numeric>`  | `Float64`  | Middle value; null rows are ignored. Even-length groups return the average of the two middle values. NaN ranks above every number (as in `order`), so the result is NaN exactly when a middle position holds a NaN. |
| `quantile(col, p)`    | `Series<Numeric>`  | `Float64`  | Linear-interpolation quantile at `p` ∈ [0, 1], a numeric literal: position `p·(n − 1)` among the `n` non-null values, interpolated between its two neighbours. Null rows are ignored; NaN ranks as in `median`, so interpolating towards a NaN gives NaN, while an exact position below the NaNs gives that value. `quantile(col, 0.5)` is `median(col)`. |
| `std(col)`            | `Series<Numeric>`  | `Float64`  | Sample standard deviation (denominator n − 1). Returns null for groups with fewer than 2 non-null values. |
| `ewma(col, alpha)`    | `Series<Numeric>`  | `Float64`  | Exponentially weighted moving average. `alpha` ∈ (0, 1] is a numeric literal; rows are processed in storage order within each group. Returns null if the group is empty. |
| `cov(x, y)`           | `Series<Numeric>` × 2 | `Float64` | Sample covariance (denominator n − 1) over the rows where **both** `x` and `y` are non-null. Returns null for groups with fewer than 2 such rows. Either argument may be an expression. |
| `corr(x, y)`          | `Series<Numeric>` × 2 | `Float64` | Pearson correlation over the same rows as `cov`. Returns null for groups with fewer than 2 such rows, or where `x` or `y` is constant (SQL's `CORR` rule). |
| `corr_or_nan(x, y)`   | `Series<Numeric>` × 2 | `Float64` | As `corr`, but `NaN` wherever `corr` is undefined over at least one complete pair (a single pair, a constant `x` or `y`, a `NaN` input), as Polars and NumPy return; null only for a group without any complete pair. |
| `join_text(col, separator)` | `Series<String>` | `String` | The **non-null** texts in the order of the rows, with `separator`, a text literal, between them. Null for a group with none. Other types convert first: `join_text(String(x), ", ")`. |

`Numeric` denotes `Int32 | Int64 | Float32 | Float64`.

**Empty input.** Without `by`, the whole input is one group, even when it has
no rows: the result is always exactly one row. Over no rows `count()`,
`count(col)`, `count_distinct(col)` and `sum(col)` are `0`; `sum_or_null(col)`
and every other nullable aggregate are null, and expressions over them follow
from that (`mean(x) / 7.0` is null). With `by`, groups come from the rows that
exist, so an empty input has no groups and the result has no rows. `sum_or_null`
matches SQL's null-on-empty `SUM`; `sum` retains Ibex's total semantics.

```
t[filter false, select { n = count(), s = sum(v), m = mean(v) }]   // 1 row: n = 0, s = 0, m = null
t[filter false, select { n = count() }, by g]           // 0 rows
```

**`default =`.** An aggregate that can have no answer (an empty or all-null
group, too few values for a statistic, a constant side of `corr`) takes a
named argument `default`, the value it gives there instead of null:
`mean`, `min`, `max`, `sql_min`, `sql_max`, `first`, `last`, `median`,
`quantile`, `std`, `skew`, `kurtosis`, `cov`, `corr` and `ewma`. It is not a
null filler: these aggregates skip nulls, so they are null exactly when they
have no answer, and `f(x, default = d)` is `coalesce(f(x), d)`. The default is
one of:

- a constant of the aggregate's result type (an integer literal widens to a
  `Float64` or `Decimal` result); the result is then never null;
- `null`, which keeps the aggregate's own null and says so;
- `panic("message")`, which poisons each group with no answer (§2.7): the
  query fails only if such a group is collected;
- `panic`, the same with a message that names the call as written:
  `mean(px, default = panic)` fails with `panic: mean(px) has no answer`. The
  message may be left out wherever a built-in function or a cast takes
  `default =`, and nowhere else.

```
t[select { lo = min(px, default = 0.0), sd = std(r, default = 0.0) }, by sym]
t[select { first_fill = first(px, default = panic("no price")) }, by sym]
t[select { m = mean(px, default = panic) }]
```

It applies wherever the aggregate stands: grouped or not, in `select`,
`update` and `resample`. `count`, `count()`, `count_distinct` and `sum` always
have an answer and refuse one; `first_null`, `last_null`, `corr_or_nan` and the other
built-ins refuse it too (not yet supported), rather than ignore it. `lag`/`lead`
(§9.4), the rolling functions (§9.3), the casts (§3) and `scalar()` (§12.2)
take their own.

**When a default is needed.** A call to a function that can have no answer
needs `default =` unless the compiler proves it always has one. For now a
call that needs one and has none is an **error**, reported with every such
call of the script, before anything runs. The proofs are:

| The call | Has an answer when |
|---|---|
| `min`, `max`, `sql_min`, `sql_max`, `first`, `last`, `mean`, `median`, `quantile`, `ewma` | its column is never null (§6.7: a literal, a `coalesce` with a present fallback, a column a `filter` proved present, a generator such as `rand_normal`, `seq` or `rep` over present arguments, a column declared without `?` in a schema (Section 3.6), ...) **and** its group is never empty |
| the same, as `rolling_*` | its column is never null (a window holds its own row) |
| `std`, `skew`, `kurtosis`, `cov` | ungrouped, every column it reads is never null, and the input provably has at least 2 (3, 4, 2) rows (a `Table(n)` or literal table, through operators that keep every row) |
| `corr`, the same per group, and the rolling forms | never proved: a group's size is unknown, and `corr` has no answer for a constant side |
| `lag`, `lead` | never proved: the edge rows have no row at the offset |

A group is never empty under `by` and `resample` (each group or bucket is
made by its rows), in an `update` (the row's own group holds it), and
ungrouped when the input provably has at least one row: a literal table with
rows, an ungrouped aggregate, or either of those through operators that keep
every row (`update`, `order`, `select` of columns, `rename`, a left join's
left side). A `filter` or a scanned source proves no row, so an ungrouped
aggregate of a table read from a file needs a default, as `SELECT min(x) FROM t`
is null over an empty `t`.

A proof comes from the program, never from the data. That a file's footer
counts no nulls in a column, or that a table bound earlier has no null or has
rows, is true of this file today; the next one may differ, and a script that
runs today must not be rejected tomorrow for it. Such facts still let the
engine skip work (the `?` check above), but whether a script is accepted
depends only on what it states: a schema (`as`, a typed `let`, an `extern`
declaration's or a function's table type, or the Arrow schema of a table a
host passes in, where a field with `nullable=False` is declared without `?`)
and what its own operators prove (a literal table, a filter, a generator).
Arrow does not enforce `nullable=False`, so the import does: a null in such a
field is an error that names the column and the row. A table bound by `let` carries what its
expression states into the statements that read it. The same script is then
accepted or rejected alike in the REPL, as a script and by `ibex_compile`, and
a column declared without `?` that turns out to hold a null fails where the
declaration is checked, naming the column and the row.

```
let t = parquet::read("prices.parquet");                     // no nulls today
t[select { m = min(px) }, by sym]                            // error: px may be null
let p = parquet::read("prices.parquet") as { sym: String, px: Float64 };
p[select { m = min(px) }, by sym]                            // proved, and checked
```

A call states its fallback with `default =` (a value, `null` or `panic`), or
by standing inside a `coalesce` with a later argument. And a call that is a
direct operand of a comparison which is a top-level conjunct of a `filter`
(joined to the rest only by `&&`, with no `!`, `||` or `case` above it) needs
none: no answer is null there, and the row does not match.

```
t[select { m = min(px) }, by sym]                            // error: px may be null
t[filter !is_null(px)][select { m = min(px) }, by sym]       // proved
t[select { m = min(px, default = null) }, by sym]            // stated
t[filter px > lag(px, 1)]                                    // a top-level comparison
t[update { up = px > lag(px, 1) }]                           // error
```

All other functions (user-defined externs, built-in scalars) are **scalar
functions**.

### 7.2 Grouped Select Well-formedness

When `by` and `select` are both present, the block performs aggregation. Each
field in the `select` clause must satisfy the **aggregation well-formedness
rule**:

> Every column reference in the field expression must either:
>
> **(a)** name a grouping key column (listed in the `by` clause), or
>
> **(b)** be contained (at any depth) within the argument list of an aggregate
>     function call.

**Valid examples:**

```
// 'symbol' is a group key; sum() is aggregate
df[select { symbol, total = sum(volume) }, by symbol]

// Arithmetic on aggregate results is permitted
df[select { symbol, adjusted = sum(price) + 1.0 }, by symbol]

// Multiple columns inside one aggregate
df[select { symbol, notional = sum(price * volume) }, by symbol]
```

**Invalid examples:**

```
// 'price' is not a group key and not inside an aggregate
df[select { symbol, price }, by symbol]       // ERROR

// 'volume' is bare (not a group key, not aggregated)
df[select { x = sum(price) + volume }, by symbol]  // ERROR
```

### 7.3 Nested Aggregates

Aggregate function calls must **not** contain other aggregate function calls:

```
df[select { x = sum(mean(price)) }, by symbol]  // ERROR: nested aggregate
```

To compose aggregations, use intermediate `let` bindings or separate block
expressions.

### 7.4 Grouped Update

When `by` and `update` are both present, expressions in `update` are evaluated
**per group** and the results are broadcast back to every row in the group:

```
df[update { group_avg = mean(price) }, by symbol]
```

Each row receives the `mean(price)` of its group. Unlike `select` (Section
7.2), an `update` keeps every row, so an expression may read a row's own
columns around an aggregate: `update { dev = price - mean(price) }, by symbol`
subtracts each row's group mean from its own price.

Without `by`, an aggregate in an `update` treats the whole input as one group,
as in `select` (Section 7.5), and its result is broadcast to every row:

```
df[update { share = qty / sum(qty) }]
```

A guarded update's aggregate reads every row of its group, the rows its guard
rejects included (Section 5.3). An aggregate in a `filter` predicate is an
error.

The groups are decided once, from the rows as the update receives them. Its
fields still run in order (Section 5.3), so a field reads the values the
fields before it produced, a new key value included, but no field moves a row
to another group: in `update { g = 1, s = sum(x) }, by g` each row's `s` is
the sum over its original group `g`, not over the whole table.

### 7.5 Ungrouped Aggregation

Aggregate functions may appear in `select` **without** a `by` clause. In this
case, the entire DataFrame is treated as a single group. The result is a
single-row DataFrame:

```
df[select { total = sum(price), n = count() }]
// Result: DataFrame with one row
```

The aggregation well-formedness rule still applies: mixing bare column
references with aggregate functions is an error.

```
df[select { symbol, total = sum(price) }]  // ERROR: 'symbol' is bare
```

---

## 8. Inline Table Construction

The `Table { ... }` expression constructs a `DataFrame` from column definitions
without requiring an extern data source. Column values may be inline series
literals **or** arbitrary Ibex expressions that evaluate to a series or table.

### 8.1 Syntax

```
Table { col_name = expr, col_name = expr, ... }   // literal form
Table(n)                                          // empty n-row frame
```

In the **literal form** each `expr` is either a **series literal** `[v, v, ...]`
or any expression that produces a series or table from which the column value is
extracted.

The **`Table(n)` form** produces an empty frame with `n` rows and no columns,
where `n` is any expression evaluating to a non-negative `Int64`. It is the
canonical scaffold for data generation: a subsequent `update`/`select` fills it
with columns sized to `n` rows, so RNG, `rep`, and sequence generators have a
row count to emit against:

```
Table(4000)[update { i = seq(), x = rand_normal(0.0, 1.0), g = rep([0, 1, 2]) }]
```

A bare `Table(n)` displays as `rows: n` with no columns; once any column is
added the row count is carried by the columns as usual.

`Table` is a **contextual keyword**: it is only recognised as a constructor
when immediately followed by `{` (literal form) or `(` (row-count form). It is
not reserved and can be used as a regular binding or function name in other
positions.

### 8.2 Series-Literal Columns

The simplest form uses inline series literals:

```
let t = Table {
    symbol = ["AAPL", "GOOG", "MSFT"],
    price  = [150.0, 140.0, 300.0],
    volume = [1000, 2000, 1500],
    active = [true, false, true],
};
```

Supported element types and their inferred column types:

| Literal kind    | Inferred column type  |
|-----------------|-----------------------|
| Integer (`42`)  | `Int64`               |
| Float (`3.14`)  | `Float64`             |
| Boolean         | `Bool`                |
| String          | `String`              |
| `date "…"`      | `Date`                |
| `ts "…"`        | `Timestamp`           |

All elements within one series literal must have the same literal kind; mixing types
is a lowering error. Duration literals (`1m`, `30s`) are not valid array
elements.

`null` may appear as an element, producing a null cell — it clears that row's
validity bit (Section 3.5) rather than storing a value:

```
Table {
    symbol = ["AAPL", null, "MSFT"],   // String, row 1 null
    price  = [150.0, 140.0, null],     // Float64, row 2 null
}
```

`null` carries no type of its own, so the column's type comes from its first
non-null element and a `null` in a column of any other kind is not a type
mismatch. A column whose elements are *all* `null` has no type to take, and
falls back to `Int64` — the same default `col = []` uses:

```
Table { a = [null, null] }   // Int64, both rows null
```

### 8.3 Expression Columns

Any expression that produces a **Series** or **Table** may be used as a column
value. Series values are used directly. For table values, the column is
extracted from the result table using the following rule:

1. If the result table has **exactly one column**, that column is used
   (regardless of its name in the source table).
2. If the result table has **multiple columns**, the column whose name matches
   the definition name is used.
3. If neither applies, an error is returned.

This allows extracting columns by name from an existing table expression:

```
// Assemble aligned columns from an existing table expression.
// A multi-column result is matched by the constructor column name.
let quotes = Table {
    symbol = ["AAPL", "AAPL", "GOOG"],
    price  = [150.0, 155.0, 140.0],
    qty    = [10, 20, 15]
};
let enriched = Table {
    symbol   = quotes,
    price    = quotes,
    notional = quotes[select { notional = price * qty }]
};
```

Columns may also reference a multi-column binding directly by name, so long
as the binding contains a column matching the definition name:

```
// prices has columns: symbol, price, volume
Table {
    symbol = prices,   // extracts 'symbol' from prices
    price  = prices    // extracts 'price' from prices
}
```

Literal and expression columns may be freely mixed within the same constructor:

```
let benchmark = Table {
    label = ["average price"],                          // series literal
    value = quotes[select { value = mean(price) }] // expression
};
```

### 8.4 Constraints

1. **Equal column lengths.** Every column in the constructor must have the
   same number of rows, whether the value is a series literal or an expression.
   A mismatch is detected at interpret time and returns an error.

2. **No duration literals in arrays.** Duration values (e.g. `1m`, `30s`) are
   not valid elements inside `[...]`.

3. **Expression must resolve to a column.** If an expression produces a
   multi-column table with no column matching the definition name, an error is
   returned.

### 8.5 Usage

The result is an ordinary `DataFrame` and can be used anywhere a `DataFrame`
is expected — including as the input to `as_timeframe`, joins, and block
operations:

```
// Filter and aggregate inline data
Table { x = [1, 2, 3, 4, 5] }[filter x > 3, select { x }];

// Promote to TimeFrame
let tf = as_timeframe(
    Table { ts = [1000, 2000, 3000], price = [10, 20, 30] },
    "ts"
);

// Assemble columns from separate pipelines
let report = Table {
    symbol  = prices[select { symbol }],
    avg_px  = prices[select { avg_px = mean(price) }, by symbol],
};

// Join an inline reference table with a loaded DataFrame
let ref = Table { symbol = ["AAPL", "GOOG"], tier = [1, 2] };
prices join ref on symbol;
```

An empty constructor `Table { }` produces a zero-row, zero-column DataFrame.
An empty array `col = []` produces a zero-row `Int64` column by default.

### 8.6 IR Representation

The lowerer converts `Table { ... }` into a `ConstructNode` containing a list
of `ConstructColumn` entries. Each entry holds the column name and **either**:

- `std::vector<ir::Literal>` — for array-literal columns (non-null, `expr_node` is null), or
- `std::unique_ptr<ir::Node> expr_node` — for expression columns (non-null, `elements` is empty).

Expression columns are evaluated recursively by the interpreter; the resulting
`runtime::Table` is immediately scanned for the target column. The interpreter
materialises the whole `ConstructNode` into a `runtime::Table` with no external
registry lookup required for literal columns.

---

## 9. TimeFrame Extensions

### 9.1 TimeFrame Construction

A `TimeFrame` is created from a `DataFrame` by designating a `Timestamp` or
`Date` column as the time index:

```
let tf = as_timeframe(trades, timestamp);
```

The second argument names a column of the first argument, either as an
unqualified identifier or as a string literal (`"timestamp"`). An identifier is
always the column, even when a binding has the same name. The column keeps its
type, except that an `Int` column is read as nanoseconds since the epoch and
becomes a `Timestamp`; any other type is an error. The resulting `TimeFrame` maintains the
sortedness invariant: rows are ordered by the index column in ascending order.
If the input is not sorted, `as_timeframe` sorts it.

The `index` clause (Section 5.3) also creates one: `trades[index timestamp]`, or
`trades[index { symbol, timestamp }]` to keep each symbol's rows together.

**The index may not contain nulls.** A `TimeFrame`'s contract is an ordering on
its time index, and a null has no position in time — it is neither before nor
after anything, so every operator that reads the index (`asof join`, `window`,
`resample`) would be asking a question with no answer. `as_timeframe` rejects a
null in the index rather than sorting it to one end and letting each of those
operators decide separately what it means. Drop or fill the nulls first:

```ibex
let tf = as_timeframe(trades[filter timestamp is not null], timestamp);
```

The restriction is on the index only. Every other column of a `TimeFrame` may
be null as usual.

### 9.2 Duration Literals

Duration literals specify time spans for windowing and tolerance parameters:

| Suffix | Unit         | Nanoseconds            |
|--------|--------------|------------------------|
| `ns`   | nanosecond   | 1                      |
| `us`   | microsecond  | 1,000                  |
| `ms`   | millisecond  | 1,000,000              |
| `s`    | second       | 1,000,000,000          |
| `m`    | minute       | 60,000,000,000         |
| `h`    | hour         | 3,600,000,000,000      |
| `d`    | day          | 86,400,000,000,000     |
| `w`    | week         | 604,800,000,000,000    |
| `mo`   | month        | none (calendar)        |
| `y`    | year         | none (12 months)       |

`mo` (not `m`) distinguishes months from minutes. Month and year durations are
calendar-aware: `1mo` from Jan 15 means Feb 15, not a fixed nanosecond count.
They may only appear in `resample` and `window` clauses, as the window of a
rolling call, and in `tolerance` arguments, not in arithmetic. The longest is
285 years.

**The grid.** `resample` and `window … aligned` cut time into buckets that count
from the start of 1970: those of a day or less begin at midnight 1970-01-01, those
of a whole number of weeks (`1w`, `2w`, and so also `7d`) on Monday 1970-01-05, and
those of months and years in January 1970. So a `1w` bar starts on a Monday, a
`1mo` bar on the first of a month, a `3mo` bar is a quarter and a `1y` bar a year,
the same starts as `date_trunc` gives (Section 12). On a zoned time index both cut
at these times on the local clock.

In an expression, a duration literal of any other unit is an `Int64`, its number
of nanoseconds. There is no duration column type: `filled - sent` is an `Int64`
column, and `(filled - sent) / 1h` gives hours as a `Float64`. A literal that
does not fit in an `Int64` is an error.

Dates count days, not nanoseconds, so an arithmetic or comparison that mixes a
duration literal with a `Date` or a difference of two is a type error: write
`date + 1`, not `date + 1d`, and `a - b > 7`, not `a - b > 7d`. This check reads
the expression it is in. A duration bound with `let`, or a day count stored in a
column, is a plain `Int64`.

### 9.3 Window Clause

The `window` clause specifies a lookback duration for rolling computations:

```
tf[window 5m, update { avg_5m = rolling_mean(price) }]
```

**Semantics.** For each row at time `t`, the window defines the range
`(t - duration, t]` — half-open on the left, closed on the right — a *trailing*
window whose left edge tracks each row's own timestamp. Rolling functions
operate on the subset of rows within this range.

The left edge is exclusive so that a duration means the same thing to `window`
as it does to `resample`: over a regular grid of spacing `s`, both `window k·s`
and a `resample k·s` bucket span exactly `k` rows. A closed left edge would make
the window span `k + 1` and give consecutive windows an overlapping endpoint.
Note this differs from SQL's `RANGE BETWEEN INTERVAL … PRECEDING AND CURRENT
ROW`, which is closed on both ends; it matches the pandas and Polars default
(`closed="right"`).

A window of months, as `window 1mo`, starts after the same day and time that many
months before the row: at Mar 15 09:00 it holds the rows after Feb 15 09:00. Where
that month has no such day it starts after the month's last instant, so at Mar 31
it holds all of March. On a zoned time index the day and time are those of the local
clock.

**A guard.** `where <guard> update` works in a window as anywhere else
(Section 5.3): every rolling call and aggregate, in the guard or a field, reads
its row's whole range, including rows the guard rejects. Only the rows the
guard selects are assigned. In the guard or an assignment, `rank(x)` ranks
the whole group (the whole input without `by`). For example, `sum(rank(x))`
sums those ranks over each row's range.

```
tf[window 5m, where price > 0 update { avg_5m = rolling_mean(price) }]
```

**`aligned`.** Adding `aligned` snaps the window to the grid of
Section 9.2 instead: for a row at time `t` the range runs from the start of its
bucket to `t`. Its left edge *is* closed, unlike the sliding form above — a row landing
exactly on a bucket boundary belongs to that bucket, which is what makes the
range agree with `resample`'s `[start, start + duration)`. The window
**resets on each grid boundary** (`…:00.000, :00.010, …` for a
`10ms` window) rather than sliding continuously. This is the bar-in-progress
view — combined with `select`, each row is the OHLC accumulated since the current
bucket opened, and the last row of each bucket equals that bucket's `resample`
bar. On a zoned time index the grid is the local one of `resample` (Section 2.4).

```
tf[select { open  = first(price), high = max(price),
            low   = min(price),  close = last(price) }, by symbol, window 10ms aligned]
```

`resample` accepts `aligned` too, for symmetry; resample buckets are already
on that grid, so it has no additional effect there. Empty grid buckets (no
ticks) simply produce no rows — there is no gap-filling.

**Constraint.** `window` with a duration requires a `TimeFrame` (constraint C12)
with nondecreasing time within each window partition (Section 9.5). Using it on a
`DataFrame` is an error.

**Rows.** `window N rows` measures the window in rows: the row itself and the
`N - 1` before it, or as many as there are, in the order of the table (after
`order` or `index` in the same block). With `by` it counts within the group. It
needs no time index and works on a `DataFrame`:

```
df[window 20 rows, update { m20 = mean(price), hi20 = max(price) }, by symbol]
```

It is the same as giving every rolling call in the clause the per-call window `N`
(Section 9.4). A call with a window of its own keeps that one. `N` is an integer
literal of at least 1, and `row` may be written for `rows`; neither word is
reserved. The clause goes with `update`, guarded or not, or `select`. `aligned`,
`window_start()` and `window_end()` are about time, and are errors here.

### 9.4 Temporal Functions

The following functions are available inside `window`-scoped blocks. Rolling
functions require a window — either an active `window` clause or a per-call
window argument (below); `lag` and `lead` do not.

**Rolling aggregates:**

| Function                   | Description                                                         |
|----------------------------|---------------------------------------------------------------------|
| `rolling_sum(col)`         | Sum within window                                                   |
| `rolling_mean(col)`        | Mean within window                                                  |
| `rolling_min(col)`         | Minimum within window                                               |
| `rolling_max(col)`         | Maximum within window                                               |
| `rolling_count()`          | Row count within window                                             |
| `rolling_median(col)`      | Median within window (`Float64`); O(n log w) via sliding two-heap  |
| `rolling_std(col)`         | Sample standard deviation within window (`Float64`; null when fewer than 2 non-null values) |
| `rolling_ewma(col, alpha)` | EWMA within window (`Float64`); skips nulls and returns null if no non-null values remain; `alpha` is a numeric literal |
| `rolling_quantile(col, p)` | Quantile `p` within window (`Float64`); `p` is a numeric literal    |
| `rolling_skew(col)`        | Sample skewness within window (`Float64`)                           |
| `rolling_kurtosis(col)`    | Excess kurtosis within window (`Float64`)                           |
| `rolling_cov(x, y)`        | Sample covariance over the window's rows where both `x` and `y` are non-null (`Float64`; null when fewer than 2) |
| `rolling_corr(x, y)`       | Pearson correlation over the same rows (`Float64`; null when fewer than 2, or where `x` or `y` is constant) |
| `rolling_beta(y, x)`       | Slope of the least-squares line of `y` on `x` over the same rows, `cov(y, x) / var(x)` (`Float64`; null when fewer than 2, or where `x` is constant) |
| `rolling_first(col)`       | Value at the window's leading edge (first in-window row); any type   |
| `rolling_last(col)`        | Value at the window's trailing edge (the current row); any type      |
| `window_start()`           | Nominal start of the current row's window (time-index type)         |
| `window_end()`             | Nominal end of the current row's window (time-index type)           |

Rolling functions are **aggregate-like**: they produce one scalar per row
(evaluated over the window) and are valid in both `select` and `update`.
`rolling_ewma` starts from the first non-null value in each window. Each later
non-null value `x` advances the result as `e = (1 - alpha) * e + alpha * x`.
Null rows still occupy positions in count windows and time in duration windows,
but do not seed, decay, or otherwise update the EWMA. A valid NaN propagates
while it remains in the window; the result recovers after it expires.
For Decimal inputs, `rolling_sum` returns `Decimal(38, s)`; `rolling_min`,
`rolling_max`, `rolling_first`, and `rolling_last` preserve `Decimal(p, s)`.
The statistical rolling functions still require an explicit `Float64` cast.

`rolling_cov`, `rolling_corr` and `rolling_beta` read two `Int64` or `Float64`
columns, and a per-call window comes after both: `rolling_corr(x, y, 20)`. They
answer as `cov` and `corr` do over the rows of the window (Section 7.1), and in a
`window` block `cov(x, y)` and `corr(x, y)` mean the rolling functions. In
`rolling_beta` the asset comes first and what it is measured against second:

```
returns[update { beta = rolling_beta(stock, market, 60, default = null) }]
```

**`default =` on the rolling functions.** `rolling_mean`,
`rolling_min`, `rolling_max`, `rolling_median`, `rolling_std`,
`rolling_ewma`, `rolling_quantile`, `rolling_skew`, `rolling_kurtosis`,
`rolling_cov`, `rolling_corr` and `rolling_beta` take
`default =` as the aggregates do (§7.1): the value for a window with no answer
(no non-null value, or too few for the statistic), so `f(.., default = d)` is
`coalesce(f(..), d)`. `rolling_count`, `rolling_first` and `rolling_last`
always have an answer and refuse it, as does `rolling_sum`, which is `0` for a
window with no non-null value.

```
t[window 5m, update { sd = rolling_std(r, default = 0.0) }]
```

**Window bounds.** `window_start()` and `window_end()` return the *nominal*
bounds of the window a row belongs to (as `Timestamp`, or `Date` for a Date time
index) — derived from the row's timestamp and the clause duration, not from where
data actually falls. For an `aligned` window they are the boundaries of
the bucket; for a trailing window they are `t - dur` and
`t`. Both require an enclosing `window` clause with a duration. With `aligned`, `window_start()`
is the canonical bar label — the same timestamp the finished `resample` bar
carries:

```
tf[select { bar = window_start(), open = first(price), high = max(price),
            low = min(price), close = last(price) }, by symbol, window 10ms aligned]
```

**Aggregates are windowed inside a `window` block.** Within a `window` clause an
ordinary aggregate call is evaluated over the window rather than the whole frame:
`max(col)` means `rolling_max(col)`, `first(col)` means `rolling_first(col)`, and
so on for every aggregate with a `rolling_*` counterpart. This makes the OHLC
idiom read naturally:

```
tf[select { open  = first(price), high = max(price),
            low   = min(price),  close = last(price) }, by symbol, window 10ms]
```

With `select`, the result keeps only the time index (if any), group keys, and listed
fields (row-preserving — one row per input tick, each computed over its trailing
window). With `update`, the fields are unioned onto the input as usual. For
fixed, non-overlapping bars (one row per bucket) use `resample` instead.

**Per-call windows.** A rolling call may carry its own window as a trailing
argument, overriding (or standing in for) the enclosing `window` clause:

```
tf[update { m20 = rolling_mean(price, 20) }]     // last 20 rows (count window)
tf[update { m5s = rolling_mean(price, 5s) }]     // 5-second duration window
```

A count window (`20`) needs no time index and is valid on any ordered frame; a
duration window (`5s`) requires a `TimeFrame`.

**Composition.** Rolling, shift, cumulative, and fill functions produce a
column and compose inside arithmetic, comparisons, `&&`/`||`/`!`, `case` and
scalar calls like any other value: `price - rolling_mean(price, 20)`,
`(close - lag(close, 1)) / lag(close, 1)`, `cumsum(qty) * px`,
`case { sum(qty) > 0 => sum(px * qty) / sum(qty), else => null }`. A rolling call nested inside a larger expression inherits
the enclosing `window` clause. Its column argument may itself be a row-local
expression, such as `sum(price * volume) / sum(volume)` for a rolling VWAP.

The same aggregate expressions are valid in `resample` and in `select` with
`by`: evaluated once per bucket or group, `sum(price * volume) / sum(volume)`
produces a bucketed VWAP, and `sum(qty) > 100 && min(px) > 0` a flag per
bucket. Outside an aggregate call such an expression reads only literals,
scalars and (with `by`) the group keys.

**Positional shift (no `window` required):**

| Function           | Description                              |
|--------------------|------------------------------------------|
| `lag(col, n)`      | Value `n` rows before current, by index order |
| `lead(col, n)`     | Value `n` rows after current, by index order  |

The shifted value may be any row expression, evaluated first and then
shifted: `lag(px * qty, 1)`. `n` may be an integer literal or any scalar
expression that evaluates to a non-negative `Int64`. Where the offset row is past the edge (of the table, or
of the row's group under `by`), the result is null; so is a shifted null. In
`filter`, a comparison with a null does not match.

`lag` and `lead` take a named argument `default`, the value for the rows past
the edge only: a null in the offset row is an answer and stays null. It is a
constant of the column's type, `null` (the plain edge null), or
`panic("message")`, which poisons only the edge rows (§2.7):

```
t[update { prev = lag(px, 1, default = 0.0) }, by sym]
t[update { prev = lag(px, 1, default = panic("no previous price")) }, by sym]
```

A per-row default such as the current row's own value is spelled with
`coalesce`: `coalesce(lag(px, 1), px)` (which also fills shifted nulls).

`lag` and `lead` use the current row order. If an explicit ordering is needed,
apply `order` in a preceding block:

```
logs[order id][filter num == lag(num, 1) && num == lag(num, 2)]
```

These calls also use encounter order on a `TimeFrame`. For example, after
`tf[order { symbol, ts }]`, an ungrouped `lag` can read the last row of one
symbol when evaluating the first row of the next. Use `by symbol` to apply
the offset separately to each symbol.

**Cumulative functions (no `window` required):**

| Function        | Description                                                        |
|-----------------|--------------------------------------------------------------------|
| `cumsum(col)`   | Running sum: result[i] = col[0] + col[1] + ... + col[i]           |
| `cumprod(col)`  | Running product: result[i] = col[0] * col[1] * ... * col[i]       |
| `cummax(col)`   | Running maximum: the largest of col[0], ..., col[i]               |
| `cummin(col)`   | Running minimum: the smallest of col[0], ..., col[i]              |

`reverse(col)` gives the values of a column of any type in opposite order, by
group under `by`, so `reverse(cumsum(reverse(x)))` is a running sum from the last
row.

The argument may be any row expression, evaluated first:
`cumsum(price * qty)`. `cumsum` accepts `Int`, `Float`, and Decimal columns. Decimal cumulative sums
return `Decimal(38, s)` and check every prefix for overflow. `cumprod` accepts
`Int` and `Float`; Decimal multiplication changes scale at every step, so
Decimal `cumprod` is not defined. `cummax` and `cummin` accept those, Decimal,
`Date` and `Timestamp` columns and keep the type.

A null takes no part and gives null in its own row; the rows after it go on from
the value before it. `NaN` makes every later sum and product `NaN`, while
`cummax` and `cummin` skip it as `max` and `min` do: they are `NaN` only until the
first number. The functions are valid in both `select` and
`update` blocks (DataFrame or TimeFrame), with or without a `window` clause.

```
df[select { cs = cumsum(price) }]
df[update { cs = cumsum(price) }]
tf[update { cp = cumprod(returns) }]
```

### 9.5 Sortedness Invariant

Construction via `as_timeframe` establishes global ascending time-index order.
Updating the index column is a compile-time error.

```
tf[update { timestamp = timestamp + 1s }]  // ERROR: cannot mutate time index
```

An explicit `order` can retain the `TimeFrame` designation while changing
its row order (Section 5.3). When an ascending time index follows leading
sort keys, each group of those leading keys has ascending time order.
Duration-based windows and rolling calls require nondecreasing timestamps
within each partition they read, and are an error without them. Use `by`
on the leading keys for the corresponding partitions, or restore global time
order with a preceding `order` on the time index. Without `by`, the partition
is the whole input. Row-offset calls use the current encounter order.

After `index` with other keys before the time index, a duration window without
`by` is a compile-time error where the schema is known, so whether it is
accepted does not depend on the data:

```
trades[index { symbol, ts }][window 1m, update { n = rolling_count() }]  // ERROR: add `by symbol`
```

It is not an error when the program fixes those keys to one value, as
`filter symbol == "AAPL"` does before or after the `index`. A `Date` or
`Timestamp` key does not count either, since it may be the day of the time
index. In those cases, after `head` or `tail`, with a `by`, and after `order`,
the rows are checked when the window runs.

`resample` puts its input in time order itself, so its bars do not depend on how
the `TimeFrame` was sorted.

---

## 10. User-Defined Functions

User-defined functions group multiple statements under a single name.

```
fn <name>(<params>) -> <return_type> { <statements> }
```

- All parameters and the return type are **required**.
- The function body may contain `let` statements and expression statements.
- The **last expression statement** is the return value.
- Nested function declarations are not supported.
- Parameters may have trailing default values.

Functions may return scalars, tables, or series; the return expression must
match the declared return type.

Function calls inside DataFrame clause expressions are resolved against
built-ins or extern functions. A call to a **scalar** user function in a
`select` / `update` computed expression (including inside an aggregate argument,
e.g. `mean(adjust(price))`) is **inlined** at lowering time: its body replaces
the call with the parameters substituted by the argument expressions. Only
A body of the shape `let x = expr; ...; final_expr` (any number of `let`
bindings followed by a single trailing expression) is folded inline: each
`let`'s right-hand side is substituted through the bindings built up so far,
and the trailing expression sees the parameter and let bindings as if it
were a single fused expression. Other body shapes (multiple expressions,
tuple destructuring, control flow) and recursion remain compile-time
errors; a non-scalar function used in this position is also an error. Inlining also applies inside `filter` predicates: the filter expression
language is the same `ir::Expr` used by `select`/`update`, so any inlinable
scalar UDF works in a predicate too. User-defined functions are otherwise
evaluated at the statement level in the REPL/runtime.

A scalar UDF whose parameters are **all `Series<T>`** and whose body contains
a built-in aggregate call is treated as an **aggregate UDF**. When called in
a `select` aggregate position (with or without `by`), the body is inlined at
the AST level — parameters are substituted with the argument expressions —
and the body's built-in aggregate calls (`sum`, `mean`, ...) lower through
the same machinery as inline aggregates. The classic example:

```
fn weighted_mean(p: Series<Float64>, w: Series<Float64>) -> Float64 {
    sum(p * w) / sum(w);
}

trades[select { wavg = weighted_mean(price, qty) }, by symbol];
```

The aggregate-UDF inference is implicit (no `agg fn` keyword): the lowerer
selects the aggregate path only when the body actually contains an aggregate.
A Series-parameter UDF with a purely scalar body still inlines via the
ordinary scalar-UDF path. An aggregate UDF in an `update` behaves as an
inline aggregate does there: per group with `by`, over every row without, and
broadcast to each row (Section 7.4). Like an inline `sum(...)`, it is an error
in a `filter` predicate.

Call sites may use positional arguments, named arguments, or a mix where all
positional arguments come first:

```
fn add3(x: Int, y: Int = 1, z: Int = 2) -> Int {
    x + y + z
}

add3(10)
add3(10, z = 5)
add3(x = 10, z = 5, y = 7)
```

Rules:

- named arguments must match declared parameter names exactly
- a parameter may be bound at most once
- unknown named arguments are compile-time errors
- required parameters must appear before all defaulted parameters
- omitted defaulted parameters use their declared default expression

Named arguments resolve against a declared parameter list, so they are
accepted wherever the callee declares its parameters: user-defined functions,
`extern` functions, table-valued `extern` functions, and Stream sources (e.g.
`kafka::recv(brokers = ..., topic = ...)`). A callee with no declaration cannot
take named arguments; passing them is a compile-time error. The exceptions are
the few built-ins that document their own named parameters (such as `rank`'s
sort flags, `rep`'s `times` / `length_out`, and the aggregates' `default`,
§7.1); these are described with the respective built-in.

### 10.1 Function Effect Annotations

Functions may optionally declare tracked effects:

```
fn score(df: DataFrame) -> DataFrame effects {} {
    df[update { y = x * 2 }];
}
```

`effects {}` means no tracked effects. The checker currently tracks:

- `io_read` (optionally resource-scoped: `io_read("...")`)
- `io_write` (optionally resource-scoped: `io_write("...")`)
- `nondet`
- `state`
- `blocking`
- `may_fail`

For user-defined `fn`, annotations are checked against inferred effects from
the body and known callees (including resource-scoped `io_read/io_write`
effects). If inferred effects are missing from the declared set, parsing fails
with an error.

Effect summaries also feed the optimizer. The first conservative pass elides
unused top-level calls only when they are proven effect-free (`effects {}`).

### 10.2 Parameter Effect Modifiers

Function and extern parameters may be prefixed with one of:

- `const` (default): argument is read-only
- `mutable`: callee may mutate argument state
- `consume`: callee may take ownership / consume the argument

Example:

```
extern fn csv::write(const df: DataFrame, const path: String) -> Int
    effects { io_write, may_fail }
    from "csv.hpp";
```

These are contextual keywords in parameter position. A parameter named
`const`, `mutable`, or `consume` is still valid if used without a modifier
prefix (for example `mutable: Int`).

> Note: transpilation of user-defined function bodies is planned. The current
> implementation evaluates them in the REPL/runtime.

### 10.3 DataFrame Arguments and Schema Contracts

User-defined functions are the normal way to package reusable, table-shaped
query helpers. A function may take and return `DataFrame` values, with an
optional schema that acts as a **minimum-required-columns contract** rather
than an exact-match type.

- `DataFrame` and `DataFrame<{}>` accept any table; the function imposes no
  column requirements.
- `DataFrame<{ salary: Int }>` requires the argument to contain at least a
  column `salary` of the given type. Extra columns are allowed and are
  preserved through the call.
- `DataFrame<{ departmentId: Int, salary: Int }>` requires both columns; other
  columns remain permitted.

Only the declared fields are statically nameable inside the function. Permitted
extra columns pass through unchanged, but the function cannot reference one by
name unless it adds that column to its parameter schema. The open remainder is
a validation allowance, not a source of dynamically discoverable column names.

This contract is checked at **call time**. A missing required column, or a
required column with the wrong type, is a call-time error that names the
parameter and the offending column. When the argument's schema is statically
known and closed, a violation is reported while lowering instead, exactly as
for an ascription (Section 3.6). The same contract applies to a function's
declared **return type**: the value produced by the body is validated against
the return schema on the same minimum-required-columns basis, and then
narrowed to the declared columns as an ascription is (Section 3.6), because
the declared schema is all the caller can name. A bare `-> DataFrame` returns
every column.

> The minimum-required-columns interpretation applies specifically when a
> schema appears as a function parameter or return type: matching is by column
> name, extra columns are allowed (kept for a parameter, dropped for a return
> type), and column order is not significant. This
> differs from the structural schema **type equality** in Section 3.3 (same
> fields, same order), which governs when two schema *types* are considered
> identical.

Examples of practical helpers:

```
fn top_three_salaries(employee: DataFrame) -> DataFrame {
    let distinct_salaries = employee[distinct { departmentId, salary }];
    distinct_salaries[order { salary desc }, head 3, by departmentId];
}

fn nth_highest_salary(employee: DataFrame, n: Int) -> DataFrame {
    employee[distinct { salary }, order { salary desc }, head n];
}

fn second_highest_salary(employee: DataFrame<{ salary: Int }>) -> DataFrame {
    employee[distinct { salary }, order { salary desc }, head 2];
}
```

The third form documents and enforces the columns the helper depends on while
remaining reusable across any wider table that provides them.

---

## 11. Extern Function Interop

### 11.1 Declaration Syntax

External C++ functions are declared with `extern fn`:

```
extern fn <name>(<params>) -> <return_type> from <header_path> ;
```

Example:

```
extern fn variance(x: Series<Float64>) -> Float64 from "stats.hpp";
extern fn zscore(x: Float64, mu: Float64, sigma: Float64) -> Float64
    from "math_utils.hpp";
```

Extern declarations may include optional effects:

```
extern fn csv::read(path: String) -> DataFrame
    effects { io_read("file"), may_fail }
    from "csv.hpp";
```

If omitted, extern effects default conservatively to:
`io_read`, `io_write`, `nondet`, `state`, `blocking`, `may_fail`.

Extern declarations follow the same argument rules as user-defined functions,
including named arguments and trailing default parameters:

```
extern fn csv::read(
    path: String,
    nulls: Series<String> = [],
    delimiter: String = ",",
    has_header: Bool = true
) -> DataFrame
    from "csv.hpp";

let ticks = csv::read("ticks.csv", has_header = false, delimiter = ";");
```

The `from` clause specifies the C++ header that provides the function. The
compiler generates the appropriate `#include` directive in the transpiled
output.

### 11.2 Parameter Types

Extern function parameters may be any scalar type (`Int`, `Int64`, `Float64`,
`Bool`, `String`, `Date`, `Timestamp`), or a `Series<T>` of one of those types
(`Column<T>` is the same type).

A `Series<T>` parameter takes **one whole column**, not one value per row. Its
argument is a list literal, a `let`-bound list, or an empty `[]`, which takes
its element type from the parameter, so `= []` is a valid default:

```
extern fn tag_rows(path: String, tags: Series<String> = []) -> DataFrame
    from "tags.hpp";

let tags = ["red", "green"];
tag_rows("a.csv", tags = ["blue"]);
tag_rows("b.csv", tags);
tag_rows("c.csv");
```

Every element must have the declared type (an integer list widens to
`Series<Float64>`), and none may be null: an extern never receives a null,
in a list or alone. A scalar where a `Series<T>` is declared, or a list where a
scalar is, is an error. Neither is checked at run time: the call is rejected
before it runs. A `Series<Decimal(p, s)>` parameter is not supported.

A plugin reads the argument with `args.column_as<T>(i)`, which yields an
`ibex::Column<T>`. A transpiled program passes an `ibex::Column<T>` to the
header's C++ function, which takes it as `const ibex::Column<T>&`.

Return types may be scalar, `Series<T>` (a **column function**, Section 11.3),
or table types (`DataFrame`, `TimeFrame`). Parameters and return types may also
name a
resource type declared with `extern type` (Section 11.5). A scalar return may be null; the caller
receives a null scalar and the rules of Section 6.7 apply. An extern never
receives a null argument — a null reaching a non-nullable parameter is rejected
before the call (Section 6.7).

### 11.3 Calling Convention

Extern functions are called with the same syntax as built-in functions:

```
let scored = df[update { z = zscore(price, 100.0, 5.0) }];
let v = variance([1.0, 2.5, 4.0]);
```

An extern whose parameters are all scalars is evaluated as a **scalar
function** (applied element-wise) when it is called inside a clause, as `zscore`
is above. An extern with a `Series<T>` parameter that does not return a
`Series` takes a whole value, so it is called only where a whole value is
expected (a statement, a `let`, a table source), as `variance` is; calling it
inside a clause is an error. Externs that reduce each group
(`select { vol = variance(price) }, by symbol`) are not supported.

**Column functions.** An extern declared `-> Series<T>` is a column function:
it is called inside a clause (`select`, `update`, `filter`, an aggregate's
argument) with whole columns rather than one value per row.

```
extern fn clamp(
    x: Series<Float64>, lo: Float64 = 0.0, hi: Float64 = 1.0
) -> Series<Float64> from "stats.hpp";

trades[update { px = clamp(price, hi = 500.0) }];
trades[filter clamp(price, 0.0, 500.0) > 100.0];
trades[select { total = sum(clamp(price * qty, 0.0, 1e6)) }, by symbol];
```

- A `Series<T>` argument is an expression of the clause's rows, such as a
  column or `price * qty`. Each call receives it as a column of the rows the call
  covers. A string column is passed as `Series<String>` whether or not it is
  stored categorical, and an integer column widens to `Series<Float64>`.
- A scalar argument must be the same for every row: a literal, a `let` scalar,
  or an expression over them. One that reads a column is an error.
- The result has exactly as many rows as the call was given, of the declared
  element type; anything else is an error.
- By default the function is called once, over all the rows the clause
  evaluates. A plugin may register it as **elementwise**
  (`register_column(name, kind, fn, /*elementwise=*/true)`): it then promises
  that a row's result depends on that row alone and that concurrent calls are
  safe, and the runtime may call it once per range of rows, on several threads,
  placing each result at its range's rows. An elementwise function must give
  each row the same value whichever way the rows are split, so a result that
  depends on other rows (a cumulative sum, a rank, a normalization by the
  column's mean) must not be registered elementwise. Today an `update` field
  that is a single elementwise call with an Int64 or Float64 result is split;
  everything else is one call.
- **Nulls.** A plugin's column function receives each column argument's null
  rows (`args.column_validity(i)`) and returns its result's
  (`ExternColumn::validity`), so it decides what a null means.
  `args.columns_validity(rows)` gives the usual rule: a row that is null in any
  column argument is null in the result. A transpiled program calls the header's
  C++ function with `const ibex::Column<T>&` arguments, it returns an
  `ibex::Column<T>`, and that usual rule applies. To set its own nulls, the
  function returns an `ibex::runtime::ExternColumn`.

A plugin registers a column function with
`registry->register_column("name", ScalarKind::<T>, fn)`, where `fn` takes the
arguments and the row count and returns an `ExternColumn`.

### 11.4 REPL Plugin Loading

When the REPL processes an `extern fn` declaration whose `from` path is
non-empty, it automatically loads the corresponding shared library plugin:

1. The stem of the `from` path is derived (e.g. `"csv.hpp"` → `"csv"`).
2. The REPL searches for `<stem>.so` in each directory on its plugin search
   path (set via `--plugin-path` flag or `IBEX_LIBRARY_PATH` environment
   variable).
3. The first matching file is loaded via `dlopen`.
4. The library's `ibex_register` symbol is resolved and called with the current
   `ExternRegistry*`, registering the function for use in the session.

A compliant plugin exports exactly:

```cpp
extern "C" void ibex_register(ibex::runtime::ExternRegistry* registry);
```

Use `scripts/ibex-plugin-build.sh` to compile a plugin `.cpp` with the correct
flags and include paths for the current build tree.

### 11.5 Resource Types

A plugin can provide an opaque resource, such as a database connection, as a
nominal type:

```
extern type <Name> from <header_path> ;
```

```
extern type adbc::Connection from "adbc.hpp";
extern fn adbc::connect(driver: String, uri: String, options: String = "")
    -> adbc::Connection from "adbc.hpp";
extern fn adbc::query(mutable db: adbc::Connection, sql: String) -> DataFrame
    from "adbc.hpp";
extern fn adbc::close(mutable db: adbc::Connection) -> Int from "adbc.hpp";

let db = adbc::connect("sqlite", ":memory:");
adbc::query(db, "create table t as select 1 as x");
let t = adbc::query(db, "select x from t");
adbc::close(db);
```

`type` is contextual: it is a keyword only directly after `extern`, and stays
usable as a name elsewhere. The plugin that implements a resource type is
loaded like the one behind an `extern fn`. Two resource types are never
interchangeable, and a resource is not a scalar or a table: Ibex code cannot
inspect it, compare it, or store it in a column.

A resource type may appear only in `extern fn` and `fn` parameter and return
types, never in a `let` annotation or a column type. A resource-typed parameter
takes a resource binding, or a call that returns a resource of that type; the
type is checked before the call. A resource parameter has no default value.

**Binding.** `let db = <call returning a resource>;` binds a resource;
`let other = db;` makes an alias of the same resource. A `let` binding takes no
type annotation. Rebinding the name to another value drops that binding.

**Resource functions.** A *resource function* is an `extern fn` or `fn` that
takes or returns a resource, or a `fn` whose body or parameter defaults call a
resource function, directly or through other functions:

```
fn load_trades(mutable db: adbc::Connection) -> DataFrame {
    adbc::query(db, "select * from trades");
}

fn trade_count(uri: String) -> DataFrame {
    let db = adbc::connect("postgresql", uri);
    adbc::query(db, "select count(*) as n from trades");
}
```

`trade_count` takes no resource, yet it is a resource function because it
opens one.

**Where a resource function can be called.** A resource function is called
only:

- as a statement's value (`let t = adbc::query(db, "...");`, `adbc::close(db);`),
- as a table operand, such as the base of a block or a side of a join
  (`adbc::query(db, "...")[filter x > 1]`),
- as an argument of another call.

It cannot be called inside a query clause (`filter`, `select`, `update`, ...)
or inside a larger expression (`adbc::close(db) + 1`). These are rejected
before any resource function in the statement runs. The same rules apply to
each statement of a resource function's body. In an argument of a resource
function:

- a resource parameter takes a connection binding or a call that returns one;
- a table parameter may hold a resource call as its value or as a table
  operand (`adbc::write(db, adbc::query(db, "...")[filter x > 1], "t")`); it
  runs before the outer call, as if bound with `let` just before the statement;
- any other argument (`load(db, adbc::close(db))`) is rejected when the call is
  evaluated; bind its result with `let` first.

**Order and materialization.** Resource functions run one statement at a time,
in source order, before the rest of the statement. A resource call in a table
operand produces a complete, materialized table, which the query then reads;
the query does not stream from the resource. A script that calls a resource
function runs statement by statement instead of through the whole-script
planner.

**Resources in functions.** A function sees only the resources passed to it
and those its body binds; naming a resource bound outside the function is an
error, even though other outer bindings stay visible. A resource argument is
shared with the caller, not moved: the caller's binding stays valid after the
call. Parameter effects (`mutable`) are documentation for now and are not
enforced for resources.

A function may return a resource as its last expression. The declared return
type is checked against the resource's type, and the caller shares the
resource before the function's own bindings are released.

**Lifetime.** A resource lives while any binding holds it. It is released when
its last binding is rebound or erased, or when the session or script ends. The
resources a function call binds are released when the call ends, normally or
with an error, in reverse order of binding, unless the call returned them. A
resource passed straight to a resource parameter
(`adbc::query(adbc::connect(...), "...")`) is released at the end of that
statement. A plugin's close function, such as `adbc::close`, closes it earlier
for every alias.

`ibex_compile` compiles resource functions too: a connection is a C++ variable
of type `ibex::ext::adbc::Connection` (Section 11.7), released where the
interpreter would release it.

### 11.6 Restrictions

| Restriction                           | Rationale                         |
|---------------------------------------|-----------------------------------|
| No C++ templates in extern signatures | Simplifies type resolution        |
| No overloads (one name = one function)| Prevents dispatch ambiguity       |
| Names are Ibex names (Section 11.7)   | `a::f` is C++ `ibex::ext::a::f`   |
| No default arguments                  | All arguments must be explicit    |
| No variadic parameters                | Simplifies IR generation          |

If a C++ function is templated or overloaded, provide a non-templated wrapper
with a unique name and declare that wrapper as the extern.

### 11.7 Namespaces and `using`

A namespace is a named scope that holds declarations: `fn`, `extern fn` and
`extern type`. Nothing else lives in a namespace: `let` bindings, columns and
the language's built-ins (Section 12) are never in one.

```
namespace adbc {
    extern type Connection from "adbc.hpp";
    extern fn connect(driver: String, uri: String, options: String = "")
        -> Connection from "adbc.hpp";
    extern fn query(mutable db: Connection, sql: String) -> DataFrame
        from "adbc.hpp";
}

let db = adbc::connect("sqlite", ":memory:");
adbc::query(db, "select 1 as x");
```

**Declaring.** `namespace name { ... }` holds declarations only. Blocks nest,
and `namespace a::b { ... }` is shorthand for `namespace a { namespace b { ... }
}`. A declaration may also be named qualified: `extern fn csv::read(...)` is
shorthand for the same declaration inside `namespace csv { }`. Files declare
their own namespaces: the name is written in the file, not derived from the
file's name or from what `import` asked for, so two files may contribute to one
namespace and a file may declare a namespace unrelated to its name. Opening a
namespace again, in the same file or another, merges its declarations.
Declaring the same qualified name twice is an error (there are no overloads);
importing the same library twice re-declares nothing new and is allowed. A file
with no `namespace` declares into the global scope.

Inside a namespace, an `extern type` is named without its prefix
(`Connection` above is `adbc::Connection`); outside, it is written qualified
(`mutable db: adbc::Connection`). A resource type's qualified name is its
identity (Section 11.5).

**Qualified names.** `a::f` names `f` in namespace `a`, and `a::b::f` names `f`
in `a::b`. Only a call can be qualified: namespaces hold functions, never
values, so `adbc::query` without `(...)` is an error. A leading `::f` names the
global `f`. Qualified names resolve differently from every other name (Section
6.1): `a::f` is looked up only among declarations, never in column or lexical
scope. A column named `csv` or `let adbc = 1;` cannot shadow `csv::read` or
`adbc::query`, which is what makes the qualified form safe inside a query
clause. Naming something that is not declared is an error that names the
closest declaration in the same namespace.

Inside a function declared in a namespace, a bare name is looked up in that
namespace first, then in each enclosing one, then by the rules below; a
function in `adbc` calls its sibling `query` without the prefix. Lookup never
reaches into another namespace.

**`using`.** `using` brings names into scope for a script that uses one library
heavily:

```
using adbc::query;   // one name
using adbc;          // every name declared directly in adbc (not in adbc::x)
```

A `using` applies from its statement to the end of its file or script (in the
REPL, to the end of the session). It makes the name visible at the lexical
level, ahead of built-ins: `query(db, "...")` then calls `adbc::query`. A name
that two `using` declarations bring in from different places, or that is also
declared globally, is an error where it is used, not where the `using` is;
write the qualified name there. `::f` skips every `using`. A `using` names
something already declared (import first) and may not appear inside a
`namespace` block.

`import` and `using` stay separate. `import "adbc";` loads `adbc.ibex` and its
plugin and brings no unqualified name with it: `adbc::query` needs the import,
and writing `query` needs the import and `using adbc;`.

**Generated C++.** `ibex_compile` calls the qualified extern `a::f` as the C++
function `ibex::ext::a::f`, and a resource type `a::T` is the C++ type
`ibex::ext::a::T`; a plugin header declares its entry points in
`namespace ibex::ext::<namespace>`. Plugins register the qualified name
(`registry->register_table("csv::read", ...)`).

---

## 12. Built-in Functions and Forms

Ibex keeps built-ins intentionally minimal. Implementations may provide
additional functions, but the recommended path for custom functionality is
`extern fn` interop with C++.

### 12.1 I/O Functions

I/O functions are registered as `extern fn` implementations rather than core
built-ins. A host may link a first-party backend directly or load an optional
plugin; `import` is the portable language-level activation boundary. The
bundled I/O backends are:

| Plugin | Reader | Writer | Format |
|--------|--------|--------|--------|
| `csv`  | `csv::read(path)` | `csv::write(df, path)` | RFC 4180 CSV, also compressed with gzip, and folders and patterns; optional custom delimiter, optional no-header mode |
| `json` | `json::read(path)` | `json::write(df, path)` | JSON array-of-objects / JSON-Lines |
| `parquet` | `parquet::read(path)` | `parquet::write(df, path)` | Apache Parquet; local files, folders and patterns, HTTPS URLs, and `s3://` object reads; writes a file, or a table divided over folders |
| `args` | `args::parse(spec[, argv])` | — | Command-line argument parsing (see below) |
| `fs` | `fs::list(dir[, pattern[, recursive]])` | — | Directory listing as a DataFrame (see below) |
| `adbc` | `adbc::read(driver, uri, sql[, options])`, `adbc::query(db, sql[, params])` | `adbc::write(db, df, table[, mode])` | Databases through ADBC drivers (see 12.1.1) |

`parquet::write(df, path)` writes a local file and returns its row count.
It defaults to Zstandard compression at level 3, 122,880 rows per row group,
and column statistics. Override these with the named arguments
`compression`, `compression_level`, `row_group_size`, and `statistics`.
The supported codecs are `"zstd"`, `"snappy"`, and `"uncompressed"`.
A top-level write can stream a lazy query into the file. A text column held
as dictionary codes, including one a reader chose to store that way, is
written as an Arrow dictionary column, which Polars and pyarrow read back as
Categorical; other text is written as String, with dictionary encoding where
useful.

The file records the ordering constraint of the rows written (Section 5.3), and
`parquet::read` gives it back, so that a following `order` on the same leading
keys need not sort and a `by` on them need not hash. A streamed write records
only the keys that hold across the whole file. The record is believed only in a
file Ibex itself wrote: a file rewritten by another tool reads as unordered. A
`TimeFrame` is read back as a DataFrame ordered by its time index;
`as_timeframe` makes it one again without sorting.

**`args::parse`** turns a spec string and an argument vector into a table with a
**fixed schema** — one row per argument:

| Column | Meaning |
|--------|---------|
| `kind`  | `"option"` \| `"flag"` \| `"positional"` |
| `name`  | canonical option name; the positional's declared name, or `""` |
| `index` | 0-based occurrence within `(kind, name)` |
| `value` | the string value; a flag is `"true"` / `"false"` |

`value` is always `String`; the caller casts (`Int64(...)`, `Date(...)` —
Section 3.1.1). The spec drives parsing only (aliases, which tokens take a
value, defaults, required checks, lexical type validation) — it does not shape
the schema. One spec line per option:

```
<name> [(<aliases>)] : <type><arity?><?> [= <default>] [# help]
```

`<arity>` is a single value (the default), `flag`, `+` / `*` (repeated),
`positional`, or `positional+` / `positional*`. A trailing `?` makes the option
optional — absent, it produces no row (so `scalar()` of that selection is null,
Section 6.7). One argument vector comes from the `IBEX_ARGS` environment
variable (one entry per line, populated by the CLI from everything after a `--`
separator); a non-empty second argument overrides it.

```
import "args";
let args  = args::parse("threads (t) : int = 4 ; input : positional+");
let n     = Int64(scalar(args[filter name == "threads", select { value }]));
let files = args[filter kind == "positional", select { path = value }];
```

A common example using the bundled CSV plugin:

```
import "csv";
let iris = csv::read("iris.csv");
```

The equivalent explicit form is:

```
extern fn csv::read(path: String) -> DataFrame from "csv.hpp";
let iris = csv::read("iris.csv");
```

`csv::read` infers column types from the input file (Int64, Float64, or String
per column). The resulting schema is implementation-defined. A bare empty
field (`a,,c`) reads as null rather than forcing an otherwise-numeric column
to String; a column with no non-empty values, or one with a non-numeric
value in any row, still infers as String, with empty fields kept as `""`.

A file compressed with gzip, such as `trades.csv.gz`, is read like any other. Ibex
recognises it by its first bytes, not by its name, and checks its checksum. It is
decompressed in memory, on one core, and so it is read where it is bound also if a
schema types every column. Files compressed in another way (zstd, bzip2, xz, zip) are
an error that names the format.

The standard CLI, REPL, and Python hosts link the first-party Parquet backend
directly; an optional thin compatibility plugin delegates to that same backend.
`parquet::read` accepts local file paths, local folders and patterns (see below),
HTTPS URLs, and S3 object URIs.
HTTPS URLs require no cloud credentials and are suitable for public objects,
presigned S3 URLs, and CDN-hosted files. S3 credentials and profiles are
resolved by the AWS SDK through the usual environment, config-file, and
instance-metadata mechanisms; URI query parameters such as `region` and
`endpoint_override` are passed to Arrow's S3 filesystem.

```
import "parquet";
let public_prices = parquet::read("https://data.example.com/prices.parquet");
let prices = parquet::read("s3://market-data/prices.parquet?region=us-east-1");
```

In the interactive runtime, binding `parquet::read` reads the file footer first
and defers column data. Query plans decode only referenced columns. When a
row-local filter sits directly above a source that is scanned once, predicate
columns are decoded first and the surviving row indices are passed into the
row-group decoder for late materialization of the remaining columns. The
Parquet decoder appends directly to Ibex columns without constructing an
intermediate Arrow table. A timestamp column keeps the time zone the file names
(section 2.4). Repeated scans of the same binding conservatively
fall back to unfiltered projection pushdown, and the ordinary Filter node is
retained so these optimizations do not change query semantics.

**Folders and patterns.** `parquet::read` reads many local files as one table when
its path is a folder or a pattern:

```
let trades = parquet::read("trades/");                      // every file below it
let recent = parquet::read("trades/year=2026/*.parquet");   // a pattern
trades[filter year == 2026 && price > 10.0, select { n = count() }, by symbol];
```

*Which files.* A folder stands for all files below it, at any depth, whose names end
in `.parquet`. In a pattern, `*` stands for any text within one name, `?` for one
character, and a part `**` for any number of folders; a folder that a pattern matches
stands for the files below it. A last part that ends in `*` matches only `.parquet`
files, and one with another ending, such as `*.pq`, says which files it means. Names
that begin with `_` or `.`, such as `_SUCCESS`, are skipped unless the pattern itself
begins that way. A path that exists is itself, also if its name has a `*` in it. It
is an error if there are no files.

*Rows* come in the order of the sorted paths, and within a file in its own order.

*Columns.* All files must have the same column names with the same types, in any
order; the result has the order of the first file. Anything else is an error that
names the file and the column. Text that is `Categorical` in some files and `String`
in others is `String`.

*Columns from folder names.* A folder called `name=value`, anywhere in the path of
the files, gives each row below it that value in the column `name`:
`trades/year=2026/venue=X/0.parquet` gives `year` and `venue`. They come after the
columns of the files, from the outermost folder in, and every file must have the same
ones. A folder column is `Int64` if all its values are whole numbers (`month=01` is
1), `Date` if all are dates like `2026-01-31`, and otherwise `Categorical`. An empty
value and `__HIVE_DEFAULT_PARTITION__` are null, and `%20` and the like are decoded.
Folders above the ones asked for count too, so `parquet::read("trades/year=2026/")`
has the same columns as `parquet::read("trades/")`.

If the files have the column as well, it keeps their place, and their type where the
value can be of that type, and its values come from the folder. It is an error if the
statistics of a file with whole numbers show that it holds another value.

*Skipping files.* Making the table reads the footer of every file and no column data.
A filter on folder columns alone is decided from the names, before any data is read,
and the files it excludes are not opened again. This also holds for each side of a
join of a folder with itself. Conditions on other columns skip row groups by their
statistics, as in one file. In a program made by `ibex_compile`, `parquet::read`
reads whole files, and so also whole folders.

Not supported: folders on `s3://` or HTTPS, and files with different columns.
`examples/parquet_folder` is a complete example.

**Folders of CSV files.** `csv::read` takes a folder or a pattern in the same way, and
a folder stands for its files whose names end in `.csv` or `.csv.gz`. The result is
that of one file with the rows of all of them, so a column without a declared type gets
one from the values of all files together: whole numbers in one and decimals in another
are `Float64`. Files may have their columns in another order, and need the same names,
or without a header the same number of columns. An empty file is skipped. A type
declared by name in `schema` may also be that of a folder column. If a column is both in
the files and in the folder names, it stays as the files have it, and it is an error if
the two differ. `csv::read` reads all files when the table is made, also those that a
later filter drops, so to read one year, name its folder: `csv::read("trades/year=2026/")`.

**Writing folders.** With `by`, `parquet::write` divides a table over folders:

```
parquet::write(trades, "trades", by = ["year", "venue"]);
parquet::write(trades[filter year == 2026], "trades", by = ["year", "venue"],
               existing = "replace");
```

The rows with 2026 in `year` and `X` in `venue` go to `trades/year=2026/venue=X/`, in
their order, and the files do not hold those two columns. `parquet::read("trades/")`
gives the table back, with the rows in the order of the folders and the `by` columns
last. The `by` columns can be `Int64`, `Date` or text. Null is written as
`__HIVE_DEFAULT_PARTITION__`, and characters that a name cannot hold as `%2F` and the
like. Types come from the names when they are read: text that is a whole number in every
folder, such as `"01"`, is read back as `Int64`. Empty text, more than 10,000 folders, and a
`by` that leaves no column are errors. A folder gets one file, called
`part-0000.parquet`, or more if a query streams many rows into it.

If there are files below the path already, that is an error. With
`existing = "replace"`, the new files take the place of the Parquet files in the folders
that get rows, and other folders stay as they are; files divided by other columns are an
error. All files are written before any is put in place, so if the query fails, or a
file cannot be replaced, the folder is as it was. While the files are moved, a reader
may see some of the old and some of the new ones. The query may read the folder that it
replaces.

The bundled CSV plugin's full declaration (`import "csv";` provides it) is:

```
extern fn csv::read(
    path: String,
    nulls: Series<String> = [],
    delimiter: String = ",",
    has_header: Bool = true,
    schema: String = ""
) -> DataFrame from "csv.hpp";
```

`nulls` lists the field values read as null, each matched exactly: case, spaces
and commas are part of the value. `"<empty>"` stands for an empty field. With
the default `[]`, an empty field in a string column is an empty string:

```
let metrics = csv::read("metrics.txt", nulls = ["<empty>", "NA", "n/a"]);
```

When `has_header` is `false`, the reader synthesizes numbered column names:
`col1`, `col2`, `col3`, ...

**Schema strings.** `schema` is a comma-separated list of column types. An
entry written `name:type` applies to the column of that name; an entry written
as a bare `type` applies to the column at the same position in the list. Empty
entries are skipped and hold no position (`"int,,str"` is `"int,str"`). A
column no entry covers is inferred as usual. Types:

| Type | Aliases | Column | A value that does not parse |
|------|---------|--------|-----------------------------|
| `int` | `i64` | `Int64` | error |
| `double` | `f64`, `float` | `Float64` | error |
| `str` | `string` | `String` | (never) |
| `cat` | `categorical` | `String`, dictionary-encoded | (never) |
| `date` | | `Date` (`YYYY-MM-DD`) | error |
| `timestamp` | | `Timestamp`, in UTC (see below) | error |
| `timestamp(Zone)` | | `Timestamp`, in `Zone` (see below) | error |
| `decimal(p,s)` | | `Decimal(p, s)`, parsed exactly | error |

A declared column skips inference entirely; a null token (`nulls`) still reads
as null in any of them, but an empty field in an `int`, `double`, `date`,
`timestamp` or `decimal` column is an error unless `nulls` includes `<empty>`.

A `timestamp` is written `YYYY-MM-DD HH:MM[:SS[.fraction]]`, with a space or a
`T` in the middle and up to nine digits of fraction. A `Z` or an offset such as
`+01:00` may follow, and without one the time is UTC. A date alone is its
midnight. Timestamps are never inferred: a column no entry declares reads as
`String`.

`timestamp(America/New_York)` is for a file that holds the local times of a zone.
A time without a `Z` or an offset is then read as a wall clock there, and the
column carries the zone (section 2.4). As with `with_timezone`, a time the clocks
repeated is the earlier one, and a date alone is the first instant of that day.
A time the clocks skipped is an error, like any other value that does not parse.

```
let trades = csv::read("trades.csv",
                       schema = "symbol:cat,ts:date,price:double,qty:int");
```

**A schema that declares every column binds lazily.** When `schema` gives a type
to every column of a local file, `let t = csv::read(...)` reads only the header
and counts the rows; no column is parsed. Each query then parses just the
columns it references, and keeps them: a later query over the same columns
does not touch the file again. This is the projection pushdown `parquet::read`
has (above), and it holds only the columns queries use in memory.

```
import "csv";
let x = csv::read("big.csv",
                  schema = "id1:cat,id2:cat,id4:int,v1:int,v2:int,v3:double");
x[select { s = sum(v1) }, by id1];   // parses id1 and v1 only
x[select { s = sum(v1) }, by id1];   // cached: the file is not read
x[select { m = mean(v3) }, by id2];  // parses id2 and v3
```

A lazily bound file differs from an eagerly read one in two ways only:

- A value its declared type rejects is reported when a query first reads that
  column -- with the same message (column and row) the eager read gives -- not
  at the `let`. A column no query reads is never checked.
- The file must not change while it is bound: each query that needs a column
  not yet parsed reads it again, and one whose header or row count no longer
  matches the binding is an error ("changed after it was bound"), never a
  silently different answer.

Results are otherwise identical, including types, nulls and the order of a
categorical column's dictionary. Every other `csv::read` is read eagerly, as
before: with no schema or one that leaves any column to inference (the type of
an inferred column depends on every row, so it cannot be known without reading
the whole file), an HTTPS URL, or a file with no data row.

**Reading in parallel.** On more than one core an eager read splits a large file
(8 MB or more) into byte ranges and parses them concurrently; a lazy one does
the same for the columns a query asks for. A split may fall inside a quoted
field that spans lines; the reader detects that and reads the file in one
piece. Parallel and serial reads give identical results, so this changes only
how long a read takes.

`csv::write(df, path)` writes a header and one line per row, and returns the row
count. A null is an empty field, and text is quoted where it has to be. A `Bool`
is written `true` or `false`, and a `Date` `YYYY-MM-DD`. A `Timestamp` is written in UTC with a `Z`, such as
`2026-01-05T14:30:00.5Z`, whatever zone its column carries. Declare such columns
`date` and `timestamp` to read them back.
If the table has one column, a null is `""`, because readers skip empty lines. The
file is not compressed, and a path that ends in `.gz` or the like is an error.

The JSON plugin supports three input formats:

```
extern fn json::read(path: String) -> DataFrame from "json.hpp";
let df = json::read("data.json");
```

`json::read` accepts: (1) a JSON array of objects
(`[{"a":1},{"a":2}]`), (2) JSON-Lines (one object per line), or (3) a single
JSON object (produces a one-row DataFrame). Type inference follows:
Int64 → Float64 → Bool → String. Mixed integer/float columns widen to Float64.
JSON `null` values and missing keys produce null bitmaps.

**`fs::list`** (plugin `fs`) returns one row per directory entry:

| Column | Type | Meaning |
|--------|------|---------|
| `path` | String | directory joined with the entry name |
| `name` | String | file name including any extension |
| `stem` | String | file name without the final extension |
| `ext`  | String | final extension without the dot (`""` if none) |
| `size_bytes` | Int64 | file size for regular files, `0` otherwise |
| `is_dir` | Bool | |

`pattern` is a shell glob (`*`, `?`, `[set]`) matched against `name` only
(default `"*"`); `recursive` (default `false`) descends into subdirectories. A
missing or non-directory `dir` is a runtime error. Rows are ordered by `path`.
Combined with the row-wise `map { }` clause (Section 5.3), this is how a whole
directory is transformed — e.g. every CSV to Parquet:

```
import "csv";
import "fs";
import "parquet";
fs::list("data/csv", "*.csv")[map {
    source = path,
    rows   = parquet::write(csv::read(path), `data/parquet/${stem}.parquet`)
}];
```

All plugins can also be loaded via `import` (Section 13.4):

```
import "json";
let df = json::read("data.json");
json::write(df, "output.json");
```

The transpiler emits the `from` path as a `#include` in the generated C++.
The REPL loads `<stem>.so` from the plugin search path at the point the
`extern fn` declaration is evaluated (Section 10.4).

### 12.1.1 ADBC

The `adbc` plugin reads and writes databases through ADBC drivers
(SQLite, PostgreSQL, DuckDB, MySQL/MariaDB, and any driver with a manifest).
`driver` is a bare name resolved through ADBC driver manifests, or a path to
the driver library; `uri` is the driver's database URI or path.

| Function | Result | Meaning |
|----------|--------|---------|
| `adbc::read(driver, uri, sql, options = "")` | DataFrame | One-off read: opens a connection, runs `sql`, closes. Streams in Arrow batches. |
| `adbc::connect(driver, uri, options = "")` | `adbc::Connection` | Opens a connection that later calls share (resource type, 11.5). |
| `adbc::query(db, sql, params = Table {})` | DataFrame | Runs a query on `db`. |
| `adbc::execute(db, sql, params = Table {})` | Int | Runs a statement that returns no rows; the affected-row count, or `-1` when the driver reports none. |
| `adbc::write(db, df, table, mode = "create")` | Int | Bulk-inserts `df` through the driver's ingestion path; the rows written. `mode` is `create`, `append`, `replace` or `create_append`. A failed write writes no rows. |
| `adbc::tables(db)` | DataFrame | `catalog`, `schema`, `table`, `type` of every table and view `db` sees. |
| `adbc::table_schema(db, table, schema = "", catalog = "")` | DataFrame | `column`, `arrow_type`, `ibex_type`, `nullable`, `reason`: what a query would give each column, or why it has none. `nullable` is `false` only when the driver reports NOT NULL. |
| `adbc::begin(db)`, `adbc::commit(db)`, `adbc::rollback(db)` | Int | Group the calls between them into one transaction. A failure inside dooms it: `adbc::commit` then rolls back and reports an error. Closing a connection never commits. No nesting. |
| `adbc::close(db)` | Int | Closes `db` for every binding: `1` the first time, `0` after. |

All functions except `adbc::read` take a connection and follow the resource
rules of 11.5. Connection functions run one statement at a time, in order,
and a connection is single-statement at any moment.

**Options.** `options` is a string of `key=value` entries separated by `;`
or newlines. A key prefixed `db.`, `conn.` or `stmt.` sets a database,
connection or statement option; `conn.post.` sets a connection option after
the connection is open. The rest of the key reaches the driver unchanged
(`conn.adbc.connection.autocommit`, not `conn.autocommit`). A backslash escapes
`;`, `=` and `\` in keys and values. `entrypoint=` overrides the driver's
initialization symbol. `conn.adbc.connection.autocommit` is refused unless
`true`: use `adbc::begin`.

**Parameters.** `params` binds columns by position to the driver's
placeholders (`?`, `$1`). The prepared statement runs once per row; a
query's results are concatenated in row order and `adbc::execute`'s counts
add. A table with no rows runs nothing.

**Type mapping on read.**

| Arrow type | Ibex column |
|------------|-------------|
| integers, `bool`, `float64`, `date32`, `timestamp` (zone kept as metadata, UTC nanoseconds) | the matching Int64, Bool, Float64, Date, Timestamp |
| `float32` | Float64 (widened) |
| `decimal128(p, s)` | `Decimal(p, s)` |
| `utf8`, `large_utf8`, dictionary strings | String, Categorical |
| uuid (`arrow.uuid`, or tagged by the PostgreSQL driver) | String, canonical lowercase `8-4-4-4-12` |
| `time32`, `time64`, `binary`, intervals, lists, opaque driver types | refused |

A refused column is an error that names the column and its type and suggests
a cast in the query (`CAST(t AS TEXT)`; `AS CHAR` on MySQL). PostgreSQL's
`numeric` arrives as text; convert it with `Decimal(x, p, s)`. An empty
result keeps its schema.

**Type mapping on write.** Int64, Float64, Bool, String and Categorical, Date,
Timestamp and Decimal map to the driver's matching column types; what a driver
cannot store is the driver's limit (SQLite stores Bool as `0`/`1`, Date and
Timestamp as ISO 8601 text, and refuses Decimal; PostgreSQL truncates
Timestamp to microseconds). Nulls survive in every column.

Drivers differ in what they report and accept; Ibex works around the known
cases (DuckDB takes one parameter row per statement and appends whole rows
only; MySQL commits when it creates or drops a table, so `create`, `replace`
and `create_append` are refused inside `adbc::begin`). `docs/io.html` and
`docs/connections.html` list the per-driver behaviour.

### 12.2 Scalar Extraction

```
scalar(df: DataFrame<S>, col: Ident) -> T
```

Extracts a single scalar from a one-row DataFrame. `col` names a column in `S`.
If the single cell is null, the result is a **null scalar** of `col`'s type
(Section 6.7). It is a runtime error if the DataFrame has any row count other
than 1 — **except** for the one-argument form `scalar(<table>)` (the table must
have exactly one column), where a zero-row input yields a null scalar. This is
the form a correlated/uncorrelated subquery takes in a `filter` predicate
(Section 5.7); as a plain value expression it is the way to read an optional
lookup that may match nothing.

In a scalar `let` (and at the REPL), either form takes a named argument
`default`, the value when the table has **no row**: a literal of the column's
type (an integer widens to a `Float64` column), `null`, or
`panic("message")`, which fails the binding. A null cell is an answer and
stays null, and more than one row stays an error.

```
let fee = scalar(fees[filter venue == "XNAS"], rate, default = 0.0);
let n   = scalar(t[filter x > 5], x, default = panic("no match"));
```

### 12.3 Joining tables

Use a join expression such as `orders left join customers on customer_id`.
See [Join Expressions](#56-join-expressions) for join kinds, key mappings,
and time matching.

### 12.4 Ordering

The surface syntax uses the `order` clause (Section 5.3). Implementations may
also provide an equivalent built-in:

```
order(df: DataFrame<S>, key1, ..., keyN) -> DataFrame<S>
```

Returns a new DataFrame sorted by the named keys in ascending order unless
explicit directions are provided in the `order` clause. Sorting a `TimeFrame`
by its index column is a no-op (already sorted).

### 12.5 Display

```
print(value: Any) -> Any
```

Outputs a human-readable representation of the value (a table is rendered as a
bordered grid, a scalar or column inline) using the same formatting the REPL
applies to a bare expression statement, then returns the value unchanged. The
pass-through return lets `print` be used inline — `let m = print(df[...]);`
displays the table and binds it in one step. `print` takes exactly one
argument. In REPL mode, a bare expression statement is implicitly printed
without requiring `print`.

### 12.5.1 Materialization

```
collect(df: DataFrame<S>) -> DataFrame<S>
collect(tf: TimeFrame<S>) -> TimeFrame<S>
```

Evaluates its argument and holds the result as a materialized table. As a value
it is its argument unchanged; what it changes is a `let`. A plain `let` of a
table expression is a plan: each reader of the name has it inlined (in a
script it is shared when it is read more than once and costly to repeat; in
the REPL, which cannot see later statements, every read runs it, unless the
same input reads it twice more, Section 1.5),
and a `let` of a bare lazy source (`let h = parquet::read(p);`) reads nothing
until a statement reads `h`, then re-reads what that statement needs. `let t =
collect(e);` instead evaluates `e` once, where the `let` is, and every reader
of `t` reads the held table.

Projection and selection pushdown still apply inside the argument, so a
`select` or `filter` there decides what is decoded and kept:

```
import "parquet";
let lineitem = parquet::read("lineitem.parquet");           // nothing read
let kept = collect(lineitem[select { l_orderkey, l_quantity }]);
// two columns decoded once, held in memory
kept[select { q = sum(l_quantity) }, by l_orderkey];
kept[filter l_quantity > 45];
```

`collect` takes exactly one argument. Applied to a table that is already
materialized it changes nothing. A compiled program (`ibex_compile`) holds the
table `collect` gives in the same way.

A `let` read in several places is one table with or without `collect` when
evaluating it again could give another one: when it draws random values
(`rand_*`) or calls an extern that is not a lazy reader. The same holds for a
table a function takes as an argument or binds in its body. In a compiled
program, a `scalar(...)` that calls a function which reads such an argument
twice is refused; bind the call's result with `let` first.

### 12.6 Scalar Functions

These scalar functions are optional and may be provided by the runtime or by
extern implementations. The recommended path for custom scalar logic is
`extern fn`.

| Function        | Signature                          |
|-----------------|------------------------------------|
| `abs(x)`        | `Numeric -> Numeric`               |
| `log(x)`        | `Numeric -> Float64`               |
| `sqrt(x)`       | `Numeric -> Float64`               |
| `exp(x)`        | `Numeric -> Float64`               |
| `log2(x)`, `log10(x)`, `log1p(x)`, `expm1(x)` | `Numeric -> Float64` (`log1p(x)` is `log(1 + x)` and `expm1(x)` is `exp(x) - 1`, exact also for a small `x`) |
| `sin(x)`, `cos(x)`, `tan(x)`, `asin(x)`, `acos(x)`, `atan(x)`, `sinh(x)`, `cosh(x)`, `tanh(x)` | `Numeric -> Float64` (angles in radians) |
| `atan2(y, x)`   | `(Numeric, Numeric) -> Float64` (the angle of the point `(x, y)`) |
| `pow(x, y)`     | `(Numeric, Numeric) -> Float64` (`x` to the power `y`; `NaN` for a negative `x`, infinite ones included, and a `y` that is not a whole number) |
| `round_digits(x, n)` | `(Numeric, Numeric) -> Float64` (round to `n` decimals; see below) |
| `round_significant(x, n)` | `(Numeric, Numeric) -> Float64` (round to `n` significant digits, at least 1) |
| `ceil(x)`       | `Numeric -> Numeric` (round up to an integral value, type preserved)   |
| `floor(x)`      | `Numeric -> Numeric` (round down to an integral value, type preserved) |
| `trunc(x)`      | `Numeric -> Numeric` (round toward zero, type preserved)               |
| `pmin(x, y, ...)`| `Comparable{2+} -> Comparable`    |
| `pmax(x, y, ...)`| `Comparable{2+} -> Comparable`    |
| `floordiv(a, b)` | `(Int64, Int64) -> Int64` (integer division rounding toward −∞; see below) |
| `floormod(a, b)` | `(Int64, Int64) -> Int64` (remainder with the divisor's sign; see below) |
| `is_nan(x)`     | `Float64 -> Bool`                  |
| `is_in(x, list)` | `(T, Series<T>) -> Bool` (membership in a list, see below) |
| `index_in(x, list)` | `(T, Series<T>) -> Int` (place in a list, see below) |
| `like(s, pattern)` | `(String, String) -> Bool` (SQL-LIKE matching, see below) |
| `strip_chars(s[, chars])`, `strip_chars_start`, `strip_chars_end` | `String` result. Trim Unicode White_Space or a supplied set of code points from both ends, the start, or the end. An empty set preserves the input. |
| `to_upper(s)`, `to_lower(s)` | `String -> String`. Change the case by the rules of Unicode 16, whatever the locale. The length may change: `to_upper("straße")` is `"STRASSE"`. A `Σ` that ends a word becomes `ς` in lower case, and `σ` elsewhere. |
| `to_title(s)` | `String -> String`. Upper case for the first letter of each word and lower case for the rest. A word is letters, digits and underscores, with an apostrophe, point or colon between two letters; one that starts with a digit has no capital. |
| `replace_chars(s, from, to)` | `(String, String, String) -> String`. Replace each character of `from` by the one at the same place in `to`, which has as many. |
| `split_get(s, separator, i)` | `(String, String, Int) -> String`. The piece `i` of the text between separators, counted from 0, or from the end with `-1` as the last. Null if there is none. The separator is plain text and not empty. |
| `repeat(s, n)` | `(String, Int) -> String`. The text `n` times in a row; `n` is not negative. |
| `format_fixed(x, digits)` | `(Numeric, Int) -> String`. The number with 0 to 100 decimals, rounded from its exact value: `format_fixed(1.005, 2)` is `"1.00"`, for the nearest Float64 is below 1.005. |
| `from_code_point(n)` | `Int -> String`. Encode one Unicode scalar value as UTF-8. Surrogates and out-of-range integers raise an error. |
| `pad_start(s, width[, fill])`, `pad_end(s, width[, fill])` | Pad to a minimum width in Unicode code points with one fill character (default space). |
| `zfill(s, width)` | Pad to width with zeros after an optional leading sign. |
| `regex_escape(s)` | Quote regex metacharacters so the string matches literally. |
| `regex_extract(s, pattern, group)` | `(String, String, Int) -> String`. Group zero selects the whole match. Missing matches and absent groups yield null. |
| `regex_contains(s, pattern)` | `(String, String) -> Bool`. Search anywhere using RE2. |
| `regex_count(s, pattern)` | `(String, String) -> Int`. The number of matches that do not overlap. |
| `regex_find(s, pattern)` | `(String, String) -> Int`. The characters before the first match, so that `substring(s, regex_find(s, pattern))` starts with it. Null without a match. |
| `regex_replace(s, pattern, replacement[, limit])` | `String`. Replace the first match by default, up to a nonnegative limit, or all matches for a negative limit. |
| `contains_fragments(s, pattern)` | `(String, String) -> Bool` (ordered literal search, see below) |
| `length(s)` | `String -> Int64` (Unicode code-point count, see below) |
| `byte_length(s)` | `String -> Int64` (UTF-8 byte count, see below) |
| `substring(s, start[, len])` | `(String, Int[, Int]) -> String` (0-based codepoint slice, see below) |
| `is_null(x)` / `is_not_null(x)` | `Any -> Bool` (tests the value's null bit; never null itself) |
| `coalesce(a, b, ...)` | `T{2+} -> T` (first non-null argument per row; args share one type) |
| `year(t)`       | `Date|Timestamp -> Int32`          |
| `month(t)`      | `Date|Timestamp -> Int32`          |
| `day(t)`        | `Date|Timestamp -> Int32`          |
| `hour(t)`       | `Timestamp -> Int32`               |
| `minute(t)`     | `Timestamp -> Int32`               |
| `second(t)`     | `Timestamp -> Int32`               |
| `quarter(t)`, `day_of_year(t)` | `Date|Timestamp -> Int64` |
| `weekday(t)`    | `Date|Timestamp -> Int64`. Monday is 1 and Sunday 7. |
| `iso_week(t)`, `iso_year(t)` | `Date|Timestamp -> Int64`. The ISO 8601 week and the year it belongs to: 2027-01-01 is in week 53 of 2026. |
| `date_trunc(t, unit)` | `(T, String) -> T` for a Date or Timestamp `T`. The start of the `"second"`, `"minute"`, `"hour"`, `"day"`, `"week"` (from Monday), `"month"`, `"quarter"` or `"year"`. A Date has no unit below the day. |
| `add_months(t, n)` | `(T, Int) -> T` for a Date or Timestamp `T`. The same day and time `n` months later, or the last day of a month that is too short. |
| `make_date(y, m, d)` | `(Int, Int, Int) -> Date`. Null where there is no such day. |
| `local_time(ts, zone)` | `(Timestamp, String) -> Timestamp`. What the clock in `zone` reads at each instant, see Section 2.4. |
| `strftime(t, format)` | `(Date|Timestamp, String) -> String`, see below |
| `parse_date(s, format)` | `(String, String) -> Date`, see below. Null where the text does not match. |
| `parse_timestamp(s, format)` | `(String, String) -> Timestamp`, see below. Null where the text does not match. |
| `round(x, mode)`| `Float64/Int64 -> Int64`; `Decimal(p,s) -> Decimal(p',0)` |

These scalar functions, the cast constructors of Section 3.1.1
(`Int64`/`Float64`/…), and `round` are row-wise: they may be used uniformly in
`select`, `update` (plain and windowed), and `filter` predicates.

The calendar functions, from `year` to `strftime`, read a Timestamp in UTC,
whatever its zone. For another clock they take a `local_time`, as in
`hour(local_time(ts, "America/New_York"))`. `strftime` writes the directives
`%Y %y %m %d %e %H %I %M %S %p %j %b %h %B %a %A %u %w %V %G`, the shorthands
`%F` (`%Y-%m-%d`), `%T` (`%H:%M:%S`), `%R` (`%H:%M`) and `%D` (`%m/%d/%y`), and
`%%`; any other one is an error. Names are in English, and `%S` leaves out the
fraction of a second.

`parse_date` and `parse_timestamp` read a text by such a format, for instance
`parse_date(s, "%d.%m.%Y")`. The result is null unless the whole text matches and
names a day, and for `parse_timestamp` a time, that exists and that the type can
hold. The format must name the year, month and day.

- They read `%Y %y %m %d %e %H %I %M %S %p %j %b %h %B`, the shorthands above and
  `%%`. `%I` and `%p` go together, and `%j` stands for month and day.
- A number may have fewer digits than `strftime` writes, and spaces before it:
  `"%Y-%m-%d"` reads `2026-1-5`. Without a mark between them, numbers need all
  their digits.
- `%y` reads 69 to 99 as 1969 to 1999, and 0 to 68 as 2000 to 2068.
- `%b` and `%B` both read a month's full name or its first three letters, in any
  case.
- `%S` reads a fraction too, and drops what is finer than a nanosecond. 24:00:00
  is the midnight that ends the day.
- A space in the format matches any number of spaces, also none.
- The clock is read as UTC. For another zone, wrap the result in `with_timezone`.

`ceil`/
`floor`/`trunc` keep the numeric type (an integral `Float64` stays `Float64`);
use `round(x, Ceil|Floor|Trunc)` for a `Float -> Int64` conversion.

**Boolean-valued expressions in value position.** Comparisons (`a > b`), logical
connectives (`&&`, `||`, `!`), and the null tests `is_null` / `is_not_null` are
not restricted to `filter` predicates — they produce a `Series<Bool>` and may be
assigned in `select`/`update` (e.g. `update { above = price > vwap, missing =
is_null(sector) }`). A `Bool` compares with a `Bool` under every comparison
operator, with `false < true` — `(a > 1) != (b > 1)` or `flag == true`.
`is_null`/`is_not_null`/`coalesce` are null-aware: they read
the value's null bit rather than its (ignored) payload, so `coalesce(x, 0.0)`
replaces nulls and `is_null(x)` is never itself null.

**Membership.** `is_in(x, list)` is `x == a || x == b || ...` over the values of
`list`, looked up in one pass however long the list is:

```
let holidays = [date"2024-01-01", date"2024-12-25"];
trades[filter is_in(symbol, ["AAPL", "MSFT"]) && !is_in(day, holidays)];
trades[update { round_lot = is_in(qty % 100, [0, 50]) }];
```

- `list` is a list literal or the name of a `Series` binding, never a column.
  Its values are of one type; it may be empty, and then holds nothing. A null in
  it is an error: `is_in(x, [1]) || is_null(x)` accepts one.
- `x` is any expression, and is compared as `==` compares: `Int64` with
  `Float64` as floats, `Decimal` with `Decimal`, `Int64` or a float literal
  exactly, `NaN` equal to nothing. A list of another type is an error.
- The result is null where `x` is, whatever the list holds, so a filter drops
  such a row under `is_in` and `!is_in` alike.
- Like `is_null(x)`, it is an expression of a clause, not a statement.

**Place in a list.** `index_in(x, list)` is where `x` is in `list`, from 0, which
gives text an order of its own:

```
orders[update { place = index_in(size, ["S", "M", "L"]) }][order place];
```

- `list` is what it is for `is_in`, without Decimals. Values compare as they do
  there, and one that is in the list twice has its first place.
- The result is null where `x` is, and where `x` is not in the list.

**Null behaviour.** Every scalar function in the table above propagates null —
a null argument yields a null result (`abs(null)` is null, `is_nan(null)` is
null). The null-handling exceptions are `is_null`/`is_not_null`, `coalesce`,
and the fill/clean functions of Section 3.5 (`fill_null`, `null_if_nan`,
`null_if_not_finite`), whose purpose is to consume null.

`round(x, mode)` converts a `Float64` scalar or series to `Int64`; an `Int64`
value is returned unchanged. For Decimal input it returns an exact scale-zero
Decimal; the result precision is `min(38, max(1, p - s + 1))`. Decimal rounding
applies to the scaled integer units without converting through Float64. The
mode is a `RoundMode` (Section 3.7), written bare (`Nearest`) or qualified
(`RoundMode::Nearest`):

| Mode      | Behaviour                                  | C++ equivalent         |
|-----------|--------------------------------------------|------------------------|
| `Nearest` | Round to nearest, ties away from zero      | `std::llround`         |
| `Bankers` | Round to nearest, ties to even (banker's)  | `std::llrint`          |
| `Floor`   | Round toward −∞                            | `std::floor` + cast    |
| `Ceil`    | Round toward +∞                            | `std::ceil`  + cast    |
| `Trunc`   | Round toward zero (truncate)               | `std::trunc` + cast    |

`Bankers` uses IEEE 754 default rounding (`FE_TONEAREST`): 0.5 rounds to the
nearest even integer, so 2.5 → 2 and 3.5 → 4. This is the statistically
unbiased choice for repeated rounding.

`round_digits(x, n)` keeps the `Float64` type: `round_digits(2.345, 1)` is `2.3`.
A negative `n` rounds to tens, hundreds and so on, and `n` may differ by row. The
result is whichever of the two candidates lies nearest to the value `x` holds, so
`round_digits(0.15, 1)` is `0.1`: the double nearest to 0.15 is slightly less than
that. A tie goes to the even digit, as in `round_digits(2.5, 0)`, which is `2`.
Where `n` decimals would take more than the 15 digits a `Float64` holds, `x` stays
as it is.

`pmin(x, y, ...)` and `pmax(x, y, ...)` with 2 or more arguments are row-wise
scalar functions. Aggregate `min(col)` / `max(col)` remain aggregate-only,
for contexts such as `select { hi = max(price) }, by symbol`. Row-wise
`pmin` / `pmax` require comparable arguments of one type; `Int64` and
`Float64` may be mixed and widen to `Float64`. The result is null if any
argument is null, and otherwise `NaN` if any is `NaN`, whatever their order.
The aggregates `min` and `max` skip both.

Passing a non-numeric value is a type error. An unknown mode is a compile-time
error.

```
round(3.7, Nearest)   // → 4
round(3.7, Bankers)   // → 4
round(2.5, Nearest)   // → 3  (ties away from zero)
round(2.5, Bankers)   // → 2  (ties to even)
round(3.5, Bankers)   // → 4  (ties to even)
round(3.7, Floor)     // → 3
round(3.7, Ceil)      // → 4
round(3.7, Trunc)     // → 3
round(-3.7, Nearest)  // → -4
round(-3.7, RoundMode::Trunc)  // → -3  (the qualified form)

// Typical use: round a Float column to Int before an explicit cast
prices[update { vol_int = round(volume_f, Bankers) }];
```

#### String Pattern Matching — `like`

`like(value, pattern)` is SQL-LIKE matching: `(String, String) -> Bool`. There is
no infix `LIKE` keyword; it is an ordinary function call, and `NOT LIKE` is
spelled with the existing `!` operator.

```
parts[filter like(p_name, "%green%")];
parts[filter like(p_type, "%BRASS")];
orders[filter !like(o_comment, "%special%requests%")];

// Bool-valued, so it also works as a field
parts[update { is_green = like(p_name, "%green%") }];
```

Semantics:

- The pattern must match the **whole** value — `like(s, "green")` is equality,
  not a substring test.
- `%` matches zero or more code points; `_` matches exactly one code point (a
  multi-byte UTF-8 character counts as one).
- Matching is case-sensitive and locale-independent.
- `\` escapes the next character, so `%` and `_` can be matched literally. Ibex
  string literals process escapes too, so a literal percent sign is written
  `like(s, "100\\%")` in source. A pattern ending in an unescaped `\` is an
  error.
- Null propagates, as it does for every ordinary scalar function: a null value
  or a null pattern yields null, and a null predicate does not retain the row in
  `filter` (so `!like(...)` does not resurrect it either).
- Both arguments may be columns or scalars; a `String` column matched against a
  literal pattern takes an optimized single-scan path, and a dictionary-encoded
  (categorical) column is matched once per distinct value.

Case-insensitive matching, regular expressions, and collation are deliberately
out of scope.

#### Regular expressions

`regex_contains`, `regex_extract` and `regex_replace` use the UTF-8 syntax of RE2 (pinned to
2022-06-01). Patterns can be fixed or supplied by another String column.
All three propagate nulls. Invalid patterns produce an execution error.
Ibex disallows the byte-matching escape `\C` to preserve UTF-8 strings.
RE2 defines `\d`, `\w` and word boundaries using ASCII. Use a Unicode
property such as `\p{Nd}` to match a Unicode decimal digit. Double a
backslash when writing it in an Ibex string literal.

Replacements accept `$0` for the whole match, `$1` for a numbered group,
`${name}` for a named group, and `$$` for a literal dollar sign. Unknown or
unmatched groups expand to the empty string. After an empty match the search
advances one Unicode code point. Empty matches immediately following a
nonempty match are skipped.

#### Ordered literal search

`contains_fragments(s, pattern)` searches anywhere in `s` for non-overlapping
literal fragments in order. The separator `.*` admits zero or more characters
except a line feed. Every other character in the pattern is literal, including
an explicit line feed. A match can begin on any line. An empty pattern matches
every non-null string. Matching is case-sensitive and either null argument
produces null. The pattern may be a scalar or a String column.

#### String Length — `length` and `byte_length`

`length(s)` returns the number of Unicode code points in `s`, matching the
unit used by `substring`. `byte_length(s)` returns the number of UTF-8 bytes
instead. Both have signature `(String) -> Int64` and propagate null.

```
let labels = Table { name = ["café", "日本語"] };
labels[update { characters = length(name), bytes = byte_length(name) }];
// café: characters = 4, bytes = 5
// 日本語: characters = 3, bytes = 9
```

Use `length` for user-facing text. `byte_length` is for byte-oriented formats
and SQL compatibility; it is the direct translation of ClickBench `STRLEN`.

#### String Slicing — `substring`

`substring(s, start[, length])` extracts a run of Unicode **codepoints**:
`(String, Int[, Int]) -> String`. It follows Polars `str.slice`, not SQL — the
target audience is dataframe users:

```
customer[update { cntrycode = substring(c_phone, 0, 2) }];  // first two characters
customer[filter substring(c_phone, 0, 2) == "13"];
```

Semantics:

- `start` is **0-based**. A negative `start` counts from the end, so
  `substring(s, -3)` is the last three codepoints.
- `length` is optional; omitted, the slice runs to the end of the string.
- Indices **clamp** rather than error: a `start` past the end yields `""`, a
  `length` past the end stops at the end, and a zero or negative `length` yields
  `""`.
- Slicing is by codepoint, never by byte — a multi-byte UTF-8 character is never
  split, so the result is always valid UTF-8.
- Null propagates, as for every ordinary scalar function.

### 12.6.1 Ranking

`rank(...)` assigns row ranks inside `update`, optionally partitioned by the
surrounding `by` clause.

Supported forms:

```
rank(score)
rank(score, method = dense, ascending = false)
rank(order { score desc, ts asc })
rank(order { score desc, ts asc }, method = first, pct = true)
```

Rules:

- `rank(col)` is shorthand for ranking on one column in ascending order.
- `rank(order { ... })` ranks on a lexicographic multi-key ordering.
- When `rank(order { ... })` is used, sort direction must be expressed per key;
  `ascending = ...` is a compile-time error in that form.
- `rank(...)` is valid in `update`, including grouped `update ... , by ...`
  and an update under a `window` clause, and in a `filter` predicate. Under
  `window` it ranks over its group (or the whole input), not over a row's
  frame.
- `rank(...)` may be nested in a larger expression (`rank(x) + 1`,
  `rank(x) <= 3 && y > 0`), an aggregate's argument included (`sum(rank(x))`):
  it is computed first, over the whole input (or its group), and the
  expression reads its value, as with `lag` and the rolling calls nested in an
  expression (Section 9.4).
- `rank(...)` is not valid in `select`.
- Without `by`, ranks are computed over the whole input table.
- With `by`, ranks reset independently within each group.

Named arguments:

- `method = average | min | max | first | dense`
- `ascending = true | false` for the shorthand single-key form only
- `na_option = keep | top | bottom`
- `pct = true | false`

Semantics:

- `average`, `min`, `max`, and `first` match the usual Pandas-style tie methods.
- `dense` assigns consecutive ranks without gaps across ties.
- `first` breaks ties by encounter order after the specified ordering keys.
- `na_option = keep` leaves rows with null ranking keys as null in the result.
- `na_option = top` and `na_option = bottom` place null-key rows at the
  beginning or end of the ordering and assign ordinary ranks to them.
- `pct = true` divides the assigned rank by the group size (or table size when
  ungrouped).

Return type:

- `Int64` / `Series<Int64>` for `min`, `max`, `first`, and `dense` when
  `pct = false`
- `Float64` / `Series<Float64>` for `average`, or whenever `pct = true`

Examples:

```
scores[update { dense_rank = rank(score, method = dense, ascending = false) }]

scores[
    update { tie_rank = rank(order { score desc, ts asc }, method = first) },
    by symbol
]
```

### 12.7 Vectorized RNG Functions

These built-in functions generate a full column of independent random draws —
one value per row — in a single vectorized pass.  They are valid in `update`
expressions (both plain and windowed) and in `select`.  Arguments must be
numeric literals.

Each call uses a **thread-local `std::mt19937_64`** seeded from
`std::random_device`, so parallel queries on different threads produce
independent streams without locking.

**Continuous distributions (return `Float64`):**

| Function | Parameters | Distribution |
|---|---|---|
| `rand_uniform(low, high)` | `low < high` | Uniform on [low, high) |
| `rand_normal(mean, stddev)` | `stddev > 0` | Normal(mean, stddev²) |
| `rand_student_t(df)` | `df > 0` | Student-t with df degrees of freedom |
| `rand_gamma(shape, scale)` | `shape > 0`, `scale > 0` | Gamma(shape, scale) |
| `rand_exponential(lambda)` | `lambda > 0` | Exponential with rate lambda |

**Discrete distributions (return `Int64`):**

| Function | Parameters | Distribution |
|---|---|---|
| `rand_bernoulli(p)` | `p ∈ [0, 1]` | Bernoulli(p) — yields 0 or 1 |
| `rand_poisson(lambda)` | `lambda > 0` | Poisson(lambda) |
| `rand_int(lo, hi)` | `lo ≤ hi` | Uniform integer on [lo, hi] |

**Examples:**

```
// Add Gaussian noise to a price column
df[update { noisy_price = price + rand_normal(0.0, 0.5) }]

// Simulate a biased coin flip per row
df[update { flip = rand_bernoulli(0.7) }]

// Uniform random weight in [0, 1)
df[update { w = rand_uniform(0.0, 1.0) }]

// Die rolls
df[update { die = rand_int(1, 6) }]
```

RNG generators compose inside arithmetic — `price + rand_normal(0.0, 0.5)`,
`3.0 + 2.0 * rand_normal(0.0, 1.0)`, `rand_normal(0.0, 1.0) * rand_uniform(1.0,
2.0)` — and the whole expression is evaluated vectorized (each RNG sub-expression
draws a column, then column arithmetic combines them).

**Constraint.** RNG functions are **not** aggregate functions and must not
appear inside aggregate function calls (Section 7.3). Each call produces
exactly one value per row of the current table.

### 12.8 `rep` — Repeat and Fill

```
rep(x, times=1, each=1, length_out=<row count>)
```

Produces a column by repeating a scalar literal or an existing column. Mirrors
R's `rep()` semantics within the columnar context.

**Parameters:**

| Parameter | Default | Meaning |
|---|---|---|
| `x` | *(required)* | Scalar literal (`Int`, `Float`, `Bool`, `String`) or column reference |
| `times` | `1` | Repeat the whole sequence this many times |
| `each` | `1` | Repeat each individual element this many times before advancing |
| `length_out` | *(row count)* | Output length; **must equal the current table's row count** |

`times`, `each`, and `length_out` must be positive integer literals and are
passed as **named arguments**.  When `length_out` is omitted, the output
length equals the number of rows in the current table (the normal case for
`update`/`select`).

**`length_out` cannot change the output length.** A field must produce exactly
one value per row of the frame it is added to, so a `length_out` that differs
from the row count is an error — it neither grows nor truncates the frame:

```
let t = Table { a = [1,2,3,4] };
t[select { r = rep(1, length_out=10) }]   // error: rep: generates 10 rows but the frame has 4
t[select { r = rep(1, length_out=2) }]    // error: rep: generates 2 rows but the frame has 4
```

The parameter is therefore redundant wherever it is legal, and is retained only
for `rep`'s fidelity to R. Prefer omitting it; `rep(0)` and `rep([1,2,3])`
already fill the frame. The `times`/`each` pattern is still fitted to that
length: a short pattern is cycled and a long one truncated.

**Scalar `x` — constant-fill column:**

```
// Fill every row with the integer 0
df[update { zero = rep(0) }]

// All-true boolean mask
df[update { mask = rep(true) }]

// Constant string tag
df[update { source = rep("live") }]
```

When `x` is a scalar, `times` and `each` are redundant — every repetition of a
scalar produces the same value, and `length_out` cannot change the output size.

**Column `x` — element-wise repetition:**

The logical output sequence is built as:
1. Each element of `x` is repeated `each` times.
2. The resulting sequence is repeated `times` times.
3. The sequence is cycled or truncated to `length_out` entries.

```
// Each element repeated twice: [10,10,20,20,30,30] → same row count
df[update { rep2 = rep(price, each=2) }]

// Cycle the first two values across all rows
df[update { flag = rep(flag_col, times=50) }]
```

**Return type:** identical to the type of `x`.  A `Bool` literal produces a
`Bool` column (usable as a boolean mask).

**Constraint.** `rep` is not an aggregate function; it must not appear inside
aggregate function calls (Section 7.3).

### 12.9 `seq` — Arithmetic Sequence

```
seq(from, by)        // both optional: seq(), seq(from), seq(from, by)
```

Produces an arithmetic ramp with one value per row of the current table:
`from`, `from + by`, `from + 2·by`, … Where `rep` **tiles** a pattern, `seq`
**advances**, which is the one shape no `rep` form can produce.

**Parameters:**

| Parameter | Default | Meaning |
|---|---|---|
| `from` | `0` | First value |
| `by` | `1` | Step between consecutive rows; may be negative or zero |

Both are **positional** numeric literals. Unlike `rep`'s `times` / `each`,
`from` and `by` are parameter names for documentation only and cannot be passed
as named arguments — they are **reserved keywords** (§2), so `seq(from=0)` and
`seq(0, by=1)` are parse errors. A named argument that does lex, such as
`seq(0, step=2)`, is refused by `seq` itself. The positional form is also what
type inference requires: the argument types decide whether the column is
`Int64` or `Float64`, and named arguments are not visible to that pass.

There is no `length_out`: the output length is always the frame's row count
(§12.8 — the only length `rep`'s `length_out` accepts either).

```
// Row index 0,1,2,... over a generated frame
Table(1000)[update { i = seq() }]

// Start and step: 10,15,20,25,...
Table(1000)[update { id = seq(10, 5) }]

// An evenly spaced Float axis: 0.0, 0.5, 1.0, ...
Table(1000)[update { t = seq(0.0, 0.5) }]

// Descending
Table(1000)[update { countdown = seq(999, -1) }]
```

**Return type:** `Int64` when `from` and `by` are both integer literals,
`Float64` as soon as either is a float literal. Row *i* is computed as
`from + by·i` rather than accumulated, so the float form does not drift.

**Constraint.** `seq` is a generator, like `rep` and the RNG functions: it must
not appear inside aggregate function calls (Section 7.3), and it is not
row-local, so it is not evaluated under a partial row range.

---

## 13. Stream Runtime

The Stream runtime connects a **source** extern, an anonymous **transform**
block, and a **sink** extern into a continuous event loop. It is the primary
mechanism for processing real-time data in Ibex.

### 13.1 Syntax

```
let <name> = Stream {
    source    = <source_call>,
    transform = [<clause>, ...],
    sink      = <sink_call>,
};
```

All three fields are required. Field order within the braces is
**semantically insignificant** (mirrors clause ordering in DataFrame blocks).

`Stream` is a **capitalized keyword** and is not a valid user identifier.

### 13.2 Fields

**`source = <extern_call>`**

An extern function call that returns one of three values on each invocation:

| Return value | Meaning |
|---|---|
| `DataFrame` / `TimeFrame` with rows > 0 | A batch of data to process |
| `DataFrame` / `TimeFrame` with rows = 0 | **End-of-stream (EOF)** — the event loop stops |
| `StreamTimeout` | **Receive timeout** — no data arrived; keep listening |

`StreamTimeout` is a C++ sentinel type (`ibex::runtime::StreamTimeout{}`)
that sources return when an internal timeout fires with no data. The event
loop runs the wall-clock bucket flush check and then calls the source again,
so that the closed bucket is delivered promptly even during idle periods.

**Ibex does not buffer data on behalf of the source.** Whether messages
that arrive during the `StreamTimeout` handling window are lost or preserved
depends entirely on the transport:

- **OS-kernel-backed sockets (UDP, TCP):** the kernel maintains a socket
  receive buffer (`SO_RCVBUF`) independently of the application. Datagrams
  arriving while the event loop is processing `StreamTimeout` queue up in the
  kernel buffer and are returned on the next `recvfrom`/`recv` call. No
  application-level buffering is needed. Packets are dropped only if
  `SO_RCVBUF` overflows — a normal UDP property unrelated to `StreamTimeout`.

- **User-space / in-process transports:** if the source reads from a
  user-space queue and there is no independent producer thread, messages
  produced during the `StreamTimeout` window may be lost. The plugin author
  is responsible for arranging their own thread-safe producer queue so that
  data accumulates safely until the source is called again.

`StreamTimeout` is meaningful only for `TimeBucket` streams; for `PerRow`
streams it is silently ignored.

The source extern must be declared via `extern fn` (Section 10) or loaded
with `import` before the `Stream` expression is evaluated.

```
source = udp::recv(9001, "ts:ts,symbol:str,price:f64,volume:i64")
```

**`transform = [<clause>, ...]`**

An anonymous block (square-bracket clause list) applied to each batch
produced by the source. The transform is applied to a special binding named
`__stream_input__`; users do not reference this name directly. The transform
syntax is identical to a DataFrame block expression — no stream-specific
syntax is needed inside the transform.

```
transform = [resample 1m, select {
    open  = first(price),
    high  = max(price),
    low   = min(price),
    close = last(price)
}]
```

**`sink = <extern_call>`**

An extern function call that consumes the output of the transform. The sink
extern must accept a `DataFrame` or `TimeFrame` as its first argument; the
stream runtime prepends the transform output automatically. Any remaining
arguments after the first are supplied in the `sink` field.

```
sink = udp::send("127.0.0.1", 9002)
```

### 13.3 Stream Kinds

The compiler infers how and when to emit output from the transform IR.

| Kind         | Trigger condition                                        | IR presence                    |
|--------------|----------------------------------------------------------|--------------------------------|
| `PerRow`     | Emit one output row for every incoming row               | No `ResampleNode` in transform |
| `TimeBucket` | Buffer rows; emit when the wall-clock bucket end passes  | `ResampleNode` in transform    |

The stream kind is **never specified by the user**; it is derived
automatically during lowering. `TimeBucket` is selected when the transform
contains a `resample` clause; otherwise `PerRow` is used.

### 13.4 Plugin Loading with `import`

Extern functions used as stream sources or sinks are typically provided by
plugins. The `import` statement loads a named `.ibex` library stub (which
itself contains `extern fn` declarations) from the import search path:

```
import "udp";
import "json";
```

This locates `<name>.ibex` on the import search path, parses its `extern fn`
declarations, and loads the corresponding shared library (e.g. `udp.so`,
`json.so`) via the plugin mechanism (Section 11.4). The `import` statement is
shorthand for manually writing a series of `extern fn` declarations.

The bundled stubs declare their functions in a namespace (Section 11.7):
`import "udp";` makes `udp::recv` and `udp::send` callable, and brings no
unqualified name in with it. A stream names them qualified, or after
`using udp;` without the prefix:

```
import "udp";
using udp;
let s = Stream {
    source    = recv(9001, "ts:ts,symbol:str,price:f64,volume:i64"),
    transform = [resample 1m, select { close = last(price) }],
    sink      = send("127.0.0.1", 9002)
};
```

Which library a stub's declarations load is decided by each declaration's
`from` path (`from "udp"` loads `udp.so`), not by the namespace, so a file may
declare a namespace unrelated to its own name and still load the right plugin.

`import` accepts either a quoted string or a bare identifier:

```
import "udp";      // searches for udp.ibex
import udp;        // equivalent
import "json";     // searches for json.ibex
import json;       // equivalent
```

### 13.5 Execution Model

The REPL **blocks** in the Stream event loop until the source signals
end-of-stream (returns an empty DataFrame). There is currently no mechanism
to run multiple streams concurrently within a single session. The event loop:

1. Calls the source extern to obtain a batch.
2. If the batch is empty, stops and returns.
3. For `PerRow` streams: applies the transform to the batch and passes each
   output row to the sink.
4. For `TimeBucket` streams:
   a. Checks whether the open bucket's wall-clock duration has elapsed (see
      §12.5.1). If so, flushes the buffer immediately — before processing
      the new batch.
   b. Appends the batch to an internal buffer row-by-row. Whenever a row's
      data timestamp falls in a later bucket than the currently open one,
      the buffer is flushed and a new bucket is started.
   c. On end-of-stream, any remaining buffered rows are flushed.

### 13.5.1 TimeBucket Flush Timing

A `TimeBucket` stream has **two independent flush triggers**:

**Wall-clock trigger (primary for real-time sources)**

When the first row of a new bucket arrives, the runtime records the current
`CLOCK_REALTIME` instant as `bucket_open_wall`. At the top of each
subsequent source call, it checks:

```
wall_now() − bucket_open_wall ≥ bucket_duration
```

If true, the buffer is flushed immediately — before the new batch is even
inspected. This delivers the closed bucket at (approximately) the moment the
frame expires on the real-time clock, not when the next message happens to
carry a future timestamp.

**Data-timestamp trigger (fallback for historical replay)**

Within each batch, rows are inspected one-by-one. When a row's floored
timestamp is greater than the open bucket's floor, the buffer is flushed and
the new bucket is opened. This trigger handles replayed or historical data
where wall-clock time bears no relation to the timestamps in the data.

Both triggers can fire independently; whichever fires first wins.

#### Timing caveats

- **Source blocking.** The wall-clock check runs only when the source call
  *returns*. A source that blocks indefinitely — e.g. a UDP `recvfrom` with
  no timeout — prevents the check from firing until the next message arrives.
  The recommended pattern is to set a short socket timeout and return
  `StreamTimeout{}` when it fires. For kernel-backed sockets this is safe:
  the OS buffers arriving packets in `SO_RCVBUF` while the event loop is
  processing `StreamTimeout`, so no data is lost. For user-space transports
  the plugin author must ensure independent buffering (see §12.2).

- **Clock vs. data time.** The wall-clock trigger measures elapsed time since
  the bucket was opened on the real-time clock. For historical replay the
  bucket is opened, the entire replay completes in milliseconds, and the
  wall-clock duration never reaches `bucket_duration`; the data-timestamp
  trigger handles replay correctly without any special configuration.

- **Emission timing jitter.** The wall-clock check is opportunistic — it
  fires at the next source return after the deadline, not at the deadline
  itself. For a source using `StreamTimeout`, jitter is bounded by the socket
  timeout duration (typically a few milliseconds). For a blocking source,
  jitter can be up to one full inter-message interval.

### 13.6 Example

The following example reads tick data from UDP port 9001, resamples it into
1-minute OHLC bars, and forwards the bars to UDP port 9002:

```
import "udp";

let ohlc_stream = Stream {
    source    = udp::recv(9001, "ts:ts,symbol:str,price:f64,volume:i64"),
    transform = [resample 1m, select {
        open  = first(price),
        high  = max(price),
        low   = min(price),
        close = last(price)
    }],
    sink = udp::send("127.0.0.1", 9002)
};
```

The `resample 1m` in the transform causes the stream kind to be inferred as
`TimeBucket`. Each 1-minute OHLC bar is emitted approximately one minute
after the first tick in that bar is received (wall-clock trigger), or
immediately when the first tick belonging to the next minute arrives
(data-timestamp trigger) — whichever occurs first. The REPL blocks until
`udp::recv` returns an empty DataFrame (the sender signals end-of-stream).

**Note on `udp::recv` timeout:** for prompt end-of-bucket delivery, the
`udp::recv` implementation should use a short socket receive timeout (e.g.
5–10 ms) and return `StreamTimeout{}` when it fires with no data. This allows
the wall-clock check to fire close to the bucket boundary while the source
stays live and misses no messages. A `udp::recv` that blocks indefinitely
delays emission until the next tick arrives.

---

## 14. Minimal Complete Example

The following program is syntactically and semantically valid under this
specification. It demonstrates DataFrame loading, grouped aggregation, extern
function usage, and TimeFrame windowing.

```
// --------------------------------------------------
// Extern: CSV loader + scalar helper
// --------------------------------------------------
extern fn csv::read(path: String) -> DataFrame<Schema> from "csv.hpp";
extern fn clamp(x: Float64, lo: Float64, hi: Float64) -> Float64 from "stats.hpp";

// --------------------------------------------------
// Load iris dataset (schema inferred)
// --------------------------------------------------
let iris = csv::read("iris.csv");

// --------------------------------------------------
// Grouped aggregation with extern function call
// --------------------------------------------------
let summary = iris[
    select {
        species,
        mean_sl = mean(sepal_length),
        n = count(),
    },
    by species,
];

// --------------------------------------------------
// Filter and project (with scope escape)
// --------------------------------------------------
let sepal_width = 3.0;
let wide_sepals = iris[
    filter sepal_width > ^sepal_width,  // column > lexical
    select { species, sepal_length, sepal_width },
];

// --------------------------------------------------
// Grouped update (broadcast group mean to each row)
// --------------------------------------------------
let annotated = iris[
    update {
        group_mean_sl = mean(sepal_length),
        clamped_sl = clamp(sepal_length, 0.0, 10.0),
    },
    by species,
];

// --------------------------------------------------
// TimeFrame: load tick data, compute rolling returns
// --------------------------------------------------
let ticks = csv::read("ticks.csv");

let tf = as_timeframe(ticks, timestamp);

let enriched = tf[
    window 5m,
    update {
        ret = log(price / lag(price, 1)),
        avg_price_5m = rolling_mean(price),
    },
];

// --------------------------------------------------
// Output
// --------------------------------------------------
csv::write(summary, "summary.csv");
print(enriched);
```

### IR Lowering Sketch

The `summary` expression above lowers to the following IR node tree:

```
AggregateNode {
    group_by: [ColumnRef("species")]
    aggregations: [
        AggSpec { func: Mean,  column: "sepal_length", alias: "mean_sl" }
        AggSpec { func: Extern("std_dev"), column: "sepal_length", alias: "sd_sl" }
        AggSpec { func: Count, column: null, alias: "n" }
    ]
    children: [
        ScanNode { source: "iris" }
    ]
}
```

This maps directly to the `AggregateNode` and `ScanNode` types in the
existing Ibex IR (see `include/ibex/ir/node.hpp`).

---

## Appendix A: Operator Precedence Table

Highest precedence at top.

| Level | Category     | Operators                         | Assoc. |
|-------|--------------|-----------------------------------|--------|
| 9     | Postfix      | `()` call by name, `[]` block, `as` ascription | Left   |
| 8     | Scope escape | `^` IDENT                         | —      |
| 7     | Unary        | `-` `!`                           | Right  |
| 6     | Mult.        | `*` `/` `%`                       | Left   |
| 5     | Additive     | `+` `-`                           | Left   |
| 4     | Relational   | `<` `<=` `>` `>=`, then `is [not] null` | Left for binary operators |
| 3     | Equality     | `==` `!=`                         | Left   |
| 2     | Logical AND  | `&&`                              | Left   |
| 1     | Logical OR   | `\|\|`                            | Left   |
| 0     | Join         | `join` `left join` `right join` `outer join` `semi join` `anti join` `cross join` `asof join` `forward asof join` `nearest join` | Left   |

---

## Appendix B: Reserved Words

**Hard keywords** (always reserved, used by grammar):

```
let  mut  extern  fn  from  filter  select  update  distinct  order  by  window  join  left  right  outer  semi  anti  cross  asof  on
rename  resample  import  Stream  model
asc  desc  true  false
```

**Type keywords** (reserved in type position and as identifiers):

```
Int  Int32  Int64  Float32  Float64  Bool  String  Date  Timestamp
Series  DataFrame  TimeFrame
```

**Soft-reserved** (cannot be shadowed by user bindings):

```
scalar
date  timestamp  ts
sum  mean  min  max  count  first  last  median  std  ewma
```

**Contextual parameter modifiers** (reserved only before parameter names):

```
const  mutable  consume
```

**Contextual clause keywords** (reserved only in their syntactic position;
usable as identifiers elsewhere):

```
where   (the `map ... where` compile-time expansion filter, and the
         `where <predicate> update { ... }` row guard — Section 5.3)
map  get  in
type    (only directly after `extern`: `extern type` — Section 11.5)
namespace  using   (only at the start of a statement, followed by a name —
                    Section 11.7)
```

---

## Appendix C: Grammar Railroad Summary

This summary illustrates selected parser branches. Section 4 defines the
grammar and disambiguation rules.

```
parse_statement:
    "let"    → let_stmt
    "fn"     → fn_decl
    "extern" → peek "type" → extern_type_decl
             → otherwise → extern_decl
    "import" → import_decl
    IDENT    → peek "=" (not "==") → assign_stmt
             → otherwise → expr_stmt

parse_expr (Pratt):
    NUD: IDENT, "^" IDENT, literal, "{", "(", unary_op, "Stream" → stream_expr
    LED: binary_op, join_form, "[" (block), "(" (call — only after IDENT NUD)

parse_clause:
    "filter"   → filter_clause
    "select"   → select_clause
    "update"   → update_clause
    "rename"   → peek "{" → braced rename list (new_name "=" old_name, ...)
               → otherwise → single rename (new_name "=" old_name)
    "resample" → DURATION_LIT
    "by"       → peek "{" → braced field list
               → otherwise → single IDENT
    "window"   → DURATION_LIT
    "melt"     → peek "{" → braced field list (id columns)
               → otherwise → single IDENT (single id column)
    "dcast"    → IDENT (pivot column)

import_decl:
    "import" (STRING_LIT | IDENT) ";"

stream_expr:
    "Stream" "{" stream_field ("," stream_field)* [","] "}"

stream_field:
    "source"    "=" expr
    "transform" "=" "[" clause ("," clause)* [","] "]"
    "sink"      "=" expr

join_form:
    expr "join" expr "on" IDENT
    expr "join" expr "on" "{" IDENT "=" IDENT ("," IDENT ["=" IDENT])* "}"
    expr "left" "join" expr "on" IDENT
    expr "asof" "join" expr "on" IDENT
```

---

## Appendix D: Python and IPython Integration (Non-Normative)

This appendix documents the current Python-facing tooling around Ibex. It is
not part of the core language semantics, but it is part of the intended user
workflow for notebook-style analysis.

Ibex currently exposes a Python extension module named `ibex_pyarrow` that
evaluates Ibex source and returns results as `pyarrow.Table` objects. Two entry
points are provided:

- `eval_table(source, tables=None, scalars=None)` evaluates an in-memory Ibex source string
- `eval_file(path, tables=None, scalars=None)` evaluates a `.ibex` file from disk

An additional `execute_pipeline(source, tables=None, scalars=None)` endpoint
executes a complete generated pipeline through `repl::ReplSession`, sharing
the CLI/R host's planner and lazy readers. Existing evaluation entry points
retain their behavior.

The experimental `ibex_polars.IbexEngine` uses this endpoint as a Polars
engine: real Polars lazy plans are optimized by Polars, translated through its
private visitor, and executed as one native pipeline. Collection returns real
Polars DataFrames. It runs all 22 upstream PDS-H queries and supports
resident inputs, simultaneous row-local updates, null predicates and Polars
floating-point comparison/sort ordering. It pins Polars 2.2.0 and visitor
version `(16, 2)`; unsupported plans fail without automatic fallback.
A bounded, weakly owned plan cache retains prepared resident inputs and respects
optimization flags; each collection executes again. See
`python/ibex_polars/README.md` for scope, ownership and preparation costs.

The optional `tables` binding map adopts supported single-batch PyArrow buffers
through Arrow C Data and retains their producer ownership; fragmented inputs
are combined first, and unsupported Python table shapes use the copying path.
An optional `scalars` binding map passes Python scalars through Ibex’s existing
scalar registry. The bridge also accepts `import "parquet"` without a plugin
path because the Python host links that backend directly. The implementation
supports:

- plain Python column dictionaries
- `pyarrow.Table` inputs
- pandas `DataFrame` inputs
- Python `int`, `float`, `bool`, and `string` scalar bindings
- Python `datetime.date` scalar bindings, mapped to Ibex `Date`
- Python `datetime.datetime` scalar bindings, mapped to Ibex `Timestamp`

On top of that bridge, Ibex provides an IPython extension, loadable with:

```python
%load_ext ibex_ipython
```

The extension exposes two magics:

- `%%ibex` evaluates an inline Ibex cell
- `%ibexfile` evaluates a `.ibex` file
- `%ibexreset` clears the hidden persistent Ibex notebook session

Both magics support the following options:

- `--bind ibex_name=python_var` to bind Python tables or Python scalar variables into the Ibex script
- `--as pyarrow|pandas` to choose the returned result type
- `--out var_name` to store the result in a chosen Python variable
- `--quiet` to suppress immediate display

The notebook magics are stateful by default: table-valued `let` bindings
persist across `%%ibex` / `%ibexfile` invocations in the same IPython kernel.
That makes expensive data loads practical:

```python
%%ibex --quiet
import "csv";
let train = csv::read("../../kaggle/data/train.csv", nulls = ["<empty>"]);

%%ibex --as pandas --out bucket_summary
train[select { rows = count() }, by seconds_in_bucket, order seconds_in_bucket];
```

Example:

```python
import pandas as pd
%load_ext ibex_ipython

quotes = pd.DataFrame({
    "symbol": ["AAPL", "AAPL", "MSFT"],
    "bid": [101.0, 101.2, 299.5],
    "ask": [101.1, 101.3, 300.0],
})
threshold = 0.09
```

```python
%%ibex --bind quotes=quotes --bind threshold=threshold --as pandas --out spread_summary
quotes[
    filter ask - bid > threshold,
    select { mean_spread = mean(ask - bid) },
    by symbol,
    order symbol
];
```

This tooling is intentionally layered on top of the language rather than baked
into the syntax. Ibex remains the table DSL; Python, pandas, pyarrow, and
matplotlib provide notebook ergonomics, plotting, and ecosystem integration.

---

## Appendix E: R and dplyr Integration (Non-Normative)

The `ibex` package exposes both direct source evaluation and a native lazy
dplyr backend. `ibex_tbl(x)` binds an in-memory R data frame, tibble, or
nanoarrow-compatible table into a persistent Ibex session. Supported dplyr
verbs append immutable R-side plan nodes; they do not execute or copy a preview.

```r
query <- ibex_tbl(trades) |>
  filter(price > 10) |>
  mutate(notional = price * size) |>
  group_by(symbol) |>
  summarise(total = sum(notional), .groups = "drop") |>
  arrange(desc(total))

show_query(query)
result <- collect(query)
```

`show_query()` renders the equivalent Ibex source with captured scalar values
shown as typed placeholders. Captures cross the existing scalar binding bridge
and are referenced with `^name`; values are never concatenated into generated
source. `compute()` materializes a query into a fresh binding in the same
session, while `collect()` executes once and returns a tibble through Arrow C
Data. A read-only native schema endpoint exposes ordered column names, types,
nullability, categoricals, time zones, ordering, time index, and row count
without evaluating a user-visible query.

The native backend covers schema-driven select, rename and relocate, grouped
mutate and aggregate filters, ungrouped rank filters, constant shifts in
mutate, grouping, supported reductions, arrange, head, ungrouped tail,
distinct, count, tally, and equality joins. Filtering joins also accept
equality-only `join_by()`. Default `left_join()` also accepts it and reports
dplyr's match warnings when `collect()` or `compute()` evaluates the join.
Mutating equality joins also accept it when
`relationship = "many-to-many"` is explicit and the keys have matching
primitive types. That form preserves encounter order and surviving left
grouping names. `ibex_read_parquet()` and `ibex_read_csv()` are constructors for
local files, whose rows then never pass through R; `ibex_read_parquet()` also takes
a folder or a pattern (section 12.1). `ibex_write_parquet()` and `ibex_write_csv()`
write the result of a query, also without its rows in R. Translation checks registered
R function identity so masked functions retain their local behavior.

Unsupported expressions are decided at the verb boundary. `fallback = "error"`
rejects them before executing the native prefix. `"warn"` collects that prefix
once, emits one warning naming the boundary, and replays the complete current
verb in local dplyr; `"collect"` does the same without a warning. The returned
local tibble never silently re-enters Ibex. Equality inner and left joins can
select the first or last right match in encounter order. Inner and left
`join_by()` also support numeric and temporal comparisons and one
directional `closest()` with optional equality terms. The R adapter uses
indexed as-of matching with `ties all` for eligible non-null Int64, Date,
and Timestamp keys. Other supported keys use a predicate join and rank
eligible matches to keep all ties at the best key. Unsupported relationships, match-selection options, and R vector
UDFs use local dplyr.

R `NA` maps to Ibex null, while IEEE `NaN` remains a present value at the
bridge. Native reductions with explicit missing-value removal handle both
forms. Empty sums return zero, empty means use NaN, and empty floating-point
extrema use the corresponding infinity. Integer extrema that may require
infinity and operations requiring factor empty groups (`.drop = FALSE`),
vector recycling, or computed grouping keys use local dplyr. The package
ships a versioned compatibility matrix with the full contract.
