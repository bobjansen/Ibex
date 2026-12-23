# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen
"""Which row order a Polars plan guarantees.

Joins, group-bys, distincts and unions without `maintain_order` leave their row
order unspecified, and Polars itself returns a different one from run to run.
This walks the optimized plan and reports what a result must still satisfy:

* ``None``: the order is fully specified; compare rows in order.
* ``()``: no order is specified.
* a tuple of column names: a later sort, or a join keeping one side's order,
  orders the rows by these, and only the order among rows that tie on all of
  them is unspecified.

Anything not understood here is ``None``, so a gap in the walk can only keep a
comparison strict.
"""

import re

import polars as pl

EXACT = None
ANY = ()


def row_order(frame, optimizations=None):
    flags = optimizations if optimizations is not None else pl.QueryOptFlags()
    try:
        visitor = frame._ldf.with_optimizations(flags._pyoptflags).visit()
        seen = {_UNORDERED_UNIONS: _unions_are_unordered(frame, flags)}
        return _walk(visitor, visitor.get_node(), seen)
    except BaseException as error:  # the visitor panics on nodes it cannot show
        if isinstance(error, (KeyboardInterrupt, SystemExit)):
            raise
        return EXACT


# The entry of `seen` that holds a fact about the plan and not a node's order.
_UNORDERED_UNIONS = "unordered unions"


def _unions_are_unordered(frame, flags):
    """Whether the plan says of all its unions that they keep no order. The
    visitor does not show a union's `maintain_order`, but the printed plan does,
    without telling which union is which: with both kinds, none is relaxed."""
    kinds = re.findall(r"^\s*UNION\[maintain_order: (\w+)\]", frame.explain(optimizations=flags), re.MULTILINE)
    return bool(kinds) and set(kinds) == {"false"}


def _walk(visitor, node_id, seen):
    if node_id not in seen:
        visitor.set_node(node_id)
        node = visitor.view_current_node()
        schema = list(visitor.get_schema())
        seen[node_id] = _node_order(visitor, node_id, node, schema, seen)
    return seen[node_id]


def _node_order(visitor, node_id, node, schema, seen):
    kind = type(node).__name__
    if kind == "Join":
        left = _walk(visitor, node.input_left, seen)
        how, maintain_order = node.options[0], node.options[5]
        if isinstance(how, tuple) and how[0] == "AsOf":
            return _surviving(left, schema)  # one output row per left row, in order
        right = _walk(visitor, node.input_right, seen)
        if maintain_order == "none":
            return ANY
        if maintain_order in ("left_right", "right_left"):
            return EXACT if left is EXACT and right is EXACT else ANY
        if (left if maintain_order == "left" else right) is not EXACT:
            return ANY
        # Only that side's rows keep their order: its output columns must come
        # in the same sequence. A right column the left also names is skipped,
        # since the output under that name is the left's.
        visitor.set_node(node.input_left)
        names = list(visitor.get_schema())
        if maintain_order == "right":
            visitor.set_node(node.input_right)
            names = [name for name in visitor.get_schema() if name not in names]
        return tuple(name for name in names if name in schema) or EXACT
    if kind == "GroupBy":
        order = _walk(visitor, node.input, seen)
        if node.options.dynamic is not None or node.options.rolling is not None:
            return EXACT
        return EXACT if node.maintain_order and order is EXACT else ANY
    if kind == "Distinct":
        order = _walk(visitor, node.input, seen)
        return EXACT if node.options[2] and order is EXACT else ANY
    if kind == "Union":
        orders = [_walk(visitor, child, seen) for child in node.inputs]
        if seen[_UNORDERED_UNIONS]:
            return ANY
        return EXACT if all(order is EXACT for order in orders) else ANY
    if kind == "Sort":
        order = _walk(visitor, node.input, seen)
        visitor.set_node(node.input)
        keys = []
        for named in node.by_column:
            value = visitor.view_expression(named.node)
            if type(value).__name__ != "Column":
                return EXACT
            keys.append(value.name)
        stable = node.sort_options[0]
        if stable:
            if order is EXACT:
                return EXACT
            keys += [name for name in order if name not in keys]
        return _surviving(tuple(keys), schema)
    if kind in ("Filter", "Slice", "Cache", "MapFunction", "SimpleProjection"):
        return _surviving(_walk(visitor, node.input, seen), schema)
    if kind in ("Select", "HStack"):
        order = _walk(visitor, node.input, seen)
        visitor.set_node(node.input)
        fields = node.expr if kind == "Select" else node.exprs
        values = {named.output_name: visitor.view_expression(named.node) for named in fields}
        if any(type(value).__name__ in ("Sort", "SortBy") for value in values.values()):
            return EXACT  # the expression itself orders its values
        if any(getattr(value, "function_data", ())[:2] == ("unique", False) for value in values.values()):
            return ANY
        if not order:
            return order
        kept = {name for name, value in values.items()
                if type(value).__name__ == "Column" and value.name == name}
        if kind == "HStack":
            kept |= set(order) - set(values)
        return order if set(order) <= kept else EXACT
    return EXACT


def _surviving(order, schema):
    """A sort's order can only be checked while its key columns are output."""
    if not order:
        return order
    return order if set(order) <= set(schema) else EXACT
