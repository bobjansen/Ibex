# SPDX-License-Identifier: AGPL-3.0-only
# Copyright (C) 2026 Bob Jansen
"""Lower directional Polars as-of joins to the native TimeFrame operator."""

import polars as pl
import pyarrow as pa
import pyarrow.compute as pc

import ibex
from ibex._expr import Expr
from ._temporal import NANOS_PER_UNIT, is_temporal


def _check_order(frame, key, by, checked, *, skip_null_keys=False):
    # as_timeframe sorts its input. Establish the Polars precondition first
    # so that this sort cannot silently change the meaning of an invalid join.
    steps = list(frame._steps)
    needed = {key, *by}
    while steps:
        op, args = steps[-1]
        preserves_order = (op in ("filter", "slice", "cache")
                           or (op == "select" and all(expr._op == "col" for expr in args))
                           or (op == "hstack" and all(expr._name not in needed and not expr._aggregate
                                                     for expr in args)))
        if not preserves_order:
            break
        steps.pop()
    if steps and steps[-1][0] == "sort":
        names, descending, nulls_last = steps[-1][1]
        if key in names:
            pos = names.index(key)
            if set(names[:pos]) <= set(by) and not descending[pos] and (skip_null_keys or by or not nulls_last[pos]):
                return
    if frame._source[0] != "table":
        raise NotImplementedError("as-of join requires an ordered scan or an explicit ascending sort")
    data = frame._source[1]
    if steps:
        # Filters pushed into any batch only remove rows. Checking the
        # unfiltered keys proves order for every surviving subsequence.
        if steps[-1][0] != "union" or any(op != "filter" for op, _ in steps[:-1]):
            raise NotImplementedError("as-of join requires an ordered scan or an explicit ascending sort")
        branches = steps[-1][1]
        if any(branch._source[0] != "table" or any(op != "filter" for op, _ in branch._steps)
               for branch in branches):
            raise NotImplementedError("as-of join requires ordered union inputs")
        # Validate across batch boundaries, including ties and empty batches.
        tables = [data, *(branch._source[1] for branch in branches)]
        data = pa.concat_tables([table.select([*by, key]) for table in tables])
    times = pl.from_arrow(data[key], rechunk=False)
    if skip_null_keys or not checked:
        times = times.drop_nulls()
    if times.is_sorted():
        return
    if by:
        # A stable sort by group alone preserves the original within-group
        # order. Sorting by time as well must give the same row positions.
        data = data.select([*by, key]).drop_null()
        keys = [(name, "ascending") for name in by]
        if pc.sort_indices(data, sort_keys=keys).equals(pc.sort_indices(data, sort_keys=[*keys, (key, "ascending")])):
            return
    elif checked and not frame._steps:
        raise pl.exceptions.InvalidOperationError(
            "argument in operation 'asof_join' is not sorted, please sort the 'expr/series/column' first")
    raise NotImplementedError("as-of join requires ascending keys within each group")


def directional_asof(adapter, node, schema, integer_types):
    how, nulls_equal, slice_, suffix, coalesce, order = node.options
    _, strategy, tolerance, tolerance_str, left_by, right_by, exact, checked = how
    if strategy not in ("backward", "forward") or nulls_equal or order != "none":
        raise NotImplementedError(f"unsupported as-of join options {how}")
    left_by, right_by = tuple(left_by or ()), tuple(right_by or ())
    if len(left_by) != len(right_by) or len(left_by) > 1:
        raise NotImplementedError("as-of joins support one optional grouping key")

    def side(node_id, on, by):
        frame = adapter.frame(node_id)
        adapter.visitor.set_node(node_id)
        columns = dict(adapter.visitor.get_schema())
        if len(on) != 1:
            raise NotImplementedError("as-of joins require one time key")
        expr = adapter.expression(on[0].node)
        if expr._op != "col" or expr._name != on[0].output_name or expr._name in by:
            raise NotImplementedError("as-of joins require a plain time key")
        if by and columns[by[0]] not in (*integer_types, pl.String):
            raise NotImplementedError("as-of grouping requires a string or integer column")
        return frame, expr._name, columns

    left, left_on, left_columns = side(node.input_left, node.left_on, left_by)
    right, right_on, right_columns = side(node.input_right, node.right_on, right_by)
    key_type = left_columns[left_on]
    if key_type != right_columns[right_on] or (key_type not in (*integer_types, pl.Date) and not is_temporal(key_type)):
        raise NotImplementedError("as-of time keys require matching integer or temporal types")
    if left_by and left_columns[left_by[0]] != right_columns[right_by[0]]:
        raise NotImplementedError("as-of grouping keys require matching types")
    _check_order(left, left_on, left_by, checked)
    _check_order(right, right_on, right_by, checked, skip_null_keys=True)
    if tolerance is not None:
        if type(tolerance) is not int:
            raise NotImplementedError("as-of tolerance requires integral ticks")
        tolerance = abs(tolerance) * NANOS_PER_UNIT.get(getattr(key_type, "time_unit", None), 1)
    elif tolerance_str is not None:
        raise NotImplementedError("as-of tolerance was not normalized to ticks")

    occupied = set(left_columns) | set(right_columns) | set(schema)

    def fresh(name):
        name = "_ibex_asof_" + name
        while name in occupied:
            name += "_"
        occupied.add(name)
        return name

    def search_ticks(name):
        column = ibex.col(name)
        ticks = Expr("date_days", (column,)) if key_type == pl.Date else column
        # Reflect the entire signed range. -1 - t reverses time, preserves
        # distances, and is representable even when t is INT64_MIN.
        return ibex.lit(-1) - ticks if strategy == "forward" else ticks

    row, left_index, right_index = fresh("row"), fresh("left_time"), fresh("right_time")
    renamed = {name: fresh(f"r{i}") for i, name in enumerate(right_columns)}
    right = right.filter(~Expr("is_null", (ibex.col(right_on),)))
    if strategy == "forward":
        # Native backward matching takes the last duplicate. Reverse arrival
        # order before the stable TimeFrame sort so it takes the first quote.
        arrival = fresh("arrival")
        right = right._append("hstack", (Expr("window_row_number", (0,)).alias(arrival),)).sort(arrival, descending=True)
    right = right.select([
        *(ibex.col(name).alias(alias) for name, alias in renamed.items()), search_ticks(right_on).alias(right_index)])
    time = search_ticks(left_on)
    search = Expr("fill_null", (time, ibex.lit(0)))
    minimum = -(2**63)
    if not exact:
        # The native lookup is inclusive. At the minimum tick there can be
        # no predecessor, so mask that row after the lookup.
        search = Expr("pmax", (search, ibex.lit(minimum + 1))) - 1
    left = left._append("hstack", (Expr("window_row_number", (0,)).alias(row),))
    left = left._append("hstack", (search.alias(left_index),))
    frame = left._append("backward_asof", (right, (left_index, *left_by), (right_index, *(renamed[k] for k in right_by))))
    matched = ~Expr("is_null", (time,))
    if not exact:
        matched = matched & (time != minimum)
    if tolerance is not None and tolerance < 2**64 - 1:
        # Every pair of signed ticks is within UINT64_MAX. Below that, clamp
        # the bound and split wide tolerances into representable subtractions.
        lower = Expr("pmax", (time, ibex.lit(minimum + tolerance)))
        if tolerance >= 2**63:
            lower = lower - (2**63 - 1)
            tolerance -= 2**63 - 1
        lower = lower - tolerance
        matched = matched & (search_ticks(renamed[right_on]) >= lower)
    fields = {name: ibex.col(name) for name in left_columns}
    for name in right_columns:
        if name in right_by or (name == right_on == left_on and coalesce):
            continue
        out = name + suffix if name in left_columns else name
        fields[out] = Expr("case", (matched, ibex.col(renamed[name]), Expr("null", ()))).alias(out)
    frame = frame.sort(row).select([fields[name] for name in schema])
    return frame.slice(*slice_) if slice_ is not None else frame
