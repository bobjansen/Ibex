# SPDX-License-Identifier: AGPL-3.0-only
# Copyright (C) 2026 Bob Jansen
"""Pinned adapter for Polars 2.2.0's private logical-plan visitor.

Visitor node/expression IDs drive translation. Original plan metadata supplies
join validation flags omitted by the visitor. Unknown nodes/options fail before
native input binding or execution.
"""

import functools
import json
import math
import operator
import os
import re
import string
import warnings
from collections import Counter
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import numpy as np
import polars as pl
import pyarrow as pa

import ibex
from ibex._expr import Expr
from ibex._lower import _WIDENED_NUMERIC_TYPES, lower, refuse_per_group_udf, whole_column_udf
from . import _categories
from ._asof import directional_asof
from ._temporal import NANOS_PER_DAY, NANOS_PER_UNIT, TIME_PARTS, TEMPORAL_TYPES, is_temporal, literal_ticks, prepare_column
from ._udf import udf_from_plugin


VISITOR_VERSION = (16, 2)
POLARS_VERSION = "2.2.0"

# These logical integer types all fit native Int64 storage. UInt64 needs a wider representation.
_INTEGER_LAYOUTS = {
    pl.Int8: (8, True), pl.Int16: (16, True), pl.Int32: (32, True),
    pl.Int64: (64, True), pl.UInt8: (8, False), pl.UInt16: (16, False), pl.UInt32: (32, False),
}
_JOIN_NODE = re.compile(r'\{"Join"\s*:\s*\{')
_JOIN_VALIDATION = re.compile(r'"validation"\s*:\s*"(ManyToMany|ManyToOne|OneToMany|OneToOne)"')
def _streaming_plan(frame):
    return frame._ldf.to_dot_streaming_phys(False)


@functools.cache
def _validation_shows_in_streaming_plan():
    """Whether this Polars plans a validated join as the in-memory fallback.

    The streaming engine runs only joins with the default cardinality check;
    any other validation is planned as an `in-memory-join`. That is visible in
    the plan graph without serializing any resident data. Confirm it on small
    frames, so a Polars that changes it falls back to reading the plan.
    """
    try:
        left = pl.LazyFrame({"k": [1, 2], "x": [1, 2]})
        right = pl.LazyFrame({"k": [1, 2], "y": [1, 2]})
        if "in-memory-join" in _streaming_plan(left.join(right, on="k")):
            return False
        return all("in-memory-join" in _streaming_plan(left.join(right, on="k", validate=validation))
                   for validation in ("1:1", "m:1", "1:m"))
    except Exception:
        return False


def _joins_may_be_validated(frame):
    """False only when no join in the plan can carry a cardinality check."""
    if not _validation_shows_in_streaming_plan():
        return True
    try:
        return "in-memory-join" in _streaming_plan(frame)
    except Exception:
        return True


_SUPPORTED_INPUT_TYPES = (*_INTEGER_LAYOUTS, *TEMPORAL_TYPES, pl.Float32, pl.Float64, pl.Boolean, pl.String, pl.Date, pl.Categorical, pl.Decimal)


def _select_columns(frame, names):
    """`frame` projected to `names`, keeping its height when there are none.

    Projection pushdown leaves no column at all under a bare row count, as in
    scan_parquet(...).filter(...).select(pl.len()). A native table needs a
    column to have rows, so the height is kept in a constant placeholder, as
    resident scans keep it in _ibex_height (the engine drops it from a result
    with no columns).
    """
    names = list(names)
    if names:
        return frame.select(names)
    return frame._append("select", (ibex.lit(0).alias("_ibex_height"),))


# Maximum number of elements in a literal is_in haystack.
_MAX_MEMBERSHIP_VALUES = 65536

# Top-level Parquet column types Ibex's reader cannot open a file with, even
# when the query reads none of those columns.
_UNREADABLE_PARQUET_TYPES = tuple(
    dtype for dtype in (pl.Struct, pl.List, pl.Array, pl.Null, pl.Duration, pl.Int128,
                        getattr(pl, "UInt128", None), getattr(pl, "Float16", None))
    if dtype is not None)


# Cache the ordered schema, first unreadable column and INT96 fields by file version.
# A stat validates the cached footer without rereading it on each plan.
_PARQUET_COLUMN_CHECKS: dict = {}


def _file_signature(path):
    try:
        status = os.stat(path)
    except OSError:
        return None
    return status.st_size, status.st_mtime_ns, status.st_ino


def _check_parquet_file_columns(path, timestamp_names):
    """Refuse a file whose schema (from its footer) has a column Ibex cannot read."""
    signature = _file_signature(path)
    if signature is None:
        return  # the native reader reports a missing file
    key = (path, signature)
    if key not in _PARQUET_COLUMN_CHECKS:
        try:
            schema = pl.read_parquet_schema(path)
        except Exception:  # noqa: BLE001 - the native reader reports unreadable files
            return
        unreadable = next(((name, dtype) for name, dtype in schema.items()
                           if dtype.base_type() in _UNREADABLE_PARQUET_TYPES), None)
        int96 = set()
        if unreadable is None and any(dtype.base_type() in (pl.Categorical, pl.Datetime)
                                      for dtype in schema.values()):
            import pyarrow.parquet as pq
            metadata = pq.read_metadata(path)
            physical = metadata.schema
            for column, (name, dtype) in enumerate(schema.items()):
                if dtype.base_type() == pl.Datetime and physical.column(column).physical_type == "INT96":
                    int96.add(name)
                # The native categorical decoder requires a dictionary page even
                # when Arrow schema metadata labels a plain string column categorical.
                if dtype.base_type() == pl.Categorical and any(
                    not metadata.row_group(group).column(column).has_dictionary_page
                    for group in range(metadata.num_row_groups)
                ):
                    raise NotImplementedError(f"plain-encoded Parquet categorical column {name}")
        if len(_PARQUET_COLUMN_CHECKS) >= 1024:
            _PARQUET_COLUMN_CHECKS.clear()
        _PARQUET_COLUMN_CHECKS[key] = tuple(schema.items()), unreadable, int96
    fields, unreadable, int96 = _PARQUET_COLUMN_CHECKS[key]
    if unreadable is not None:
        name, dtype = unreadable
        raise NotImplementedError(
            f"Parquet files with a {dtype.base_type()} column ({name}) are not supported yet")
    if int96.intersection(timestamp_names):
        raise NotImplementedError("legacy INT96 Parquet timestamps are unsupported")
    return fields


def _encrypted_parquet_footer(path):
    """Whether `path` ends in the encrypted-footer magic, PARE (plain is PAR1)."""
    try:
        with open(path, "rb") as file:
            file.seek(-4, 2)
            return file.read(4) == b"PARE"
    except OSError:
        return False  # the native reader reports a missing or short file


def _integer_bounds(dtype):
    bits, signed = _INTEGER_LAYOUTS[dtype]
    return (-(2**(bits - 1)) if signed else 0, 2**(bits - int(signed)) - 1)


def _null_literal(dtype):
    if dtype == pl.Null:
        return Expr("null", ())
    if dtype.base_type() == pl.Decimal:
        return Expr("decimal_literal", (None, dtype.precision, dtype.scale))
    if dtype in _INTEGER_LAYOUTS:
        placeholder = 0
    elif dtype in (pl.Float32, pl.Float64):
        placeholder = 0.0
    elif is_temporal(dtype):
        placeholder = 0
    elif dtype == pl.Boolean:
        placeholder = False
    elif dtype == pl.String:
        placeholder = ""
    elif dtype == pl.Date:
        placeholder = date(1970, 1, 1)
    else:
        raise NotImplementedError(f"unsupported null literal type {dtype}")
    return Expr("typed_null", (ibex.lit(placeholder),))


def _wrap_integer(expr, dtype):
    bits, signed = _INTEGER_LAYOUTS[dtype]
    return expr if bits == 64 else Expr("wrap_integer", (expr, bits, signed))


def _like_literal(pattern):
    """The literal text of a LIKE pattern that is X, X%, %X or %X% with no
    other wildcard, or None. Backslash escapes as the adapter emits them."""
    tokens, index = [], 0
    while index < len(pattern):
        char = pattern[index]
        if char == "\\" and index + 1 < len(pattern):
            tokens.append((pattern[index + 1], False))
            index += 2
            continue
        tokens.append((char, char in "%_"))
        index += 1
    if tokens and tokens[0] == ("%", True):
        tokens = tokens[1:]
    if tokens and tokens[-1] == ("%", True):
        tokens = tokens[:-1]
    if any(wildcard for _, wildcard in tokens):
        return None
    return "".join(char for char, _ in tokens)


class _NoPrefixRewrite(Exception):
    pass


def check_version():
    if pl.__version__ != POLARS_VERSION:
        raise NotImplementedError(f"IbexEngine supports Polars {POLARS_VERSION}; found {pl.__version__}")


def _at_most_one_row(frame):
    """Conservative bound: never expand a general inequality join to N*M."""
    one = frame._source[0] == "table" and frame._source[1].num_rows <= 1
    for operation, args in frame._steps:
        if operation == "select" and all(expr._aggregate and not expr._row_reference for expr in args):
            one = True  # global reductions produce one row, including empty input
        elif operation == "join":
            other, _, _, how, *_ = args
            one = one and (how in ("semi", "anti") or
                           (how != "full" and _at_most_one_row(other)))
        elif operation == "slice" and args[1] is not None and 0 <= args[1] <= 1:
            one = True
        elif operation not in ("select", "filter", "update", "hstack", "aggregate", "slice",
                                "python_slice", "sort", "unique", "cache"):
            return False
    return one


@functools.cache
def _flag_reader():
    # The pinned Rust flag type has a fixed set of Boolean attributes.
    # Discover them once, including flags absent from the public properties.
    flags = pl.QueryOptFlags()._pyoptflags
    names = [name for name in dir(flags)
             if not name.startswith("_") and type(getattr(flags, name)) is bool]
    return operator.attrgetter(*names)


def flag_key(flags):
    raw = flags._pyoptflags
    for name in ("eager", "gpu", "streaming", "query_monitoring"):
        if getattr(raw, name):
            raise NotImplementedError(f"IbexEngine does not support the {name} optimization mode")
    return _flag_reader()(raw)


def check_visitable_sources(lf):
    """Refuse sources Polars' plan visitor cannot show.

    Polars 2.2.0's visitor blocks forever, holding the GIL, on a source it
    resolves lazily through Python: a PythonDataset scan (scan_delta,
    scan_iceberg) or a RESOLVER node (scan_lance). The resolution runs on
    another thread, which then waits for the GIL. The unoptimized plan names
    such a source without resolving it.
    """
    plan = lf.explain(optimized=False)
    if "PythonDataset SCAN" in plan or "RESOLVER[" in plan:
        raise NotImplementedError(
            "Delta, Iceberg and Lance scans are not supported: Polars' plan visitor blocks on them")


class Adapter:
    def __init__(self, lf, optimizations, *, allow_re2_casefold=False):
        check_version()
        check_visitable_sources(lf)
        self.visitor = lf._ldf.with_optimizations(optimizations._pyoptflags).visit()
        if self.visitor.version() != VISITOR_VERSION:
            raise NotImplementedError(f"unsupported Polars visitor version {self.visitor.version()}")
        self.allow_re2_casefold = allow_re2_casefold
        self.original_frame = lf
        self.checked_join_validation = False
        self.categories = []
        # (row-number column, left frame): see _passthrough_join.
        self.left_rows = None
        self.root = None
        self.nodes = {}
        self.expressions = {}
        self.has_windows = False
        self.has_fills = False
        self.frame_length_columns = {}
        self.sort_pruning_predicates = set()
        self.scan_files = {}

    def _rolling_operand(self, node, dtype):
        child = self.expression(node)
        if dtype == pl.Boolean:
            return Expr("cast", (child, pa.int64()))
        return child

    def _rolling_rank(self, dtype, child, parameters):
        method, seed = parameters
        methods = ("average", "min", "max", "dense", "random")
        if method not in methods:
            raise NotImplementedError(f"unsupported rolling rank method {method}")
        if dtype not in (*_INTEGER_LAYOUTS, pl.Float32, pl.Float64, pl.Boolean, pl.Date) and not is_temporal(dtype):
            raise NotImplementedError(f"unsupported rolling rank input {dtype}")
        if child._aggregate or not child._row_reference:
            raise NotImplementedError("rolling rank requires a row expression")
        op = "polars_rolling_avg_rank" if method == "average" else "polars_rolling_rank"
        seed_words = (seed >> 32, seed & 0xffffffff) if method == "random" and seed is not None else ()
        return op, (methods.index(method), *seed_words)

    def _rolling_by_function(self, value):
        operation, duration, minimum, closed, parameters = value.function_data
        months, weeks, days, nanos, integer, negative = duration
        name = str(operation).removeprefix("RollingFunctionBy.").lower()
        if name not in ("sumby", "meanby", "rankby") or (parameters and name != "rankby") or negative or months:
            raise NotImplementedError("unsupported indexed rolling operation or calendar interval")
        dtype, index_type = (self.visitor.get_dtype(child) for child in value.input)
        if name != "rankby" and dtype not in (*_INTEGER_LAYOUTS, pl.Float32, pl.Float64, pl.Boolean):
            raise NotImplementedError(f"unsupported rolling value type {dtype}")
        if index_type.base_type() == pl.Datetime and not integer:
            if (days or weeks) and index_type.time_zone not in (None, "UTC"):
                raise NotImplementedError("calendar intervals on zoned timestamps require calendar arithmetic")
            nanos += (7 * weeks + days) * 86_400_000_000_000
            if nanos % NANOS_PER_UNIT[index_type.time_unit]:
                raise NotImplementedError("window duration must be representable in the index unit")
        elif index_type == pl.Date and not integer:
            day_ticks, remainder = divmod(nanos, 86_400_000_000_000)
            if remainder:
                raise NotImplementedError("Date rolling intervals must be whole days")
            nanos = 7 * weeks + days + day_ticks
        elif not (integer and index_type in (pl.Int32, pl.Int64, pl.UInt32)):
            raise NotImplementedError(f"unsupported rolling index {index_type} for this interval")
        if not 0 < nanos <= 2**63 - 1:
            raise NotImplementedError("rolling interval must fit positive Int64 ticks")
        args = (self._rolling_operand(value.input[0], dtype), self.expression(value.input[1]))
        if any(child._aggregate or not child._row_reference for child in args):
            raise NotImplementedError("indexed rolling requires row expressions")
        closed_bits = {"none": 0, "left": 1, "right": 2, "both": 3}[closed]
        if name == "rankby":
            if closed not in ("right", "both"):
                raise pl.exceptions.InvalidOperationError(
                    "`rolling_rank_by` window needs to be closed on the right side "
                    "(i.e., `closed` must be `right` or `both`)")
            op, method = self._rolling_rank(dtype, args[0], parameters)
            return Expr(op + "_by", (*args, nanos, minimum, closed_bits, *method))
        op = "polars_rolling_sum_by" if name == "sumby" else "polars_rolling_mean_by"
        return Expr(op, (*args, nanos, minimum, closed_bits, int(dtype == pl.Float32)))

    def _rolling_function(self, value):
        if str(value.function_data[0]).startswith("RollingFunctionBy."):
            return self._rolling_by_function(value)
        if len(value.function_data) != 6 or len(value.input) != 1:
            raise NotImplementedError("unsupported rolling options")
        operation, size, minimum, weights, center, parameters = value.function_data
        name = str(operation).removeprefix("RollingFunction.").lower()
        if weights is not None or (parameters and name != "rank") or not 0 <= minimum <= size or size > 2**63 - 1:
            raise NotImplementedError("unsupported rolling options")
        dtype = self.visitor.get_dtype(value.input[0])
        if name == "rank":
            child = self._rolling_operand(value.input[0], dtype)
            op, method = self._rolling_rank(dtype, child, parameters)
            return Expr(op, (child, size, minimum, int(center), *method))
        if dtype not in (*_INTEGER_LAYOUTS, pl.Float32, pl.Float64) and not (
                dtype == pl.Boolean and name in ("sum", "mean")):
            raise NotImplementedError(f"unsupported rolling {name} input {dtype}")
        child = self._rolling_operand(value.input[0], dtype)
        if name in ("sum", "mean"):
            if child._aggregate or not child._row_reference:
                raise NotImplementedError("rolling sums and means require a row expression")
            return Expr("polars_rolling_" + name, (child, size, minimum, int(center), int(dtype == pl.Float32)))
        if child._op != "col":
            raise NotImplementedError("rolling extrema require a column")
        if name not in ("min", "max") or center or not minimum:
            raise NotImplementedError("unsupported rolling operation or frame")
        return Expr("window_rolling", (child, "rolling_" + name, size, minimum))

    @staticmethod
    def _encoded_order(order):
        data = getattr(order, "function_data", ())
        if data[:1] != ("row_encode_ordered",):
            return None
        _, descending, nulls_last, output, encode_nulls, propagate_nulls = data
        if (output != "always_binary_offset" or encode_nulls is not None or propagate_nulls
                or not len(descending) == len(nulls_last) == len(order.input)):
            raise NotImplementedError("unsupported row encoding for sort keys")
        return order.input, descending, nulls_last

    def _sort_keys(self, nodes, descending, nulls_last):
        # SortBy may broadcast one option across all keys.
        if len(descending) == 1:
            descending = descending * len(nodes)
        if len(nulls_last) == 1:
            nulls_last = nulls_last * len(nodes)
        ordering = []
        for node, reverse, last in zip(nodes, descending, nulls_last, strict=True):
            key = self.expression(node)
            if not key._row_reference or key._aggregate:
                raise NotImplementedError("ordering requires row-sized sort keys")
            ordering.append((key, reverse, last))
        return ordering

    def _ordered_edge(self, edge, payload, nodes, descending, nulls_last, *, predicate=None, skip_nulls=False):
        child = self.expression(payload)
        if not child._row_reference or child._aggregate:
            raise NotImplementedError("ordered first/last requires row values")
        ordering = self._sort_keys(nodes, descending, nulls_last)
        if skip_nulls:
            key = ordering[0][0]
            # Explicit min_by/max_by ignores null keys and prefers numbers to
            # NaN in both directions. An all-null key has no winning payload.
            child = Expr("case", (Expr("is_null", (key,)), Expr("null", ()), child))
            if self.visitor.get_dtype(nodes[0]) in (pl.Float32, pl.Float64):
                ordering.insert(0, (Expr("is_nan", (key,)), False, True))
        if predicate is not None:
            keep = self.expression(predicate)
            if not keep._row_reference or keep._aggregate:
                raise NotImplementedError("filtered ordered reduction requires a row predicate")
            # Move matching rows to the requested end; an empty selection
            # yields null while its group still appears in the output.
            ordering.insert(0, (keep, edge == "first", edge == "first"))
            child = Expr("case", (keep, child, Expr("null", ())))
        self.has_windows = True
        return Expr("ordered_edge", (Expr(edge, (child,)), tuple(ordering)))

    def _window_row_number(self, call):
        # Match only the two frame-sized ranges. Other endpoints or steps
        # can change the output length and Polars' window shape checks.
        view = self.visitor.view_expression
        begin, end = map(view, call.input)
        if (call.function_data[1:] != (1, pl.Int64) or type(begin).__name__ != "Literal"
                or begin.dtype != pl.Int64 or begin.value not in (0, 1)):
            raise NotImplementedError("unsupported window integer range")
        if type(end).__name__ == "Cast" and end.dtype == pl.Int64:
            end = view(end.expr)
        if begin.value == 1 and type(end).__name__ == "BinaryExpr" and str(end.op) == "Operator.Plus":
            offset = view(end.right)
            if type(offset).__name__ == "Literal" and offset.value == 1:
                end = view(end.left)
            else:
                raise NotImplementedError("unsupported window range offset")
        elif begin.value == 1:
            raise NotImplementedError("unsupported window range endpoint")
        if type(end).__name__ != "Len":
            raise NotImplementedError("window range must span its partition")
        return Expr("window_row_number", (begin.value,))

    def _scalar_operand(self, node):
        operand = self.visitor.view_expression(node)
        kind = type(operand).__name__
        if kind == "Literal":
            # A series literal can have any length, including one.
            return operand.value is None or isinstance(operand.value, (bool, int, float, str, Decimal))
        if kind == "Function" and operand.function_data[0] == "quantile" and len(operand.input) == 2:
            fraction = self.visitor.view_expression(operand.input[1])
            return type(fraction).__name__ == "Literal" and type(fraction.value) in (float, int)
        return kind == "Len" or (kind == "Agg" and operand.name in (
            "sum", "min", "max", "mean", "median", "std", "count", "n_unique",
            "first", "last", "first_non_null", "last_non_null",
        ))

    def _drop_nans_reduction(self, operation, options, node):
        child = self.expression(node)
        if child._aggregate or not child._row_reference:
            raise NotImplementedError("drop_nans reductions require row values")
        missing = Expr("is_null", (child,))
        # A null slot can carry NaN in its value buffer. Keep it regardless
        # of the payload: it counts for len and can be the first/last value.
        keep = Expr("case", (missing, ibex.lit(True), ~Expr("is_nan", (child,))))
        clean = Expr("null_if_nan", (child,))
        if operation == "count":
            self.has_windows = True
            return Expr("drop_nans_len", (child, clean)) if options else Expr("count", (clean,))
        if operation == "n_unique":
            return Expr("filtered_n_unique", (child, keep))
        if operation in ("first", "last") and not options:
            self.has_windows = True
            return Expr("ordered_edge", (Expr(operation, (clean,)), ((keep, operation == "first", False),)))
        if operation in ("sum", "mean") and self.visitor.get_dtype(node) == pl.Float32:
            raise NotImplementedError("Float32 drop_nans arithmetic requires Float32 accumulation")
        if operation == "sum":
            return Expr("nullable_sum" if options else "sum", (clean,))
        if operation in ("min", "max", "mean") and not options:
            return Expr(operation, (clean,))
        raise NotImplementedError(f"unsupported drop_nans reduction {operation}")

    def _view_expression(self, node):
        try:
            return self.visitor.view_expression(node)
        except (ValueError, OverflowError) as error:
            # The visitor converts literals to Python objects, and a datetime
            # outside Python's years 1..9999 cannot be one: Polars' simplified
            # dt.year() < 2020 is is_between(<year -262143>, 2020-01-01).
            raise NotImplementedError(
                f"a literal Polars cannot show to other engines ({error})") from None

    def expression(self, node):
        # Dtypes and proofs of frame-sized lengths belong to the current input
        # node: a filter can change the height without changing the schema.
        key = (node, self.visitor.get_node(), tuple(self.visitor.get_schema().items()))
        if key in self.expressions:
            return self.expressions[key]
        value = self._view_expression(node)
        kind = type(value).__name__
        if kind == "Column":
            expr = ibex.col(value.name)
        elif kind == "Literal":
            if value.value is None:
                expr = _null_literal(value.dtype)
                self.expressions[key] = expr
                return expr
            if value.dtype.base_type() == pl.Decimal and isinstance(value.value, Decimal):
                expr = Expr("decimal_literal", (format(value.value, "f"), value.dtype.precision, value.dtype.scale))
                self.expressions[key] = expr
                return expr
            if is_temporal(value.dtype):
                expr = ibex.lit(literal_ticks(value.value, value.dtype))
                self.expressions[key] = expr
                return expr
            if value.dtype not in (*_INTEGER_LAYOUTS, pl.Float32, pl.Float64, pl.Boolean, pl.String, pl.Date):
                raise NotImplementedError(f"unsupported literal type {value.dtype}")
            expr = ibex.lit(value.value)
        elif kind == "BinaryExpr":
            operators = {"Plus": "+", "Minus": "-", "Multiply": "*", "TrueDivide": "/", "Divide": "/",
                         "EqValidity": "==", "NotEqValidity": "!=", "Eq": "==", "NotEq": "!=", "Lt": "<", "LtEq": "<=", "Gt": ">", "GtEq": ">=",
                         "And": "&&", "LogicalAnd": "&&", "Or": "||", "LogicalOr": "||"}
            name = str(value.op).split(".")[-1]
            if name in ("FloorDivide", "Modulus"):
                expr = self._floor_division(node, value, name == "FloorDivide")
                self.expressions[key] = expr
                return expr
            if name not in operators:
                raise NotImplementedError(f"unsupported binary operator {value.op}")
            operator = operators[name]
            left_type, right_type = self.visitor.get_dtype(value.left), self.visitor.get_dtype(value.right)
            if operator in ("&&", "||") and not left_type == right_type == pl.Boolean:
                raise NotImplementedError("bitwise operators on non-Boolean inputs are not supported yet")
            if is_temporal(left_type) or is_temporal(right_type):
                clock_difference = left_type == right_type == pl.Time and operator == "-"
                if operator not in ("==", "!=", "<", "<=", ">", ">=") and not clock_difference:
                    expr = self._temporal_arithmetic(node, value, operator, left_type, right_type)
                    self.expressions[key] = expr
                    return expr
                if left_type.base_type() != right_type.base_type():
                    raise NotImplementedError("comparison between these temporal types is unsupported")
                if left_type.base_type() == pl.Datetime and (left_type.time_zone is None) != (right_type.time_zone is None):
                    raise NotImplementedError("comparison between naive and zoned timestamps is unsupported")
            if operator in ("==", "!=", "<", "<=", ">", ">="):
                operator = "polars_" + operator
            if left_type == right_type and left_type.base_type() in (pl.Datetime, pl.Duration):
                left, right = self._temporal_comparison_operands(value.left, value.right, left_type)
            else:
                left, right = self.expression(value.left), self.expression(value.right)
            expr = Expr(operator, (left, right))
            if name in ("EqValidity", "NotEqValidity"):
                left_null = Expr("is_null", (left,))
                right_null = Expr("is_null", (right,))
                both_missing = right_null if name == "EqValidity" else ~right_null
                expr = Expr("case", (left_null, both_missing,
                                     Expr("case", (right_null, ibex.lit(name == "NotEqValidity"), expr))))
        elif kind == "Window":
            if getattr(value.options, "kind", None) not in ("groups_to_rows", "join"):
                raise NotImplementedError("unsupported window mapping")
            keys = [self.expression(key) for key in value.partition_by]
            if not keys or any(key._aggregate for key in keys):
                raise NotImplementedError("window partitions require row expressions")
            ordering = None
            nodes = ()
            if value.order_by is not None:
                order = self.visitor.view_expression(value.order_by)
                nodes = [value.order_by]
                directions = [(value.order_by_descending, value.order_by_nulls_last)]
                # Polars row-encodes multiple order keys into one binary key,
                # with the sort options moved per key into the encoding.
                encoded = self._encoded_order(order)
                if encoded:
                    if value.order_by_descending or value.order_by_nulls_last:
                        raise NotImplementedError("unsupported row-encoded window options")
                    nodes, descending, nulls_last = encoded
                    directions = zip(descending, nulls_last)
                ordering = []
                for child, (descending, nulls_last) in zip(nodes, directions):
                    if type(self.visitor.view_expression(child)).__name__ == "Len":
                        continue  # Constant within a partition.
                    key_expr = self.expression(child)
                    if key_expr._aggregate:
                        raise NotImplementedError("window ordering requires row expressions")
                    if not key_expr._row_reference:
                        continue
                    ordering.append((key_expr, descending, nulls_last))
                if encoded and not ordering:
                    # With simplification off, Polars checks the length of
                    # the single encoded row against the actual frame height.
                    raise NotImplementedError("row-encoded window order requires a row-sized key")
            expr = self._window_expr(node, value.function, keys, ordering, nodes,
                                     join=value.options.kind == "join")
        elif kind == "Ternary":
            condition = self.visitor.get_dtype(value.predicate)
            if condition not in (pl.Boolean, pl.Null):
                # An invalid query: Polars itself raises this SchemaError.
                raise pl.exceptions.SchemaError(
                    f"invalid series dtype: expected `Boolean`, got `{condition}` in a when() condition")
            predicate = self.expression(value.predicate)
            truthy, falsy = self.expression(value.truthy), self.expression(value.falsy)
            if truthy._op == falsy._op == "null":
                # A native case needs one typed arm; a Null result rides Int64.
                truthy = falsy = _null_literal(pl.Int64)
            expr = Expr("case", (predicate, truthy, falsy))
        elif kind == "Agg":
            if len(value.arguments) != 1:
                raise NotImplementedError(f"unsupported aggregate {value.name}")
            input_type = self.visitor.get_dtype(value.arguments[0])
            operand_node = self.visitor.view_expression(value.arguments[0])
            if (getattr(operand_node, "function_data", ()) == ("drop_nans",)
                    and input_type in (pl.Float32, pl.Float64)):
                expr = self._drop_nans_reduction(value.name, value.options, operand_node.input[0])
                self.expressions[key] = expr
                return expr
            if value.name in ("first", "last") and value.options in (None, False):
                child = self.visitor.view_expression(value.arguments[0])
                if type(child).__name__ in ("SortBy", "Sort"):
                    payload = child.expr
                    predicate = None
                    if type(child).__name__ == "SortBy":
                        _, nulls_last, descending = child.sort_options
                        nodes = child.by
                    else:
                        _, last, reverse = child.options
                        operand = self.visitor.view_expression(payload)
                        if type(operand).__name__ == "Filter":
                            payload, predicate = operand.input, operand.by
                        nodes, descending, nulls_last = [payload], [reverse], [last]
                    expr = self._ordered_edge(value.name, payload, nodes, descending, nulls_last, predicate=predicate)
                    self.expressions[key] = expr
                    return expr
            if value.name in ("min", "max") and type(self.visitor.view_expression(value.arguments[0])).__name__ == "Filter":
                raise NotImplementedError("filtered extremum")
            if value.name in ("min", "max") and input_type in (pl.Float32, pl.Float64):
                if value.options not in (None, False):
                    raise NotImplementedError("unsupported extrema options")
                expr = Expr("polars_" + value.name, (self.expression(value.arguments[0]),))
                self.expressions[key] = expr
                return expr
            if value.name == "var" and input_type == pl.Float32:
                raise NotImplementedError("Float32 variance requires intermediate Float32 semantics")
            if value.name in ("median", "std", "var") and input_type in (*_INTEGER_LAYOUTS, pl.Float32, pl.Float64):
                # Polars supplies ddof for std and var; the native sample kernels use 1.
                if value.options != (None if value.name == "median" else 1):
                    raise NotImplementedError(f"unsupported {value.name} options {value.options!r}")
                # Native median ranks NaN above every number, as Polars does.
                expr = Expr("polars_" + value.name, (self.expression(value.arguments[0]),))
                self.expressions[key] = expr
                return expr
            if value.name == "n_unique" and input_type in (*_INTEGER_LAYOUTS, pl.String, pl.Boolean):
                if value.options not in (None, False):
                    raise NotImplementedError("unsupported distinct-count options")
                child = self.visitor.view_expression(value.arguments[0])
                if type(child).__name__ == "Filter":
                    expr = Expr("filtered_n_unique", (self.expression(child.input), self.expression(child.by)))
                else:
                    expr = Expr("n_unique", (self.expression(value.arguments[0]),))
                self.expressions[key] = expr
                return expr
            allowed = ("min", "max", "sum") if input_type.base_type() == pl.Duration else ("min", "max")
            if value.name not in ("count", "first", "last", "first_non_null", "last_non_null") and value.name not in (allowed if is_temporal(input_type) else ("sum", "mean", "min", "max")):
                raise NotImplementedError(f"unsupported aggregate {value.name} for {input_type}")
            # The visitor calls both Expr.count() and Expr.len() "count";
            # its Boolean option is include_nulls, not a count execution hint.
            operation = value.name
            if value.name == "count" and value.options is True:
                operation = "column_len"
            elif value.name == "sum" and value.options is True:
                # Polars folds `when(x.count() > 0).then(x.sum())` into a sum
                # whose option makes empty and all-null input null, not zero.
                operation = "nullable_sum"
            elif value.options not in (None, False):
                raise NotImplementedError(f"unsupported {value.name} aggregate options")
            if input_type == pl.Null and operation == "sum":
                # Unlike a sum of null Int64 values, a Null column sums to null.
                operation = "nullable_sum"
            child = self.visitor.view_expression(value.arguments[0])
            if operation in ("sum", "nullable_sum") and type(child).__name__ == "Filter":
                values = self.expression(child.input)
                predicate = self.expression(child.by)
                if not values._row_reference or values._aggregate or predicate._aggregate:
                    raise NotImplementedError("filtered sum requires row values and a row-local predicate")
                # Nulls drop out of the reduction without dropping the group.
                operand = Expr("case", (predicate, values, Expr("null", ())))
            else:
                operand = self.expression(value.arguments[0])
            expr = Expr(operation, (operand,))
            if input_type == pl.Boolean and operation in ("sum", "nullable_sum"):
                self.expressions[key] = expr
                return expr
        elif kind == "Len":
            expr = ibex.len()
        elif kind == "Cast":
            original = self.visitor.get_dtype(value.expr)
            if original == pl.Null:
                child = self.expression(value.expr)
                expr = _null_literal(value.dtype)
                if value.dtype == pl.Null:
                    expr = child
                elif child._row_reference or child._aggregate:
                    # The input is always null, but still determines the height.
                    expr = Expr("case", (Expr("is_null", (child,)), expr, expr))
            elif value.dtype == pl.Boolean and original == pl.Boolean:
                expr = self.expression(value.expr)
            elif value.dtype == pl.Boolean and original in (*_INTEGER_LAYOUTS, pl.Float32, pl.Float64):
                # Polars: a number is true when it is not zero (NaN included,
                # -0.0 not), strict or not; null stays null. An IEEE `!=`.
                zero = ibex.lit(0.0 if original in (pl.Float32, pl.Float64) else 0)
                expr = self.expression(value.expr) != zero
            elif value.dtype.base_type() == pl.Decimal and value.options in (0, 1):
                target = value.dtype
                child = self.expression(value.expr)
                digits = target.precision - target.scale
                if original in _INTEGER_LAYOUTS:
                    low, high = _integer_bounds(original)
                    fits = max(-low, high) < 10 ** digits
                elif original.base_type() == pl.Decimal and original.scale <= target.scale:
                    fits = original.precision - original.scale <= digits
                else:
                    raise NotImplementedError(f"unsupported cast from {original} to {target}")
                if value.options == 1 and not fits:
                    # With no fractional digits discarded, the valid range is
                    # exactly (-10**digits, 10**digits) in the source domain.
                    limit = 10 ** digits
                    bounds = [Expr("decimal_literal", (str(n), digits + 1, 0)) for n in (-limit, limit)]
                    child = Expr("case", ((child > bounds[0]) & (child < bounds[1]), child, Expr("null", ())))
                expr = Expr("decimal_cast", (child, target.precision, target.scale))
            elif original == pl.Time and value.dtype in (pl.Time, pl.Int64):
                expr = self.expression(value.expr)
            elif value.dtype == pl.Time and original.base_type() == pl.Datetime and original.time_zone in (None, "UTC"):
                expr = Expr("time_of_day", (self.expression(value.expr), NANOS_PER_DAY))
            elif is_temporal(original) or is_temporal(value.dtype):
                if original.base_type() != value.dtype.base_type():
                    raise NotImplementedError("casts between temporal and non-temporal types are unsupported")
                same_zone = original.base_type() != pl.Datetime or original.time_zone == value.dtype.time_zone
                if not same_zone:
                    raise NotImplementedError("timezone changes are unsupported")
                if NANOS_PER_UNIT[value.dtype.time_unit] > NANOS_PER_UNIT[original.time_unit]:
                    raise NotImplementedError("standalone precision-losing temporal casts are unsupported")
                expr = self.expression(value.expr)
            elif value.dtype in _INTEGER_LAYOUTS and original in _INTEGER_LAYOUTS:
                source_min, source_max = _integer_bounds(original)
                target_min, target_max = _integer_bounds(value.dtype)
                if target_min <= source_min and source_max <= target_max:
                    expr = self.expression(value.expr)
                elif value.options == 2:
                    expr = _wrap_integer(self.expression(value.expr), value.dtype)
                else:
                    raise NotImplementedError(f"unsupported checked/null-producing cast from {original} to {value.dtype}")
            elif value.dtype == pl.Float32 and original == pl.Float32:
                expr = self.expression(value.expr)
            elif value.dtype == pl.Float64 and original in (*_INTEGER_LAYOUTS, pl.Float32, pl.Float64):
                expr = Expr("cast", (self.expression(value.expr), pa.float64()))
            else:
                raise NotImplementedError(f"unsupported cast to {value.dtype} with options {value.options}")
        elif kind == "Function" and value.function_data and value.function_data[0] == "ffi_plugin":
            # An `ibex_polars.udf` expression: a Python function run natively as
            # an Ibex column function. Any other plugin stays unsupported. An
            # expression from another process, or an unknown id, raises
            # ValueError here, before any data runs.
            registered = udf_from_plugin(value.function_data)
            if registered is None:
                raise NotImplementedError(f"unsupported plugin function {value.function_data[2]!r}")
            for node in value.input:
                # The engine keeps these as Int64 nanoseconds; the function
                # would get bare integers instead of the Polars dtype.
                dtype = self.visitor.get_dtype(node)
                if isinstance(dtype, (pl.Datetime, pl.Duration, pl.Time)) or dtype in (
                        pl.Datetime, pl.Duration, pl.Time):
                    raise NotImplementedError(
                        f"an ibex_polars.udf argument of type {dtype} is not supported yet")
            arguments = [self.expression(node) for node in value.input]
            if any(argument._aggregate for argument in arguments):
                raise NotImplementedError("an ibex_polars.udf argument must be a row expression")
            expr = Expr("udf", (registered.id, *arguments))
        elif kind == "Function":
            name = str(value.function_data[0]).split(".")[-1]
            if name in ("fill_null", "fill_null_with_strategy"):
                self.has_fills = True
                child = self.expression(value.input[0])
                dtype = self.visitor.get_dtype(value.input[0])
                if value.function_data == ("fill_null",) and len(value.input) == 2:
                    replacement = self.expression(value.input[1])
                elif len(value.function_data) == 3 and value.function_data[2] is None:
                    strategy = value.function_data[1]
                    if strategy in ("forward", "backward") and child._op == "col" and dtype in (
                            *_INTEGER_LAYOUTS, pl.Float32, pl.Float64, pl.Boolean, pl.String, pl.Date):
                        self.has_windows = True
                        expr = Expr("fill_" + strategy, (child,))
                        self.expressions[key] = expr
                        return expr
                    if strategy == "mean" and dtype == pl.Float64:
                        replacement = Expr("mean", (child,))
                    elif strategy in ("min", "max") and dtype in (*_INTEGER_LAYOUTS, pl.Float64):
                        replacement = Expr(strategy, (child,))
                    elif strategy in ("zero", "one") and dtype in (*_INTEGER_LAYOUTS, pl.Float32, pl.Float64, pl.Boolean):
                        number = int(strategy == "one")
                        replacement = ibex.lit(bool(number) if dtype == pl.Boolean else
                                               float(number) if dtype in (pl.Float32, pl.Float64) else number)
                    else:
                        raise NotImplementedError(f"unsupported {dtype} fill strategy {strategy}")
                else:
                    raise NotImplementedError(f"unsupported fill options {value.function_data}")
                if replacement._aggregate:
                    kernel = replacement._args[0] if replacement._op == "wrap_integer" else replacement
                    if kernel._op != "window" and (child._op != "col"
                            or kernel._op not in ("sum", "nullable_sum", "mean", "min", "max", "polars_min",
                                                 "polars_max", "first", "last", "polars_median", "polars_std")
                            or kernel._args[0]._op != "col"):
                        raise NotImplementedError("fill_null requires a row value and a simple replacement reduction")
                    if dtype == pl.Float32 and kernel._op in ("mean", "sum", "nullable_sum", "polars_median", "polars_std"):
                        raise NotImplementedError("fill_null requires intermediate Float32 rounding")
                self.has_windows |= replacement._aggregate
                expr = Expr("fill_null", (child, replacement))
                self.expressions[key] = expr
                return expr
            if name == "null_count" and len(value.input) == 1:
                operand = self.visitor.view_expression(value.input[0])
                if getattr(operand, "function_data", ()) == ("drop_nans",):
                    child = self.expression(operand.input[0])
                else:
                    child = self.expression(value.input[0])
                if child._aggregate or not child._row_reference:
                    raise NotImplementedError("null_count requires row values")
                self.has_windows = True
                expr = Expr("null_count", (child,))
                self.expressions[key] = expr
                return expr
            if name == "drop_nans" and len(value.input) == 1:
                operand = self.visitor.view_expression(value.input[0])
                if type(operand).__name__ == "Column" and self.visitor.get_dtype(value.input[0]) not in (pl.Float32, pl.Float64):
                    return self.expression(value.input[0])
            if name == "quantile" and len(value.input) == 2:
                dtype = self.visitor.get_dtype(value.input[0])
                if dtype in (*_INTEGER_LAYOUTS, pl.Float64):
                    methods = ("nearest", "lower", "higher", "linear", "midpoint", "equiprobable")
                    probability = self.visitor.view_expression(value.input[1])
                    if (len(value.function_data) != 2 or value.function_data[1] not in methods
                            or type(probability).__name__ != "Literal" or type(probability.value) not in (float, int)
                            or not 0 <= probability.value <= 1):
                        raise NotImplementedError("quantile requires a literal probability and a known interpolation")
                    child = self.expression(value.input[0])
                    if child._aggregate or not child._row_reference:
                        raise NotImplementedError("quantiles require row values")
                    # Float64 for integer input too, as in Polars. Float32 input
                    # interpolates in Float32 there and stays unsupported.
                    expr = Expr("numeric_quantile", (child, float(probability.value),
                                                     methods.index(value.function_data[1])))
                    self.has_windows = True
                    self.expressions[key] = expr
                    return expr
                if dtype == pl.Date or is_temporal(dtype):
                    methods = ("nearest", "lower", "higher", "linear")
                    probability = self.visitor.view_expression(value.input[1])
                    if (len(value.function_data) != 2 or value.function_data[1] not in methods
                            or type(probability).__name__ != "Literal" or type(probability.value) not in (float, int)
                            or not 0 <= probability.value <= 1):
                        raise NotImplementedError("unsupported temporal quantile probability or interpolation")
                    child = self.expression(value.input[0])
                    if child._aggregate or not child._row_reference:
                        raise NotImplementedError("temporal quantiles require row values")
                    unit = 1000 if dtype == pl.Date else NANOS_PER_UNIT[getattr(dtype, "time_unit", "ns")]
                    expr = Expr("temporal_quantile", (child, float(probability.value),
                                                      methods.index(value.function_data[1]), unit))
                    self.has_windows = True
                    self.expressions[key] = expr
                    return expr
            if name in ("min_by", "max_by") and len(value.input) == 2:
                encoded = self._encoded_order(self.visitor.view_expression(value.input[1]))
                if encoded:
                    edge = "first" if name == "min_by" else "last"
                    expr = self._ordered_edge(edge, value.input[0], *encoded)
                else:
                    expr = self._ordered_edge("first", value.input[0], [value.input[1]],
                                              [name == "max_by"], [True], skip_nulls=True)
                self.expressions[key] = expr
                return expr
            if str(value.function_data[0]).startswith(("RollingFunction.", "RollingFunctionBy.")):
                function = self._rolling_function(value)
                self.has_windows = True
                dtype = self.visitor.get_dtype(node)
                expr = Expr("window", (function, (), None, dtype))
                if dtype in _INTEGER_LAYOUTS:
                    expr = _wrap_integer(expr, dtype)
                self.expressions[key] = expr
                return expr
            if name == "repeat":
                if len(value.input) != 2 or len(value.function_data) != 1:
                    raise NotImplementedError("unsupported repeat options")
                length = self.expression(value.input[1])
                frame_length = length._op == "len" or (
                    length._op == "column_len" and length._args[0]._row_reference
                    and not length._args[0]._aggregate
                )
                if length._op == "col":
                    frame_length = length._args[0] in self.frame_length_columns.get(self.visitor.get_node(), ())
                if not frame_length:
                    raise NotImplementedError("repeat length must be the current frame row count")
                scalar = self.visitor.view_expression(value.input[0])
                if type(scalar).__name__ != "Literal":
                    raise NotImplementedError("repeat currently requires a scalar literal")
                if scalar.value is None:
                    dtype = scalar.dtype
                    if dtype in _INTEGER_LAYOUTS or is_temporal(dtype):
                        placeholder = 0
                    elif dtype in (pl.Float32, pl.Float64):
                        placeholder = 0.0
                    elif dtype == pl.Boolean:
                        placeholder = False
                    elif dtype in (pl.String, pl.Categorical):
                        placeholder = ""
                    elif dtype == pl.Date:
                        placeholder = date(1970, 1, 1)
                    else:
                        raise NotImplementedError(f"unsupported repeat null type {dtype}")
                    expr = Expr("repeat_null", (ibex.lit(placeholder),))
                else:
                    expr = Expr("repeat", (self.expression(value.input[0]),))
                # A repeat consumes its length reduction and produces one value
                # per input row; it is not itself an aggregate.
                self.expressions[key] = expr
                return expr
            if name == "IsIn" and len(value.input) == 2 and len(value.function_data) == 2:
                expr = self._membership(value)
                self.expressions[key] = expr
                return expr
            if name in ("PadStart", "PadEnd", "ZFill") and len(value.input) == 2:
                width_node = self.visitor.view_expression(value.input[1])
                if type(width_node).__name__ == "Literal" and width_node.dtype == pl.UInt64:
                    if width_node.value is None:
                        width = _null_literal(pl.Int64)
                    elif width_node.value <= 2**63 - 1:
                        width = ibex.lit(width_node.value)
                    else:
                        raise NotImplementedError("padding width exceeds Int64")
                else:
                    width = self.expression(value.input[1])
                op = {"PadStart": "pad_start", "PadEnd": "pad_end", "ZFill": "zfill"}[name]
                fill = () if name == "ZFill" else (ibex.lit(value.function_data[1]),)
                expr = Expr(op, (self.expression(value.input[0]), width, *fill))
                self.expressions[key] = expr
                return expr
            args = tuple(self.expression(child) for child in value.input)
            if name == "fused" and len(args) == 3 and len(value.function_data) == 2:
                operation = value.function_data[1]
                if any(self.visitor.get_dtype(child) not in (*_INTEGER_LAYOUTS, pl.Float32, pl.Float64)
                       for child in value.input):
                    raise NotImplementedError("fused arithmetic requires supported numeric inputs")
                if operation == "fma":
                    expr = args[0] * args[1] + args[2]
                elif operation == "fms":
                    expr = args[0] * args[1] - args[2]
                elif operation == "fsm":
                    expr = args[0] - args[1] * args[2]
                else:
                    raise NotImplementedError(f"unsupported fused arithmetic {operation}")
            elif name == "IsBetween" and len(args) == 3 and len(value.function_data) == 2:
                types = [self.visitor.get_dtype(child) for child in value.input]
                if any(is_temporal(dtype) for dtype in types) and len({dtype.base_type() for dtype in types}) != 1:
                    raise NotImplementedError("temporal bounds must have matching kinds")
                if types[0].base_type() == pl.Datetime and len({dtype.time_zone is None for dtype in types}) != 1:
                    raise NotImplementedError("bounds cannot mix naive and zoned timestamps")
                closed = value.function_data[1]
                if closed not in ("left", "right", "both", "none"):
                    raise NotImplementedError(f"unsupported closed interval {closed}")
                expr = Expr("polars_>=" if closed in ("left", "both") else "polars_>", (args[0], args[1])) & Expr(
                    "polars_<=" if closed in ("right", "both") else "polars_<", (args[0], args[2]))
            elif name in ("StripChars", "StripCharsStart", "StripCharsEnd") and len(args) == 2:
                op = {"StripChars": "strip_chars", "StripCharsStart": "strip_chars_start",
                      "StripCharsEnd": "strip_chars_end"}[name]
                text, chars = args
                whitespace = Expr(op, (text,))
                if chars._op in ("null", "typed_null"):
                    expr = whitespace
                elif chars._op == "lit":
                    expr = Expr(op, args)
                else:
                    expr = Expr("case", (Expr("is_null", (chars,)), whitespace, Expr(op, args)))
            elif name == "EscapeRegex" and len(args) == 1:
                expr = Expr("regex_escape", args)
            elif name == "ConcatHorizontal" and len(value.function_data) == 3:
                separator, ignore_nulls = value.function_data[1:]
                if ignore_nulls or any(self.visitor.get_dtype(child) != pl.String for child in value.input):
                    raise NotImplementedError("string concatenation requires string operands and propagates nulls")
                joined = []
                for arg in args:
                    if joined and separator:
                        joined.append(ibex.lit(separator))
                    joined.append(arg)
                expr = Expr("__interp", tuple(joined))
            elif name == "ToInteger" and len(args) == 2:
                target = self.visitor.get_dtype(node)
                if target not in _INTEGER_LAYOUTS:
                    raise NotImplementedError(f"unsupported string-to-integer result type {target}")
                expr = Expr("string_to_integer", (*args, *_integer_bounds(target), value.function_data[1]))
            elif name == "FromCodePoint" and len(args) == 1:
                source = self.visitor.get_dtype(value.input[0])
                if source != pl.Null and not source.is_integer():
                    # Polars rejects the type itself, even over no rows.
                    raise pl.exceptions.InvalidOperationError(
                        f"expected an integer code point, got {source}")
                expr = Expr("from_code_point", args)
            elif name == "Extract" and len(args) == 2:
                import ibex_pyarrow

                pattern = args[1]
                if pattern._op in ("null", "typed_null"):
                    expr = Expr("typed_null", (args[0],))
                elif pattern._op == "lit" and isinstance(pattern._args[0], str):
                    translated = ibex_pyarrow.polars_regex(pattern._args[0], self.allow_re2_casefold)
                    expr = Expr("regex_extract", (args[0], ibex.lit(translated), ibex.lit(value.function_data[1])))
                else:
                    expr = Expr("string_regex_search", (*args, value.function_data[1], False, True, self.allow_re2_casefold))
            elif (name == "Replace" and len(args) == 3 and len(value.function_data) == 3
                  and value.function_data[2] is False):
                import ibex_pyarrow

                text, pattern, replacement = args
                limit = value.function_data[1]
                if limit == 0 and pattern._op == "lit":
                    expr = text if replacement._op == "lit" else Expr("string_regex_replace", (*args, limit, self.allow_re2_casefold))
                elif pattern._op == replacement._op == "lit":
                    translated = ibex_pyarrow.polars_regex(pattern._args[0], self.allow_re2_casefold)
                    if limit > 1 and any(c in string.punctuation for c in pattern._args[0]):
                        raise pl.exceptions.ComputeError("regex replacement with 'n > 1' not yet supported")
                    expr = Expr("regex_replace", (text, ibex.lit(translated), replacement, ibex.lit(limit)))
                else:
                    expr = Expr("string_regex_replace", (*args, limit, self.allow_re2_casefold))
            elif (name == "Replace" and len(args) == 3 and len(value.function_data) == 3
                  and value.function_data[2] is True):
                limit = value.function_data[1]
                pattern, replacement = args[1:]
                null_ops = ("null", "typed_null")
                fixed_value = replacement._op in (*null_ops, "lit")
                if pattern._op in null_ops and (fixed_value or limit == 1 or limit < 0):
                    raise pl.exceptions.ComputeError("pattern cannot be 'null' in 'replace' expression")
                if pattern._op == "lit" and replacement._op in null_ops and limit < 0:
                    raise pl.exceptions.ComputeError("value cannot be 'null' in 'replace' expression")
                expr = Expr("string_replace", (*args, limit))
            elif name in ("StartsWith", "EndsWith", "Contains") and len(args) == 2:
                pattern = self.visitor.view_expression(value.input[1])
                if name == "Contains" and len(value.function_data) == 3 and (
                        type(pattern).__name__ != "Literal" or pattern.value is None):
                    if args[1]._op in ("null", "typed_null"):
                        expr = Expr("typed_null", (Expr("is_null", (args[0],)),))
                    else:
                        expr = Expr("string_regex_search", (*args, -1, *value.function_data[1:], self.allow_re2_casefold))
                    self.expressions[key] = expr
                    return expr
                if type(pattern).__name__ != "Literal" or pattern.dtype != pl.String or not isinstance(pattern.value, str):
                    raise NotImplementedError("string matching requires a non-null literal pattern")
                alternatives = [pattern.value]
                if name == "Contains":
                    if len(value.function_data) != 3 or type(value.function_data[1]) is not bool:
                        raise NotImplementedError("unsupported string contains options")
                    if not value.function_data[1]:
                        alternatives = pattern.value.split("|")
                        if len(alternatives) > 256:
                            raise NotImplementedError("contains supports at most 256 literal alternatives")
                        if any(char in r".^$*+?{}[]\()" for alternative in alternatives
                               for part in alternative.split(".*") for char in part):
                            import ibex_pyarrow

                            translated = ibex_pyarrow.polars_regex(pattern.value, self.allow_re2_casefold)
                            expr = Expr("regex_contains", (args[0], ibex.lit(translated)))
                            self.expressions[key] = expr
                            return expr
                elif len(value.function_data) != 1:
                    raise NotImplementedError("unsupported string matching options")
                regex = name == "Contains" and not value.function_data[1]
                # An unanchored search can match leading and trailing .* with
                # zero characters. Between literals, .* must stop at a line feed.
                expr = None
                for alternative in alternatives:
                    if regex and sum(bool(part) for part in alternative.split(".*")) > 1:
                        match = Expr("contains_fragments", (args[0], alternative))
                    else:
                        literal = alternative.replace(".*", "") if regex else alternative
                        escaped = "".join("\\" + char if char in "\\%_" else char for char in literal)
                        wildcard = ("%" if name != "StartsWith" else "") + escaped + ("%" if name != "EndsWith" else "")
                        match = Expr("like", (args[0], ibex.lit(wildcard)))
                    expr = match if expr is None else expr | match
            elif name == "Slice" and len(args) == 3 and len(value.function_data) == 1:
                if self.visitor.get_dtype(value.input[0]) != pl.String:
                    raise NotImplementedError("string slicing requires String input")
                offset, length = (self.visitor.view_expression(child) for child in value.input[1:])
                if (type(offset).__name__ != "Literal" or type(offset.value) is not int or
                        type(length).__name__ != "Literal" or type(length.value) is not int or length.value < 0):
                    raise NotImplementedError("string slicing requires a literal offset and nonnegative length")
                if offset.value < 0:
                    # Polars clips the requested interval, while native
                    # substring first clips the start and then takes length.
                    begin = Expr("string_length", (args[0],)) + args[1]
                    clipped = Expr("case", (begin < 0, args[2] + begin, args[2]))
                    length_expr = Expr("case", (clipped < 0, ibex.lit(0), clipped))
                    expr = Expr("substring", (args[0], args[1], length_expr))
                else:
                    expr = Expr("substring", args)
            elif name == "round" and len(args) == 1 and len(value.function_data) == 3:
                decimals, mode = value.function_data[1:]
                if type(decimals) is not int or not 0 <= decimals <= 15:
                    raise NotImplementedError("round supports decimal places from 0 to 15")
                if mode not in ("half_to_even", "half_away_from_zero"):
                    raise NotImplementedError("unsupported rounding mode")
                dtype = self.visitor.get_dtype(value.input[0])
                if dtype in _INTEGER_LAYOUTS:
                    expr = args[0]
                elif dtype in (pl.Float32, pl.Float64):
                    expr = Expr("polars_round", (args[0], decimals, mode))
                else:
                    raise NotImplementedError(f"unsupported rounding input {dtype}")
            elif name == "to_physical" and self.visitor.get_dtype(value.input[0]) == pl.Time:
                expr = args[0]
            elif name in (*TIME_PARTS, "Time") and len(args) == 1:
                source = self.visitor.get_dtype(value.input[0])
                if source == pl.Time:
                    clock = args[0]
                elif source.base_type() == pl.Datetime and source.time_zone in (None, "UTC"):
                    clock = Expr("time_of_day", (args[0], NANOS_PER_DAY))
                else:
                    raise NotImplementedError(f"unsupported {name} extraction from {source}")
                expr = clock if name == "Time" else Expr("time_part", (clock, *TIME_PARTS[name]))
            elif name in ("Year", "Month", "Day") and len(args) == 1 and len(value.function_data) == 1:
                if self.visitor.get_dtype(value.input[0]) != pl.Date:
                    raise NotImplementedError(f"{name.lower()} extraction currently requires Date input")
                expr = Expr(name.lower(), args)
            elif name == "coalesce" and args:
                # The first non-null argument: Polars has already cast them to one type.
                expr = args[0]
                for arg in args[1:]:
                    expr = Expr("fill_null", (expr, arg))
            elif name == "log" and len(args) == 2 and len(value.function_data) == 1:
                # Polars computes ln(x) / ln(base) for every base, 10 and e included.
                base = self.visitor.view_expression(value.input[1])
                source = self.visitor.get_dtype(value.input[0])
                if (type(base).__name__ != "Literal" or type(base.value) not in (int, float)
                        or source not in (*_INTEGER_LAYOUTS, pl.Float64)):
                    raise NotImplementedError("log requires an integer or Float64 input and a literal base")
                operand = args[0] if source == pl.Float64 else Expr("cast", (args[0], pa.float64()))
                expr = Expr("log", (operand,))
                if base.value != math.e:
                    expr = expr / ibex.lit(math.log(base.value))
            elif name == "clip" and len(value.function_data) == 3:
                expr = self._clip(value, args)
            elif name in ("min_horizontal", "max_horizontal") and len(value.function_data) == 1 and len(args) >= 2:
                expr = self._horizontal_extreme(value, args, "pmin" if name == "min_horizontal" else "pmax")
            elif name == "sum_horizontal" and len(value.function_data) == 2 and len(args) >= 2:
                types = {self.visitor.get_dtype(child) for child in value.input}
                if len(types) != 1 or types.pop() not in (pl.Int64, pl.Float64):
                    raise NotImplementedError("sum_horizontal requires Int64 or Float64 inputs of one type")
                ignore_nulls = value.function_data[1]
                zero = ibex.lit(0.0 if self.visitor.get_dtype(value.input[0]) == pl.Float64 else 0)
                terms = [Expr("fill_null", (arg, zero)) if ignore_nulls else arg for arg in args]
                expr = terms[0]
                for term in terms[1:]:
                    expr = expr + term
            elif (value.function_data in (("cum_sum", False), ("shift",), ("diff", "ignore"))
                  or (name == "rank" and len(value.function_data) == 4)):
                # Over the whole frame: the window translation with no partition keys.
                expr = self._window_expr(node, node, (), None, ())
            elif name == "dynamic_pred" and len(value.function_data) == 2 and value.function_data[1] in self.sort_pruning_predicates:
                # This predicate is optional top-k pruning for a known sort.
                # A full native sort followed by the slice needs no pruning.
                expr = ibex.lit(True)
            elif name == "corr" and value.function_data == ("corr", "pearson") and len(args) == 2:
                if any(self.visitor.get_dtype(child) not in (*_INTEGER_LAYOUTS, pl.Float32, pl.Float64)
                       for child in value.input):
                    raise NotImplementedError("corr requires numeric inputs")
                expr = Expr("polars_corr", args)
            elif name == "pow" and len(args) == 2 and len(value.function_data) == 1:
                # Only x ** 2 on a float: x * x, which IEEE rounds exactly as
                # pow(x, 2) does. Other exponents and bases stay unsupported.
                exponent = self.visitor.view_expression(value.input[1])
                if (type(exponent).__name__ != "Literal" or exponent.value != 2
                        or type(exponent.value) is not int
                        or self.visitor.get_dtype(value.input[0]) != pl.Float64):
                    raise NotImplementedError("pow is supported only as a Float64 squared")
                expr = Expr("square", (args[0],))
            elif name in ("abs", "sqrt", "exp", "floor", "ceil") and len(args) == 1 and len(value.function_data) == 1:
                if self.visitor.get_dtype(value.input[0]) != pl.Float64:
                    raise NotImplementedError(f"{name} currently requires Float64")
                expr = Expr(name, args)
            elif name in ("LenChars", "LenBytes") and len(args) == 1:
                expr = Expr("string_length" if name == "LenChars" else "byte_length", args)
            elif name in ("IsNan", "IsNotNan") and len(args) == 1:
                if self.visitor.get_dtype(value.input[0]) not in (pl.Float32, pl.Float64):
                    raise NotImplementedError(f"{name} currently requires floating-point input")
                predicate = Expr("is_nan", args)
                expr = predicate if name == "IsNan" else ~predicate
            elif name == "Not" and len(args) == 1:
                if self.visitor.get_dtype(value.input[0]) not in (pl.Boolean, pl.Null):
                    raise NotImplementedError("bitwise not on non-Boolean inputs is not supported yet")
                expr = ~args[0]
            elif name in ("Any", "All") and len(args) == 1 and len(value.function_data) == 2:
                expr = self._boolean_reduction(value, name)
            elif name in ("IsNull", "IsNotNull") and len(args) == 1 and args[0]._op == "null":
                # The untyped null literal (SQL's NULL): a constant answer.
                expr = ibex.lit(name == "IsNull")
            elif name == "IsNull" and len(args) == 1:
                expr = Expr("is_null", args)
            elif name == "IsNotNull" and len(args) == 1:
                expr = ~Expr("is_null", args)
            elif name == "negate" and len(args) == 1 and self.visitor.get_dtype(node) in (pl.Int8, pl.Int16, pl.Int32):
                expr = ibex.lit(0) - args[0]
            else:
                raise NotImplementedError(f"unsupported function {value.function_data}")
        elif kind == "Sort" and self._scalar_operand(value.expr):
            expr = self.expression(value.expr)
        elif kind in ("Sort", "SortBy"):
            raise NotImplementedError("expression sort outside a shared projection")
        elif kind == "Slice" and type(self.visitor.view_expression(value.input)).__name__ in ("Sort", "SortBy"):
            raise NotImplementedError("sorted expression slice outside a shared projection")
        elif kind == "Slice":
            start = self.visitor.view_expression(value.offset)
            size = self.visitor.view_expression(value.length)
            if (type(start).__name__ == type(size).__name__ == "Literal"
                    and type(start.value) is int and start.value in (0, -1)
                    and type(size.value) is int and size.value == 1):
                raise NotImplementedError("unsupported single-row endpoint slice")
            raise NotImplementedError(f"unsupported Polars expression Slice (node {node})")
        else:
            raise NotImplementedError(f"unsupported Polars expression {kind} (node {node})")
        # Keep narrow integers as logical types only. Each expression boundary
        # must wrap before a later comparison, division, cast or reduction.
        if kind in ("BinaryExpr", "Agg", "Function") and expr._op not in (
            "count", "column_len", "n_unique", "filtered_n_unique",
            "polars_==", "polars_!=", "polars_<", "polars_<=", "polars_>", "polars_>=", "&&", "||", "!", "is_null"
        ) and self.visitor.get_dtype(node) in _INTEGER_LAYOUTS:
            expr = _wrap_integer(expr, self.visitor.get_dtype(node))
        self.expressions[key] = expr
        return expr

    def _boolean_reduction(self, call, name, window=None):
        child = self.expression(call.input[0])
        if self.visitor.get_dtype(call.input[0]) != pl.Boolean or child._aggregate:
            raise NotImplementedError(f"{name.lower()} requires Boolean observations")

        def observed(predicate):
            total = Expr("sum", (predicate,))
            if window is not None:
                total = Expr("window", (total, *window, pl.Int64))
            return total > 0

        # A true decides any, a false decides all. In a window, broadcast
        # the two counts before evaluating the nullable result for each row.
        decisive = observed(child if name == "Any" else ~child)
        result = decisive if name == "Any" else ~decisive
        if call.function_data[1]:
            return result
        has_null = observed(Expr("is_null", (child,)))
        return Expr("case", (~decisive & has_null, _null_literal(pl.Boolean), result))

    def _window_expr(self, node, function_node, keys, ordering, nodes, *, join=False):
        """The native window for `function_node` over partition `keys` and `ordering`.

        Used for `over(...)` and, with no keys, for the same function over the
        whole frame (`cum_sum`, `shift`, `diff`, `rank` outside a window).
        """
        call = self.visitor.view_expression(function_node)
        if (type(call).__name__ == "Function" and len(call.input) == 1 and len(call.function_data) == 2 and
                str(call.function_data[0]) in ("BooleanFunction.Any", "BooleanFunction.All")):
            self.has_windows = True
            return self._boolean_reduction(call, str(call.function_data[0]).split(".")[-1], (tuple(keys), ordering))
        if type(call).__name__ == "Function" and str(call.function_data[0]).startswith(("RollingFunction.", "RollingFunctionBy.")):
            function = self._rolling_function(call)
        elif type(call).__name__ == "Function" and call.function_data in (("cum_sum", False), ("cum_max", False)):
            input_type = self.visitor.get_dtype(call.input[0])
            if input_type not in (*_INTEGER_LAYOUTS, pl.Float64):
                raise NotImplementedError("cumulative sums require integer or Float64 inputs")
            child = self.expression(call.input[0])
            if not child._row_reference:
                # Cumulative functions on a scalar see one value per group.
                function = child
            elif child._op == "col" and call.function_data[0] == "cum_sum":
                function = Expr("window_cumsum", (child, input_type == pl.Float64))
            else:
                raise NotImplementedError("unsupported cumulative window input")
        elif type(call).__name__ == "Function" and str(call.function_data[0]) == "RangeFunction.IntRange":
            function = self._window_row_number(call)
        elif type(call).__name__ == "Function" and call.function_data[0] == "rank":
            _, method, descending, seed = call.function_data
            child = self.expression(call.input[0])
            if (child._op != "col" or method not in ("average", "min", "max", "dense", "ordinal")
                    or seed is not None):
                raise NotImplementedError("rank requires a column and a deterministic tie method")
            function = Expr("window_rank", (child, "first" if method == "ordinal" else method, descending))
        elif (type(call).__name__ == "Function" and call.function_data in (("shift",), ("diff", "ignore"))
                and len(call.input) == 2):
            child = self.expression(call.input[0])
            offset = self.visitor.view_expression(call.input[1])
            operation = call.function_data[0]
            input_type = self.visitor.get_dtype(call.input[0])
            if operation == "diff" and input_type in (pl.Float32, pl.Int64):
                # Native subtraction widens Float32 and signed Int64 subtraction
                # cannot represent every difference. Both are visible downstream.
                raise NotImplementedError(f"window diff does not yet support {input_type}")
            if (child._op != "col" or input_type not in (*_INTEGER_LAYOUTS, pl.Float32, pl.Float64)
                    or type(offset).__name__ != "Literal" or type(offset.value) is not int
                    or abs(offset.value) >= 2**63):
                raise NotImplementedError(f"window {operation} requires a numeric column and literal offset")
            function = Expr("window_" + operation, (child, offset.value))
            if ordering:
                # A partition column cannot distinguish two rows in that partition.
                group_names = {key._name for key in keys if key._op == "col"}
                ordering = [term for term in ordering
                            if term[0]._op != "col" or term[0]._name not in group_names] or None
                if (ordering and operation == "diff" and input_type == pl.Float64 and offset.value == 1
                        and any(key._row_reference for key in keys)
                        and all(t == pl.Int64 or is_temporal(t) for t in map(self.visitor.get_dtype, nodes))):
                    function = Expr("window_ordered_diff", (child, offset.value))
        elif function_node == node:
            # Over the whole frame: only the functions handled above.
            raise NotImplementedError(f"unsupported function {call.function_data}")
        else:
            function = self.expression(function_node)
            if function._aggregate and function._op == "case":
                # The grouped update broadcasts reductions and comparisons of
                # them, not a when/then/otherwise over them (an unsimplified
                # when(x.count() > 0).then(x.sum())).
                raise NotImplementedError("conditional expressions over reductions inside over() are not supported yet")
        if function._op == "ordered_edge":
            if ordering:
                raise NotImplementedError("ordered reduction inside an independently ordered window")
            function, ordering = function._args
        if join and function._row_reference:
            raise NotImplementedError("list-valued window joins are unsupported")
        self.has_windows = True
        dtype = self.visitor.get_dtype(node)
        expr = Expr("window", (function, tuple(keys), ordering, dtype))
        wraps = function._op in ("window_cumsum", "window_rolling", "polars_rolling_sum", "polars_rolling_sum_by")
        if function._op == "window_diff":
            # Unsigned diff promotes to a signed type wide enough for the difference.
            wraps = input_type in (pl.Int8, pl.Int16, pl.Int32)
        if wraps and dtype in _INTEGER_LAYOUTS:
            expr = _wrap_integer(expr, dtype)
        return expr

    def _column_membership_plan(self, frame, predicate, *, output=None):
        """Share the clause input with the lookup side of a whole-column membership join."""
        left, right, nulls_equal = predicate._args
        source = frame._append("cache", ("membership", self.visitor.get_node(), id(predicate)))
        keys = source.select(right.alias(left._name))
        if output is None:
            return source.join(keys, on=left._name, how="semi", nulls_equal=nulls_equal, maintain_order="left")
        marker = "_ibex_member"
        while marker in self.visitor.get_schema() or marker == output:
            marker += "_"
        keys = keys.unique().with_columns(ibex.lit(True).alias(marker))
        joined = source.join(keys, on=left._name, how="left", nulls_equal=nulls_equal, maintain_order="left")
        present = ~Expr("is_null", (ibex.col(marker),))
        if not nulls_equal:
            present = Expr("case", (Expr("is_null", (left,)), _null_literal(pl.Boolean), present))
        return joined.select(present.alias(output))

    def _membership(self, value):
        """Translate a whole-column or literal-list membership operand."""
        collection = self.visitor.view_expression(value.input[1])
        if type(collection).__name__ == "Agg" and collection.name == "implode" and len(collection.arguments) == 1:
            left_id, right_id = value.input[0], collection.arguments[0]
            dtype = self.visitor.get_dtype(left_id)
            if (dtype == self.visitor.get_dtype(right_id) and
                    dtype.base_type() in (*_INTEGER_LAYOUTS, pl.String, pl.Categorical, pl.Date,
                                          pl.Boolean, pl.Float32, pl.Float64, *TEMPORAL_TYPES)):
                left, right = self.expression(left_id), self.expression(right_id)
                if left._op == right._op == "col":
                    return Expr("column_membership", (left, right, value.function_data[1]))
        if type(collection).__name__ != "Literal" or collection.dtype.base_type() != pl.List:
            raise NotImplementedError("membership requires a literal list")
        needle = self.visitor.get_dtype(value.input[0])
        inner = collection.dtype.inner
        members = collection.value
        if members is None:
            raise NotImplementedError("membership requires a non-null literal list")
        if not isinstance(members, list):
            # The visitor exposes an imploded Series as a one-row List Series.
            series = pl.Series._from_pyseries(members)
            if len(series) != 1 or series.null_count():
                raise NotImplementedError("membership requires a single non-null list")
            series = series[0]
            if is_temporal(inner) and inner.base_type() == needle.base_type():
                # Convert before Python datetime/time truncate sub-microsecond ticks.
                members = prepare_column(series.to_arrow()).to_pylist()
            else:
                members = series.to_list()
        elif is_temporal(inner) and inner.base_type() == needle.base_type():
            if inner == pl.Time or inner.time_unit == "ns":
                raise NotImplementedError("membership requires exact temporal literal values")
            members = prepare_column(pl.Series(members, dtype=inner).to_arrow()).to_pylist()
        if len(members) > _MAX_MEMBERSHIP_VALUES:
            raise NotImplementedError(
                f"membership requires a literal list of at most {_MAX_MEMBERSHIP_VALUES} scalar values")
        decimal = needle.base_type() == inner.base_type() == pl.Decimal
        temporal = is_temporal(needle) and needle.base_type() == inner.base_type()
        plain = (Decimal,) if decimal else (bool, int, float, str, date)
        scalar_types = (*_INTEGER_LAYOUTS, pl.Float32, pl.Float64, pl.Boolean, pl.String, pl.Categorical, pl.Date)
        if ((not (decimal or temporal) and needle.base_type() not in scalar_types)
                or any(m is not None and (not isinstance(m, plain) or isinstance(m, datetime))
                       for m in members)):
            raise NotImplementedError(f"membership of {needle} in this haystack is not supported yet")
        child = self.expression(value.input[0])
        values = tuple(dict.fromkeys(m for m in members if m is not None))
        decimal_type = (inner.precision, inner.scale) if decimal else None
        present = Expr("in_list", (child, values, decimal_type)) if values else None
        nulls_equal = value.function_data[1]
        if type(nulls_equal) is not bool:
            raise NotImplementedError("unsupported membership null policy")
        on_null = (ibex.lit(None in members) if nulls_equal
                   else Expr("typed_null", (ibex.lit(False),)))
        # Equality already propagates null. Keeping the comparison tree
        # bare also lets the engine recognize a scan membership filter.
        if present is not None and not nulls_equal:
            expr = present
        else:
            expr = Expr("case", (Expr("is_null", (child,)), on_null,
                                 ibex.lit(False) if present is None else present))
        return expr

    def _temporal_arithmetic(self, node, value, op, left_type, right_type):
        left, right = value.left, value.right
        lhs, rhs = left_type.base_type(), right_type.base_type()
        result = self.visitor.get_dtype(node)
        if lhs == rhs == pl.Duration and op == "/" and result == pl.Float64:
            # Polars casts the divisor to the dividend's unit before dividing.
            unit = NANOS_PER_UNIT[left_type.time_unit]
            x = self._arithmetic_ticks(left, left_type, unit)
            y = self._arithmetic_ticks(right, right_type, unit)
            if x._row_reference and not y._row_reference:
                return Expr("temporal_arithmetic", (x, y, "ratio", 1, False))
            return Expr("cast", (x, pa.float64())) / Expr("cast", (y, pa.float64()))
        if result.base_type() not in (pl.Datetime, pl.Duration):
            raise NotImplementedError("unsupported temporal arithmetic result")
        unit = NANOS_PER_UNIT[result.time_unit]
        if op in ("+", "-") and lhs in (pl.Datetime, pl.Duration) and rhs in (pl.Datetime, pl.Duration):
            if lhs == rhs == pl.Datetime and (op != "-" or left_type.time_zone != right_type.time_zone):
                raise NotImplementedError("timestamp subtraction requires matching timezones")
            if lhs == pl.Duration and rhs == pl.Datetime and op == "-":
                raise NotImplementedError("cannot subtract a timestamp from a duration")
            x = self._arithmetic_ticks(left, left_type, unit)
            y = self._arithmetic_ticks(right, right_type, unit)
            floating = False
        else:
            if op == "*" and rhs == pl.Duration:
                left, right, left_type, right_type = right, left, right_type, left_type
            if (op not in ("*", "/") or left_type.base_type() != pl.Duration
                    or right_type not in (*_INTEGER_LAYOUTS, pl.Float64)):
                raise NotImplementedError("unsupported temporal arithmetic operands")
            x = self._arithmetic_ticks(left, left_type, unit)
            y = self.expression(right)
            floating = right_type == pl.Float64
            if floating and op == "/" and x._row_reference and not y._row_reference:
                op = "scalar_div"
        return Expr("temporal_arithmetic", (x, y, op, unit, floating))

    def _arithmetic_ticks(self, node, dtype, unit):
        child = self._coarsening_cast(node, dtype)
        if child is not None and NANOS_PER_UNIT[dtype.time_unit] == unit:
            node, dtype = child, self.visitor.get_dtype(child)
        return self._unit_ticks(self.expression(node), dtype, unit)

    def _temporal_comparison_operands(self, left, right, dtype):
        nodes = (left, right)
        children = [self._coarsening_cast(node, dtype) for node in nodes]
        if all(child is None for child in children):
            return self.expression(left), self.expression(right)
        return tuple(self._comparison_ticks(node, child, dtype) for node, child in zip(nodes, children))

    def _coarsening_cast(self, node, target):
        value = self._view_expression(node)
        if type(value).__name__ != "Cast":
            return None
        source = self.visitor.get_dtype(value.expr)
        if (source.base_type() == target.base_type()
                and getattr(source, "time_zone", None) == getattr(target, "time_zone", None)
                and NANOS_PER_UNIT[source.time_unit] < NANOS_PER_UNIT[target.time_unit]):
            return value.expr
        return None

    def _comparison_ticks(self, node, child, dtype):
        # Compare in the common unit. Multiplying a rounded timestamp back to
        # nanoseconds can underflow for values near the Int64 lower endpoint.
        ticks = self.expression(node if child is None else child)
        source = dtype if child is None else self.visitor.get_dtype(child)
        return self._unit_ticks(ticks, source, NANOS_PER_UNIT[dtype.time_unit])

    @staticmethod
    def _unit_ticks(ticks, source, nanos):
        if nanos == 1:
            return ticks
        unit = ibex.lit(nanos)
        quotient = Expr("floordiv", (ticks, unit))
        if source.base_type() == pl.Duration and NANOS_PER_UNIT[source.time_unit] < nanos:
            # Durations truncate toward zero, timestamps round down.
            adjust = (ticks < ibex.lit(0)) & (Expr("floormod", (ticks, unit)) != ibex.lit(0))
            quotient = quotient + Expr("case", (adjust, ibex.lit(1), ibex.lit(0)))
        return quotient

    def _floor_division(self, node, value, divide):
        """Polars' `//` and `%`: floor division, a remainder with the divisor's sign.

        Integers use the native floordiv / floormod, with Polars' null for a
        zero divisor added unless the divisor is a nonzero literal. Floats are
        floor(x / y) and x - y * floor(x / y), which is exactly how Polars
        computes them (an fmod-based remainder differs in the last bits).
        """
        result = self.visitor.get_dtype(node)
        left, right = self.expression(value.left), self.expression(value.right)
        if result in _INTEGER_LAYOUTS:
            # Every integer column is Int64 natively (Int32 possibly in compact
            # storage, which the kernel reads in place).
            expr = Expr("floordiv" if divide else "floormod", (left, right))
            divisor = self.visitor.view_expression(value.right)
            if not (type(divisor).__name__ == "Literal" and type(divisor.value) is int and divisor.value != 0):
                expr = Expr("case", (right == ibex.lit(0), _null_literal(pl.Int64), expr))
            if result != pl.Int64:
                expr = _wrap_integer(expr, result)
            return expr
        if result != pl.Float64:
            raise NotImplementedError(f"{'//' if divide else '%'} with a {result} result is not supported yet")

        def as_float(operand, child):
            dtype = self.visitor.get_dtype(child)
            if dtype == pl.Float64:
                return operand
            if dtype in _INTEGER_LAYOUTS:
                return Expr("cast", (operand, pa.float64()))
            raise NotImplementedError(f"{'//' if divide else '%'} of {dtype} is not supported yet")

        x, y = as_float(left, value.left), as_float(right, value.right)
        quotient = Expr("floor", (x / y,))
        return quotient if divide else x - y * quotient

    def _clip(self, value, args):
        """`clip`: a value below or above a bound becomes it, as in Polars.

        Bounds are literals or row expressions. A null bound does not clip, a
        NaN bound is ignored, and NaN and null values stay as they are. Each
        bound is compared with the original value, the lower one first: below
        it gives the lower bound, otherwise above the upper gives the upper.
        Native comparisons order NaN above every number, so float comparisons
        skip NaN operands explicitly.
        """
        has_lower, has_upper = value.function_data[1:]
        source = self.visitor.get_dtype(value.input[0])
        if source not in (pl.Int64, pl.Float64):
            raise NotImplementedError("clip requires Int64 or Float64 input")
        floating = source == pl.Float64
        bound_nodes = iter(zip(value.input[1:], args[1:]))
        lower = next(bound_nodes) if has_lower else None
        upper = next(bound_nodes) if has_upper else None
        value_expr = expr = args[0]
        for bound, below in ((upper, False), (lower, True)):  # the lower test ends up outermost
            if bound is None:
                continue
            node, limit = bound
            literal = self.visitor.view_expression(node)
            if type(literal).__name__ == "Literal":
                if type(literal.value) not in (int, float):
                    raise NotImplementedError("clip requires numeric bounds")
                # Polars casts the bound to the input's type first.
                limit = ibex.lit(float(literal.value) if floating else int(literal.value))
            elif self.visitor.get_dtype(node) != source or limit._aggregate:
                raise NotImplementedError("clip bounds must be row values of the input's type")
            outside = (value_expr < limit) if below else (value_expr > limit)
            if floating:
                outside = outside & ~Expr("is_nan", (value_expr,)) & ~Expr("is_nan", (limit,))
            expr = Expr("case", (outside, limit, expr))
        return expr

    def _horizontal_extreme(self, value, args, op):
        """Row-wise minimum or maximum that skips nulls and NaNs, as Polars does.

        The result is NaN only when every value is NaN or null and one is NaN,
        and null when all are null.
        """
        types = {self.visitor.get_dtype(child) for child in value.input}
        if len(types) != 1 or next(iter(types)) not in (pl.Int64, pl.Float64):
            raise NotImplementedError(f"{op} requires Int64 or Float64 inputs of one type")
        floating = types.pop() == pl.Float64
        present = [Expr("null_if_nan", (arg,)) if floating else arg for arg in args]

        def first(values):
            result = values[0]
            for item in values[1:]:
                result = Expr("fill_null", (result, item))
            return result

        anyone = first(present)
        # Each operand falls back to some present value, so a null or NaN one
        # cannot win; when none is present all stay null.
        extreme = Expr(op, tuple(Expr("fill_null", (item, anyone)) for item in present))
        return Expr("fill_null", (extreme, first(args))) if floating else extreme

    def named(self, expr):
        return self.expression(expr.node).alias(expr.output_name)

    def _check_join_validation(self):
        if self.checked_join_validation:
            return
        if not _joins_may_be_validated(self.original_frame):
            self.checked_join_validation = True
            return
        # Visitor 15.2 omits JoinValidation. Read original plan metadata once
        # so cardinality assertions cannot silently become unchecked joins.
        # Plans whose joins all have the default check never reach this point.
        # Resident data serializes as an array of IPC bytes, one JSON number
        # each, so decoding the document would build the data as Python
        # integers. Only the text around the data is of interest, and none of
        # the data can spell a quoted name.
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", UserWarning)
            plan = self.original_frame.serialize(format="json")
        # A field of that name that is not a join's, such as a column in a
        # schema, has some other value and is not matched.
        validations = _JOIN_VALIDATION.findall(plan)
        if len(validations) != len(_JOIN_NODE.findall(plan)):
            raise NotImplementedError("join cardinality validation could not be read from the plan")
        if any(validation != "ManyToMany" for validation in validations):
            raise NotImplementedError("join cardinality validation is not supported by this visitor adapter")
        self.checked_join_validation = True

    def _window_fields(self, frame, fields, output_names, *, group_keys=(), reduction=False, maintain_order=False):
        if not self.has_windows:
            return frame, fields
        occupied = set(self.visitor.get_schema()) | set(output_names)
        partitions = {}
        global_key = ibex.lit(1)
        columns = {}

        inputs = []
        prepared = {}
        def fresh():
            name = f"_ibex_window_{len(columns) + len(inputs)}"
            while name in occupied:
                name += "_"
            occupied.add(name)
            return name

        def may_have_nulls(column):
            kind, table = frame._source
            return bool(frame._steps or kind != "table" or column._name not in table.column_names
                        or table[column._name].null_count)

        def input_column(expr):
            # Explicit min_by/max_by masks the payload for an all-null key.
            # A bound Arrow column with no nulls can use the payload directly.
            if expr._op == "case":
                condition, yes, no = expr._args
                if (condition._op == "is_null" and yes._op == "null"
                        and condition._args[0]._op == "col" and not may_have_nulls(condition._args[0])):
                    return input_column(no)
            if expr._op == "col":
                return expr._name
            if id(expr) not in prepared:
                name = fresh()
                inputs.append(expr.alias(name))
                prepared[id(expr)] = name
            return prepared[id(expr)]

        # If the whole projection reads the same ordering, reorder just once.
        # A single requested endpoint becomes Order + Head/Tail, which Ibex
        # fuses to TopK(1). Other aggregates must see the original input.
        if reduction and fields and all(f._op == "alias" and f._args[0]._op == "ordered_edge" for f in fields):
            orders = []
            edges = []
            for field in fields:
                function, ordering = field._args[0]._args
                orders.append(tuple((input_column(k), d, nl) for k, d, nl in ordering))
                child = ibex.col(input_column(function._args[0]))
                edges.append(Expr(function._op, (child,)).alias(field._name))
            same_end = all(e._args[0]._op == edges[0]._args[0]._op for e in edges)
            last_end = same_end and edges[0]._args[0]._op == "last"
            if all(order == orders[0] for order in orders):
                order = list(orders[0])
                if group_keys and (maintain_order or last_end):
                    row = input_column(Expr("window_row_number", (0,)))
                if inputs:
                    frame = frame._append("hstack", tuple(inputs))
                if group_keys and maintain_order:
                    # Group order is the first occurrence before sorting.
                    first_row = fresh()
                    frame = frame._append("window", (tuple(group_keys), (Expr("min", (ibex.col(row),)).alias(first_row),), None))
                    if not same_end:
                        order.insert(0, (first_row, False, False))
                if group_keys and last_end:
                    # Grouped head reads the other end when every key and the
                    # original position tiebreaker are reversed.
                    order = [(k, not d, not nl) for k, d, nl in order] + [(row, True, False)]
                names, descending, nulls_last = zip(*order)
                frame = frame.sort(names, descending=descending, nulls_last=nulls_last, maintain_order=True)
                if same_end:
                    if group_keys:
                        frame = frame.group_by(*group_keys).head(1)
                        if maintain_order:
                            frame = frame.sort(first_row)
                    else:
                        frame = frame.tail(1) if last_end else frame.head(1)
                return frame, edges

        # The grouped update needs a column operand for a masked sum.
        def prepare_sum(expr):
            if expr._op == "wrap_integer":
                child, bits, signed = expr._args
                return Expr("wrap_integer", (prepare_sum(child), bits, signed))
            if expr._op in ("sum", "nullable_sum") and expr._args[0]._op in ("case", "null_if_nan"):
                return Expr(expr._op, (ibex.col(input_column(expr._args[0])),))
            return expr

        # The grouped update reduces columns and some native expressions, not
        # a conditional (SQL's MIN(x) FILTER (WHERE p) OVER (...) is
        # min(case { p => x, else => null })) or a column function's result:
        # compute such an operand into a column first.
        def needs_column(expr):
            return expr._op in ("udf", "contains_fragments", "string_replace", "string_regex_replace", "string_regex_search", "case", "in_list") or any(
                isinstance(arg, Expr) and needs_column(arg) for arg in expr._args)

        def prepare_udf_operand(expr):
            if expr._op == "wrap_integer":
                child, bits, signed = expr._args
                prepared_child = prepare_udf_operand(child)
                return expr if prepared_child is child else Expr("wrap_integer", (prepared_child, bits, signed))
            if (expr._op in scalar_reductions and expr._args and isinstance(expr._args[0], Expr)
                    and expr._args[0]._op != "col" and needs_column(expr._args[0])):
                # Lifted out of the window, a whole-column UDF would escape the
                # per-group check in lowering: refuse it here.
                udf = whole_column_udf(expr._args[0])
                if udf is not None:
                    refuse_per_group_udf(udf, "a window (over)")
                return Expr(expr._op, (ibex.col(input_column(expr._args[0])), *expr._args[1:]))
            return expr

        # Scalar windows used by a second reduction run inside the outer
        # group. Broadcast by the combined keys first, keeping every source row
        # so the outer reduction sees the right multiplicities.
        # At each nesting depth, broadcast the scalar reductions, then
        # evaluate any row expressions that use their results.
        stages = {}

        def stage(depth):
            if depth not in stages:
                stages[depth] = ({}, [])
            return stages[depth]

        inner_columns = {}
        scalar_reductions = ("sum", "nullable_sum", "mean", "min", "max", "polars_min", "polars_max",
                             "polars_median", "polars_std", "polars_var", "first", "last", "count", "column_len", "n_unique")

        def materialize_window(window, scope, outer_order, depth):
            function, keys, order, dtype = window._args
            kernel = function._args[0] if function._op == "wrap_integer" else function
            if (any(k._op not in ("col", "lit") for k in keys)
                    or kernel._op not in (*scalar_reductions, "len", "lit", "typed_null", "decimal_literal")):
                raise NotImplementedError("unsupported nested window reduction or partition keys")
            if dtype == pl.Float32:
                # A second reduction can observe the Float32 rounding lost in native Float64.
                raise NotImplementedError("nested Float32 reductions require intermediate Float32 semantics")
            cache_key = (id(window), scope, outer_order, depth)
            if cache_key not in inner_columns:
                partition = tuple(dict.fromkeys((*scope, *(input_column(k) for k in keys))))
                # The inner window sees rows in the enclosing window's order.
                # Its own stable ordering takes precedence, retaining that
                # enclosing order among tied inner keys.
                inner_order = tuple((input_column(k), desc, last) for k, desc, last in order or ())
                ordering = tuple(dict.fromkeys(inner_order + (outer_order or ()))) or None
                if kernel._op in scalar_reductions and kernel._args[0]._op != "col":
                    staged = stage_window_operand(function, partition, ordering, depth + 1)
                    if staged is function:
                        raise NotImplementedError("nested reduction requires a column or a scalar window operand")
                    function = staged
                name = fresh()
                if dtype == pl.UInt32 and function._op in ("count", "column_len", "len", "n_unique", "sum", "nullable_sum"):
                    # These kernels report logical UInt32. The next operator
                    # reads integers in native Int64 storage.
                    function = Expr("cast", (function, pa.int64()))
                broadcasts, _ = stage(depth)
                broadcasts.setdefault((partition, ordering), []).append(function.alias(name))
                inner_columns[cache_key] = ibex.col(name)
            return inner_columns[cache_key]

        def stage_row_operand(operand, scope, outer_order, depth):
            if operand._op == "window":
                return materialize_window(operand, scope, outer_order, depth)
            if operand._op not in ("cast", "wrap_integer", "+", "-", "*", "/", "polars_==", "polars_!=",
                                   "polars_<", "polars_<=", "polars_>", "polars_>="):
                return operand
            args = tuple(stage_row_operand(arg, scope, outer_order, depth) if isinstance(arg, Expr) else arg
                         for arg in operand._args)
            return operand if all(a is b for a, b in zip(args, operand._args)) else Expr(operand._op, args)

        def stage_window_operand(reduction, scope, outer_order=None, depth=0):
            if reduction._op == "wrap_integer":
                child, bits, signed = reduction._args
                staged = stage_window_operand(child, scope, outer_order, depth)
                return reduction if staged is child else Expr("wrap_integer", (staged, bits, signed))
            if reduction._op not in scalar_reductions:
                return reduction
            operand = reduction._args[0]
            staged = stage_row_operand(operand, scope, outer_order, depth)
            if staged is operand:
                return reduction
            if staged._aggregate:
                raise NotImplementedError("second reduction requires a row-local expression of window results")
            if staged._op != "col":
                name = fresh()
                _, derived = stage(depth)
                derived.append(staged.alias(name))
                staged = ibex.col(name)
            return Expr(reduction._op, (staged,))

        def fill_reduction(expr):
            if expr._op != "fill_null":
                return False
            value, replacement = expr._args
            kernel = replacement._args[0] if replacement._op == "wrap_integer" else replacement
            return (value._row_reference and not value._aggregate and kernel._op in scalar_reductions
                    and kernel._args[0]._op == "col")

        def stage_fill(expr, partition, ordering):
            directional = expr._op in ("fill_forward", "fill_backward")
            if not directional and not fill_reduction(expr):
                return expr
            function = expr if directional else expr._args[1]
            partition = partition or (input_column(global_key),)
            name = fresh()
            broadcasts, _ = stage(0)
            broadcasts.setdefault((partition, ordering), []).append(function.alias(name))
            result = ibex.col(name)
            return result if directional else Expr("fill_null", (expr._args[0], result))

        def window_fill_operand(expr, partition, ordering):
            # A reduction of a filled expression needs the filled *rows*
            # after the partition's replacement/carry is available.
            args = []
            changed = False
            for arg in expr._args:
                if isinstance(arg, Expr):
                    arg, contains_fill = window_fill_operand(arg, partition, ordering)
                    changed |= contains_fill
                args.append(arg)
            if changed:
                expr = Expr(expr._op, tuple(args))
            if expr._op in ("fill_null", "fill_forward", "fill_backward"):
                return stage_fill(expr, partition, ordering), True
            return expr, changed

        def prepare_counts(expr):
            if expr._op in ("null_count", "drop_nans_len") or (
                    expr._op == "count" and expr._args[0]._op == "null_if_nan"):
                return Expr(expr._op, tuple(ibex.col(input_column(arg)) for arg in expr._args))
            return expr

        broadcast_edges = set()

        def rewrite(expr):
            expr = prepare_counts(expr)
            filled = stage_fill(expr, tuple(group_keys), None)
            if filled is not expr:
                return filled
            if group_keys:
                expr = stage_window_operand(expr, tuple(group_keys))
            if expr._op in ("window", "ordered_edge", "temporal_quantile", "numeric_quantile"):
                if id(expr) not in columns:
                    if expr._op in ("temporal_quantile", "numeric_quantile"):
                        function, keys, ordering = expr, tuple(ibex.col(k) for k in group_keys), None
                    elif expr._op == "ordered_edge":
                        function, ordering = expr._args
                        keys = tuple(ibex.col(k) for k in group_keys) or (global_key,)
                    else:
                        if group_keys:
                            raise NotImplementedError("nested windows in grouped aggregations are unsupported")
                        function, keys, ordering, _ = expr._args
                        # A literal mapped back to rows has the input height,
                        # including zero. Materialize it before projection.
                        if (function._op == "lit" and all(k._op in ("col", "lit") for k in keys)
                                and all(k._op == "col" for k, _, _ in ordering or ())):
                            return ibex.col(input_column(function))
                    partition = tuple(input_column(key) for key in keys)
                    ordering = tuple((input_column(key), reverse, last) for key, reverse, last in ordering) if ordering else None
                    if (function._op == "window_ordered_diff" and len(fields) == 1
                            and fields[0]._op == "alias" and fields[0]._args[0] is expr):
                        # A standalone diff can write directly to input positions.
                        # Windows sharing an ordering keep their common table sort.
                        order = tuple((ibex.col(k), desc, last) for k, desc, last in ordering)
                        function = Expr("ordered_diff", (function._args[0], *order))
                        ordering = None
                    name = fresh()
                    result = ibex.col(name)
                    if fill_reduction(function):
                        child, function = function._args
                        result = Expr("fill_null", (child, result))
                    elif self.has_fills:
                        kernel = function._args[0] if function._op == "wrap_integer" else function
                        if kernel._op in scalar_reductions:
                            operand, filled = window_fill_operand(kernel._args[0], partition, ordering)
                            if filled:
                                if operand._op != "col":
                                    alias = fresh()
                                    _, derived = stage(0)
                                    derived.append(operand.alias(alias))
                                    operand = ibex.col(alias)
                                kernel = Expr(kernel._op, (operand,))
                                if function._op == "wrap_integer":
                                    # Wrap the broadcast output after the reduction.
                                    result = Expr("wrap_integer", (result, *function._args[1:]))
                                function = kernel
                    function = stage_window_operand(
                        prepare_counts(prepare_sum(prepare_udf_operand(function))), partition, ordering)
                    if function._op in ("first", "last"):
                        child, = function._args
                        function = Expr(function._op, (ibex.col(input_column(child)),))
                        if expr._op == "window":
                            broadcast_edges.add(name)
                    elif function._op == "filtered_n_unique":
                        child, keep = function._args
                        selected = Expr("case", (keep, child, Expr("null", ())))
                        missing = Expr("case", (keep & Expr("is_null", (child,)), ibex.lit(1), ibex.lit(0)))
                        flag = ibex.col(input_column(missing))
                        flag_name = fresh()
                        partitions.setdefault((partition, ordering), []).append(Expr("max", (flag,)).alias(flag_name))
                        function = Expr("count_distinct", (ibex.col(input_column(selected)),))
                        result = result + ibex.col(flag_name)
                    elif function._op == "window_cumsum":
                        child, floating = function._args
                        # A null contributes zero to the running total but
                        # stays null in the output at its original position.
                        if may_have_nulls(child):
                            missing = Expr("is_null", (child,))
                            clean = Expr("case", (missing, ibex.lit(0.0 if floating else 0), child))
                            child = ibex.col(input_column(clean))
                            result = Expr("case", (missing, Expr("null", ()), result))
                        function = Expr("cumsum", (child,))
                    elif function._op in ("temporal_quantile", "numeric_quantile", "polars_rolling_sum", "polars_rolling_mean",
                                          "polars_rolling_rank", "polars_rolling_avg_rank"):
                        child, *params = function._args
                        function = Expr(function._op, (ibex.col(input_column(child)), *params))
                    elif function._op in ("polars_rolling_sum_by", "polars_rolling_mean_by", "polars_rolling_rank_by", "polars_rolling_avg_rank_by"):
                        child, index, *params = function._args
                        function = Expr(function._op, (ibex.col(input_column(child)), ibex.col(input_column(index)), *params))
                    elif function._op == "window_rolling":
                        child, op, size, minimum = function._args
                        function = Expr(op, (child, size))
                        if minimum > 1 or may_have_nulls(child):
                            if may_have_nulls(child):
                                present = Expr("case", (Expr("is_null", (child,)), ibex.lit(0), ibex.lit(1)))
                                count = Expr("rolling_sum", (ibex.col(input_column(present)), size))
                            else:
                                count = Expr("rolling_count", (child, size))
                            count_name = fresh()
                            partitions.setdefault((partition, ordering), []).append(count.alias(count_name))
                            result = Expr("case", (ibex.col(count_name) >= minimum, result, Expr("null", ())))
                    elif function._op in ("window_shift", "window_diff", "window_ordered_diff"):
                        child, offset = function._args
                        direction = "lag" if offset >= 0 else "lead"
                        if may_have_nulls(child):
                            missing = Expr("is_null", (child,))
                            flag = Expr("case", (missing, ibex.lit(1), ibex.lit(0)))
                            flag_column = ibex.col(input_column(flag))
                            flag_name = fresh()
                            values = partitions.setdefault((partition, ordering), [])
                            values.append(Expr(direction, (flag_column, abs(offset))).alias(flag_name))
                            result = Expr("case", (ibex.col(flag_name) == 1, Expr("null", ()), result))
                        if function._op != "window_shift":
                            result = child - result
                        function = Expr(direction, (child, abs(offset)))
                    # Windows keep the broadcast result. Standalone reductions
                    # collapse the identical values back to one per group.
                    columns[id(expr)] = result if expr._op == "window" else result.first()
                    partitions.setdefault((partition, ordering), []).append(function.alias(name))
                return columns[id(expr)]
            return Expr(expr._op, tuple(rewrite(arg) if isinstance(arg, Expr) else arg for arg in expr._args))

        fields = [rewrite(expr) for expr in fields]
        if inputs:
            frame = frame._append("hstack", tuple(inputs))
        steps = []
        for depth in sorted(stages, reverse=True):
            broadcasts, derived = stages[depth]
            for (keys, ordering), values in broadcasts.items():
                steps.append(("window", (keys, tuple(values), ordering)))
            if derived:
                steps.append(("hstack", tuple(derived)))
        # Different endpoint orders can share a group plan: compare the order
        # keys within each partition and broadcast the winning payloads.
        endpoints = {(keys, ordering) for (keys, ordering), values in partitions.items()
                     if ordering and all(v._args[0]._op in ("first", "last") for v in values)}
        order_counts = Counter(keys for keys, _ in endpoints)
        broadcasts = {}
        for (keys, ordering), values in partitions.items():
            # A row-mapped endpoint can scan even a single ordering. Nested
            # stages may reuse their sorted rows in the following window.
            if (keys, ordering) in endpoints and (order_counts[keys] > 1 or
                    (not stages and all(v._name in broadcast_edges for v in values))):
                order = tuple((ibex.col(key), desc, last) for key, desc, last in ordering)
                for value in values:
                    edge = value._args[0]
                    args = (edge._args[0], edge._op == "last", *order)
                    broadcasts.setdefault((keys, None), []).append(Expr("grouped_endpoint", args).alias(value._name))
            else:
                broadcasts.setdefault((keys, ordering), []).extend(values)
        for (keys, ordering), values in broadcasts.items():
            steps.append(("window", (keys, tuple(values), ordering)))

        def row_local(expr):
            # Only commute elementwise intermediates past the order restore.
            return (expr._op in ("col", "lit", "alias", "cast", "wrap_integer", "+", "-", "*", "/",
                                 "polars_==", "polars_!=", "polars_<", "polars_<=", "polars_>", "polars_>=")
                    and all(row_local(arg) for arg in expr._args if isinstance(arg, Expr)))

        i = 0
        while i < len(steps):
            op, args = steps[i]
            end = i
            if op == "window" and args[2]:
                for j in range(i + 1, len(steps)):
                    next_op, next_args = steps[j]
                    if next_op == "hstack" and all(row_local(expr) for expr in next_args):
                        continue
                    if next_op != "window" or not next_args[2]:
                        break
                    end = j
            if end == i:
                frame = frame._append(op, args)
            else:
                # Break ties in every ordering using the original position.
                # Only restore it once, after the last ordered window.
                row = fresh()
                frame = frame._append("hstack", (Expr("window_row_number", (0,)).alias(row),))
                active_order = None
                for op, args in steps[i:end + 1]:
                    if op == "window":
                        keys, values, ordering = args
                        if ordering != active_order:
                            names, descending, nulls_last = zip(*ordering, (row, False, True))
                            frame = frame.sort(names, descending=descending, nulls_last=nulls_last)
                            active_order = ordering
                        args = (keys, values, None)
                    frame = frame._append(op, args)
                frame = frame.sort(row, nulls_last=True)
            i = end + 1
        return frame, fields

    def _dynamic_group(self, frame, node, schema):
        options = node.options.dynamic
        index = options.index_column
        inputs = self.visitor.get_schema()
        dtype = inputs[index]
        if dtype.base_type() != pl.Datetime:
            raise NotImplementedError("time buckets require a Datetime index")
        if (options.period != options.every or options.start_by != "window_bound"
                or options.closed_window not in ("left", "right")
                or options.label not in ("left", "right", "data_point")):
            raise NotImplementedError("unsupported dynamic window placement or closure")

        def elapsed(duration):
            months, weeks, days, nanos, integer, negative = duration
            if (months or weeks or integer or
                    (days and (nanos or dtype.time_zone not in (None, "UTC")))):
                raise NotImplementedError("time buckets require fixed elapsed intervals")
            value = days * NANOS_PER_DAY + nanos
            if value >= 2**63 or value % NANOS_PER_UNIT[dtype.time_unit]:
                raise NotImplementedError("time bucket interval does not fit the index precision")
            return -value if negative else value

        width, offset = elapsed(options.every), elapsed(options.offset)
        if width <= 0:
            raise NotImplementedError("time buckets require a positive interval")
        occupied = set(inputs) | set(schema)
        def fresh(name):
            while name in occupied:
                name += "_"
            occupied.add(name)
            return name

        keys, order, nulls_last = [], [], []
        for key in node.keys:
            expr = self.expression(key.node)
            if expr._op != "col" or expr._name != key.output_name:
                raise NotImplementedError("computed time-bucket partition keys are unsupported")
            name = expr._name
            if inputs[name] == pl.String:
                # Polars orders partitions by its encoded rows. A UTF-8 field
                # starts with its length, or 254 and a little-endian u32 for
                # longer strings. Null has prefix 255.
                size = Expr("byte_length", (expr,))
                swapped = ibex.lit(0)
                for byte in range(4):
                    part = Expr("floordiv", (size, ibex.lit(256**byte)))
                    swapped = swapped + Expr("floormod", (part, ibex.lit(256))) * ibex.lit(256**(3-byte))
                length_order = Expr("case", (size < ibex.lit(254), size, ibex.lit(254) + swapped))
                prefix = fresh("_ibex_symbol_length")
                frame = frame._append("hstack", (length_order.alias(prefix),))
                order.append(prefix)
                nulls_last.append(True)
            elif inputs[name] not in _INTEGER_LAYOUTS:
                raise NotImplementedError("time-bucket partition keys require strings or integers")
            keys.append(name)
            order.append(name)
            nulls_last.append(inputs[name] == pl.String)

        position = ibex.lit(0)
        if keys:
            frame = frame.sort(order, nulls_last=nulls_last, maintain_order=True)
            pos = fresh("_ibex_partition_row")
            frame = frame._append("window", (keys, (Expr("window_row_number", (0,)).alias(pos),), None))
            position = ibex.col(pos)
        bucket = fresh("_ibex_bucket")
        zone = dtype.time_zone if dtype.time_zone not in (None, "UTC") else ""
        lower = Expr("time_bucket", (ibex.col(index), position, width, offset,
                                     options.closed_window == "right", bool(keys), zone))
        frame = frame._append("hstack", (lower.alias(bucket),))
        fields = [self.named(agg) for agg in node.aggs]
        if any(not field._aggregate for field in fields):
            raise NotImplementedError("time buckets require scalar reductions")
        if options.label == "data_point":
            fields.append(ibex.col(index).first().alias(index))
        frame = self._aggregate_projection(frame, fields, keys=[*keys, bucket], maintain_order=True)
        lower = ibex.col(bucket)
        upper = lower + ibex.lit(width)
        outputs = {index: {"left": lower, "right": upper, "data_point": ibex.col(index)}[options.label]}
        if options.include_boundaries:
            outputs.update(_lower_boundary=lower, _upper_boundary=upper)
        frame = frame.select([outputs[name].alias(name) if name in outputs else ibex.col(name)
                              for name in schema])
        if node.options.slice is not None:
            frame = frame.slice(*node.options.slice)
        return frame

    def _rolling_group_edges(self, frame, node, schema):
        rolling = node.options.rolling
        index = rolling.index_column
        source = self.visitor.view_current_node()
        period = rolling.period
        width = period[3]
        if (node.keys or type(source).__name__ != "MapFunction" or source.function[:2] != ("row_index", index)
                or period != (0, 0, 0, width, True, False) or not 0 < width < 2**63
                or rolling.offset != (0, 0, 0, width, True, True) or rolling.closed_window != "right"):
            raise NotImplementedError("rolling ordered reductions require a trailing generated row index")

        view = self.visitor.view_expression
        masks = {}
        occupied = set(self.visitor.get_schema()) | set(schema)
        inputs = []
        fields = [ibex.col(index)]
        for field in node.aggs:
            agg = view(field.node)
            if type(agg).__name__ != "Agg" or agg.name not in ("first", "last"):
                raise NotImplementedError("rolling group requires explicit sorted endpoints")
            order = view(agg.arguments[0])
            if agg.options not in (None, False):
                raise NotImplementedError("unsupported rolling endpoint options")
            mask = ()
            if type(order).__name__ == "Sort":
                _, nulls_last, descending = order.options
                payload = view(order.expr)
                if type(payload).__name__ == "Filter":
                    predicate = payload.by
                    if predicate not in masks:
                        name = f"_ibex_rolling_mask_{len(masks)}"
                        while name in occupied:
                            name += "_"
                        occupied.add(name)
                        keep = self.expression(predicate)
                        if keep._aggregate or not keep._row_reference:
                            raise NotImplementedError("rolling filter requires a row predicate")
                        inputs.append(keep.alias(name))
                        masks[predicate] = ibex.col(name)
                    mask = (masks[predicate],)
                    payload = view(payload.input)
                key = payload
            elif type(order).__name__ == "SortBy" and len(order.by) == 1:
                _, (nulls_last,), (descending,) = order.sort_options
                payload = view(order.expr)
                key = view(order.by[0])
            else:
                raise NotImplementedError("rolling group requires explicit sorted endpoints")
            if type(payload).__name__ != "Column" or type(key).__name__ != "Column":
                raise NotImplementedError("rolling sorted endpoints require column operands")
            flags = int(agg.name == "last") | (int(descending) << 1) | (int(nulls_last) << 2)
            args = (ibex.col(payload.name), ibex.col(key.name), width, flags, *mask)
            fields.append(Expr("polars_rolling_edge", args).alias(field.output_name))
        if inputs:
            frame = frame._append("hstack", tuple(inputs))
        return frame.select(fields)

    def _exploded_scalar_projection(self, frame, fields):
        view = self.visitor.view_expression
        keys = None
        reductions = []
        literals = []
        projected = []
        occupied = set(self.visitor.get_schema()) | {field.output_name for field in fields}
        for i, field in enumerate(fields):
            window = view(field.node)
            if (type(window).__name__ != "Window" or getattr(window.options, "kind", None) != "explode"
                    or window.order_by is not None):
                raise NotImplementedError("scalar explode projection requires unordered explode windows")
            partition = [view(key) for key in window.partition_by]
            if not partition or any(type(key).__name__ != "Column" for key in partition):
                raise NotImplementedError("scalar explode windows require column partition keys")
            names = [key.name for key in partition]
            if keys is not None and names != keys:
                raise NotImplementedError("scalar explode windows require a shared partition")
            keys = names
            node = window.function
            child = view(node)
            if type(child).__name__ == "Sort":
                node = child.expr
            if not self._scalar_operand(node):
                raise NotImplementedError("explode window requires a scalar reduction or literal")
            expr = self.expression(node)
            name = f"_ibex_explode_{i}"
            while name in occupied:
                name += "_"
            occupied.add(name)
            if type(view(node)).__name__ == "Literal":
                literals.append(expr.alias(name))
            else:
                reductions.append(expr.alias(name))
            projected.append(ibex.col(name).alias(field.output_name))

        if reductions:
            # Explode emits groups in order of first appearance.
            frame, reductions = self._window_fields(frame, reductions, occupied, group_keys=keys,
                                                    reduction=True, maintain_order=True)
            frame = self._aggregate_projection(frame, reductions, keys=keys, maintain_order=True)
        else:
            # Literal-only explode emits one row for any nonempty input.
            frame = frame.head(1)
        if literals:
            frame = frame._append("hstack", tuple(literals))
        return frame.select(projected)

    def _aggregate_projection(self, frame, fields, *, keys=None, maintain_order=False):
        if keys and not fields:
            # A group-by with nothing to aggregate (agg(pl.all().any()) where
            # pl.all() leaves only the key) is its distinct keys.
            return frame.select(list(keys)).unique(maintain_order=maintain_order)

        if keys is None:
            scalars = [field for field in fields if not field._aggregate and not field._row_reference]
            if scalars:
                varying = [field for field in fields if field._aggregate or field._row_reference]
                # A bare NULL needs a concrete storage type in a native projection.
                def stored(field):
                    if field._args[0]._op == "null":
                        return _null_literal(pl.Int64).alias(field._name)
                    return field

                if varying and not any(field._aggregate for field in varying):
                    return frame._append("select", tuple(stored(field) for field in fields))
                # Global reductions set the height. A select of scalars alone
                # has one row even when its input is empty.
                frame = (self._aggregate_projection(frame, varying) if varying else
                         frame.select(ibex.len().alias("_ibex_height")))
                return _select_columns(frame._append("hstack", tuple(stored(f) for f in scalars)),
                                       [f._name for f in fields])

        def needs_projection(expr):
            if expr._op in ("polars_round", "square", "abs", "sqrt", "exp", "floor", "ceil",
                            "string_length", "byte_length", "contains_fragments", "regex_contains", "regex_extract", "from_code_point", "regex_replace", "string_regex_replace",
                            "strip_chars", "strip_chars_start", "strip_chars_end", "string_replace", "is_nan", "time_part", "time_of_day", "==", ">",
                            # when/then/otherwise over reductions, such as the
                            # unsimplified count-guarded sum, and its conditions.
                            "case", "!=", "<", "<=", ">=", "&&", "||", "!", "is_null",
                            "polars_==", "polars_!=", "polars_<", "polars_<=", "polars_>", "polars_>="):
                # Only a function of reductions alone: one that also reads a row
                # value (sum(x > x.mean())) is the outer reduction's argument.
                return expr._aggregate and not expr._row_reference
            return any(needs_projection(arg) for arg in expr._args if isinstance(arg, Expr))
        if not any(expr._aggregate and needs_projection(expr) for expr in fields):
            return (frame.select(fields) if keys is None else
                    frame.group_by(*keys, maintain_order=maintain_order).agg(fields))
        if any(not expr._aggregate or expr._row_reference for expr in fields):
            raise NotImplementedError("aggregate projections require scalar reductions")
        if keys is not None and any(expr._name in keys for expr in fields):
            raise ValueError("aggregate output name conflicts with a grouping key")
        # Evaluate row functions over materialized reductions in the same native plan.
        occupied = set(self.visitor.get_schema()) | {expr._name for expr in fields}
        reductions = []
        def rewrite(expr):
            if expr._aggregate and not needs_projection(expr):
                name = f"_ibex_round_aggregate_{len(reductions)}"
                while name in occupied:
                    name += "_"
                occupied.add(name)
                reductions.append(expr.alias(name))
                return ibex.col(name)
            return Expr(expr._op, tuple(rewrite(arg) if isinstance(arg, Expr) else arg
                                       for arg in expr._args))
        projected = [rewrite(expr).alias(expr._name) for expr in fields]
        if keys is None:
            return frame.select(reductions).select(projected)
        return frame.group_by(*keys, maintain_order=maintain_order).agg(reductions).select(
            [ibex.col(key) for key in keys] + projected)

    def _hstack(self, frame, expressions, output_names, node_id):
        # Polars CSE lifts repeat's length into a WITH_COLUMNS field.
        lengths = {expr._name for expr in expressions if expr._args[0]._op in ("len", "column_len")}
        expressions = tuple(
            Expr("broadcast_length", (expr._args[0],)).alias(expr._name)
            if expr._name in lengths else expr for expr in expressions
        )
        self.frame_length_columns[node_id] = lengths
        if any(expr._aggregate for expr in expressions):
            raise NotImplementedError("reduction broadcasting in HStack is not supported yet")
        if expressions:
            frame = frame._append("hstack", expressions)
        return _select_columns(frame, output_names)

    def _sorted_projection(self, frame, fields):
        """Apply one shared sort, optional reversal and slice to projected values."""
        view = self.visitor.view_expression
        occupied = set(self.visitor.get_schema()) | {field.output_name for field in fields}
        inputs = []
        computed = {}

        def signature(value):
            # Expr equality builds a comparison expression. Compare the typed
            # operands instead, including the sign of floating-point zero.
            if isinstance(value, Expr):
                if value._op == "window":
                    raise NotImplementedError("window expressions inside a sorted slice are unsupported")
                return value._op, tuple(signature(a) for a in value._args)
            return type(value), value.hex() if isinstance(value, float) else value

        def column(expr):
            if not expr._row_reference or expr._aggregate:
                raise NotImplementedError("sorted slices require row-sized expressions")
            if expr._op == "col":
                return expr._name
            key = signature(expr)
            if key not in computed:
                name = f"_ibex_sorted_slice_{len(inputs)}"
                while name in occupied:
                    name += "_"
                occupied.add(name)
                inputs.append(expr.alias(name))
                computed[key] = name
            return computed[key]

        shared = None
        outputs = []
        for field in fields:
            sort = view(field.node)
            sliced = sort if type(sort).__name__ == "Slice" else None
            if sliced is not None:
                sort = view(sliced.input)
            flipped = getattr(sort, "function_data", ()) == ("reverse",)
            if flipped:
                sort = view(sort.input[0])
            if type(sort).__name__ == "SortBy":
                _, last, reverse = sort.sort_options
                order = self._sort_keys(sort.by, reverse, last)
            elif type(sort).__name__ == "Sort":
                if self._scalar_operand(sort.expr):
                    return None
                _, last, reverse = sort.options
                order = self._sort_keys([sort.expr], [reverse], [last])
            else:
                return None
            offset, length = 0, None
            if sliced is not None:
                start, size = view(sliced.offset), view(sliced.length)
                if (type(start).__name__ != "Literal" or type(start.value) is not int
                        or start.dtype not in _INTEGER_LAYOUTS or type(size).__name__ != "Literal"
                        or (size.value is not None and (size.dtype not in _INTEGER_LAYOUTS
                            or type(size.value) is not int or size.value < 0))):
                    raise NotImplementedError("sorted slices require a literal offset and length")
                offset, length = start.value, size.value
            order = tuple((column(k), d, nl) for k, d, nl in order)
            if flipped:
                # Reverse the sorted rows, including their order within a tie.
                row = column(Expr("window_row_number", (0,)))
                order = tuple((k, not d, not nl) for k, d, nl in order) + ((row, True, False),)
            spec = order, offset, length
            if shared is not None and shared != spec:
                raise NotImplementedError("sorted projections require the same ordering and slice")
            shared = spec
            outputs.append(ibex.col(column(self.expression(sort.expr))).alias(field.output_name))

        if inputs:
            frame = frame._append("hstack", tuple(inputs))
        order, offset, length = shared
        names, descending, nulls_last = zip(*order)
        frame = frame.sort(names, descending=descending, nulls_last=nulls_last, maintain_order=True)
        # Adjacent Order + Head/Tail fuses to native TopK. Keep the signed
        # offset for negative slices: their start can precede a short input.
        if length == 0:
            frame = frame.head(0)
        elif offset < 0:
            frame = frame.tail(-offset)
            if length is not None and length < -offset:
                frame = frame.slice(offset, length)
        else:
            if length is not None:
                frame = frame.head(offset + length)
            if offset:
                frame = frame.slice(offset, None)
        return frame.select(outputs)

    def _row_selection(self, node_id, *, drop_height=False):
        """Recognize uniform gather/reverse projections as a single row operation."""
        previous = self.visitor.get_node()
        try:
            self.visitor.set_node(node_id)
            node = self.visitor.view_current_node()
            if type(node).__name__ != "Select" or not node.expr:
                return None
            self.visitor.set_node(node.input)
            operation, operands = None, []
            for named in node.expr:
                value = self.visitor.view_expression(named.node)
                if type(value).__name__ != "Function" or len(value.input) != 1:
                    return None
                data = value.function_data
                if not ((data[0] == "reverse" and len(data) == 1) or
                        (data[0] == "gather_every" and len(data) == 3 and data[2] > 0)):
                    return None
                if operation is not None and data != operation:
                    return None
                if data == ("reverse",) and type(self.visitor.view_expression(value.input[0])).__name__ in ("Sort", "SortBy"):
                    return None  # The sorted projection reverses the tie breaker too.
                operation = data
                operands.append((value.input[0], named.output_name))
            # LazyFrame.gather_every inserts an empty struct solely to carry
            # height, then drops it in a surrounding projection. Remove only
            # that exact wrapper; this does not add user-facing struct support.
            marker = self.visitor.view_current_node()
            marker_schema = self.visitor.get_schema()
            height = "__POLARS_INTERNAL_HEIGHT_COLUMN"
            hidden = []
            if drop_height and type(marker).__name__ == "HStack":
                for named in marker.exprs:
                    value = self.visitor.view_expression(named.node)
                    if (named.output_name == height and type(value).__name__ == "Literal"
                            and value.dtype == pl.Struct({}) and type(value.value) is dict and value.value == {}):
                        hidden.append(named.node)
            if hidden:
                visible = []
                for operand, alias in operands:
                    value = self.visitor.view_expression(operand)
                    if type(value).__name__ == "Column" and value.name == height and alias == height:
                        continue
                    visible.append((operand, alias))
                operands = visible
                frame = self.frame(marker.input)
                self.visitor.set_node(marker.input)
                expressions = tuple(self.named(expr) for expr in marker.exprs if expr.node not in hidden)
                frame, expressions = self._window_fields(frame, expressions, marker_schema)
                frame = self._hstack(frame, expressions, [name for name in marker_schema if name != height], node.input)
            else:
                frame = self.frame(node.input)
            self.visitor.set_node(node.input)
            fields = [self.expression(operand).alias(alias) for operand, alias in operands]
            frame, fields = self._window_fields(frame, fields, [alias for _, alias in operands])
            frame = frame.select(fields)
            if operation[0] == "reverse":
                return frame[::-1]
            return frame.gather_every(operation[2], offset=operation[1])
        finally:
            self.visitor.set_node(previous)

    def _filter_below_prefix_slice(self, input_id, predicate):
        """Apply a filter below a leading string slice it only tests by prefix.

        With c = slice(s, 0, n), c has at most n codepoints, so matching a
        literal of exactly n codepoints anywhere in c (or at either end, or
        exactly) is the same as s starting with it, nulls included. The
        filter then runs before the slice, which only sees surviving rows.
        Any other use of a computed column keeps the original placement.
        """
        projections, current = [], input_id
        while True:
            self.visitor.set_node(current)
            node = self.visitor.view_current_node()
            if type(node).__name__ == "SimpleProjection":
                projections.append(current)
                current = node.input
            elif type(node).__name__ == "HStack":
                break
            else:
                return None
        hstack_id, hstack = current, node
        self.visitor.set_node(hstack.input)
        expressions = tuple(self.named(expr) for expr in hstack.exprs)
        computed = {expr._args[1] for expr in expressions}
        slices = {}
        for expr in expressions:
            value = expr._args[0]
            if value._op != "substring" or len(value._args) != 3:
                continue
            source, offset, length = value._args
            if (source._op == "col" and source._args[0] not in computed and
                    offset._op == "lit" and type(offset._args[0]) is int and offset._args[0] == 0 and
                    length._op == "lit" and type(length._args[0]) is int and length._args[0] >= 0):
                slices[expr._args[1]] = (source._args[0], length._args[0])
        if not slices:
            return None

        def rewrite(expr):
            if expr._op == "like" and expr._args[0]._op == "col" and expr._args[0]._args[0] in slices:
                pattern = expr._args[1]
                text = (_like_literal(pattern._args[0]) if pattern._op == "lit" and
                        isinstance(pattern._args[0], str) else None)
                source, length = slices[expr._args[0]._args[0]]
                if text is None or len(text) != length:
                    raise _NoPrefixRewrite
                escaped = "".join("\\" + char if char in "\\%_" else char for char in text)
                return Expr("like", (ibex.col(source), ibex.lit(escaped + "%")))
            if expr._op == "col" and expr._args[0] in computed:
                raise _NoPrefixRewrite
            return Expr(expr._op, tuple(rewrite(arg) if isinstance(arg, Expr) else arg for arg in expr._args))

        try:
            rewritten = rewrite(predicate)
        except _NoPrefixRewrite:
            return None
        frame = self.frame(hstack.input).filter(rewritten)
        self.visitor.set_node(hstack_id)
        frame = self._hstack(frame, expressions, list(self.visitor.get_schema()), hstack_id)
        for node_id in reversed(projections):
            self.visitor.set_node(node_id)
            frame = _select_columns(frame, self.visitor.get_schema())
        return frame

    def _literal_count(self, node):
        value = self.visitor.view_expression(node)
        if (type(value).__name__ != "Literal" or type(value.value) is not int
                or value.dtype not in _INTEGER_LAYOUTS or value.value < 0):
            raise NotImplementedError("per-group row counts must be non-negative integer literals")
        return value.value

    def _exploded_group_head(self, node):
        """Polars' plan for a per-group row selection: lists, then explode.

        `group_by(keys).head(n)` aggregates `col.slice(0, n).implode()` for
        every other column, and `agg(col.top_k(k)).explode(...)` aggregates
        `col.top_k(k).implode()`; both explode the lists back into rows. Each
        becomes the native per-group `head` (SPEC: head with by), top_k after
        a descending sort with nulls last and NaN above every number, as
        Polars ranks them. A group's top_k values keep no promised order.
        """
        _, exploded, _empty_as_null, _keep_nulls = node.function
        self.visitor.set_node(node.input)
        group = self.visitor.view_current_node()
        if type(group).__name__ != "GroupBy":
            raise NotImplementedError("explode is supported only for per-group head and top_k")
        if group.apply or group.options.slice is not None or any(
                getattr(group.options, name) is not None for name in ("dynamic", "rolling")):
            raise NotImplementedError("unsupported group options for a per-group selection")
        # Keys and aggregates resolve against the group's input.
        self.visitor.set_node(group.input)
        keys = []
        for key in group.keys:
            expr = self.expression(key.node)
            if expr._op != "col" or expr._name != key.output_name:
                raise NotImplementedError("computed or renamed grouping keys are not supported yet")
            keys.append(expr._name)
        heads, top = [], None
        for agg in group.aggs:
            value = self.visitor.view_expression(agg.node)
            if type(value).__name__ != "Agg" or value.name != "implode":
                raise NotImplementedError("explode is supported only for per-group head and top_k")
            inner = self.visitor.view_expression(value.arguments[0])
            inner_kind = type(inner).__name__
            if inner_kind == "Slice":
                column = self.visitor.view_expression(inner.input)
                if (type(column).__name__ != "Column" or column.name != agg.output_name
                        or self._literal_count(inner.offset) != 0):
                    raise NotImplementedError("per-group slices must be head(n) of a column")
                heads.append((column.name, self._literal_count(inner.length)))
            elif (inner_kind == "Function" and inner.function_data == ("top_k", False)
                    and len(inner.input) == 2):
                column = self.visitor.view_expression(inner.input[0])
                if type(column).__name__ != "Column":
                    raise NotImplementedError("top_k is supported only on a column")
                if self.visitor.get_dtype(inner.input[0]) not in (*_INTEGER_LAYOUTS, pl.Float32, pl.Float64):
                    raise NotImplementedError("top_k is supported only on numeric columns")
                top = (column.name, agg.output_name, self._literal_count(inner.input[1]))
            else:
                raise NotImplementedError("explode is supported only for per-group head and top_k")
        outputs = [agg.output_name for agg in group.aggs]
        if sorted(exploded) != sorted(outputs) or len(set(outputs)) != len(outputs):
            raise NotImplementedError("explode must expand every per-group list")
        frame = self.frame(group.input)
        if top is not None:
            if heads or len(group.aggs) != 1:
                raise NotImplementedError("top_k is supported as the only aggregate")
            if group.maintain_order:
                raise NotImplementedError("top_k with maintain_order=True is not supported yet")
            name, output, count = top
            if count == 0:
                raise NotImplementedError("per-group top_k(0) is not supported")
            frame = (frame.select([*keys, name])
                     .sort(name, descending=True, nulls_last=True, maintain_order=True)
                     .group_by(keys).head(count))
            return frame.select([*(ibex.col(key) for key in keys), ibex.col(name).alias(output)])
        counts = {count for _, count in heads}
        if len(counts) != 1:
            raise NotImplementedError("per-group head needs one row count for every column")
        if 0 in counts:
            # Polars explodes each group's empty list into one null row.
            raise NotImplementedError("per-group head(0) is not supported")
        frame = frame.select([*keys, *(name for name, _ in heads)])
        return frame.group_by(keys, maintain_order=group.maintain_order).head(counts.pop())

    def _resident_table(self, node, schema, *, row_number=None, ids=()):
        """The Arrow table a resident DataFrameScan binds, of `schema`'s columns.

        `row_number`, when given, names an extra Int64 column of row positions
        (see `_passthrough_join`). The Categorical columns named in `ids` bind
        as their Polars category ids, compact Int32, instead of a dictionary:
        only for columns nothing but a join reads, since Ibex sees integers.
        """
        if node.selection is not None:
            raise NotImplementedError("DataFrameScan selections are not supported yet")
        for name, dtype in schema.items():
            if dtype != pl.Null and dtype.base_type() not in _SUPPORTED_INPUT_TYPES:
                raise NotImplementedError(f"unsupported resident column {name}: {dtype}")
        # PyDataFrame.select projects column handles, without collecting a
        # lazy query or evaluating user expressions in the Polars engine.
        if schema:
            data = pl.DataFrame._from_pydf(node.df.select(list(schema)))
            # Categorical columns go in as one dictionary whose entries
            # remember their Polars ids, which is also far cheaper than
            # Polars' chunk-by-chunk Arrow export and Ibex's merge of it.
            shared = [name for name in schema if name not in ids and _categories.eligible(data.get_column(name))]
            rest = data.drop([*shared, *ids])
            table = rest.to_arrow() if rest.width else None
            for name in ids:
                column = pa.chunked_array([_categories.ids_as_int32(data.get_column(name))])
                table = pa.table({name: column}) if table is None else table.append_column(name, column)
            for name in shared:
                array, known = _categories.unify(data.get_column(name))
                self.categories.append(known)
                column = pa.chunked_array([array])
                table = pa.table({name: column}) if table is None else table.append_column(name, column)
            table = table.select(list(schema))
        else:
            # Projection pushdown can remove every column from a len-only
            # scan. Arrow/native tables need a column to retain its height.
            height = pl.DataFrame._from_pydf(node.df).height
            table = pa.table({"_ibex_height": pa.nulls(height, type=pa.int64())})
        for index, field in enumerate(table.schema):
            if pa.types.is_null(field.type):
                # Null has no native storage kind. Bind its validity with a concrete carrier.
                table = table.set_column(index, field.name, pa.nulls(table.num_rows, type=pa.int64()))
            elif pa.types.is_timestamp(field.type) or pa.types.is_duration(field.type) or pa.types.is_time(field.type):
                table = table.set_column(index, field.name, prepare_column(table.column(index)))
            elif field.type in _WIDENED_NUMERIC_TYPES and field.type != pa.int32():
                table = table.set_column(index, field.name, table.column(index).cast(_WIDENED_NUMERIC_TYPES[field.type]))
        if row_number is not None:
            height = pl.DataFrame._from_pydf(node.df).height
            table = table.append_column(row_number, pa.array(np.arange(height, dtype=np.int64)))
        return table

    def _passthrough_join(self, node_id, node, schema):
        """A root equality join whose left input is a resident frame, with the
        left columns rebuilt in Polars from row numbers; None when it does not apply.

        The output's left columns are rows of the left frame. The native join
        carries the left keys and one Int64 row number instead, and the result
        takes those rows from the original Polars frame: a filter when the
        row numbers strictly increase (each left row at most once, in order,
        as Ibex's probe emits them), a gather otherwise. That skips exporting
        and re-importing them, and above all the `cat.to` that rebuilding a
        Categorical from Ibex's codes costs, which checks every id against the
        category mapping and dominates a join with millions of output rows of
        a high-cardinality key. The join must be the plan's root, so no later
        step reads the columns.
        """
        how, nulls_equal, slice_, suffix, coalesce, maintain_order = node.options
        if (node_id != self.root or not isinstance(how, str) or how.lower() not in ("inner", "left")
                or slice_ is not None):
            return None
        self.visitor.set_node(node.input_left)
        scan = self.visitor.view_current_node()
        if type(scan).__name__ != "DataFrameScan" or node.input_left in self.nodes or scan.selection is not None:
            return None
        left_columns = dict(self.visitor.get_schema())
        left_on = []
        for named in node.left_on:
            expr = self.expression(named.node)
            if expr._op != "col":
                return None
            left_on.append(expr._name)
        self.visitor.set_node(node.input_right)
        right_columns = tuple(self.visitor.get_schema())
        right_on = []
        for named in node.right_on:
            expr = self.expression(named.node)
            if expr._op != "col":
                return None
            right_on.append(expr._name)
        # Polars' output: every left column, then the right ones (keys only
        # when not coalesced), names the left already has suffixed.
        def layout(columns):
            return list(left_columns) + [name + suffix if name in left_columns else name for name in columns]
        for right_out in ([name for name in right_columns if name not in right_on], list(right_columns)):
            if list(schema) == layout(right_out):
                break
        else:
            return None
        if not any(dtype.base_type() == pl.Categorical for dtype in left_columns.values()):
            return None
        row = "_ibex_join_row"
        while row in left_columns or row in schema:
            row += "_"
        native_left = {name: left_columns[name] for name in dict.fromkeys(left_on)}
        left = ibex.LazyFrame(("table", self._resident_table(scan, native_left, row_number=row)))
        right = self._payload_ids_right(node.input_right, right_on) or self.frame(node.input_right)
        source = pl.DataFrame._from_pydf(scan.df.select(list(left_columns)))
        self.left_rows = (row, source)
        self._check_join_validation()
        return left.join(right, left_on=left_on, right_on=right_on, how=how.lower(),
                         suffix=suffix, nulls_equal=nulls_equal, coalesce=coalesce,
                         maintain_order=maintain_order,
                         _left_columns=tuple(native_left) + (row,), _right_columns=right_columns)

    def _payload_ids_right(self, node_id, right_on):
        """A root join's resident right input with its payload Categoricals as ids, or None.

        Only the join reads that input, and it reads only the keys, so a
        non-key Categorical never needs its labels in Ibex: it binds as its
        Polars ids and comes back as them, needing `cat.to` but no lookup of
        Ibex codes. Compact Int32 storage keeps the ids unwidened.
        """
        if node_id in self.nodes:
            return None
        self.visitor.set_node(node_id)
        scan = self.visitor.view_current_node()
        if type(scan).__name__ != "DataFrameScan" or scan.selection is not None:
            return None
        schema = dict(self.visitor.get_schema())
        data = pl.DataFrame._from_pydf(scan.df.select(list(schema)))
        ids = tuple(name for name, dtype in schema.items()
                    if name not in right_on and dtype.base_type() == pl.Categorical
                    and _categories.ids_fit_int32(data.get_column(name)))
        if not ids:
            return None
        frame = ibex.LazyFrame(("table", self._resident_table(scan, schema, ids=ids)))
        self.nodes[node_id] = frame
        return frame

    def frame(self, node_id):
        if node_id in self.nodes:
            return self.nodes[node_id]
        self.visitor.set_node(node_id)
        try:
            node = self.visitor.view_current_node()
        except (ValueError, OverflowError) as error:
            # As for literals: a node the visitor cannot convert, such as a
            # lazy sink into an in-memory target ("cannot serialize ...").
            raise NotImplementedError(
                f"a plan node Polars cannot show to other engines ({error})") from None
        kind = type(node).__name__
        schema = self.visitor.get_schema()
        if kind == "Sort" and node.slice is not None and len(node.slice) == 3 and node.slice[2] is not None:
            self.sort_pruning_predicates.add(node.slice[2])
        if kind == "Select":
            selected = self._row_selection(node_id)
            if selected is not None:
                self.nodes[node_id] = selected
                return selected
            if ("__POLARS_INTERNAL_HEIGHT_COLUMN" not in schema and
                    all(type(self.visitor.view_expression(expr.node)).__name__ == "Column" for expr in node.expr)):
                selected = self._row_selection(node.input, drop_height=True)
                if selected is not None:
                    self.visitor.set_node(node.input)
                    frame = selected.select([self.named(expr) for expr in node.expr])
                    self.nodes[node_id] = frame
                    return frame
        elif kind == "SimpleProjection" and "__POLARS_INTERNAL_HEIGHT_COLUMN" not in schema:
            selected = self._row_selection(node.input, drop_height=True)
            if selected is not None:
                frame = _select_columns(selected, schema)
                self.nodes[node_id] = frame
                return frame
        if kind == "MapFunction" and node.function and node.function[0] == "explode":
            frame = self._exploded_group_head(node)
        elif kind == "MapFunction" and len(node.function) == 3 and node.function[0] == "row_index":
            _, name, offset = node.function
            frame = self.frame(node.input)
            if frame._source[0] != "table" or frame._steps:
                raise NotImplementedError("row index requires a resident scan with known height")
            if offset + frame._source[1].num_rows > _integer_bounds(schema[name])[1]:
                raise pl.exceptions.ComputeError("row index overflows on dataframe with this height")
            frame = _select_columns(frame._append("hstack", (Expr("window_row_number", (offset,)).alias(name),)), schema)
        elif kind == "MapFunction" and len(node.function) == 2 and node.function[0] == "hint_sorted":
            # A sortedness assertion leaves rows unchanged. Ignore the claim
            # until native metadata propagation is implemented; existing native
            # ordering proofs and general algorithms remain available.
            frame = self.frame(node.input)
            self.frame_length_columns[node_id] = self.frame_length_columns.get(node.input, set())
        elif kind == "Union":
            first, *others = node.inputs
            frame = self.frame(first)._append("union", tuple(self.frame(child) for child in others))
            if node.slice is not None:
                frame = frame.slice(*node.slice)
        elif kind == "Cache":
            # Cache nodes can have different visitor node IDs while sharing
            # one Polars cache identity. Preserve that identity until lowering.
            frame = self.frame(node.input)._append("cache", node.id_)
            self.frame_length_columns[node_id] = self.frame_length_columns.get(node.input, set())
        elif kind == "DataFrameScan":
            frame = ibex.LazyFrame(("table", self._resident_table(node, schema)))
        elif kind == "Scan":
            paths = node.paths
            if node.scan_type[0] != "parquet" or not paths:
                raise NotImplementedError("only local Parquet scans are supported")
            for path in paths:
                if not isinstance(path, str) or "://" in path or Path(path).is_dir():
                    raise NotImplementedError("only local Parquet file paths are supported")
                if _encrypted_parquet_footer(path):
                    raise NotImplementedError("encrypted Parquet files are not supported")
            for name, dtype in schema.items():
                if dtype.base_type() == pl.Duration:
                    raise NotImplementedError("Duration Parquet scans are not supported yet")
                if dtype.base_type() not in _SUPPORTED_INPUT_TYPES:
                    raise NotImplementedError(f"unsupported Parquet column {name}: {dtype}")
            # Then the columns the query does not read (see the helper).
            timestamp_names = tuple(name for name, dtype in schema.items() if dtype.base_type() == pl.Datetime)
            first_schema = _check_parquet_file_columns(paths[0], timestamp_names)
            for path in paths[1:]:
                if _check_parquet_file_columns(path, timestamp_names) != first_schema:
                    raise NotImplementedError("multi-file Parquet scans require matching file schemas")
            options = node.file_options
            if len(paths) > 1 or options.row_index is not None or timestamp_names:
                self.scan_files.update((path, _file_signature(path)) for path in paths)
            for name in ("row_count", "include_file_paths", "hive_options",
                         "column_mapping", "default_values", "deletion_files", "table_statistics"):
                if getattr(options, name) is not None:
                    raise NotImplementedError(f"unsupported scan option {name}")
            if options.rechunk or options.missing_columns_policy != "raise" or options.extra_columns_policy != "raise":
                raise NotImplementedError("unsupported Parquet schema/rechunk policy")
            policy = options.cast_columns_policy
            default_policy = {"integer_upcast": False, "integer_to_float_cast": False,
                              "float_upcast": False, "float_downcast": False,
                              "datetime_nanoseconds_downcast": False, "datetime_microseconds_downcast": False,
                              "datetime_milliseconds_upcast": False, "datetime_microseconds_upcast": False,
                              "datetime_convert_timezone": False, "null_upcast": True,
                              "categorical_to_string": False, "missing_struct_fields": "raise",
                              "extra_struct_fields": "raise"}
            if policy != default_policy:
                raise NotImplementedError("unsupported Parquet cast policy")
            scan_options = json.loads(node.scan_type[1])
            # Polars 2.2 renames `decryption_properties` to `decryption`; Ibex
            # reads no encrypted files, so only its unset value is accepted.
            parallel = scan_options.pop("parallel", None)
            if (parallel not in ("Auto", "Prefiltered", "Columns", "RowGroups", "None") or
                    scan_options != {"schema": None, "low_memory": False, "use_statistics": True, "decryption": None}):
                raise NotImplementedError("unsupported Parquet scan configuration")
            cloud = json.loads(node.scan_type[2]) or {}  # JSON null: no cloud options
            if cloud.get("config") is not None or cloud.get("credential_provider") is not None:
                raise NotImplementedError("cloud scan configuration is not supported")
            ticks = tuple(Expr("timestamp_ticks", (ibex.col(name),)).alias(name) for name in timestamp_names)

            def scan_file(path):
                frame = ibex.scan_parquet(path)
                return frame._append("hstack", ticks) if ticks else frame

            frame = scan_file(paths[0])
            if len(paths) > 1:
                frame = frame._append("union", tuple(scan_file(path) for path in paths[1:]))
            scan_slice = options.n_rows
            if options.row_index is not None:
                import pyarrow.parquet as pq
                name, start = options.row_index
                height = sum(pq.read_metadata(path).num_rows for path in paths)
                if options.n_rows is None:
                    begin, end = 0, height
                else:
                    offset, length = options.n_rows
                    position = offset if offset >= 0 else height + offset
                    begin = min(height, max(0, position))
                    end = min(height, max(0, position + length))
                    scan_slice = (begin, end - begin)
                if end > begin and start + end > _integer_bounds(schema[name])[1]:
                    # Polars can prune overflowing row groups before generating
                    # their indices. A residual predicate alone cannot prove which.
                    if node.predicate is not None:
                        raise NotImplementedError("row index may overflow before Parquet filtering")
                    raise pl.exceptions.ComputeError(f"row index with offset {start} overflows on dataframe with height {height}")
                frame = frame._append("hstack", (Expr("window_row_number", (start,)).alias(name),))
            if scan_slice is not None:
                # head/slice/tail pushed into the scan: (offset, length), with
                # a negative offset counting from the end. It precedes the
                # predicate, as an explicit scan_parquet(n_rows=...) does.
                frame = frame.slice(*scan_slice)
            if node.predicate is not None:
                predicate = self.expression(node.predicate.node)
                frame = (self._column_membership_plan(frame, predicate) if predicate._op == "column_membership"
                         else frame.filter(predicate))
            frame = _select_columns(frame, schema)
        elif kind == "Join" and getattr(node, "predicate", None) is not None:
            # Polars 2.1 exposes a join's fused filter (a cross join with a
            # filter, or an extra predicate on an inequality join); none of
            # the paths below would apply it.
            raise NotImplementedError("join with a fused predicate")
        elif kind == "Join" and isinstance(node.options[0], tuple) and node.options[0][0] == "IEJoin":
            how, nulls_equal, slice_, suffix, coalesce, maintain_order = node.options
            operators = {"Lt": "<", "LtEq": "<=", "Gt": ">", "GtEq": ">="}
            if len(how) != 3 or nulls_equal or coalesce or maintain_order != "none":
                raise NotImplementedError(f"unsupported inequality join options {node.options}")
            comparisons = [op for op in how[1:] if op is not None]
            if len(node.left_on) != len(comparisons) or len(node.right_on) != len(comparisons):
                raise NotImplementedError("unsupported inequality join key layout")
            left, right = self.frame(node.input_left), self.frame(node.input_right)
            if not (_at_most_one_row(left) or _at_most_one_row(right)):
                raise NotImplementedError("inequality joins require an input with at most one row")
            self.visitor.set_node(node.input_left)
            left_columns = tuple(self.visitor.get_schema())
            left_keys = [self.expression(key.node) for key in node.left_on]
            left_types = [self.visitor.get_dtype(key.node) for key in node.left_on]
            self.visitor.set_node(node.input_right)
            right_columns = tuple(self.visitor.get_schema())
            right_keys = [self.expression(key.node) for key in node.right_on]
            right_types = [self.visitor.get_dtype(key.node) for key in node.right_on]
            if any(dtype not in (*_INTEGER_LAYOUTS, pl.Float32, pl.Float64) for dtype in left_types + right_types):
                raise NotImplementedError("inequality join keys currently require numeric operands")
            rename = {name: name + suffix if name in left_columns else name for name in right_columns}
            def rename_right(expr):
                if expr._op == "col":
                    return ibex.col(rename[expr._args[0]])
                return Expr(expr._op, tuple(rename_right(arg) if isinstance(arg, Expr) else arg for arg in expr._args))
            predicates = []
            for op, lhs, rhs in zip(comparisons, left_keys, right_keys):
                operator = operators.get(str(op).split(".")[-1])
                if operator is None or lhs._aggregate or rhs._aggregate:
                    raise NotImplementedError("unsupported inequality join comparison")
                predicates.append(Expr("polars_" + operator, (lhs, rename_right(rhs))))
            self._check_join_validation()
            frame = left.join(right, how="cross", suffix=suffix,
                              _left_columns=left_columns, _right_columns=right_columns).filter(*predicates)
            if slice_ is not None:
                frame = frame.slice(*slice_)
        elif kind == "Join" and isinstance(node.options[0], tuple) and node.options[0][0] == "AsOf":
            frame = directional_asof(self, node, schema, _INTEGER_LAYOUTS)
        elif kind == "Join" and (passed := self._passthrough_join(node_id, node, schema)) is not None:
            frame = passed
        elif kind == "Join":
            how, nulls_equal, slice_, suffix, coalesce, maintain_order = node.options
            if not isinstance(how, str):
                raise NotImplementedError(f"unsupported join options {how}")
            how = how.lower()
            left = self.frame(node.input_left)
            right = self.frame(node.input_right)
            def keys(expressions, input_node):
                """Key column names, and helper columns for aliased keys.

                Polars promotes a filter `b == a` on the join output into an
                extra key pair, the right one aliased (`col("b").alias(
                "__POLARS_JOIN_KEY_0_b")`): the key is then that alias, and `b`
                itself stays in the output. Such a key joins on a copy.
                """
                self.visitor.set_node(input_node)
                result = []
                helpers = []
                for named in expressions:
                    expr = self.expression(named.node)
                    if expr._op != "col":
                        raise NotImplementedError("computed join keys are unsupported")
                    if named.output_name != expr._name:
                        helpers.append(expr.alias(named.output_name))
                        result.append(named.output_name)
                    else:
                        result.append(expr._name)
                return result, tuple(helpers)
            left_on, left_helpers = keys(node.left_on, node.input_left)
            self.visitor.set_node(node.input_left)
            left_columns = tuple(self.visitor.get_schema())
            right_on, right_helpers = keys(node.right_on, node.input_right)
            right_columns = tuple(self.visitor.get_schema())
            if left_helpers or right_helpers:
                if how not in ("inner", "semi", "anti"):
                    raise NotImplementedError(f"aliased keys in a {how} join are unsupported")
                if left_helpers:
                    left = left._append("hstack", left_helpers)
                    left_columns += tuple(helper._name for helper in left_helpers)
                if right_helpers:
                    right = right._append("hstack", right_helpers)
                    right_columns += tuple(helper._name for helper in right_helpers)
            self._check_join_validation()
            frame = left.join(right, left_on=left_on, right_on=right_on, how=how,
                              suffix=suffix, nulls_equal=nulls_equal, coalesce=coalesce,
                              maintain_order=maintain_order, _left_columns=left_columns, _right_columns=right_columns)
            if left_helpers or right_helpers:
                frame = _select_columns(frame, schema)
            if slice_ is not None:
                frame = frame.slice(*slice_)
        elif kind == "Slice":
            frame = self.frame(node.input).slice(node.offset, node.len)
        elif kind == "Distinct":
            keep, subset, maintain_order, slice_ = node.options
            frame = self.frame(node.input).unique(subset, keep=keep, maintain_order=maintain_order)
            if slice_ is not None:
                frame = frame.slice(*slice_)
        elif kind in ("Filter", "SimpleProjection", "Select", "HStack", "GroupBy", "Sort"):
            frame = self.frame(node.input)
            # get_dtype resolves columns against the current visitor node.
            # Resolve expressions against their INPUT, before output aliases
            # or casts can change a column's logical dtype.
            self.visitor.set_node(node.input)
            if kind == "Filter":
                predicate = self.expression(node.predicate.node)
                if predicate._op == "column_membership":
                    frame = self._column_membership_plan(frame, predicate)
                    self.nodes[node_id] = frame
                    return frame
                if self.has_windows:
                    expanded, (predicate,) = self._window_fields(frame, [predicate], schema)
                    if expanded is not frame:
                        frame = _select_columns(expanded.filter(predicate), schema)
                        self.nodes[node_id] = frame
                        return frame
                pushed = self._filter_below_prefix_slice(node.input, predicate)
                frame = pushed if pushed is not None else frame.filter(predicate)
            elif kind == "SimpleProjection":
                frame = _select_columns(frame, schema)
            elif kind == "Select":
                value = self.visitor.view_expression(node.expr[0].node) if node.expr else None
                if (type(value).__name__ in ("Slice", "Sort", "SortBy")
                        or getattr(value, "function_data", ()) == ("reverse",)):
                    ordered = self._sorted_projection(frame, node.expr)
                else:
                    ordered = None
                if ordered is not None:
                    frame = ordered
                elif (len(node.expr) == 1 and getattr(value, "function_data", ()) == ("drop_nans",)
                      and self.visitor.get_dtype(value.input[0]) in (pl.Float32, pl.Float64)):
                    child = self.expression(value.input[0])
                    if child._op != "col":
                        raise NotImplementedError("standalone drop_nans projection requires a column")
                    frame = frame.filter(Expr("is_null", (child,)) | ~Expr("is_nan", (child,))).select(
                        child.alias(node.expr[0].output_name))
                elif type(value).__name__ == "Window" and getattr(value.options, "kind", None) == "explode":
                    frame = self._exploded_scalar_projection(frame, node.expr)
                elif (len(node.expr) == 1 and type(value).__name__ == "Function" and len(value.input) == 1
                        and len(value.function_data) == 2 and value.function_data[0] == "unique"
                        and type(value.function_data[1]) is bool):
                    child = self.expression(value.input[0])
                    if child._aggregate or not child._row_reference:
                        raise NotImplementedError("unique projection requires one row expression")
                    frame = frame.select(child.alias(node.expr[0].output_name)).unique(
                        maintain_order=value.function_data[1])
                else:
                    fields = [self.named(expr) for expr in node.expr]
                    if len(fields) == 1 and fields[0]._args[0]._op == "column_membership":
                        frame = self._column_membership_plan(frame, fields[0]._args[0], output=fields[0]._name)
                    else:
                        frame, fields = self._window_fields(frame, fields, schema, reduction=True)
                        frame = self._aggregate_projection(frame, fields)
            elif kind == "HStack":
                expressions = tuple(self.named(expr) for expr in node.exprs)
                frame, expressions = self._window_fields(frame, expressions, schema)
                frame = self._hstack(frame, expressions, list(schema), node_id)
            elif kind == "GroupBy" and node.options.dynamic is not None and not node.apply:
                frame = self._dynamic_group(frame, node, schema)
            elif kind == "GroupBy" and node.options.rolling is not None and not node.apply:
                frame = self._rolling_group_edges(frame, node, schema)
                if node.options.slice is not None:
                    frame = frame.slice(*node.options.slice)
            elif kind == "GroupBy":
                if node.apply or any(getattr(node.options, name) is not None for name in ("dynamic", "rolling")):
                    raise NotImplementedError("group UDFs and dynamic/rolling groups are unsupported")
                keys = []
                for key in node.keys:
                    expr = self.expression(key.node)
                    if expr._op != "col" or expr._name != key.output_name:
                        raise NotImplementedError("computed or renamed grouping keys are not supported yet")
                    # A float key goes through as-is: native grouping puts every
                    # NaN in one group and -0.0 with 0.0, as Polars does, and
                    # each group keeps its first row's key value.
                    keys.append(expr._name)
                literals = []
                fields = []
                for agg in node.aggs:
                    field = self.named(agg)
                    if field._args[0]._op in ("lit", "typed_null", "decimal_literal"):
                        literals.append(field)
                    else:
                        fields.append(field)
                if literals and not fields:
                    frame = frame.select(keys).unique(maintain_order=node.maintain_order)
                else:
                    frame, fields = self._window_fields(frame, fields, schema, group_keys=keys,
                                                       reduction=True, maintain_order=node.maintain_order)
                    frame = self._aggregate_projection(frame, fields, keys=keys, maintain_order=node.maintain_order)
                if literals:
                    frame = _select_columns(frame._append("hstack", tuple(literals)), schema)
                if node.options.slice is not None:
                    frame = frame.slice(*node.options.slice)
            elif kind == "Sort":
                keys = []
                for key in node.by_column:
                    expr = self.expression(key.node)
                    if expr._op != "col":
                        raise NotImplementedError("computed sort keys are not supported yet")
                    keys.append(expr._name)
                stable, nulls_last, descending = node.sort_options
                frame = frame.sort(keys, descending=descending, nulls_last=nulls_last, maintain_order=stable)
                if node.slice is not None:
                    frame = frame.slice(*node.slice[:2])
        elif kind == "Sink":
            # The sink's file options are not exposed to Python by the plan
            # visitor; IbexEngine.sink_parquet receives them as arguments.
            raise NotImplementedError("lazy sinks are not supported: call "
                                      "lf.sink_parquet(path, engine=IbexEngine()) without lazy=True")
        else:
            raise NotImplementedError(f"unsupported Polars plan node {kind} (node {node_id})")
        self.nodes[node_id] = frame
        return frame

    def compile(self):
        root = self.visitor.get_node()
        self.root = root
        expected = self.visitor.get_schema()
        frame = self.frame(root)
        # Validate the complete supported plan before native input binding.
        lower(frame, validate=True, widen_numeric_inputs=True, validate_only=True)
        prepared_sources = {}
        def prepare_inputs(current):
            source = current._source
            if source[0] == "table":
                key = id(source[1])
                if key not in prepared_sources:
                    prepared_sources[key] = ibex.DataFrame(source[1]).lazy()._source
                source = prepared_sources[key]
            steps = []
            for operation, args in current._steps:
                if operation in ("join", "asof"):
                    args = (prepare_inputs(args[0]), *args[1:])
                elif operation == "union":
                    args = tuple(prepare_inputs(branch) for branch in args)
                steps.append((operation, args))
            return ibex.LazyFrame(source, tuple(steps))
        frame = prepare_inputs(frame)
        result_schema = {}
        source, bindings, scalars, udfs = lower(frame, validate=True, result_schema=result_schema,
                                                widen_numeric_inputs=True)
        return source, bindings, scalars, expected, result_schema, self.categories, self.left_rows, udfs
