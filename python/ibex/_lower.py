# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen
"""Render one complete pipeline; captured values never become source text."""


from datetime import date

import pyarrow as pa

from ._expr import Expr, _identifier, _REDUCTIONS
from ._join import join_layout


_WIDENED_NUMERIC_TYPES = {
    pa.int8(): pa.int64(), pa.int16(): pa.int64(), pa.int32(): pa.int64(),
    pa.uint8(): pa.int64(), pa.uint16(): pa.int64(), pa.uint32(): pa.int64(), pa.float32(): pa.float64(),
}


def _native_decimal(dtype):
    return pa.types.is_decimal128(dtype) and 0 <= dtype.scale <= dtype.precision


def lower(frame, *, validate=False, result_schema=None, widen_numeric_inputs=False,
          validate_only=False, _state=None, _namespace="", _return_parts=False):
    """The native source for `frame`, with its inputs: (source, tables, scalars, udfs).

    `udfs` maps each Python UDF's native name to (function, Ibex result type),
    the form `ibex_pyarrow`'s `udfs=` argument takes.
    """
    outermost = _state is None
    state = _state if _state is not None else {"scalars": {}, "tables": {}, "imports": set(), "next_join": 0,
                                                "udfs": {}, "udf_declarations": {}, "validate_only": validate_only}
    scalars, tables = state["scalars"], state["tables"]
    udfs, udf_declarations = state["udfs"], state["udf_declarations"]
    def internal(name):
        return f"_ibex_{_namespace}{name}"

    # A UDF's declaration needs its arguments' types, so a frame with one is
    # typed even when it is not validated.
    has_udf = _calls_udf(frame)
    if has_udf:
        _check_whole_column_udfs(frame)
    needs_schema = validate or has_udf or any(
        operation in ("unique", "slice", "python_slice", "join", "group_head") or
        (operation == "filter" and any(expr._aggregate for expr in expressions))
        for operation, expressions in frame._steps)
    step_types, schemas = _validate_types(frame, widen_numeric_inputs=widen_numeric_inputs) if needs_schema else ([], [])
    if result_schema is not None:
        result_schema.update(schemas[-1])
    current_types = {}
    broadcast_length = None
    filter_scalars = {}

    def bind(value):
        name = f"_ibex_scalar_{len(scalars)}"
        scalars[name] = value
        return "^" + name

    def render_udf(udf_id, arguments):
        # Declared once per query, as a column function of its arguments' types
        # (SPEC.md Section 11.3); the bridge registers the function under the
        # same name.
        from ._udf import argument_type, lookup
        registered = lookup(udf_id)
        types = []
        for argument in arguments:
            arrow_type = current_types.get(id(argument))
            if arrow_type is None:
                raise NotImplementedError("the type of a UDF argument could not be inferred")
            types.append(argument_type(arrow_type))
        parameters = ", ".join(f"a{index}: Series<{ibex_type}>" for index, ibex_type in enumerate(types))
        declaration = (f"extern fn {registered.name}({parameters}) -> Series<{registered.ibex_type}> "
                       'from "";\n')
        if udf_declarations.setdefault(registered.name, declaration) != declaration:
            raise NotImplementedError(
                f"UDF {getattr(registered.source, '__name__', registered.id)!s} is called with "
                "arguments of different types in one query")
        udfs[registered.name] = (registered.function, registered.ibex_type, registered.elementwise)
        return f"{registered.name}(" + ", ".join(render(argument) for argument in arguments) + ")"

    def render(expr):
        if id(expr) in filter_scalars:
            return filter_scalars[id(expr)]
        op, args = expr._op, expr._args
        if op == "col":
            return _identifier(args[0])
        if op == "lit":
            return bind(args[0])
        if op in ("decimal_literal", "decimal_cast"):
            value, precision, scale = args
            if op == "decimal_literal":
                value = "NULL" if value is None else bind(value)
            else:
                value = render(value)
            return f"Decimal({value}, {precision}, {scale})"
        if op == "alias":
            return render(args[0])
        if op == "broadcast_length":
            return "^" + broadcast_length
        if op == "repeat":
            # A captured scalar is broadcast by the native projection/update
            # operator. Length equality was proved by the Polars adapter.
            return render(args[0])
        if op == "null":
            return "NULL"
        if op == "fill_null":
            return f"coalesce({render(args[0])}, {render(args[1])})"
        if op in ("fill_forward", "fill_backward"):
            return f"{op}({render(args[0])})"
        if op == "case":
            predicate, truthy, falsy = args
            left, right = render(truthy), render(falsy)
            if current_types.get(id(expr)) == pa.float64():
                left, right = f"Float64({left})", f"Float64({right})"
            return f"case {{ {render(predicate)} => {left}, else => {right} }}"
        if op in ("repeat_null", "typed_null"):
            # The unreachable placeholder supplies the null's physical type.
            return f"case {{ true => NULL, else => {render(args[0])} }}"
        if op == "sum":
            # Polars sum returns zero for empty/all-null inputs, as Ibex's does.
            value = render(args[0])
            if current_types.get(id(args[0])) == pa.bool_():
                value = f"Int64({value})"
            return f"sum({value})"
        if op == "nullable_sum":
            # Polars' `when(x.count() > 0).then(x.sum())`, a sum that is null
            # for empty/all-null input, where Ibex's is 0.
            # count() takes a bare column; a computed operand counts through
            # the non-null indicator reduction, as the count op below does.
            operand = render(args[0])
            value = operand
            if current_types.get(id(args[0])) == pa.bool_():
                value = f"Int64({value})"
            if args[0]._op == "col":
                counted = f"count({operand})"
            else:
                counted = f"coalesce(sum(Int64(!is_null({operand}))), {bind(0)})"
            return f"__ibex_null_if_none(sum({value}), {counted})"
        if op == "null_if_nan":
            return f"null_if_nan({render(args[0])})"
        if op in ("null_count", "drop_nans_len"):
            missing = f"(count() - count({render(args[0])}))"
            return missing if op == "null_count" else f"({missing} + count({render(args[1])}))"
        if op == "count":
            if args[0]._op == "col":
                return f"count({render(args[0])})"
            # Native count accepts column names; computed inputs use the same
            # non-null indicator reduction, including zero for empty input.
            return f"coalesce(sum(Int64(!is_null({render(args[0])}))), {bind(0)})"
        if op == "mean":
            return f"mean({render(args[0])}, default = null)"
        if op in ("first", "last", "first_non_null", "last_non_null"):
            native = op.removesuffix("_non_null") if op.endswith("_non_null") else op + "_null"
            if native.endswith("_null"):
                return f"{native}({render(args[0])})"
            return f"{native}({render(args[0])}, default = null)"
        if op in ("polars_min", "polars_max"):
            # Native min/max follow Polars: NaN is skipped unless every value
            # in the group is NaN.
            return f"{op.removeprefix('polars_')}({render(args[0])}, default = null)"
        if op == "temporal_quantile":
            child, probability, method, unit = args
            return f"__ibex_temporal_quantile({render(child)}, {bind(probability)}, {method}, {unit})"
        if op == "numeric_quantile":
            child, probability, method = args
            return f"__ibex_numeric_quantile({render(child)}, {bind(probability)}, {method})"
        if op == "polars_median":
            return f"median({render(args[0])}, default = null)"
        if op == "polars_var":
            value = render(args[0])
            # Polars clips negative roundoff to zero. Keeping the covariance
            # first preserves NaN, and the scalar maximum propagates nulls.
            return f"pmax(cov({value}, {value}, default = null), 0.0)"
        if op == "polars_std":
            return f"std({render(args[0])}, default = null)"
        if op == "polars_corr":
            # Polars' corr is NaN where it is undefined (one complete pair, a
            # constant column, NaN input) and null only without any complete
            # pair: native corr_or_nan, which stays one fused paired aggregate.
            return f"corr_or_nan({render(args[0])}, {render(args[1])})"
        if op == "square":
            value = render(args[0])
            return f"({value} * {value})"
        if op == "n_unique":
            value = render(args[0])
            return f"(count_distinct({value}) + coalesce(max(Int64(is_null({value}))), {bind(0)}))"
        if op == "filtered_n_unique":
            value, predicate = (render(arg) for arg in args)
            selected = f"case {{ {predicate} => {value}, else => NULL }}"
            selected_null = f"case {{ {predicate} => Int64(is_null({value})), else => 0 }}"
            return f"(count_distinct({selected}) + coalesce(max({selected_null}), {bind(0)}))"
        if op == "count_distinct":
            return f"count_distinct({render(args[0])})"
        if op in ("min", "max"):
            return f"{op}({render(args[0])}, default = null)"
        if op in ("len", "column_len"):
            # Supported column-length operands are row expressions, so their
            # length equals the frame's height, independently of null values.
            return "count()"
        if op == "cast":
            names = {pa.float64(): "Float64", pa.int64(): "Int64"}
            return f"{names[args[1]]}({render(args[0])})"
        if op == "polars_round":
            value, decimals, mode = args
            factor = Expr("lit", (10.0 ** decimals,))
            scaled = value * factor
            safe = (scaled > -(2.0 ** 52)) & (scaled < 2.0 ** 52)
            # Native round returns Int64. Sanitize its argument BEFORE the
            # conversion, including when a vector kernel evaluates both arms.
            operand = Expr("case", (safe, scaled, Expr("lit", (0.0,))))
            rounding = "Bankers" if mode == "half_to_even" else "Nearest"
            integer = f"Float64(round({render(operand)}, {rounding}))"
            # Native round returns Int64, so a zero result loses its sign;
            # Polars keeps the operand's. Reflecting the subtraction gives
            # integer itself when it is nonzero and, when it is zero, a zero
            # signed like scaled (-0 - -0 is +0, -0 - +0 is -0), with
            # integer computed once.
            minus_one, zero = bind(-1.0), bind(0.0)
            rounded = f"((({integer} * {minus_one}) - ({render(scaled)} * {zero})) * {minus_one})"
            # Polars returns the original input when scaling overflows or the
            # input is not finite. A safe scaled value rounds to a finite
            # result, and a finite unsafe one divides to a finite result
            # (factor >= 1), so only scaled needs the finiteness test, and each
            # subexpression appears once.
            inf = bind(float("inf"))
            factor_ref = render(factor)
            finite = f"(({render(scaled)} > -{inf}) && ({render(scaled)} < {inf}))"
            return (f"case {{ {render(safe)} => ({rounded} / {factor_ref}), "
                    f"{finite} => ({render(scaled)} / {factor_ref}), else => {render(value)} }}")
        if op == "time_bucket":
            import ibex_pyarrow

            index, position, *options = args
            name = f"__ibex_udf_time_bucket_{len(udfs)}"
            udf_declarations[name] = f'extern fn {name}(t: Series<Int64>, pos: Series<Int64>) -> Series<Int64> from "";\n'
            udfs[name] = None if state["validate_only"] else (
                ibex_pyarrow.bind_time_bucket(*options), "Int64", False)
            return f"{name}({render(index)}, {render(position)})"
        if op == "temporal_arithmetic":
            import ibex_pyarrow

            x, y, operator, unit, floating = args
            name = f"__ibex_udf_temporal_arithmetic_{len(udfs)}"
            rhs = "Float64" if floating else "Int64"
            result = "Float64" if operator == "ratio" else "Int64"
            udf_declarations[name] = f'extern fn {name}(x: Series<Int64>, y: Series<{rhs}>) -> Series<{result}> from "";\n'
            udfs[name] = None if state["validate_only"] else (
                ibex_pyarrow.bind_temporal_arithmetic(operator, unit, floating), result, True)
            return f"{name}({render(x)}, {render(y)})"
        if op in ("date_days", "timestamp_ticks"):
            name = "__ibex_" + op
            kind = "Date" if op == "date_days" else "Timestamp"
            udf_declarations[name] = f'extern fn {name}(s: Series<{kind}>) -> Series<Int64> from "";\n'
            return f"{name}({render(args[0])})"
        if op == "string_to_integer":
            import ibex_pyarrow

            text, base, minimum, maximum, strict = args
            name = f"__ibex_udf_string_to_integer_{len(udfs)}"
            udf_declarations[name] = f'extern fn {name}(s: Series<String>, b: Series<Int64>) -> Series<Int64> from "";\n'
            udfs[name] = None if state["validate_only"] else (
                ibex_pyarrow.bind_string_to_integer(minimum, maximum, strict), "Int64", True)
            return f"{name}({render(text)}, {render(base)})"
        if op == "string_regex_search":
            import ibex_pyarrow

            text, pattern, group, literal, strict, allow_casefold = args
            kind = "Bool" if group < 0 else "String"
            name = f"__ibex_udf_regex_search_{len(udfs)}"
            udf_declarations[name] = f'extern fn {name}(s: Series<String>, p: Series<String>) -> Series<{kind}> from "";\n'
            udfs[name] = None if state["validate_only"] else (
                ibex_pyarrow.bind_regex_search(group, literal, strict, allow_casefold), kind, True)
            return f"{name}({render(text)}, {render(pattern)})"
        if op in ("string_replace", "string_regex_replace"):
            import ibex_pyarrow

            operands, limit = args[:3], args[3]
            regex_mode = op == "string_regex_replace"
            specs = tuple(arg._args[0] if arg._op == "lit" else
                          None if arg._op in ("null", "typed_null") else ... for arg in operands)
            columns = [arg for arg, spec in zip(operands, specs) if spec is ...]
            if not columns:
                text, pattern, replacement = specs
                if pattern is None or (replacement is None and limit < 0):
                    raise NotImplementedError("null scalar string replacement requires Polars error handling")
                if text is None:
                    return render(Expr("typed_null", (Expr("lit", ("",)),)))
                if regex_mode and replacement is not None:
                    raise NotImplementedError("scalar regex replacement requires a string pattern")
                return bind(text if replacement is None else text.replace(pattern, replacement, limit))
            if specs[0] is not ... and specs[1] is not ... and specs[2] is ...:
                raise NotImplementedError("fixed source and pattern with a replacement column")
            # With a fixed pattern, Polars distinguishes a one-row replacement
            # from a column for null values and limits greater than one.
            full_column = specs[1] is not ... and specs[2] is ... and (limit < 0 or limit > 1 or specs[1] is None)
            name = f"__ibex_udf_string_replace_{len(udfs)}"
            parameters = ", ".join(f"x{i}: Series<String>" for i in range(len(columns)))
            udf_declarations[name] = f'extern fn {name}({parameters}) -> Series<String> from "";\n'
            udfs[name] = None if state["validate_only"] else (
                ibex_pyarrow.bind_string_replace(limit, specs, regex_mode, args[4] if regex_mode else False), "String", not full_column)
            return f"{name}(" + ", ".join(render(column) for column in columns) + ")"
        if op == "contains_fragments":
            child, pattern = args
            return f"contains_fragments({render(child)}, {bind(pattern)})"
        if op == "like":
            return f"like({render(args[0])}, {render(args[1])})"
        if op in ("substring", "pad_start", "pad_end", "zfill", "__interp", "regex_escape", "from_code_point", "regex_extract", "regex_contains", "regex_replace", "strip_chars", "strip_chars_start", "strip_chars_end"):
            return op + "(" + ", ".join(render(arg) for arg in args) + ")"
        if op == "string_length":
            return f"length({render(args[0])})"
        if op in ("abs", "sqrt", "exp", "floor", "ceil", "byte_length"):
            return f"{op}({render(args[0])})"
        if op == "window_row_number":
            return f"seq({args[0]})"
        if op == "window_rank":
            child, method, descending = args
            ascending = "false" if descending else "true"
            return f"rank({render(child)}, method = {method}, ascending = {ascending}, na_option = keep)"
        if op in ("lag", "lead", "rolling_mean", "rolling_sum", "rolling_min", "rolling_max", "rolling_count"):
            # The ones whose answer can be missing (the first rows have no
            # previous row; a window may hold only nulls) say so: null.
            stated = ", default = null" if op in ("lag", "lead", "rolling_min", "rolling_max") else ""
            return f"{op}({render(args[0])}, {args[1]}{stated})"
        if op in ("grouped_endpoint", "ordered_diff"):
            operands = [render(args[0])]
            ordering = args[1:]
            if op == "grouped_endpoint":
                operands.append(str(int(args[1])))
                ordering = args[2:]
            for key, descending, nulls_last in ordering:
                operands.extend((render(key), str(int(descending) + 2 * int(nulls_last))))
            return f"__ibex_{op}({', '.join(operands)})"
        if op == "polars_rolling_edge":
            payload, key, width, flags, *mask = args
            operands = [render(payload), render(key), str(width), str(flags), *map(render, mask)]
            return f"__ibex_rolling_edge({', '.join(operands)})"
        if op in ("polars_rolling_sum_by", "polars_rolling_mean_by", "polars_rolling_rank_by", "polars_rolling_avg_rank_by"):
            params = ", ".join(str(value) for value in args[2:])
            return f"__ibex_{op.removeprefix('polars_')}({render(args[0])}, {render(args[1])}, {params})"
        if op in ("polars_rolling_sum", "polars_rolling_mean", "polars_rolling_rank", "polars_rolling_avg_rank"):
            params = ", ".join(str(value) for value in args[1:])
            return f"__ibex_{op.removeprefix('polars_')}({render(args[0])}, {params})"
        if op == "cumsum":
            return f"cumsum({render(args[0])})"
        if op == "time_of_day":
            day = bind(args[1])
            return f"((({render(args[0])} % {day}) + {day}) % {day})"
        if op == "time_part":
            remainder = f"({render(args[0])} % {bind(args[1])})"
            if args[2] == 1:
                return remainder
            # Day ticks fit exactly in Float64, including the last ns of a day.
            return f"Int64(floor({remainder} / {bind(args[2])}))"
        if op in ("year", "month", "day", "log"):
            return f"{op}({render(args[0])})"
        if op in ("pmin", "pmax", "floordiv", "floormod"):
            return f"{op}(" + ", ".join(render(arg) for arg in args) + ")"
        if op == "in_list":
            child, values, decimal_type = args
            needle = render(child)
            dtype = current_types.get(id(child))
            # Direct comparisons keep the engine's range-native scan filter.
            # Above this crossover the cost of parsing the tree dominated
            # even on a five-million-row input in the release measurements.
            if len(values) >= 16384 and child._row_reference and not child._aggregate:
                key_type = {pa.int64(): int, pa.float64(): float, pa.date32(): date,
                            pa.string(): str, pa.large_string(): str}.get(dtype)
                if key_type and all(type(member) is key_type for member in values):
                    from ._udf import argument_type
                    name = f"__ibex_udf_membership_{len(udfs)}"
                    udf_declarations[name] = (
                        f'extern fn {name}(x: Series<{argument_type(dtype)}>) -> Series<Bool> from "";\n')
                    if state["validate_only"]:
                        udfs[name] = None
                    else:
                        import ibex_pyarrow
                        arrow_type = pa.string() if dtype == pa.large_string() else dtype
                        keys = pa.table({"value": pa.array(values, type=arrow_type)})
                        udfs[name] = (ibex_pyarrow.bind_membership(keys), "Bool", True)
                    return f"{name}({needle})"
            floating = (current_types.get(id(child)) == pa.float64()
                        or (not current_types and isinstance(values[0], float)))
            if decimal_type:
                precision, scale = decimal_type
                leaves = [f"({needle} == Decimal({bind(format(v, 'f'))}, {precision}, {scale}))" for v in values]
            else:
                leaves = [(f"__ibex_nan_high_eq({needle}, {bind(v)})" if floating else f"({needle} == {bind(v)})")
                          for v in values]
            while len(leaves) > 1:
                leaves = [f"({leaves[i]} || {leaves[i + 1]})" if i + 1 < len(leaves) else leaves[i]
                          for i in range(0, len(leaves), 2)]
            return leaves[0]
        if op == "is_nan":
            return f"is_nan({render(args[0])})"
        if op == "is_null":
            return f"is_null({render(args[0])})"
        if op == "wrap_integer":
            # Normalize a signed remainder to the logical integer range. Reduce
            # first so even an Int64 aggregate result cannot overflow while
            # adding the offset. Nulls propagate through native arithmetic.
            value = render(args[0])
            bits, signed = args[1:]
            half = 2**(bits - 1) if signed else 0
            modulus, offset = bind(2**bits), bind(2**bits + half)
            normalized = f"((({value} % {modulus}) + {offset}) % {modulus})"
            return f"({normalized} - {bind(half)})" if signed else normalized
        if op.removeprefix("polars_") in ("==", "!=", "<", "<=", ">", ">="):
            # Internal bridge calls lower to a comparison IR policy, preserving
            # Polars' NaN ordering without expanding into scalar case expressions.
            comparison = op.removeprefix("polars_")
            left, right = render(args[0]), render(args[1])
            if not any(current_types.get(id(arg)) == pa.float64() for arg in args):
                return f"({left} {comparison} {right})"
            name = {"==": "eq", "!=": "ne", "<": "lt", "<=": "le", ">": "gt", ">=": "ge"}[comparison]
            return f"__ibex_nan_high_{name}({left}, {right})"
        if op == "!":
            return f"!({render(args[0])})"
        if op == "udf":
            return render_udf(args[0], args[1:])
        if op not in ("+", "-", "*", "/", "==", "!=", "<", "<=", ">", ">=", "&&", "||"):
            raise NotImplementedError(f"unsupported expression: {op}")
        return f"({render(args[0])} {op} {render(args[1])})"

    kind, value = frame._source
    cache_steps = [(index, key) for index, (operation, key) in enumerate(frame._steps)
                   if operation == "cache"]
    first_step = 0
    # A cache over nothing but a Parquet read and plain-column selects shares
    # no computation. Binding the selects materializes the read, and the
    # native engine then aggregates and joins over an in-memory table instead
    # of streaming the file (Q18's lineitem: 15M groups ordered on one
    # thread). Bind the bare read instead, which stays lazy, and let each
    # consumer apply the selects -- the shape of the native PDS-H queries.
    projection_only = bool(cache_steps) and kind == "parquet" and all(
        operation == "select" and all(
            (expr._args[0] if expr._op == "alias" else expr)._op == "col" for expr in expressions)
        for operation, expressions in frame._steps[:cache_steps[-1][0]])
    if projection_only:
        key = cache_steps[-1][1]
        cache_bindings = state.setdefault("cache_bindings", {})
        prefix = '' if "parquet" in state["imports"] else 'extern fn parquet::read(path: String) -> DataFrame from "parquet.hpp";\n'
        state["imports"].add("parquet")
        if key not in cache_bindings:
            name = f"_ibex_cache_{len(cache_bindings)}"
            cache_bindings[key] = name
            prefix += f"let {name} = parquet::read({bind(value)});\n"
        source = cache_bindings[key]
    elif cache_steps:
        index, key = cache_steps[-1]
        cache_bindings = state.setdefault("cache_bindings", {})
        prefix = ""
        if key not in cache_bindings:
            cached_input = frame.__class__(frame._source, frame._steps[:index])
            (prefix, cached_source), _, _, _ = lower(
                cached_input, validate=validate, widen_numeric_inputs=widen_numeric_inputs,
                _state=state, _namespace=_namespace, _return_parts=True)
            name = f"_ibex_cache_{len(cache_bindings)}"
            cache_bindings[key] = name
            prefix += f"let {name} = {cached_source};\n"
        source = cache_bindings[key]
        first_step = index + 1
    elif kind == "parquet":
        prefix = '' if "parquet" in state["imports"] else 'extern fn parquet::read(path: String) -> DataFrame from "parquet.hpp";\n'
        state["imports"].add("parquet")
        source = "parquet::read(" + bind(value) + ")"
    elif kind == "bound":
        prefix = ""
        tables[internal("input")] = value.capsule
        source = internal("input")
    elif kind == "table":
        prefix = ""
        # Empty Tables yield no batches in the existing bridge. A typed empty
        # RecordBatch retains schema instead of falling back to list inference.
        tables[internal("input")] = value if value.num_rows else pa.RecordBatch.from_arrays(
            [column.combine_chunks() for column in value.columns], schema=value.schema
        )
        source = internal("input")
    else:
        raise NotImplementedError(f"unsupported source: {kind}")
    for index, (operation, expressions) in enumerate(frame._steps):
        if index < first_step or operation == "cache":
            continue
        current_types = step_types[index] if validate or has_udf else {}
        def hoist_reductions(reductions):
            """Compute `reductions` ({id: Expr}) once over the current input.

            Every reduction reads the same input. Share both the input and its
            one-row aggregate; scalar bindings preserve nulls and broadcast
            without an extra join or eager Python read. `render` then writes
            each hoisted reduction as its scalar until `filter_scalars` is
            cleared at the end of the step.
            """
            nonlocal prefix, source
            shared = internal(f"filter_input_{index}")
            aggregate = internal(f"filter_aggregate_{index}")
            occupied = set(schemas[index]) if schemas else set()
            names = []
            for i in range(len(reductions)):
                name = internal(f"filter_value_{index}_{i}")
                while name in occupied:
                    name += "_"
                occupied.add(name)
                names.append(name)
            fields = ", ".join(f"{name} = {render(expr)}"
                               for name, expr in zip(names, reductions.values()))
            prefix += f"let {shared} = {source};\n"
            prefix += f"let {aggregate} = {shared}[select {{ {fields} }}];\n"
            for key, name in zip(reductions, names):
                prefix += f'let {name} = scalar({aggregate}, "{name}");\n'
                filter_scalars[key] = "^" + name
            source = shared

        def contains_reduction(expr):
            return any(isinstance(arg, Expr) and (arg._op in _REDUCTIONS or contains_reduction(arg))
                       for arg in expr._args)

        def inner_reductions(expr, found, inside=False):
            """Collect the reductions nested inside another reduction of `expr`."""
            if expr._op in _REDUCTIONS:
                if inside:
                    if contains_reduction(expr):
                        raise NotImplementedError("reductions nested more than one level are not supported yet")
                    found.setdefault(id(expr), expr)
                    return
                inside = True
            for arg in expr._args:
                if isinstance(arg, Expr):
                    inner_reductions(arg, found, inside)

        if operation == "filter":
            reductions = {}
            def collect_reductions(expr):
                if expr._op in _REDUCTIONS:
                    if any(arg._aggregate for arg in expr._args if isinstance(arg, Expr)):
                        raise NotImplementedError("nested reductions are not supported yet")
                    reductions.setdefault(id(expr), expr)
                else:
                    for arg in expr._args:
                        if isinstance(arg, Expr):
                            collect_reductions(arg)
            for expr in expressions:
                collect_reductions(expr)
            if reductions:
                hoist_reductions(reductions)
            predicate = " && ".join(f"({render(expr)})" for expr in expressions)
            filter_scalars.clear()
            source += "[filter " + predicate + "]"
        elif operation == "union":
            sources = [source]
            for branch in expressions:
                namespace = f"union_{state.get('next_union', 0)}_"
                state["next_union"] = state.get("next_union", 0) + 1
                (branch_prefix, branch_source), _, _, _ = lower(
                    branch, validate=validate, widen_numeric_inputs=widen_numeric_inputs,
                    _state=state, _namespace=namespace, _return_parts=True)
                prefix += branch_prefix
                sources.append(branch_source)
            if len(sources) > 1:
                source = f"rbind({', '.join(sources)})"
        elif operation == "asof":
            other, left_keys, right_keys, strategy, exact = expressions
            namespace = f"asof_{state['next_join']}_"
            state["next_join"] += 1
            (right_prefix, right_source), _, _, _ = lower(other, validate=validate,
                widen_numeric_inputs=widen_numeric_inputs, _state=state, _namespace=namespace, _return_parts=True)
            prefix += right_prefix
            pairs = ", ".join(f"{_identifier(l)} = {_identifier(r)}" for l, r in zip(left_keys, right_keys))
            join = {"backward": "asof join", "forward": "forward asof join", "nearest": "nearest join"}[strategy]
            strict = "" if exact else " strict"
            source = (f'(as_timeframe({source}, "{left_keys[0]}") {join} '
                      f'as_timeframe({right_source}, "{right_keys[0]}") on {{ {pairs} }}{strict})')
        elif operation == "join":
            other, left_on, right_on, how, suffix, nulls_equal, coalesce, maintain_order, left_visible, right_visible = expressions
            join_id = state["next_join"]
            state["next_join"] += 1
            (right_prefix, right_source), _, _, _ = lower(other, validate=validate, widen_numeric_inputs=widen_numeric_inputs,
                _state=state, _namespace=f"join_{join_id}_", _return_parts=True)
            prefix += right_prefix
            right_columns = _validate_types(other, widen_numeric_inputs=widen_numeric_inputs)[1][-1]
            # The current output schema is computed below, so recover the left
            # schema from the preceding step (or the join's input frame).
            before = frame.__class__(frame._source, frame._steps[:index])
            left_columns = _validate_types(before, widen_numeric_inputs=widen_numeric_inputs)[1][-1]
            # Without a name both sides carry (other than a key spelled alike on
            # both), the join needs no renaming: it is emitted over the inputs'
            # own names. Native join passes -- semi-join pushdown, filter
            # pushdown into a join, join reordering -- look for a Join directly
            # under its parent, and the renaming selects (copy updates) hid
            # every adapter join from them: Q21 kept its orders semi join above
            # the supplier and nation joins. Ordered, float-keyed (NaN keys
            # need the flag/value pair below) and right/full/cross joins keep
            # the renaming lowering, as does a folded key the output must still
            # read from the right.
            shared = set(left_columns) & set(right_columns)
            direct = (maintain_order == "none" and how in ("inner", "left", "semi", "anti") and
                      all(left_columns[key] != pa.float64() for key in left_on) and
                      all(name in left_on and name in right_on and left_on.index(name) == right_on.index(name)
                          for name in shared) and
                      (how in ("semi", "anti") or coalesce or not shared))
            if direct:
                native_kind = {"inner": ""}.get(how, how + " ")
                source = (f"(({source}) {native_kind}join ({right_source}) on {{ "
                          + ", ".join(f"{_identifier(l)} = {_identifier(r)}" if l != r else _identifier(l)
                                      for l, r in zip(left_on, right_on))
                          + " }" + (" nulls equal" if nulls_equal else "") + ")")
                visible_left = left_columns if left_visible is None else {name: left_columns[name] for name in left_visible}
                visible_right = right_columns if right_visible is None else {name: right_columns[name] for name in right_visible}
                fields = [_identifier(output) if output == name else f"{_identifier(output)} = {_identifier(name)}"
                          for output, side, name, paired in join_layout(visible_left, visible_right, left_on, right_on,
                                                                        how, coalesce, suffix)]
                if not fields:
                    fields.append("_ibex_join_height = 0")
                source += f"[select {{ {', '.join(fields)} }}]"
                continue
            occupied = set(left_columns) | set(right_columns)
            def fresh(role):
                name = f"_ibex_join_{join_id}_{role}"
                while name in occupied:
                    name += "_"
                occupied.add(name)
                return name
            left_names = {name: fresh(f"l_{i}") for i, name in enumerate(left_columns)}
            right_names = {name: fresh(f"r_{i}") for i, name in enumerate(right_columns)}
            left_fields = [f"{_identifier(alias)} = {_identifier(name)}" for name, alias in left_names.items()]
            right_fields = [f"{_identifier(alias)} = {_identifier(name)}" for name, alias in right_names.items()]
            left_row, right_row = fresh("left_row"), fresh("right_row")
            if maintain_order != "none":
                left_fields.append(f"{_identifier(left_row)} = seq()")
                if how not in ("semi", "anti"):
                    right_fields.append(f"{_identifier(right_row)} = seq()")
            left_source = source + f"[select {{ {', '.join(left_fields)} }}]"
            right_source += f"[select {{ {', '.join(right_fields)} }}]"
            mapped, left_updates, right_updates = [], [], []
            for key_index, (left_key, right_key) in enumerate(zip(left_on, right_on)):
                lkey, rkey = left_names[left_key], right_names[right_key]
                if left_columns[left_key] == pa.float64():
                    ln, rn = fresh(f"ln_{key_index}"), fresh(f"rn_{key_index}")
                    lv, rv = fresh(f"lv_{key_index}"), fresh(f"rv_{key_index}")
                    for updates, key, flag, value in ((left_updates, lkey, ln, lv), (right_updates, rkey, rn, rv)):
                        updates += [f"{_identifier(flag)} = is_nan({_identifier(key)})",
                                    f"{_identifier(value)} = case {{ is_nan({_identifier(key)}) => 0.0, else => {_identifier(key)} }}"]
                    mapped += [(ln, rn), (lv, rv)]
                else:
                    mapped.append((lkey, rkey))
            if left_updates:
                left_source += f"[update {{ {', '.join(left_updates)} }}]"
                right_source += f"[update {{ {', '.join(right_updates)} }}]"
            native_kind = {"inner": "", "full": "outer ", "cross": "cross "}.get(how, how + " ")
            source = f"(({left_source}) {native_kind}join ({right_source})"
            if mapped:
                source += " on { " + ", ".join(f"{_identifier(l)} = {_identifier(r)}" for l, r in mapped) + " }"
                if nulls_equal:
                    source += " nulls equal"
            source += ")"
            if maintain_order != "none":
                order = [left_row] if how in ("semi", "anti") else (
                    [right_row, left_row] if maintain_order in ("right", "right_left") else [left_row, right_row])
                source += "[order { " + ", ".join(_identifier(name) + " asc" for name in order) + " }]"
            visible_left = left_columns if left_visible is None else {name: left_columns[name] for name in left_visible}
            visible_right = right_columns if right_visible is None else {name: right_columns[name] for name in right_visible}
            fields = []
            for output, side, name, paired in join_layout(visible_left, visible_right, left_on, right_on, how, coalesce, suffix):
                value = _identifier(right_names[name]) if side == "right" else _identifier(left_names[name])
                if side == "coalesce":
                    other = _identifier(right_names[paired])
                    if visible_left.get(name) in (pa.string(), pa.large_string()):
                        # Either side may be stored categorical and the other
                        # not (a repetitive key column is dictionary encoded on
                        # import); coalesce needs one type, so both read as String.
                        value, other = f"String({value})", f"String({other})"
                    value = f"coalesce({value}, {other})"
                fields.append(f"{_identifier(output)} = {value}")
            if not fields:
                fields.append("_ibex_join_height = 0")
            source += f"[select {{ {', '.join(fields)} }}]"
        elif operation == "window":
            keys, fields, ordering = expressions
            if ordering:
                row = internal(f"window_row_{index}")
                while row in schemas[index]:
                    row += "_"
                terms = []
                for order, reverse, last in ordering:
                    direction = "desc" if reverse else "asc"
                    null_order = direction if last else direction + "_nulls_first"
                    terms.append(f"{_identifier(order)} {null_order}")
                # Native order is stable. This is the first sort in this window,
                # so input order already breaks ties. Keep row for the restore.
                source += (f"[update {{ {row} = seq() }}]"
                           f"[order {{ {', '.join(terms)} }}]")
            assignments = ", ".join(f"{_identifier(expr._name)} = {render(expr)}" for expr in fields)
            partition = ", ".join(_identifier(key) for key in keys)
            by = f", by {{ {partition} }}" if keys else ""
            source += f"[update {{ {assignments} }}{by}]"
            if ordering:
                columns = ", ".join(_identifier(name) for name in schemas[index])
                source += f"[order {{ {row} asc }}][select {{ {columns} }}]"
        elif operation == "aggregate":
            keys, aggregates = expressions
            nested = {}
            for expr in aggregates:
                inner_reductions(expr, nested)
            if nested:
                # The inner value is per group, not one scalar to hoist.
                raise NotImplementedError("reductions nested inside a grouped reduction are not supported yet")
            # Keep the complete aggregate in one native operator. The lowerer
            # places scalar coalesce corrections after reduction, not per row.
            fields = ", ".join(_identifier(name) for name in keys)
            fields += ", " + ", ".join(f"{_identifier(expr._name)} = {render(expr)}" for expr in aggregates)
            source += f"[select {{ {fields} }}, by {{ {', '.join(_identifier(name) for name in keys)} }}]"
        elif operation in ("slice", "python_slice"):
            edge = _slice_edge(operation, expressions)
            if edge is not None:
                # A prefix or suffix slice is a native head/tail, which the
                # planner can fuse with an order into a top-k and which
                # needs no row-number column or input height.
                clause, count = edge
                if clause is not None:
                    source += f"[{clause} {min(count, 2**63 - 1)}]"
                continue
            columns = schemas[index]
            row = f"_ibex_slice_row_{index}"
            while row in columns:
                row += "_"
            row_ref = _identifier(row)
            int_max = 2**63 - 1
            def bounded(value):
                return min(int_max, max(-2**63, value))
            if operation == "slice":
                offset, length = expressions
                needs_height = offset < 0
            else:
                start, stop, step = expressions
                needs_height = step < 0 or any(value is not None and value < 0 for value in (start, stop))
            if needs_height:
                shared, height = internal(f"slice_input_{index}"), internal(f"slice_height_{index}")
                prefix += f"let {shared} = {source};\n"
                prefix += f"let {height} = scalar({shared}[select {{ _ibex_slice_count = count() }}]);\n"
                source = shared
                height_ref = "^" + height
            def positive_bound(value):
                if value >= 0:
                    return str(bounded(value))
                candidate = f"({height_ref} + ({bind(bounded(value))}))"
                return f"(case {{ {candidate} < 0 => 0, else => {candidate} }})"
            if operation == "slice":
                begin = positive_bound(offset)
                predicates = [f"{row_ref} >= {begin}"]
                if length is not None:
                    # Polars clips the requested interval, including any part
                    # before row zero. Compute offset+length in Python first,
                    # so extreme bounds cannot overflow native Int64 arithmetic.
                    end = offset + length
                    if offset >= 0:
                        predicates.append(f"{row_ref} < {min(end, int_max)}")
                    elif end < 0:
                        predicates.append(f"{row_ref} < {positive_bound(end)}")
                reverse = False
            elif step > 0:
                begin = positive_bound(start or 0)
                predicates = [f"{row_ref} >= {begin}"]
                if stop is not None:
                    predicates.append(f"{row_ref} < {positive_bound(stop)}")
                predicates.append(f"({row_ref} - {begin}) % {min(step, int_max)} == 0")
                reverse = False
            else:
                def negative_bound(value, default):
                    if value is None:
                        return default
                    if value >= 0:
                        candidate = str(bounded(value))
                        return f"(case {{ {candidate} >= {height_ref} => {height_ref} - 1, else => {candidate} }})"
                    candidate = f"({height_ref} + ({bind(bounded(value))}))"
                    return f"(case {{ {candidate} < -1 => -1, else => {candidate} }})"
                begin = negative_bound(start, f"({height_ref} - 1)")
                end = negative_bound(stop, "(-1)")
                predicates = [f"{row_ref} <= {begin}", f"{row_ref} > {end}",
                              f"({begin} - {row_ref}) % {min(-step, int_max)} == 0"]
                reverse = True
            source += f"[update {{ {row_ref} = seq() }}][filter {' && '.join(predicates)}]"
            if reverse:
                source += f"[order {{ {row_ref} desc }}]"
            source += f"[select {{ {', '.join(_identifier(name) for name in columns)} }}]"
        elif operation == "unique":
            subset, keep, maintain_order = expressions
            columns = schemas[index]
            keys = tuple(columns) if subset is None else subset
            fields = ", ".join(_identifier(name) for name in columns)
            # Native grouping puts every NaN in one group and -0.0 with 0.0,
            # as Polars does, and keeps each group's first-row key value.
            if set(keys) == set(columns) and keep in ("any", "first"):
                source += f"[distinct {{ {fields} }}]"
                continue
            occupied = set(columns)
            def temporary(role):
                name = f"_ibex_unique_{index}_{role}"
                while name in occupied:
                    name += "_"
                occupied.add(name)
                return name
            row = temporary("row")
            updates = [f"{_identifier(row)} = seq()"]
            group_keys = []
            for key_index, name in enumerate(keys):
                key = temporary(f"key_{key_index}")
                updates.append(f"{_identifier(key)} = {_identifier(name)}")
                group_keys.append(key)
            ordinal, count = temporary("ordinal"), temporary("count")
            edge = "last_null" if keep == "last" else "first_null"
            aggregates = [_identifier(name) for name in group_keys]
            aggregates += [f"{_identifier(name)} = {edge}({_identifier(name)})" for name in columns]
            position = "max" if keep == "last" else "min"
            aggregates += [f"{_identifier(ordinal)} = {position}({_identifier(row)})",
                           f"{_identifier(count)} = count()"]
            source += f"[update {{ {', '.join(updates)} }}]"
            source += f"[select {{ {', '.join(aggregates)} }}, by {{ {', '.join(_identifier(name) for name in group_keys)} }}]"
            if keep == "none":
                source += f"[filter {_identifier(count)} == 1]"
            # Stable order is permitted when maintain_order=False too. For
            # keep=last, order by the selected row's original position.
            source += f"[order {{ {_identifier(ordinal)} asc }}][select {{ {fields} }}]"
        elif operation == "group_head":
            keys, count, maintain_order = expressions
            columns = schemas[index]
            by = ", ".join(_identifier(name) for name in keys)
            fields = ", ".join(_identifier(name) for name in columns)
            count = min(count, 2**63 - 1)
            if not maintain_order:
                # Native grouped head keeps each group's first rows in the
                # current row order (SPEC: head with by).
                source += f"[head {count}, by {{ {by} }}][select {{ {fields} }}]"
                continue
            occupied = set(columns)
            def temporary(role):
                name = f"_ibex_group_head_{index}_{role}"
                while name in occupied:
                    name += "_"
                occupied.add(name)
                return _identifier(name)
            row, first = temporary("row"), temporary("first")
            # Polars explodes one list per group: groups in first-occurrence
            # order, each group's rows together, in input order.
            source += (f"[update {{ {row} = seq() }}][head {count}, by {{ {by} }}]"
                       f"[update {{ {first} = min({row}) }}, by {{ {by} }}]"
                       f"[order {{ {first} asc, {row} asc }}][select {{ {fields} }}]")
        elif operation == "sort":
            names, descending, nulls_last = expressions
            order = []
            for name, reverse, last in zip(names, descending, nulls_last):
                # Polars puts nulls first unless told otherwise, under either
                # direction: native `*_nulls_first`. NaN needs nothing: native
                # order puts every NaN above +inf, as Polars does (SPEC 3.5,
                # Null Keys).
                direction = "desc" if reverse else "asc"
                order.append(f"{_identifier(name)} {direction if last else direction + '_nulls_first'}")
            source += f"[order {{ {', '.join(order)} }}]"
        elif operation == "hstack":
            if any(expr._args[0]._op == "broadcast_length" for expr in expressions):
                # Share the input before extracting its height. The native
                # scalar binding then broadcasts in the same pipeline call.
                shared = internal(f"repeat_input_{index}")
                broadcast_length = internal(f"repeat_length_{index}")
                prefix += f"let {shared} = {source};\n"
                prefix += f"let {broadcast_length} = scalar({shared}[select {{ _ibex_repeat_count = count() }}]);\n"
                source = shared
            if len(expressions) == 1:
                expr = expressions[0]
                source += f"[update {{ {_identifier(expr._name)} = {render(expr)} }}]"
                continue
            # A Polars HStack reads all fields from the input schema. Stage
            # values under fresh names before assigning any output aliases.
            occupied = set(schemas[index]) if validate else {expr._name for expr in expressions}
            temporary_names = []
            for field_index, expr in enumerate(expressions):
                name = f"_ibex_hstack_{index}_{field_index}"
                while name in occupied:
                    name += "_"
                occupied.add(name)
                temporary_names.append(name)
            fields = ", ".join(f"{_identifier(name)} = {render(expr)}" for name, expr in zip(temporary_names, expressions))
            assignments = ", ".join(f"{_identifier(expr._name)} = {_identifier(name)}" for name, expr in zip(temporary_names, expressions))
            source += f"[update {{ {fields} }}][update {{ {assignments} }}]"
        else:
            if operation == "select":
                # A reduction of a row expression that itself reduces, such as
                # Polars' rewrite of filter(x > x.mean()).select(len()) into
                # (x > x.mean()).sum(): compute the inner reduction first.
                nested = {}
                for expr in expressions:
                    inner_reductions(expr, nested)
                if nested:
                    hoist_reductions(nested)
            # Native select assignments are sequential. Python projections
            # read the input schema, so stage expressions if an earlier alias
            # would shadow a column used by a later expression.
            def references(expr):
                if expr._op == "col":
                    return {expr._args[0]}
                return set().union(*(references(arg) for arg in expr._args if isinstance(arg, Expr)))

            inputs = [references(expr) for expr in expressions]
            assigned = set()
            shadowed = False
            for expr, names in zip(expressions, inputs):
                shadowed |= bool(assigned & names)
                assigned.add(expr._name)
            if operation == "select" and shadowed and not any(expr._aggregate for expr in expressions):
                occupied = assigned | set().union(*inputs)
                temporary_names = []
                for field_index in range(len(expressions)):
                    name = f"_ibex_select_{index}_{field_index}"
                    while name in occupied:
                        name += "_"
                    occupied.add(name)
                    temporary_names.append(name)
                fields = ", ".join(f"{_identifier(name)} = {render(expr)}" for name, expr in zip(temporary_names, expressions))
                source += f"[select {{ {fields} }}]"
                fields = ", ".join(f"{_identifier(expr._name)} = {_identifier(name)}" for name, expr in zip(temporary_names, expressions))
                source += f"[select {{ {fields} }}]"
                continue
            def field(expr):
                # An identity field is a bare column: `a = a` lowers to a copy
                # update that reads `a` even when a later select drops it, so
                # the scan keeps decoding it (Q13's o_comment, which then could
                # not be filtered inside the page decoder).
                value = expr._args[0] if expr._op == "alias" else expr
                if (operation == "select" and value._op == "col" and value._args[0] == expr._name
                        and id(expr) not in filter_scalars):
                    return _identifier(expr._name)
                return f"{_identifier(expr._name)} = {render(expr)}"
            fields = ", ".join(field(expr) for expr in expressions)
            source += f"[{operation} {{ {fields} }}]"
            filter_scalars.clear()
    if outermost:
        # The UDFs' declarations open the program, ahead of every use.
        prefix = "".join(udf_declarations.values()) + prefix
    return ((prefix, source) if _return_parts else prefix + source + ";"), tables, scalars, udfs


def _calls_udf(frame):
    """Whether any expression of `frame`, or of a frame it joins, calls a UDF."""
    def walk(value):
        if isinstance(value, Expr):
            return value._op == "udf" or any(walk(arg) for arg in value._args)
        if isinstance(value, (list, tuple)):
            return any(walk(item) for item in value)
        if hasattr(value, "_steps") and hasattr(value, "_source"):
            return _calls_udf(value)
        return False
    return any(walk(expressions) for _, expressions in frame._steps)


def whole_column_udf(value):
    """The first UDF in `value` (an Expr, or a list or tuple of them) that is not elementwise."""
    from ._udf import lookup

    if isinstance(value, Expr):
        if value._op == "udf" and not lookup(value._args[0]).elementwise:
            return lookup(value._args[0])
        values = value._args
    elif isinstance(value, (list, tuple)):
        values = value
    else:
        return None
    for item in values:
        found = whole_column_udf(item)
        if found is not None:
            return found
    return None


def refuse_per_group_udf(udf, where):
    """Raise for a UDF that is not elementwise used where Polars calls it per group."""
    name = getattr(udf.source, "__name__", udf.id)
    raise NotImplementedError(
        f"UDF {name!s} is not elementwise, so it would be called per group in {where}; "
        "declare it with is_elementwise=True if a row's result depends on that row alone")


def _check_whole_column_udfs(frame):
    """Refuse a UDF that is not elementwise where Polars would call it per group.

    Polars calls a non-elementwise function once per group inside a grouped
    aggregation or `over`; Ibex would call it once over the whole column and
    give a different answer, so such a query is refused instead.
    """
    def nested_windows(value):
        if isinstance(value, Expr):
            if value._op == "window" and value._args[1]:
                udf = whole_column_udf(value._args[0])
                if udf is not None:
                    refuse_per_group_udf(udf, "a window (over)")
            for arg in value._args:
                nested_windows(arg)
        elif isinstance(value, (list, tuple)):
            for item in value:
                nested_windows(item)
        elif hasattr(value, "_steps") and hasattr(value, "_source"):
            _check_whole_column_udfs(value)

    for operation, expressions in frame._steps:
        if operation in ("aggregate", "window") and expressions[0]:
            udf = whole_column_udf(expressions[1])
            if udf is not None:
                refuse_per_group_udf(udf, "a grouped aggregation" if operation == "aggregate"
                                     else "a window (over)")
        nested_windows(expressions)


def _slice_edge(operation, expressions):
    """Return (clause, count) for a slice that keeps a prefix or a suffix.

    clause is "head" or "tail", or None when the slice keeps every row.
    Returns None when the slice needs row positions.
    """
    if operation == "slice":
        offset, length = expressions
        if offset == 0:
            return (None, 0) if length is None else ("head", length)
        # Polars clips [h + offset, h + offset + length) to the input, so
        # a negative offset whose interval reaches the end is a suffix.
        if offset < 0 and (length is None or offset + length >= 0):
            return ("tail", -offset)
        return None
    start, stop, step = expressions
    if step != 1:
        return None
    if start is None or start == 0:
        if stop is None:
            return (None, 0)
        return ("head", stop) if stop >= 0 else None
    if start < 0 and stop is None:
        return ("tail", -start)
    return None


def _validate_types(frame, *, widen_numeric_inputs=False):
    """Check the prototype's supported types without decoding input rows."""
    kind, value = frame._source
    if kind == "parquet":
        import pyarrow.parquet as pq
        schema = pq.read_schema(value)
    elif kind == "bound":
        schema = value.table.schema
    else:
        schema = value.schema
    # The compatible frontend exposes strings as Arrow large_utf8, matching
    # the reference frame's Arrow boundary even for utf8 source buffers.
    columns = {name: pa.large_string() if dtype == pa.string() or pa.types.is_dictionary(dtype) else dtype
               for name, dtype in zip(schema.names, schema.types)}
    if widen_numeric_inputs:
        # The Polars adapter retains logical types in its visitor/output
        # schema. Native Parquet decoding already widens narrow numeric types.
        columns = {name: pa.int64() if pa.types.is_time(dtype) else _WIDENED_NUMERIC_TYPES.get(dtype, dtype)
                   for name, dtype in columns.items()}
    numeric = (pa.int64(), pa.float64())
    supported = numeric + (pa.uint32(), pa.bool_(), pa.string(), pa.large_string(), pa.date32())

    type_map = {}
    step_types = []
    schemas = []

    def dtype(expr):
        result = infer(expr)
        type_map[id(expr)] = result
        return result

    def infer(expr):
        op, args = expr._op, expr._args
        if op == "time_bucket":
            if any(dtype(arg) != pa.int64() for arg in args[:2]):
                raise TypeError("time buckets require an integer index and partition position")
            return pa.int64()
        if op == "temporal_arithmetic":
            if dtype(args[0]) != pa.int64() or dtype(args[1]) not in (pa.int64(), pa.float64()):
                raise TypeError("temporal arithmetic requires integer ticks and a numeric operand")
            return pa.float64() if args[2] == "ratio" else pa.int64()
        if op == "date_days" and dtype(args[0]) == pa.date32():
            return pa.int64()
        if op == "timestamp_ticks" and pa.types.is_timestamp(columns[args[0]._name]):
            return pa.int64()
        if op == "col":
            if args[0] not in columns:
                raise ValueError(f"column not found: {args[0]}")
            result = columns[args[0]]
            if result not in supported and not _native_decimal(result):
                raise NotImplementedError(f"column type {result} is not supported yet")
            return result
        if op == "lit":
            return pa.large_string() if isinstance(args[0], str) else pa.scalar(args[0]).type
        if op in ("decimal_literal", "decimal_cast"):
            if op == "decimal_cast":
                dtype(args[0])
            return pa.decimal128(args[1], args[2])
        if op == "alias":
            return dtype(args[0])
        if op == "udf":
            from ._udf import lookup
            for argument in args[1:]:
                dtype(argument)
            return lookup(args[0]).arrow_type
        if op == "null":
            return pa.null()
        if op in ("fill_forward", "fill_backward"):
            return dtype(args[0])
        if op == "fill_null":
            left, right = (dtype(arg) for arg in args)
            if left == right or pa.types.is_null(right):
                return left
            if pa.types.is_null(left):
                return right
            raise NotImplementedError("fill_null requires operands of the same native type")
        if op == "case":
            if dtype(args[0]) != pa.bool_():
                raise TypeError("conditional predicate must be Boolean")
            left, right = dtype(args[1]), dtype(args[2])
            if left == right:
                return left
            if pa.types.is_null(left):
                return right
            if pa.types.is_null(right):
                return left
            if left in numeric and right in numeric:
                return pa.float64()
            raise NotImplementedError("conditional branches must have compatible types")
        if op in ("repeat", "repeat_null", "broadcast_length", "typed_null"):
            return dtype(args[0])
        if op in ("first", "last", "first_non_null", "last_non_null"):
            result = dtype(args[0])
            if not args[0]._row_reference:
                raise NotImplementedError(f"{op} currently requires a row expression")
            if result == pa.date32() and op.endswith("_non_null"):
                raise NotImplementedError("null-skipping Date edge reductions are unsupported by Ibex")
            return result
        if op == "temporal_quantile":
            if dtype(args[0]) not in (pa.date32(), pa.int64()):
                raise NotImplementedError("temporal quantiles require dates or integer ticks")
            return pa.int64()
        if op == "numeric_quantile":
            if dtype(args[0]) not in (pa.int64(), pa.float64()):
                raise NotImplementedError("quantiles require Int64 or Float64 values")
            return pa.float64()
        if op in ("polars_median", "polars_std", "polars_var"):
            if dtype(args[0]) not in (pa.int64(), pa.float64()) or not args[0]._row_reference:
                raise NotImplementedError(f"{op.removeprefix('polars_')} requires a numeric row expression")
            return pa.float64()
        if op == "polars_corr":
            if any(dtype(arg) not in (pa.int64(), pa.float64()) or not arg._row_reference for arg in args):
                raise NotImplementedError("corr requires two numeric row expressions")
            return pa.float64()
        if op == "square":
            if dtype(args[0]) != pa.float64():
                raise NotImplementedError("squaring requires a floating expression")
            return pa.float64()
        if op in ("polars_min", "polars_max"):
            if dtype(args[0]) != pa.float64() or not args[0]._row_reference:
                raise NotImplementedError("NaN-aware extrema require a floating row expression")
            return pa.float64()
        if op == "n_unique":
            if dtype(args[0]) not in (pa.int64(), pa.bool_(), pa.string(), pa.large_string()) or not args[0]._row_reference:
                raise NotImplementedError("distinct count currently requires integer, Boolean or string rows")
            return pa.uint32()
        if op == "count_distinct":
            dtype(args[0])
            return pa.int64()
        if op == "filtered_n_unique":
            if (dtype(args[0]) not in (pa.int64(), pa.float64(), pa.bool_(), pa.string(), pa.large_string()) or
                    not args[0]._row_reference or args[0]._aggregate or
                    dtype(args[1]) != pa.bool_() or args[1]._aggregate):
                raise NotImplementedError("filtered distinct count requires row values and a row-local Boolean predicate")
            return pa.uint32()
        if op in ("sum", "nullable_sum", "mean", "min", "max"):
            result = dtype(args[0])
            if (op in ("min", "max") and args[0]._row_reference
                    and (result in (pa.string(), pa.large_string()) or _native_decimal(result))):
                return result
            if op in ("sum", "nullable_sum") and result == pa.bool_() and args[0]._row_reference:
                return pa.uint32()
            if result not in numeric or not args[0]._row_reference:
                raise NotImplementedError(f"{op} currently requires an Int64 or Float64 row expression")
            return pa.float64() if op == "mean" else result
        if op in ("count", "column_len"):
            dtype(args[0])
            if not args[0]._row_reference:
                raise NotImplementedError(f"{op} currently requires a row expression")
            return pa.uint32()
        if op == "len":
            return pa.uint32()
        if op == "cast":
            original = dtype(args[0])
            target = args[1]
            if target == pa.int64() and original in (pa.bool_(), pa.uint32()):
                return target
            if target != pa.float64() or original not in numeric:
                raise NotImplementedError("only numeric casts to Float64 are supported by this adapter")
            return target
        if op == "string_to_integer":
            if dtype(args[0]) not in (pa.string(), pa.large_string()) or not pa.types.is_integer(dtype(args[1])):
                raise TypeError("integer parsing requires string values and integer bases")
            return pa.int64()
        if op == "string_regex_search":
            if any(dtype(arg) not in (pa.string(), pa.large_string()) for arg in args[:2]):
                raise TypeError("regex search requires two strings")
            return pa.bool_() if args[2] < 0 else pa.large_string()
        if op in ("string_replace", "string_regex_replace"):
            if any(dtype(arg) not in (pa.string(), pa.large_string(), pa.null()) for arg in args[:3]):
                raise NotImplementedError("literal replacement requires string operands")
            return pa.large_string()
        if op == "contains_fragments":
            if dtype(args[0]) not in (pa.string(), pa.large_string()):
                raise TypeError("string matching requires a string operand")
            return pa.bool_()
        if op in ("pad_start", "pad_end", "zfill"):
            if dtype(args[0]) not in (pa.string(), pa.large_string()) or not pa.types.is_integer(dtype(args[1])):
                raise TypeError("string padding requires a string and integer width")
            return pa.large_string()
        if op in ("regex_escape", "__interp"):
            if any(dtype(arg) not in (pa.string(), pa.large_string(), pa.null()) for arg in args):
                raise TypeError("expected string operands")
            return pa.large_string()
        if op == "from_code_point":
            if not pa.types.is_integer(dtype(args[0])):
                raise TypeError("from_code_point requires an integer")
            return pa.large_string()
        if op == "regex_extract":
            if any(dtype(arg) not in (pa.string(), pa.large_string()) for arg in args[:2]) or dtype(args[2]) != pa.int64():
                raise TypeError("regex_extract requires two strings and an integer group")
            return pa.large_string()
        if op == "regex_replace":
            if any(dtype(arg) not in (pa.string(), pa.large_string()) for arg in args[:3]) or dtype(args[3]) != pa.int64():
                raise TypeError("regex_replace requires three strings and an integer limit")
            return pa.large_string()
        if op in ("like", "regex_contains"):
            if any(dtype(arg) not in (pa.string(), pa.large_string()) for arg in args):
                raise TypeError("string matching requires string operands")
            return pa.bool_()
        if op in ("strip_chars", "strip_chars_start", "strip_chars_end"):
            if any(dtype(arg) not in (pa.string(), pa.large_string()) for arg in args):
                raise TypeError("strip_chars requires string operands")
            return pa.large_string()
        if op == "substring":
            if dtype(args[0]) not in (pa.string(), pa.large_string()) or any(
                    dtype(arg) != pa.int64() for arg in args[1:]):
                raise TypeError("substring requires a string and integer offset/length")
            return pa.large_string()
        if op in ("string_length", "byte_length"):
            if dtype(args[0]) not in (pa.string(), pa.large_string()):
                raise TypeError("string length requires a string operand")
            return pa.int64()
        if op in ("abs", "sqrt", "exp", "floor", "ceil"):
            if dtype(args[0]) != pa.float64():
                raise TypeError(f"{op} requires a floating-point operand")
            return pa.float64()
        if op == "polars_round":
            if dtype(args[0]) != pa.float64():
                raise TypeError("floating rounding requires a floating-point operand")
            return pa.float64()
        if op == "null_if_nan":
            if dtype(args[0]) != pa.float64():
                raise TypeError("null_if_nan requires a floating-point operand")
            return pa.float64()
        if op in ("null_count", "drop_nans_len"):
            for arg in args:
                dtype(arg)
                if arg._op != "col":
                    raise NotImplementedError("native validity counts require materialized columns")
            return pa.uint32()
        if op == "is_nan":
            if dtype(args[0]) != pa.float64():
                raise TypeError("is_nan requires a floating-point operand")
            return pa.bool_()
        if op in ("time_part", "time_of_day"):
            if dtype(args[0]) != pa.int64():
                raise TypeError("clock extraction requires Int64 nanoseconds")
            return pa.int64()
        if op in ("year", "month", "day"):
            if dtype(args[0]) != pa.date32():
                raise NotImplementedError(f"{op} extraction currently requires Date input")
            return pa.int64()
        if op == "log":
            if dtype(args[0]) != pa.float64():
                raise TypeError("log requires a floating-point operand")
            return pa.float64()
        if op == "column_membership":
            raise NotImplementedError("whole-column membership requires a direct filter or single projection")
        if op == "in_list":
            dtype(args[0])
            return pa.bool_()
        if op in ("floordiv", "floormod"):
            if any(dtype(arg) not in (pa.int64(), pa.int32()) for arg in args):
                raise NotImplementedError(f"{op} requires integer operands")
            return pa.int64()
        if op in ("pmin", "pmax"):
            types = {dtype(arg) for arg in args}
            if len(types) != 1 or next(iter(types)) not in (pa.int64(), pa.float64()):
                raise NotImplementedError(f"{op} requires Int64 or Float64 operands of one type")
            return types.pop()
        if op == "is_null":
            dtype(args[0])
            return pa.bool_()
        if op == "window_row_number":
            return pa.int64()
        if op == "polars_rolling_edge":
            dtype(args[1])
            if len(args) == 5 and dtype(args[4]) != pa.bool_():
                raise TypeError("rolling filter requires a Boolean predicate")
            return dtype(args[0])
        if op in ("grouped_endpoint", "ordered_diff"):
            for key, _, _ in (args[2:] if op == "grouped_endpoint" else args[1:]):
                dtype(key)
            return dtype(args[0])
        if op == "window_rank":
            dtype(args[0])
            return pa.float64() if args[1] == "average" else pa.int64()
        if op in ("polars_rolling_rank", "polars_rolling_avg_rank", "polars_rolling_rank_by", "polars_rolling_avg_rank_by"):
            dtype(args[0])
            if op.endswith("_by"):
                dtype(args[1])
            return pa.float64() if "avg_rank" in op else pa.int64()
        if op in ("polars_rolling_mean_by", "polars_rolling_sum_by"):
            dtype(args[1])
            value = dtype(args[0])
            return pa.float64() if op == "polars_rolling_mean_by" else value
        if op in ("rolling_mean", "polars_rolling_mean"):
            dtype(args[0])
            return pa.float64()
        if op in ("cumsum", "lag", "lead", "rolling_sum", "rolling_min", "rolling_max", "rolling_count", "polars_rolling_sum"):
            return dtype(args[0])
        if op == "window":
            raise NotImplementedError("nested windows and windows in this context are unsupported")
        if op == "wrap_integer":
            if dtype(args[0]) != pa.int64():
                raise TypeError("integer wrapping requires an integral native expression")
            return pa.int64()
        if op == "!":
            if dtype(args[0]) != pa.bool_():
                raise TypeError("logical negation requires a Boolean expression")
            return pa.bool_()
        left, right = dtype(args[0]), dtype(args[1])
        if op in ("&&", "||"):
            if left != pa.bool_() or right != pa.bool_():
                raise TypeError("logical operators require Boolean expressions")
            return pa.bool_()
        if op.removeprefix("polars_") in ("==", "!=", "<", "<=", ">", ">="):
            if all(t == pa.int64() or _native_decimal(t) for t in (left, right)):
                return pa.bool_()
            if left != right and not (left in (*numeric, pa.uint32()) and right in (*numeric, pa.uint32())):
                raise NotImplementedError("comparison between these types is not supported yet")
            return pa.bool_()
        if left not in numeric or right not in numeric:
            raise NotImplementedError("arithmetic currently requires Int64 or Float64 expressions")
        return pa.float64() if pa.float64() in (left, right) or op == "/" else pa.int64()

    for operation, expressions in frame._steps:
        type_map = {}
        keys, key_types = (), []
        if operation == "asof":
            other = expressions[0]
            columns = {**columns, **_validate_types(other, widen_numeric_inputs=widen_numeric_inputs)[1][-1]}
            step_types.append(type_map)
            schemas.append(dict(columns))
            continue
        if operation == "join":
            other, left_on, right_on, how, suffix, nulls_equal, coalesce, maintain_order, left_visible, right_visible = expressions
            right = _validate_types(other, widen_numeric_inputs=widen_numeric_inputs)[1][-1]
            for name in columns:
                dtype(Expr("col", (name,)))
            for name in left_on:
                dtype(Expr("col", (name,)))
            if any(dtype_ not in supported for dtype_ in right.values()):
                raise NotImplementedError("unsupported right join column type")
            for name in right_on:
                if name not in right:
                    raise ValueError(f"right join key not found: {name}")
            for left_key, right_key in zip(left_on, right_on):
                if columns[left_key] != right[right_key]:
                    raise NotImplementedError("join key types must have the same native representation")
            visible_left = columns if left_visible is None else {name: columns[name] for name in left_visible}
            visible_right = right if right_visible is None else {name: right[name] for name in right_visible}
            layout = join_layout(visible_left, visible_right, left_on, right_on, how, coalesce, suffix)
            columns = {output: (right[name] if side == "right" else columns[name]) for output, side, name, _ in layout}
            if not columns:
                columns = {"_ibex_join_height": pa.int64()}
            step_types.append(type_map)
            schemas.append(dict(columns))
            continue
        if operation in ("aggregate", "window"):
            keys, expressions = expressions[:2]
            key_types = [dtype(Expr("col", (name,))) for name in keys]
        elif operation == "union":
            for branch in expressions:
                other = _validate_types(branch, widen_numeric_inputs=widen_numeric_inputs)[1][-1]
                if list(columns.items()) != list(other.items()):
                    raise NotImplementedError("union inputs require matching native schemas")
            step_types.append(type_map)
            schemas.append(dict(columns))
            continue
        elif operation in ("slice", "python_slice", "cache"):
            step_types.append(type_map)
            schemas.append(dict(columns))
            continue
        elif operation == "unique":
            subset, keep, maintain_order = expressions
            for name in columns:
                dtype(Expr("col", (name,)))
            if subset is not None:
                for name in subset:
                    dtype(Expr("col", (name,)))
            step_types.append(type_map)
            schemas.append(dict(columns))
            continue
        elif operation == "group_head":
            keys = expressions[0]
            for name in (*keys, *columns):
                dtype(Expr("col", (name,)))
            columns = {name: columns[name] for name in keys} | {
                name: value for name, value in columns.items() if name not in keys}
            step_types.append(type_map)
            schemas.append(dict(columns))
            continue
        elif operation == "sort":
            for name in expressions[0]:
                dtype(Expr("col", (name,)))
            step_types.append(type_map)
            schemas.append(dict(columns))
            continue
        types = [dtype(expr) for expr in expressions]
        if any(pa.types.is_null(result) for result in types):
            raise NotImplementedError("untyped null outputs require an explicit supported dtype")
        step_types.append(type_map)
        if operation == "filter":
            if any(result != pa.bool_() for result in types):
                raise TypeError("filter requires Boolean predicates")
        elif operation == "aggregate":
            columns = dict(zip(keys, key_types)) | dict(zip((expr._name for expr in expressions), types))
        elif operation == "select":
            columns = dict(zip((expr._name for expr in expressions), types))
        else:
            columns.update(zip((expr._name for expr in expressions), types))
        schemas.append(dict(columns))
    if not schemas:
        schemas.append(dict(columns))
    return step_types, schemas
