# SPDX-License-Identifier: AGPL-3.0-only
# Copyright (C) 2026 Bob Jansen
"""`ibex_polars.udf`: a Python function as a Polars expression IbexEngine runs natively.

Polars' plan visitor never shows the function of a `map_batches` or
`map_elements` expression, so IbexEngine cannot run those. A plugin-function
expression is visible: `udf` builds one naming the `ibex_pyarrow` module, which
exports the plugin symbols Polars needs at plan time, with the UDF's id and
this process's token as its kwargs. The adapter recognizes the expression and
runs the function as an Ibex column function. A Polars engine refuses to run it
(plans/extern-series-arguments-plan.md, Slice 3.2).
"""

import functools
import io
import os
import pickle

import polars as pl
import pyarrow as pa

from ibex import _udf

# Polars dtype -> (plugin function name, pyarrow type registered with ibex._udf)
_RESULT_TYPES = {
    pl.Int64: ("ibex_udf_int64", pa.int64()),
    pl.Float64: ("ibex_udf_float64", pa.float64()),
    pl.Boolean: ("ibex_udf_bool", pa.bool_()),
    pl.String: ("ibex_udf_string", pa.string()),
    pl.Date: ("ibex_udf_date", pa.date32()),
    pl.Datetime("ns"): ("ibex_udf_datetime", pa.timestamp("ns")),
}

PLUGIN_NAMES = frozenset(name for name, _ in _RESULT_TYPES.values())


def plugin_path():
    """The library Polars loads for these expressions: the native bridge module."""
    import ibex_pyarrow
    return ibex_pyarrow.__file__


def _series_adapter(function):
    """What the bridge calls: pyarrow arrays in as `pl.Series`, Arrow out."""
    def call(*arrays):
        result = function(*(pl.Series(array) if isinstance(array, (pa.Array, pa.ChunkedArray))
                            else array for array in arrays))
        if isinstance(result, pl.Series):
            return result.to_arrow()
        return result
    return call


def _plugin_expression(function_name, arguments, kwargs, elementwise):
    from polars.plugins import register_plugin_function

    # Without use_abs_path Polars shortens a library under sys.prefix (an
    # installed wheel) to a relative path, which udf_from_plugin cannot match.
    return register_plugin_function(plugin_path=plugin_path(), function_name=function_name,
                                    args=arguments, kwargs=kwargs, is_elementwise=elementwise,
                                    use_abs_path=True)


def udf(function, return_dtype, *, is_elementwise=False):
    """A Python function of `pl.Series` as a column expression IbexEngine runs natively.

    `function` receives each argument as a `pl.Series`, nulls included, and
    returns one value per row as a `pl.Series` (or anything `pyarrow.array`
    accepts) of `return_dtype`: one of pl.Int64, pl.Float64, pl.Boolean,
    pl.String, pl.Date and pl.Datetime("ns"). Constants go in through a closure
    or `functools.partial`.

    `is_elementwise` means what it means for `map_batches`. By default the
    function is called once over all the rows the expression sees, so it may
    use other rows (`x - x.mean()`), and Polars' optimizer does not move
    filters past it; it is refused in a grouped aggregation or `over`, where
    Polars would call it per group. `is_elementwise=True` declares that a row's
    result depends on that row alone and that the function may run
    concurrently: IbexEngine may call it once per range of rows on several
    threads, which pays off for NumPy work that releases the GIL. The returned
    callable takes expressions (or column names)::

        capped = ibex_polars.udf(lambda x: x.clip(-0.05, 0.05), pl.Float64)
        lf.with_columns(capped(pl.col("ret")).alias("ret_capped")).collect(engine=IbexEngine())

    The expression runs only on IbexEngine; a Polars engine reports so.
    """
    check_plugin_abi()
    # A dtype class compares equal to its instances (pl.Int64 == pl.Int64()).
    match = next((entry for key, entry in _RESULT_TYPES.items() if return_dtype == key), None)
    if match is None:
        supported = ", ".join(str(key) for key in _RESULT_TYPES)
        raise TypeError(f"unsupported UDF return dtype {return_dtype!r}; use one of {supported}")
    function_name, arrow_type = match
    registered = _udf.register(function, arrow_type, frontend="polars", adapt=_series_adapter,
                               elementwise=is_elementwise)
    kwargs = {"id": registered.id, "process": _udf.PROCESS_TOKEN}

    def call(*arguments):
        if not arguments:
            raise TypeError("a UDF takes at least one column argument")
        expressions = [pl.col(argument) if isinstance(argument, str) else argument
                       for argument in arguments]
        return _plugin_expression(function_name, expressions, kwargs, registered.elementwise)

    call.__name__ = getattr(function, "__name__", "udf")
    return call


class _KwargsUnpickler(pickle.Unpickler):
    """Plain values only: the kwargs arrive inside a plan, which may come from anywhere."""

    def find_class(self, module, name):
        raise pickle.UnpicklingError(f"refusing to load {module}.{name} from a UDF expression")


def udf_from_plugin(function_data):
    """The registered UDF a visitor `ffi_plugin` expression names, or None if it is not one.

    `function_data` is the visitor's `('ffi_plugin', path, name, kwargs, elementwise)`.
    Raises ValueError for an `ibex_polars.udf` expression this process cannot
    run: one made in another process (its id would name another function here)
    or one whose id is unknown.
    """
    if len(function_data) < 4 or function_data[0] != "ffi_plugin":
        return None
    path, name, raw_kwargs = function_data[1], function_data[2], function_data[3]
    if name not in PLUGIN_NAMES or os.path.realpath(path) != os.path.realpath(plugin_path()):
        return None
    try:
        kwargs = _KwargsUnpickler(io.BytesIO(bytes(raw_kwargs))).load()
    except Exception as error:
        raise ValueError(f"unreadable ibex_polars.udf expression: {error}") from None
    if not isinstance(kwargs, dict) or not isinstance(kwargs.get("id"), int) \
            or not isinstance(kwargs.get("process"), str):
        raise ValueError("malformed ibex_polars.udf expression")
    if kwargs["process"] != _udf.PROCESS_TOKEN:
        raise ValueError("this ibex_polars.udf expression was created in another process; "
                         "build it again here")
    try:
        return _udf.lookup(kwargs["id"])
    except KeyError:
        raise ValueError(f"unknown ibex_polars.udf id {kwargs['id']}") from None


def plugin_abi_problem():
    """Why this Polars cannot carry `ibex_polars.udf` expressions, or None.

    Builds one probe expression, with a Float64 and a String argument, and
    checks every step the feature relies on: Polars loads the plugin and
    resolves its schema (the version handshake and the field ABI; under plugin
    version 0.0, Polars 2.2.0 refuses String arguments), and the plan visitor
    shows it as `Function` with function_data `('ffi_plugin', <this module>,
    <name>, <kwargs>, <elementwise>)` and both inputs, with kwargs the
    restricted unpickler reads back.
    """
    kwargs = {"id": 0, "process": _udf.PROCESS_TOKEN}
    try:
        probe = _plugin_expression("ibex_udf_float64", [pl.col("a"), pl.col("s")], kwargs, True)
        frame = pl.LazyFrame({"a": [1.0], "s": ["x"]}).select(probe.alias("b"))
        schema = frame.collect_schema()
    except Exception as error:  # Polars' plugin and planning errors vary by version
        first_line = str(error).strip().splitlines()[0] if str(error).strip() else ""
        return f"Polars cannot resolve the plugin expression ({type(error).__name__}: {first_line})"
    if schema != pl.Schema({"b": pl.Float64}):
        return f"the plugin expression resolves to {schema}, not Float64"
    try:
        visitor = frame._ldf.visit()
        value = visitor.view_expression(visitor.view_current_node().expr[0].node)
    except Exception as error:
        return f"the plan visitor cannot show the plugin expression ({type(error).__name__}: {error})"
    data = getattr(value, "function_data", None)
    if (type(value).__name__ != "Function" or not isinstance(data, tuple) or len(data) < 5
            or data[0] != "ffi_plugin"):
        return f"the plan visitor shows the plugin expression as {type(value).__name__} {data!r}"
    if os.path.realpath(data[1]) != os.path.realpath(plugin_path()) or data[2] != "ibex_udf_float64":
        return f"the plan visitor names another library or function: {data[1]!r}, {data[2]!r}"
    try:
        read = _KwargsUnpickler(io.BytesIO(bytes(data[3]))).load()
    except Exception as error:
        return f"the plugin kwargs no longer read back ({type(error).__name__}: {error})"
    if read != kwargs:
        return f"the plugin kwargs read back as {read!r}"
    if data[4] is not True:
        return "the plugin expression is no longer marked elementwise"
    if len(getattr(value, "input", ())) != 2:
        return f"the plugin expression shows {len(getattr(value, 'input', ()))} inputs, not 2"
    return None


@functools.cache
def check_plugin_abi():
    """Raise once if this Polars cannot carry `ibex_polars.udf` expressions.

    Run before the first UDF is built, so a Polars upgrade that changes the
    plugin interface or the visitor's view of it fails here, naming the cause,
    rather than as a wrong plan later. Only a success is cached.
    """
    problem = plugin_abi_problem()
    if problem is not None:
        from ._adapter import POLARS_VERSION
        raise RuntimeError(
            f"ibex_polars.udf cannot work with Polars {pl.__version__}: {problem}. "
            f"Its plugin expressions are built against Polars {POLARS_VERSION}.")
