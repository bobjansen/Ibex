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


def udf(function, return_dtype):
    """A Python function of `pl.Series` as a column expression IbexEngine runs natively.

    `function` receives each argument as a `pl.Series` of the rows Ibex passes
    (all of them, today), nulls included, and returns one value per row as a
    `pl.Series` (or anything `pyarrow.array` accepts) of `return_dtype`: one of
    pl.Int64, pl.Float64, pl.Boolean, pl.String, pl.Date and
    pl.Datetime("ns"). A row's result must depend on that row alone. Constants
    go in through a closure or `functools.partial`. The returned callable takes
    expressions (or column names)::

        capped = ibex_polars.udf(lambda x: x.clip(-0.05, 0.05), pl.Float64)
        lf.with_columns(capped(pl.col("ret")).alias("ret_capped")).collect(engine=IbexEngine())

    The expression runs only on IbexEngine; a Polars engine reports so.
    """
    from polars.plugins import register_plugin_function

    # A dtype class compares equal to its instances (pl.Int64 == pl.Int64()).
    match = next((entry for key, entry in _RESULT_TYPES.items() if return_dtype == key), None)
    if match is None:
        supported = ", ".join(str(key) for key in _RESULT_TYPES)
        raise TypeError(f"unsupported UDF return dtype {return_dtype!r}; use one of {supported}")
    function_name, arrow_type = match
    registered = _udf.register(function, arrow_type, frontend="polars", adapt=_series_adapter)
    kwargs = {"id": registered.id, "process": _udf.PROCESS_TOKEN}

    def call(*arguments):
        if not arguments:
            raise TypeError("a UDF takes at least one column argument")
        expressions = [pl.col(argument) if isinstance(argument, str) else argument
                       for argument in arguments]
        return register_plugin_function(plugin_path=plugin_path(), function_name=function_name,
                                        args=expressions, kwargs=kwargs, is_elementwise=True)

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
    import os
    if len(function_data) < 4 or function_data[0] != "ffi_plugin":
        return None
    path, name, raw_kwargs = function_data[1], function_data[2], function_data[3]
    if name not in PLUGIN_NAMES or os.path.realpath(path) != os.path.realpath(plugin_path()):
        return None
    try:
        import io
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
