# SPDX-License-Identifier: AGPL-3.0-only
# Copyright (C) 2026 Bob Jansen
"""The process-wide table of Python UDFs, shared by every frontend.

A UDF's Ibex name is `__ibex_udf_<id>`, with an id assigned once per
(function, result type, frontend, elementwise) and never reused. The native bridge registers a name
for the life of a session and refuses to rebind it, so a name must mean one
function for the life of the process, not one per query (see
plans/extern-series-arguments-plan.md, Slice 3). The table holds strong
references: an id can never outlive its function, at the cost of a table that
only grows.

`PROCESS_TOKEN` is drawn once per process. A frontend that records a UDF id
somewhere that can leave the process (a serialized Polars plan) stores the
token with it, so an id from another process is refused rather than run as
whatever function has that id here.
"""

import secrets
import threading

import pyarrow as pa

PREFIX = "__ibex_udf_"
PROCESS_TOKEN = secrets.token_hex(16)

_lock = threading.Lock()
_ids: dict = {}
_table: dict = {}

# Result types a UDF may declare: the Arrow type the frontend reports, and the
# Ibex type the native declaration and the bridge use.
_RESULT_TYPES = {
    pa.int64(): (pa.int64(), "Int64"),
    pa.float64(): (pa.float64(), "Float64"),
    pa.bool_(): (pa.bool_(), "Bool"),
    pa.string(): (pa.large_string(), "String"),
    pa.large_string(): (pa.large_string(), "String"),
    pa.date32(): (pa.date32(), "Date"),
    pa.timestamp("ns"): (pa.timestamp("ns"), "Timestamp"),
}

# Argument types: what a native column of each Arrow type is declared as.
_ARGUMENT_TYPES = {
    pa.int64(): "Int64",
    pa.float64(): "Float64",
    pa.bool_(): "Bool",
    pa.string(): "String",
    pa.large_string(): "String",
    pa.date32(): "Date",
    pa.timestamp("ns"): "Timestamp",
}


class Udf:
    """A registered UDF: its id, the function the bridge calls, and its result type.

    `function` takes and returns what the bridge passes (pyarrow arrays); a
    frontend whose users write functions of other types registers an adapter
    (see `register`), and `source` is the user's function. An `elementwise`
    UDF may be called once per range of rows, concurrently; any other is called
    once over all the rows a clause evaluates.
    """

    __slots__ = ("id", "function", "source", "arrow_type", "ibex_type", "elementwise")

    def __init__(self, udf_id, function, source, arrow_type, ibex_type, elementwise):
        self.id = udf_id
        self.function = function
        self.source = source
        self.arrow_type = arrow_type
        self.ibex_type = ibex_type
        self.elementwise = elementwise

    @property
    def name(self):
        return PREFIX + str(self.id)


def register(function, return_type, *, frontend="ibex", adapt=None, elementwise=False):
    """The UDF for `function` returning `return_type`, registered once.

    Identity is (function, result type, frontend, elementwise): the same
    function used from two frontends gets two ids, because each calls it with
    its own types, and declared elementwise or not it is scheduled differently.
    `adapt(function)` builds what the bridge calls (pyarrow arrays in, an
    Arrow-compatible column out); the default calls `function` directly.
    """
    if not callable(function):
        raise TypeError("a UDF must be callable")
    if not isinstance(return_type, pa.DataType) or return_type not in _RESULT_TYPES:
        supported = ", ".join(str(dtype) for dtype in _RESULT_TYPES)
        raise TypeError(f"unsupported UDF result type {return_type!r}; use one of {supported}")
    arrow_type, ibex_type = _RESULT_TYPES[return_type]
    elementwise = bool(elementwise)
    key = (function, ibex_type, frontend, elementwise)
    with _lock:
        udf_id = _ids.get(key)
        if udf_id is None:
            udf_id = len(_table) + 1
            _ids[key] = udf_id
            call = function if adapt is None else adapt(function)
            _table[udf_id] = Udf(udf_id, call, function, arrow_type, ibex_type, elementwise)
        return _table[udf_id]


def lookup(udf_id):
    """The UDF registered under `udf_id` in this process."""
    with _lock:
        udf = _table.get(udf_id)
    if udf is None:
        raise KeyError(f"no UDF {udf_id} in this process")
    return udf


def argument_type(arrow_type):
    """The Ibex element type a UDF argument of `arrow_type` is declared with."""
    ibex_type = _ARGUMENT_TYPES.get(arrow_type)
    if ibex_type is None:
        raise NotImplementedError(f"a UDF argument of type {arrow_type} is not supported yet")
    return ibex_type
