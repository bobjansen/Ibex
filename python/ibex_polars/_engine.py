# SPDX-License-Identifier: AGPL-3.0-only
# Copyright (C) 2026 Bob Jansen
"""Engine entry point and bounded, weakly owned prepared-plan cache."""

from collections import OrderedDict
from contextlib import contextmanager
from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import tempfile
import queue
import threading
import weakref

import polars as pl
import pyarrow as pa
import pyarrow.compute as pc
import numpy as np

from ibex._execute import execute_table, join_chunks

from . import _categories
from ._adapter import Adapter, _file_signature, check_version, flag_key
from ._temporal import is_temporal, storage_type

check_version()

from polars.io.plugins import register_io_source
from polars.lazyframe.query_result import SingleNodeQueryResult


def _dictionary_codes(column, name):
    """(labels, codes): a dictionary column as one label array and its codes.

    A streamed result's chunks each carry the dictionary of the scan unit they
    came from, usually with the same labels. A chunk whose dictionary equals
    the one before it keeps its codes; another dictionary is appended to the
    labels and its chunk's codes shift by where it starts. `labels.gather(codes)`
    is then the column: one parallel Polars gather, where one call per chunk
    or Arrow's serial unification of 41 chunks of 9.9M rows cost 25 ms more.
    """
    dictionaries, shifted, size, start = [], [], 0, 0
    for chunk in column.chunks:
        dictionary = chunk.dictionary
        if not dictionaries or not dictionary.equals(dictionaries[-1]):
            start = size
            dictionaries.append(dictionary)
            size += len(dictionary)
        indices = chunk.indices
        # Codes are non-negative: an int32 view as UInt32 is exact and free.
        indices = indices.view(pa.uint32()) if indices.type == pa.int32() else indices.cast(pa.uint32())
        shifted.append(pc.add(indices, pa.scalar(start, pa.uint32())) if start else indices)
    if size >= 1 << 32:
        raise RuntimeError(f"the dictionaries of {name} have more than 2^32 labels")
    # One chunk: a gather from chunked labels costs five times as much.
    labels = pl.from_arrow(pa.chunked_array(dictionaries, type=column.type.value_type)).rechunk() \
        if dictionaries else pl.Series(name, [], dtype=pl.String)
    codes = pl.from_arrow(pa.chunked_array(shifted, type=pa.uint32())).alias(name)
    return labels, codes


def _collect(lf, rows):
    """Collect one of the conversion queries below on a named engine.

    Named, because a bare collect follows the engine affinity, and with
    IbexEngine set it re-entered IbexEngine while a sink held the engine's
    lock. Streaming spreads a large column over every thread, but starting it
    costs about 0.4 ms, which a small result pays several times over: a top
    100 spent 1.3 of its 2.6 ms of conversion in three such starts. Below
    64K rows the in-memory engine's single thread is the cheaper one.
    """
    return lf.collect(engine="in-memory" if rows < (1 << 16) else "streaming")


def _categorical_from_arrow(column, dtype, name):
    """Translate the dictionary labels once, then gather Polars category ids.

    Arrow dictionaries are local to each chunk; their ordinals need not match
    the requested Polars category mapping, so the labels are cast to `dtype`
    and their ids gathered by code. One streaming query does the gather and
    `cat.to`, whose check of every id then runs on every thread.
    """
    labels, codes = _dictionary_codes(column, name)
    # `categorical` keeps a named mapping alive until the ids have their dtype.
    categorical = labels.cast(pl.String).cast(dtype, strict=True)
    result = _collect(pl.DataFrame([codes]).lazy().select(
        pl.lit(categorical.to_physical()).gather(pl.col(name)).cat.to(dtype).alias(name)
    ), len(codes)).to_series()
    del categorical
    return result


def _strings_from_dictionary(column, name):
    """A dictionary-encoded Arrow column as plain Polars strings.

    Ibex keeps a repetitive String column dictionary-encoded and exports it so.
    Arrow's cast to strings, then Polars' import of them, copied every row
    twice on one thread: 136 ms for 9.9M rows of 5000 labels. Polars instead
    gathers from the small label column by code, in parallel: 6 ms.
    """
    labels, codes = _dictionary_codes(column, name)
    return _collect(pl.DataFrame([codes]).lazy().select(
        pl.lit(labels.cast(pl.String)).gather(pl.col(name)).alias(name)), len(codes)).to_series()


def _known_codes(column, dtype, name, categories):
    """(codes, Known) when every chunk carries the same dictionary Ibex was given.

    The column's Polars ids are then a function of its codes alone: the codes
    plus the Known's offset when its ids are consecutive, or a lookup in its
    ids otherwise. The caller applies that inside one Polars query, so the
    columns convert in parallel and no codes are copied here.
    """
    known, parts = None, []
    for chunk in column.chunks:
        found = _categories.known_for(chunk, categories, dtype)
        if found is None or (known is not None and found is not known):
            return None
        known = found
        # Codes are non-negative, so viewing them as UInt32 is exact and free.
        parts.append(pl.from_arrow(chunk.indices.view(pa.uint32())))
    if known is None:
        return None
    return pl.concat(parts, rechunk=False).alias(name), known


def _known_ids(name, known):
    """The Polars ids of column `name`'s codes, as an expression (nulls stay null).

    `known` is None when the codes are the ids.
    """
    if known is None:
        return pl.col(name)
    if known.offset is not None:
        return pl.col(name) + known.offset if known.offset else pl.col(name)
    return pl.lit(pl.Series(known.ids, dtype=pl.UInt32)).gather(pl.col(name))


_OVERLAP = None
_OVERLAP_LOCK = threading.Lock()


def _overlap():
    """One helper thread for work that overlaps a collect's own conversion."""
    global _OVERLAP
    with _OVERLAP_LOCK:
        if _OVERLAP is None:
            _OVERLAP = ThreadPoolExecutor(max_workers=1, thread_name_prefix="ibex-polars-convert")
        return _OVERLAP


def _left_rows(rows, source):
    """The rows of `source` a join's left row numbers name, in their order."""
    import ibex_pyarrow

    numbers = rows.to_numpy(zero_copy_only=False) if rows.null_count == 0 else None
    if numbers is not None and len(numbers) and numbers.dtype == np.int64:
        # One parallel native pass checks that the numbers strictly increase
        # within the source and sets their bits: each row at most once, in
        # order, so the rows are a filter of the source.
        bits = ibex_pyarrow.left_row_mask(numbers, source.height)
        if bits is not None:
            # Strictly increasing and as many as the source: the identity.
            # Keep the original buffers and categories.
            if len(numbers) == source.height:
                return source
            # Streaming filters morsels on every thread, not one thread per
            # column; the flag's name is longer than any column's, so it
            # cannot collide.
            flag = "_ibex_keep" + "_" * max((len(n) for n in source.columns), default=0)
            keep = pl.from_arrow(pa.Array.from_buffers(pa.bool_(), source.height, [None, pa.py_buffer(bits)]))
            return source.with_columns(keep.alias(flag)).lazy().filter(pl.col(flag)).drop(flag).collect(
                engine="streaming")
    return source[pl.from_arrow(rows)]


def _to_polars(result, expected, output, categories=(), left_rows=None):
    """Export the declared result schema without decoding categorical keys."""
    if left_rows is not None:
        # A join's left columns, taken from the original frame by row number.
        row, source = left_rows
        column = result[row]
        # combine_chunks copies even a single chunk.
        rows = column.chunk(0) if column.num_chunks == 1 else column.combine_chunks()
        # The left rebuild reads only the original frame and the right
        # conversion only Ibex's columns; both release the GIL, so with a
        # parallel Polars pool they overlap instead of running in sequence.
        pending = _overlap().submit(_left_rows, rows, source) if pl.thread_pool_size() > 1 else None
        left = None if pending is not None else _left_rows(rows, source)
        # Polars' output is the left columns, then the right ones; the native
        # result's right columns are those, in order, but named against a
        # left side of only keys and a row number, so they are renamed here.
        right_names = list(expected)[source.width:]
        left_count = list(result.column_names).index(row) + 1
        native = result.select(list(range(left_count, result.num_columns)))
        if native.num_columns != len(right_names):
            raise RuntimeError("native join output does not match the plan's right columns")
        native = native.rename_columns(right_names)
        rest = {name: expected[name] for name in right_names}
        right = _to_polars(native, rest, {**output, **dict(zip(right_names, (output[n] for n in result.column_names[left_count:])))},
                           categories) if rest else None
        if pending is not None:
            left = pending.result()
        return pl.DataFrame([*left.get_columns(), *(right.get_columns() if right is not None else [])])
    if not expected:
        # Arrow carries a row count for zero-column tables, but from_arrow
        # loses that height. Drop a null-only carrier after conversion; its
        # Arrow array needs no per-row value buffers or Python objects.
        return pl.from_arrow(pa.table({"_ibex_height": pa.nulls(result.num_rows)})).drop("_ibex_height")
    if len(expected) == 1 and result.num_rows < (1 << 16):
        name, target = next(iter(expected.items()))
        if target.is_numeric() and not target.is_decimal():
            column = result[name]
            # Arithmetic results often carry a wider native integer. Convert
            # the single column directly, preserving Polars' strict narrowing.
            if ((target.is_integer() and pa.types.is_integer(column.type)
                 and pa.types.is_integer(output[name])) or column.type == output[name]):
                series = pl.from_arrow(column).alias(name)
                return (series if series.dtype == target else series.cast(target)).to_frame()
    result = result.select(list(expected))
    metadata = dict(result.schema.metadata or {})
    metadata.pop(b"ibex.ordering", None)
    result = result.replace_schema_metadata(metadata or None)
    decoded = {}
    for index, name in enumerate(result.column_names):
        dtype = result.column(index).type
        if expected[name] == pl.String and pa.types.is_dictionary(dtype):
            decoded[name] = _strings_from_dictionary(result.column(index), name)
            continue
        if is_temporal(expected[name]):
            # Through Int64: compact storage can export Int32 ticks, and Arrow
            # casts only Int64 to timestamp/duration.
            ticks = result.column(index)
            if ticks.type != pa.int64():
                ticks = ticks.cast(pa.int64())
            result = result.set_column(index, name, ticks.cast(storage_type(expected[name])))
            continue
        # The shared lowerer's logical string type describes dictionary-backed
        # strings too. Preserve dictionaries for code-based categorical export.
        if expected[name].base_type() == pl.Categorical and pa.types.is_dictionary(dtype):
            continue
        if expected[name].base_type() == pl.Categorical and pa.types.is_integer(dtype):
            # Polars category ids carried through Ibex as an integer payload.
            continue
        if (pa.types.is_integer(dtype) and pa.types.is_integer(output[name])
                and expected[name].is_integer()):
            # Integer widths narrow in the final strict Polars cast, which
            # converts every column in one query instead of one Arrow pass each.
            continue
        if dtype != output[name]:
            result = result.set_column(index, name, result.column(index).cast(output[name]))
    dictionaries = {name: dtype for name, dtype in expected.items()
                    if dtype.base_type() == pl.Categorical and pa.types.is_dictionary(result[name].type)}
    known, mappings = {}, {}
    for name, dtype in expected.items():
        if dtype.base_type() == pl.Categorical and pa.types.is_integer(result[name].type):
            # The ids themselves (`Adapter._resident_table(ids=...)`): no
            # lookup, only `cat.to`, which still checks every id. Non-negative,
            # so viewing them as UInt32 is exact and free.
            column = result[name]
            if column.type != pa.int32():
                raise RuntimeError(f"category ids of {name} came back as {column.type}")
            known[name] = pl.from_arrow(pa.chunked_array([chunk.view(pa.uint32()) for chunk in column.chunks],
                                                         type=pa.uint32())).alias(name)
            mappings[name] = None
            dictionaries[name] = dtype
    for name, dtype in list(dictionaries.items()):
        if name in known:
            continue
        codes = _known_codes(result[name], dtype, name, categories)
        if codes is not None:
            known[name], mappings[name] = codes
    categorical = {name: _categorical_from_arrow(result[name], dtype, name)
                   for name, dtype in dictionaries.items() if name not in known}
    if known:
        # One streaming query converts every column of ids. `cat.to` checks
        # each id serially per chunk; streaming splits the rows into morsels,
        # so the check runs on every thread instead of one per column.
        ids = pl.DataFrame(list(known.values()))
        converted = _collect(ids.lazy().with_columns(
            [_known_ids(name, mappings[name]).cat.to(dictionaries[name]).alias(name) for name in known]
        ), ids.height)
        categorical.update({name: converted.get_column(name) for name in known})
    prebuilt = {**categorical, **decoded}
    if prebuilt:
        frame = pl.DataFrame([prebuilt[name] if name in prebuilt
                              else pl.from_arrow(result[name]).alias(name)
                              for name in expected])
    else:
        frame = pl.from_arrow(result)
    assert isinstance(frame, pl.DataFrame)
    # Named category mappings still require conversion to the requested dtype.
    # By position: a column named "*" or "^x$" given by name is a wildcard or
    # regex selector to Polars.
    if frame.schema == expected:
        return frame
    return _collect(frame.lazy().select([
        pl.nth(index).cast(dtype, strict=True).alias(name)
        for index, (name, dtype) in enumerate(expected.items())]), frame.height)


# Plans a Polars optimization produces that Ibex cannot take, but whose query
# it can: revisit with that optimization off (Ibex optimizes the result itself).
_RETRY_WITHOUT = {
    # Inline a shared cast so its comparison can operate in coarse ticks.
    "standalone precision-losing temporal casts are unsupported": "comm_subexpr_elim",
    # Repeated sorts and sorted slices may be hoisted out of their Select.
    "expression sort outside a shared projection": "comm_subexpr_elim",
    "sorted expression slice outside a shared projection": "comm_subexpr_elim",
    # first/last of window arithmetic can push a one-row slice into each operand.
    "unsupported single-row endpoint slice": "slice_pushdown",
    # Visitor 16.2 omits the total-order null policy. Read the original sort.
    "total order min_by/max_by": "simplify_expression",
    # Sorting a String, Boolean or Date and reading one end can also
    # become an ordinary extremum whose native reduction requires numbers.
    "min currently requires an Int64 or Float64 row expression": "simplify_expression",
    "max currently requires an Int64 or Float64 row expression": "simplify_expression",
    "rolling group requires explicit sorted endpoints": "simplify_expression",
    "filtered extremum": "simplify_expression",
    "unsupported extrema options": "simplify_expression",
    "min with propagate_nulls": "simplify_expression",
    "max with propagate_nulls": "simplify_expression",
    # The visitor shows the optimized node only as a fused join; without
    # pushdown it is an ordinary join plus filter, which Ibex pushes down.
    "join with a fused predicate": "predicate_pushdown",
    # Polars 2.1 hoists a shared reduction into a with_columns, which would
    # need the reduction broadcast to every row.
    "reduction broadcasting in HStack is not supported yet": "comm_subexpr_elim",
}


class _BufferedScanBindings(dict):
    """The native bindings own staged Parquet files through collect, streaming and sink."""


def _stage_parquet_buffers(lf, directory):
    """The pinned visitor exposes only paths. Replace buffered Parquet sources
    in this frame's serialized plan, keeping the scan arguments and expressions.
    """
    import msgpack

    # Polars 2.2 writes its DSL magic, two little-endian u16 version
    # numbers and a 64-byte schema hash, followed by a MessagePack arena.
    # The binary plan retains NaN and infinities in filter literals.
    serialized = lf.serialize()
    version = b"DSL_VERSION\x18\x00\x00\x00"
    if not serialized.startswith(version):
        raise NotImplementedError("unsupported Polars binary plan version for buffered scans")
    header_size = len(version) + 64
    arena = msgpack.unpackb(memoryview(serialized)[header_size:], strict_map_key=False)
    next_file = 0
    for entry in arena["dsl_plans"]:
        node = entry["value"]
        scan = node.get("Scan") if isinstance(node, dict) else None
        if scan is None or "Parquet" not in scan["scan_type"]:
            continue
        buffers = scan["sources"].get("Buffers")
        if buffers is not None:
            if scan["unified_scan_args"]["include_file_paths"] is not None:
                raise NotImplementedError("unsupported scan option include_file_paths")
            paths = []
            for buffer in buffers:
                path = Path(directory, f"{next_file}.parquet")
                next_file += 1
                path.write_bytes(bytes(buffer))
                paths.append({"inner": str(path)})
            scan["sources"] = {"Paths": paths}
    if not next_file:
        raise NotImplementedError("only Parquet buffers are supported")
    return pl.LazyFrame.deserialize(serialized[:header_size] + msgpack.packb(arena))


def _compile(lf, optimizations, *, allow_re2_casefold):
    """The adapter's plan for `lf`; NotImplementedError for any plan it cannot take."""
    try:
        adapter = Adapter(lf, optimizations, allow_re2_casefold=allow_re2_casefold)
        return adapter.compile(), adapter.scan_files
    except pl.exceptions.PanicException as panic:
        # Polars' visitor panics on nodes it cannot convert to Python (2.1.0:
        # the row-encoded key of a multi-column min_by). A panic is a
        # BaseException, so it would escape every caller's fallback.
        raise NotImplementedError(f"the Polars plan visitor cannot convert this plan: {panic}") from None


@contextmanager
def _polars_cast_errors():
    try:
        yield
    except RuntimeError as error:
        if "argument in operation 'group_by_dynamic' is not sorted" in str(error):
            raise pl.exceptions.InvalidOperationError(str(error)) from error
        if "input data is not sorted" in str(error) or "null values in dynamic group_by" in str(error):
            raise pl.exceptions.ComputeError(str(error)) from error
        if "time bucket boundary outside" in str(error) or "time bucket anchor crosses" in str(error):
            raise NotImplementedError(str(error)) from error
        if str(error).startswith("Decimal(): decimal overflow:"):
            raise pl.exceptions.InvalidOperationError(str(error)) from error
        if ("cannot be 'null' in 'replace' expression" in str(error)
                or "replacement with 'n > 1'" in str(error) or "invalid RE2 pattern" in str(error)
                or "invalid Unicode code point:" in str(error) or "strict integer parsing failed" in str(error)
                or "called with invalid base" in str(error)):
            raise pl.exceptions.ComputeError(str(error)) from error
        if ("timestamp outside the Int64 nanosecond range" in str(error)
                or "temporal result outside the Int64 nanosecond range" in str(error)
                or "temporal division depends on Polars batch rounding" in str(error)):
            raise NotImplementedError(str(error)) from error
        if "regular-expression" in str(error):
            raise NotImplementedError(str(error)) from error
        if "decrypt" in str(error) or "encrypted" in str(error):
            # A Parquet file with encrypted columns but a plaintext footer gets
            # past the up-front check; Polars reports this as a ComputeError.
            raise pl.exceptions.ComputeError(str(error)) from error
        raise


class _Stopped(Exception):
    """The consumer of a streamed result went away; the query stops."""


class _StreamedResult:
    """An Ibex query run on a helper thread whose chunks arrive as batches.

    The helper thread runs the query (without the GIL) and queues each chunk
    as Arrow; `batches()` converts and yields them on the consumer's thread.
    The queue is bounded, so a slow consumer pauses the query rather than
    buffering the whole result. Closing `batches()` early stops the query.
    """

    _DEPTH = 4

    def __init__(self, source, bindings, scalars, udfs=None):
        self._queue = queue.Queue(maxsize=self._DEPTH)
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, args=(source, bindings, scalars, udfs),
                                        name="ibex-polars-stream", daemon=True)

    def _put(self, item):
        while not self._stop.is_set():
            try:
                self._queue.put(item, timeout=0.05)
                return
            except queue.Full:
                pass
        raise _Stopped

    def _run(self, source, bindings, scalars, udfs):
        import ibex_pyarrow
        try:
            with _polars_cast_errors():
                ibex_pyarrow.execute_pipeline_stream(source, lambda batch: self._put((True, batch)),
                                                     tables=bindings, scalars=scalars,
                                                     udfs=udfs or None)
            self._put((False, None))
        except _Stopped:
            pass
        except BaseException as error:  # handed to the consumer, which raises it
            try:
                self._put((False, error))
            except _Stopped:
                pass

    def batches(self, min_rows=1 << 20):
        """The result as Arrow tables of at least `min_rows` rows (but the last).

        Ibex's chunks are a scan unit each, often a few thousand rows after a
        filter, and converting one to Polars has a fixed cost of about a
        millisecond; joined (without copying) up to `min_rows`, they convert
        at the whole result's per-row cost.
        """
        self._thread.start()
        pending, rows = [], 0
        try:
            while True:
                more, item = self._queue.get()
                if not more:
                    if item is not None:
                        raise item
                    if pending:
                        yield join_chunks(pending)
                    return
                pending.append(item)
                rows += item.num_rows
                if rows >= min_rows:
                    yield join_chunks(pending)
                    pending, rows = [], 0
        finally:
            self._stop.set()
            self._thread.join()


def _native_parquet_options(path, options):
    if not isinstance(path, (str, os.PathLike)) or "://" in os.fsdecode(path):
        return None
    supported = {"compression", "compression_level", "statistics", "row_group_size",
                 "data_page_size", "mkdir"}
    defaults = {"maintain_order": True, "credential_provider": "auto"}
    if any(value != defaults.get(name) for name, value in options.items() if name not in supported):
        return None
    compression = options.get("compression", "zstd")
    if compression not in ("zstd", "snappy", "uncompressed"):
        return None
    level = options.get("compression_level")
    if compression != "zstd" and level is not None:
        return None
    statistics = options.get("statistics", True)
    if type(statistics) is not bool:
        return None
    group_size = options.get("row_group_size")
    return {
        "compression": compression,
        "compression_level": 3 if level is None else level,
        "statistics": statistics,
        "row_group_size": 122_880 if group_size in (None, 0) else group_size,
        "data_page_size": 1024 * 1024 if options.get("data_page_size") is None else options["data_page_size"],
        "mkdir": options.get("mkdir", False),
    }


def _native_parquet_schema(expected):
    schema = pl.DataFrame(schema=expected).to_arrow().schema
    fields = []
    for field in schema:
        dtype = field.type
        if pa.types.is_dictionary(dtype) and expected[field.name].base_type() == pl.Categorical:
            field = field.with_type(pa.dictionary(dtype.index_type, pa.string()))
        elif not (pa.types.is_integer(dtype) or pa.types.is_floating(dtype)
                  or pa.types.is_boolean(dtype) or pa.types.is_large_string(dtype)
                  or pa.types.is_date32(dtype) or pa.types.is_timestamp(dtype) or dtype == pa.time64("ns")
                  or pa.types.is_decimal128(dtype)):
            return None
        fields.append(field)
    return pa.schema(fields)


class IbexEngine(pl.Engine):
    def __init__(self, *, cache_size=32, allow_re2_casefold=False):
        check_version()
        if type(cache_size) is not int or cache_size < 0:
            raise ValueError("cache_size must be a non-negative integer")
        if type(allow_re2_casefold) is not bool:
            raise TypeError("allow_re2_casefold must be a boolean")
        self._allow_re2_casefold = allow_re2_casefold
        self._cache_size = cache_size
        self._cache = OrderedDict()
        self._lock = threading.RLock()

    @property
    def name(self):
        return "ibex"

    @property
    def plan_engine(self):
        # Polars explain() renders its own plan. engine.explain(lf) below
        # displays the actual source passed to the native Ibex evaluator.
        return "in-memory"

    def _prepare(self, lf, optimizations):
        check_version()
        key = (id(lf), flag_key(optimizations))
        entry = self._cache.get(key)
        if (entry is not None and entry[0]() is lf and
                all(_file_signature(path) == signature for path, signature in entry[2].items())):
            self._cache.move_to_end(key)
            return entry[1]
        # Copied Rust flags, so caller settings and cache keys stay intact.
        flags = pl.QueryOptFlags._from_pyoptflags(optimizations._pyoptflags.copy())
        source = lf
        directory = None
        try:
            while True:
                try:
                    plan, scan_files = _compile(source, flags, allow_re2_casefold=self._allow_re2_casefold)
                    break
                except NotImplementedError as error:
                    if directory is None and str(error) in ("scan with BytesIO", "FastCount with BytesIO sources"):
                        directory = tempfile.TemporaryDirectory(prefix="ibex-parquet-")
                        source = _stage_parquet_buffers(lf, directory.name)
                        continue
                    retry = _RETRY_WITHOUT.get(str(error))
                    if retry is None or not getattr(flags, retry):
                        raise
                    flags.update(**{retry: False})
            if directory is not None:
                bindings = _BufferedScanBindings(plan[1])
                weakref.finalize(bindings, directory.cleanup)
                plan = (plan[0], bindings, *plan[2:])
                directory = None
        finally:
            if directory is not None:
                directory.cleanup()
        if self._cache_size:
            owner = weakref.ref(self)
            def discard(reference):
                engine = owner()
                if engine is not None:
                    with engine._lock:
                        cached = engine._cache.get(key)
                        if cached is not None and cached[0] is reference:
                            engine._cache.pop(key, None)
            self._cache[key] = (weakref.ref(lf, discard), plan, scan_files)
            self._cache.move_to_end(key)
            while len(self._cache) > self._cache_size:
                self._cache.popitem(last=False)
        return plan

    def prepare(self, lf, *, optimizations=None):
        """Translate/prepare inputs without executing the analytical query."""
        with self._lock:
            self._prepare(lf, optimizations if optimizations is not None else pl.QueryOptFlags())
        return self

    def explain(self, lf, *, optimizations=None):
        with self._lock:
            return self._prepare(lf, optimizations if optimizations is not None else pl.QueryOptFlags())[0]

    def collect(self, lf, *, optimizations, background=False, post_opt_callback=None):
        if background or post_opt_callback is not None:
            raise NotImplementedError("IbexEngine does not support background collection or post-optimization callbacks")
        with self._lock:
            source, bindings, scalars, expected, output, categories, left_rows, udfs = self._prepare(
                lf, optimizations)
            # The chunks as Ibex produces them, kept as they are: Polars frames
            # are chunked anyway, and joining 9.9M rows into one table first
            # cost 70 ms on one thread.
            with _polars_cast_errors():
                result = execute_table(source, tables=bindings, scalars=scalars, udfs=udfs)
        # Conversion/casting constructs the public Polars result; the query's
        # filters, arithmetic and reductions have already executed in Ibex.
        return _to_polars(result, expected, output, categories, left_rows)

    def execute(self, lf, *, optimizations):
        return SingleNodeQueryResult(self.collect(lf, optimizations=optimizations))

    def sink_parquet(self, lf, path, *, optimizations, **options):
        """Run the query in Ibex and stream its result into a Parquet file."""
        import ibex_pyarrow

        # The lock guards the plan cache only. The write runs after it is
        # released: Polars calls `batches` on its own streaming threads, and
        # anything there that reaches this engine (a collect routed here by the
        # engine affinity) would wait forever on a lock the sink held, as
        # would every other collect on this engine for the whole write.
        # Native runs are serialized by the session itself.
        with self._lock:
            source, bindings, scalars, expected, output, categories, left_rows, udfs = self._prepare(
                lf, optimizations)
        if left_rows is not None or not expected:
            # A join rebuilt from the original frame's rows, or a result
            # without columns, converts whole.
            frame = self.collect(lf, optimizations=optimizations)
            frame.lazy().sink_parquet(path, engine="streaming", **options)
            return
        native = getattr(ibex_pyarrow, "execute_pipeline_parquet", None)
        writer_options = _native_parquet_options(path, options) if native is not None else None
        if writer_options is not None:
            schema = _native_parquet_schema(expected)
            if schema is not None:
                with _polars_cast_errors():
                    return native(source, os.fsdecode(path), schema.__arrow_c_schema__(),
                                  tables=bindings, scalars=scalars, udfs=udfs or None,
                                  **writer_options)

        # Polars' streaming sink writes each batch as Ibex produces it, so
        # encoding overlaps the query instead of following it.
        stream = _StreamedResult(source, bindings, scalars, udfs)
        schema = pl.Schema(expected)

        def batches(with_columns, predicate, n_rows, batch_size):
            remaining = n_rows
            for batch in stream.batches():
                frame = _to_polars(batch, expected, output, categories)
                if with_columns is not None:
                    frame = frame.select(with_columns)
                if predicate is not None:
                    frame = frame.filter(predicate)
                if remaining is not None:
                    frame = frame.head(remaining)
                    remaining -= frame.height
                yield frame
                if remaining == 0:
                    return

        register_io_source(batches, schema=schema).sink_parquet(path, engine="streaming", **options)
