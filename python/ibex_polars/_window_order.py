# SPDX-License-Identifier: AGPL-3.0-only
# Copyright (C) 2026 Bob Jansen
"""Expose Polars 2.1's opaque RowEncode window keys to its plan visitor."""

import io
from uuid import uuid4

import msgpack
import polars as pl


class OpaqueWindowOrder(NotImplementedError):
    pass


def expose_window_orders(frame):
    # The pinned binary DSL stores resident data and plan nodes separately.
    # Skip the dataframe table in C and copy its serialized bytes verbatim.
    # Decoding that table would allocate a Python list entry per IPC byte.
    source = io.BytesIO(frame.serialize())
    header = source.read(79)  # magic, little-endian major/minor, 64-byte schema hash
    if not header.startswith(b"DSL_VERSION\x18\x00\x00\x00"):
        raise NotImplementedError("unrecognized Polars binary plan version")
    reader = msgpack.Unpacker(source, max_buffer_size=0, strict_map_key=False)
    for _ in range(reader.read_map_header()):
        if reader.unpack() == "dsl_plans":
            start = len(header) + reader.tell()
            plans = reader.unpack()
            end = len(header) + reader.tell()
            break
        reader.skip()
    else:
        raise NotImplementedError("missing Polars DSL plan table")

    windows = 0
    prefix = f"_ibex_order_{uuid4().hex}_"

    def visit(value):
        nonlocal windows
        if isinstance(value, dict):
            window = value.get("Over")
            if isinstance(window, dict) and window.get("order_by"):
                order, options = window["order_by"]
                func = order.get("Function", {}) if isinstance(order, dict) else {}
                encoding = func.get("function")
                if isinstance(encoding, dict) and "RowEncode" in encoding:
                    flags = encoding["RowEncode"].get("Ordered", {})
                    if (flags.get("broadcast_nulls") is not None or options["descending"]
                            or any(len(flags.get(k, [])) != 1 for k in ("descending", "nulls_last"))):
                        raise NotImplementedError("unsupported row-encoded window options")
                    # Prefix each expanded field separately. A fixed alias
                    # would give every column in a selector the same name.
                    func["input"] = [
                        {"RenameAlias": {"expr": key, "function": {"Prefix": f"{prefix}{windows}_{i}_"}}}
                        for i, key in enumerate(func["input"])
                    ]
                    windows += 1
                    func["function"] = "AsStruct"
                    for k in ("descending", "nulls_last"):
                        options[k] = flags[k][0]
            for child in value.values():
                visit(child)
        elif isinstance(value, list):
            for child in value:
                visit(child)

    visit(plans)
    if not windows:
        raise NotImplementedError("missing row-encoded window ordering")
    original = source.getbuffer()
    rewritten = io.BytesIO()
    rewritten.write(original[:start])
    rewritten.write(msgpack.packb(plans))
    rewritten.write(original[end:])
    rewritten.seek(0)
    return pl.LazyFrame.deserialize(rewritten), prefix
