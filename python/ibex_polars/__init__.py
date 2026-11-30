# SPDX-License-Identifier: AGPL-3.0-only
# Copyright (C) 2026 Bob Jansen
"""Experimental Ibex Engine for real Polars lazy frames."""

from ._engine import IbexEngine
from ._udf import udf

__all__ = ["IbexEngine", "udf"]
