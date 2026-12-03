# SPDX-License-Identifier: AGPL-3.0-only
# Copyright (C) 2026 Bob Jansen
"""Compare explicit lazy collections without changing upstream test bodies."""

from contextvars import ContextVar
from unittest.mock import patch

import polars as pl
from polars.testing import assert_frame_equal

from ibex_polars import IbexEngine

from .order import row_order


def _same_rows(candidate, reference):
    """Whether two results differ in nothing but the order of their rows."""
    try:
        assert_frame_equal(candidate, reference, check_row_order=False, rel_tol=1e-12, abs_tol=1e-9)
    except Exception:  # columns that cannot be sorted raise their own errors
        return False
    return True


def _same_key_order(candidate, reference, keys):
    """Whether the columns a later sort orders by come in the same sequence."""
    if not keys:
        return True
    try:
        assert_frame_equal(candidate.select(keys), reference.select(keys), rel_tol=1e-12, abs_tol=1e-9)
    except AssertionError:
        return False
    return True


class Probe:
    def __init__(self, original, *, check_row_order=True, unordered_queries=(), allowed_rows=None, random_rank=False):
        self.original = original
        self.check_row_order = check_row_order
        self.unordered_queries = unordered_queries
        self.allowed_rows = allowed_rows
        self.random_rank = random_rank
        self.events = []
        self.active = ContextVar("ibex_conformance_active", default=False)

    def collect(self, frame, *args, **kwargs):
        flags = kwargs.get("optimizations")
        if self.active.get() or (flags is not None and flags._pyoptflags.eager):
            return self.original(frame, *args, **kwargs)
        token = self.active.set(True)
        try:
            return self._compare(frame, args, kwargs)
        finally:
            self.active.reset(token)

    def _compare(self, frame, args, kwargs):
        import ibex_pyarrow

        event = {"query": len(self.events) + 1, "status": "mismatch", "native_calls": 0}
        self.events.append(event)
        reference = reference_error = None
        try:
            reference = self.original(frame, *args, **kwargs)
        except Exception as error:
            reference_error = error

        # Different engine modes/background callbacks are outside this harness.
        # They are visible exclusions, never successful Ibex comparisons.
        if (args or kwargs.get("background") or kwargs.get("post_opt_callback") is not None
                or kwargs.get("engine", "auto") not in ("auto", "in-memory", "streaming")):
            event.update(status="excluded", reason="collection mode outside harness scope")
        else:
            candidate_error = None
            # A collect streams its result; either entry point is a native run.
            with patch.object(ibex_pyarrow, "execute_pipeline", wraps=ibex_pyarrow.execute_pipeline) as execute, \
                    patch.object(ibex_pyarrow, "execute_pipeline_stream",
                                 wraps=ibex_pyarrow.execute_pipeline_stream) as stream:
                try:
                    candidate = self.original(frame, **(kwargs | {"engine": IbexEngine(cache_size=0)}))
                except Exception as error:
                    candidate_error = error
                event["native_calls"] = execute.call_count + stream.call_count
            if isinstance(candidate_error, NotImplementedError) and not event["native_calls"]:
                event.update(status="unsupported", reason=str(candidate_error))
            elif reference_error is not None:
                if type(candidate_error) is type(reference_error):
                    event.update(status="pass", result="matching_error", error_type=type(candidate_error).__name__)
                    # Let upstream pytest.raises verify the candidate's message.
                    raise candidate_error
                event["reason"] = f"reference raised {type(reference_error).__name__}; Ibex: {candidate_error!r}"
            elif candidate_error is not None:
                event["reason"] = f"Ibex raised {type(candidate_error).__name__}: {candidate_error}"
            elif not event["native_calls"]:
                event["reason"] = "Ibex returned a result without native execution"
            else:
                try:
                    result = "matching_frame"
                    if self.random_rank and reference.columns == ["a", "lo", "hi", "random"]:
                        assert candidate.schema == reference.schema, "random rank schema mismatch"
                        assert_frame_equal(candidate.drop("random"), reference.drop("random"), check_exact=True)
                        for frame in (candidate, reference):
                            for low, high, draw in frame.select("lo", "hi", "random").iter_rows():
                                if low is None:
                                    assert high is None and draw is None, "random rank null mismatch"
                                else:
                                    assert draw is not None and low <= draw <= high, "random rank outside tie"
                        result = "matching_random_rank_contract"
                    elif self.allowed_rows is None:
                        ordered = self.check_row_order and event["query"] not in self.unordered_queries
                        assert_frame_equal(candidate, reference, check_row_order=ordered,
                                           rel_tol=1e-12, abs_tol=1e-9)
                    else:
                        # An explicitly pinned unordered unique+slice test may
                        # select different valid rows on separate executions.
                        assert candidate.columns == reference.columns, "column mismatch"
                        assert candidate.schema == reference.schema, "dtype mismatch"
                        assert candidate.height == reference.height, "height mismatch"
                        result = "matching_selection_contract"
                        domain = {tuple(row) for row in self.allowed_rows}
                        for frame in (reference, candidate):
                            rows = frame.rows()
                            assert len(set(rows)) == len(rows), "duplicate selected rows"
                            assert set(rows) <= domain, "selected row outside pinned input domain"
                except AssertionError as error:
                    event["reason"] = str(error)
                    if result == "matching_frame" and ordered and _same_rows(candidate, reference):
                        order = row_order(frame, kwargs.get("optimizations"))
                        if order is not None and _same_key_order(candidate, reference, order):
                            del event["reason"]
                            event.update(status="pass", result="matching_unspecified_order",
                                         ordered_by=list(order))
                        else:
                            # Diagnosis only: it remains a mismatch.
                            event["order_only"] = True
                else:
                    event.update(status="pass", result=result)
                # Upstream assertions also inspect actual accepted Ibex results.
                return candidate

        # Continue the upstream test to discover later queries after a rejection
        # or execution error. These events NEVER count as Ibex passes.
        if reference_error is not None:
            raise reference_error
        return reference
