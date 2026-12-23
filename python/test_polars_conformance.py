# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen
"""Bookkeeping must never turn unsupported or broken queries into passes."""

import unittest
from pathlib import Path
import tempfile
from unittest.mock import patch

import polars as pl

from conformance.order import row_order
from conformance.plugin import classify, intercept
from conformance.probe import Probe
from conformance.run import support_regressions, upstream_digest


class ProbeTests(unittest.TestCase):
    def compare(self, *, reference=None, candidate=None, error=None, calls=1, reference_error=None, check_row_order=True, unordered_queries=(), allowed_rows=None, random_rank=False):
        import ibex_pyarrow
        reference = pl.DataFrame({"x": [1]}) if reference is None else reference
        candidate = reference if candidate is None else candidate
        engine = object()

        def collect(frame, **kwargs):
            if kwargs.get("engine") is engine:
                for _ in range(calls):
                    ibex_pyarrow.execute_pipeline("not executed by this bookkeeping test")
                if error is not None:
                    raise error
                return candidate
            if reference_error is not None:
                raise reference_error
            return reference

        probe = Probe(collect, check_row_order=check_row_order, unordered_queries=unordered_queries,
                      allowed_rows=allowed_rows, random_rank=random_rank)
        with patch("conformance.probe.IbexEngine", return_value=engine), \
                patch.object(ibex_pyarrow, "execute_pipeline", return_value=None):
            try:
                result = probe.collect(None)
            except Exception as exception:
                result = exception
        return probe.events[0], result

    def test_matching_result_requires_native_execution(self):
        event, _ = self.compare()
        self.assertEqual(event["status"], "pass")
        event, _ = self.compare(calls=0)
        self.assertEqual(event["status"], "mismatch")

    def test_reference_database_collections_are_not_probed(self):
        probe = Probe(lambda frame: frame)
        namespace = {"collect": intercept(probe)}
        source = "result = collect('frame')"
        exec(compile(source, "/site-packages/duckdb/_sources/polars.py", "exec"), namespace)
        self.assertEqual((namespace["result"], probe.events), ("frame", []))

    def test_unsupported_only_before_execution(self):
        event, _ = self.compare(error=NotImplementedError("join"), calls=0)
        self.assertEqual(event["status"], "unsupported")
        event, _ = self.compare(error=NotImplementedError("late failure"))
        self.assertEqual(event["status"], "mismatch")

    def test_different_values_and_types_are_mismatches(self):
        for candidate in (pl.DataFrame({"x": [2]}), pl.DataFrame({"x": [1.0]})):
            with self.subTest(candidate=candidate):
                event, actual = self.compare(candidate=candidate)
                self.assertEqual(event["status"], "mismatch")
                self.assertIs(actual, candidate)

    def test_a_reordered_result_is_a_mismatch_marked_order_only(self):
        reference = pl.DataFrame({"x": [1, 2]})
        for candidate, marked in ((reference.reverse(), True), (pl.DataFrame({"x": [2, 3]}), False)):
            event, _ = self.compare(reference=reference, candidate=candidate)
            self.assertEqual((event["status"], event.get("order_only", False)), ("mismatch", marked))

    def test_order_is_checked(self):
        event, _ = self.compare(reference=pl.DataFrame({"x": [1, 2]}),
                                candidate=pl.DataFrame({"x": [2, 1]}))
        self.assertEqual(event["status"], "mismatch")

    def test_explicit_unordered_contract_still_checks_values(self):
        for values, status in (([2, 1], "pass"), ([3, 1], "mismatch")):
            event, _ = self.compare(reference=pl.DataFrame({"x": [1, 2]}),
                                    candidate=pl.DataFrame({"x": values}), check_row_order=False)
            self.assertEqual(event["status"], status)

    def test_row_order_exception_applies_only_to_named_query(self):
        for ordinals, values, status in (([1], [2, 1], "pass"), ([2], [2, 1], "mismatch"),
                                         ([1], [2, 3], "mismatch")):
            event, _ = self.compare(reference=pl.DataFrame({"x": [1, 2]}),
                                    candidate=pl.DataFrame({"x": values}), unordered_queries=ordinals)
            self.assertEqual(event["status"], status)

    def test_pinned_unseeded_rolling_ranks(self):
        reference = pl.DataFrame({"a": [1, None], "lo": [2, None], "hi": [4, None], "random": [4, None]})
        for draws, status in (([2, None], "pass"), ([5, None], "mismatch"),
                              ([2, 0], "mismatch"), ([None, 1], "mismatch")):
            candidate = reference.with_columns(pl.Series("random", draws))
            event, _ = self.compare(reference=reference, candidate=candidate, random_rank=True)
            self.assertEqual(event["status"], status)

    def test_pinned_unordered_selection_checks_values_types_size_and_uniqueness(self):
        reference = pl.DataFrame({"x": [1, 2]})
        for candidate, status in ((pl.DataFrame({"x": [2, 3]}), "pass"),
                                  (pl.DataFrame({"x": [3, 2]}), "pass"),
                                  (pl.DataFrame({"x": [3, 4]}), "mismatch"),
                                  (pl.DataFrame({"x": [2, 2]}), "mismatch"),
                                  (pl.DataFrame({"x": [3]}), "mismatch"),
                                  (pl.DataFrame({"x": [2.0, 3.0]}), "mismatch")):
            with self.subTest(candidate=candidate):
                event, _ = self.compare(reference=reference, candidate=candidate, allowed_rows=[[1], [2], [3]])
                self.assertEqual(event["status"], status)

    def test_native_failure_is_not_unsupported(self):
        event, _ = self.compare(error=RuntimeError("failed"))
        self.assertEqual(event["status"], "mismatch")

    def test_matching_error_is_raised_for_upstream_message_assertions(self):
        candidate_error = ValueError("candidate message")
        event, result = self.compare(reference_error=ValueError("reference message"),
                                     error=candidate_error, calls=0)
        self.assertEqual(event["status"], "pass")
        self.assertIs(result, candidate_error)

    def test_different_error_type_is_a_mismatch(self):
        event, _ = self.compare(reference_error=ValueError("reference"), error=RuntimeError("candidate"))
        self.assertEqual(event["status"], "mismatch")

    def test_candidate_success_when_reference_errors_is_a_mismatch(self):
        event, _ = self.compare(reference_error=ValueError("reference"))
        self.assertEqual(event["status"], "mismatch")

    def test_eager_fixture_operations_do_not_count(self):
        flags = pl.QueryOptFlags()
        flags._pyoptflags.eager = True
        probe = Probe(lambda *args, **kwargs: "fixture")
        self.assertEqual(probe.collect(None, optimizations=flags), "fixture")
        self.assertEqual(probe.events, [])

    def test_special_engine_modes_are_excluded(self):
        probe = Probe(lambda *args, **kwargs: "reference")
        self.assertEqual(probe.collect(None, engine="gpu"), "reference")
        self.assertEqual(probe.events[0]["status"], "excluded")

    def test_test_status_preserves_partial_coverage_and_caught_mismatches(self):
        for events, expected in [([], "unexercised"), (["pass"], "pass"),
                                 (["pass", "unsupported"], "unsupported"),
                                 (["unsupported", "mismatch"], "mismatch"),
                                 (["excluded"], "excluded")]:
            with self.subTest(events=events):
                self.assertEqual(classify({"pytest": "passed", "queries": [{"status": status} for status in events]}), expected)
        self.assertEqual(classify({"pytest": "failed", "queries": [{"status": "unsupported"}]}), "mismatch")


class RowOrderTests(unittest.TestCase):
    left = pl.LazyFrame({"k": [1, 2, 3], "v": [3, 1, 2]})
    right = pl.LazyFrame({"k": [3, 2, 1], "w": [1, 1, 2]})

    def check(self, expected, query):
        for flags in (pl.QueryOptFlags(), pl.QueryOptFlags.none()):
            with self.subTest(plan=query.explain(), flags=flags):
                self.assertEqual(row_order(query, flags), expected)

    def test_sources_and_row_operations_keep_the_order(self):
        self.check(None, self.left)
        self.check(None, self.left.filter(pl.col("v") > 1).with_columns(pl.col("v") + 1).head(2))
        self.check(None, self.left.sort("v", maintain_order=True))
        self.check(None, pl.concat([self.left, self.left]))

    def test_operations_without_maintain_order_specify_none(self):
        for how in ("inner", "left", "right", "full", "semi", "anti"):
            self.check((), self.left.join(self.right, on="k", how=how))
        self.check((), self.left.join(self.right, how="cross"))
        self.check((), self.left.group_by("k").agg(pl.col("v").sum()))
        self.check((), self.left.unique())
        self.check((), self.left.select(pl.col("v").unique()))
        self.check((), self.left.join(self.right, on="k").filter(pl.col("v") > 0).with_columns(x=1))
        self.check((), pl.concat([self.left, self.left.unique()]))

    def test_a_sql_union_keeps_no_order(self):
        # Polars returns either input's rows first, from run to run.
        union = pl.SQLContext(t=self.left).execute("SELECT * FROM t WHERE k < 0 UNION ALL TABLE t")
        self.check((), union)
        self.check(("v",), union.sort("v"))
        # Beside a union that does keep its order, neither is relaxed.
        self.check(None, pl.concat([union, self.left]))

    def test_maintain_order_keeps_a_specified_input_order(self):
        for how in ("left_right", "right_left"):
            self.check(None, self.left.join(self.right, on="k", maintain_order=how))
        self.check(("k", "v"), self.left.join(self.right, on="k", maintain_order="left"))
        self.check(("w",), self.left.join(self.right, on="k", maintain_order="right"))
        self.check(None, self.left.group_by("k", maintain_order=True).agg(pl.col("v").sum()))
        self.check(None, self.left.unique(maintain_order=True))
        grouped = self.left.group_by("k").agg(pl.col("v").sum())
        self.check((), grouped.unique(maintain_order=True))
        self.check((), grouped.join(self.right, on="k", maintain_order="left"))
        self.check(("w",), grouped.join(self.right, on="k", maintain_order="right"))

    def test_a_sort_orders_by_its_keys_only(self):
        joined = self.left.join(self.right, on="k")
        self.check(("w",), joined.sort("w"))
        self.check(("w",), joined.sort("w", maintain_order=True))
        self.check(("v", "w"), joined.sort("w").sort("v", maintain_order=True))
        self.check(("w",), self.right.sort("w"))
        self.check(("w",), joined.sort("w").select("w", "v"))
        # With the key gone or replaced, the order cannot be checked.
        self.check(None, joined.sort("w").select("v"))
        self.check(None, joined.sort("w").with_columns(w=pl.col("v")))
        self.check(None, joined.sort(pl.col("w") + 1))
        self.check(None, joined.select(pl.col("v").sort()))

    def test_probe_relaxes_only_what_the_plan_leaves_open(self):
        def compare(query, candidate):
            import ibex_pyarrow

            engine = object()

            def collect(frame, **kwargs):
                if kwargs.get("engine") is engine:
                    ibex_pyarrow.execute_pipeline("not executed by this bookkeeping test")
                    return candidate
                return frame.collect()

            probe = Probe(collect)
            with patch("conformance.probe.IbexEngine", return_value=engine), \
                    patch.object(ibex_pyarrow, "execute_pipeline", return_value=None):
                probe.collect(query)
            return probe.events[0]["status"]

        joined = self.left.join(self.right, on="k")
        rows = joined.sort("w", "k").collect()
        ties_swapped = rows[[1, 0, 2]]
        self.assertEqual(compare(joined, rows.reverse()), "pass")
        self.assertEqual(compare(joined, rows.with_columns(v=pl.col("v") + 1)), "mismatch")
        self.assertEqual(compare(joined.sort("w"), ties_swapped), "pass")
        self.assertEqual(compare(joined.sort("w"), rows.reverse()), "mismatch")
        self.assertEqual(compare(self.left, self.left.collect().reverse()), "mismatch")


class PinTests(unittest.TestCase):
    def test_previously_passing_queries_cannot_silently_become_unsupported(self):
        tests = {"a": {"queries": [{"query": 1, "status": "unsupported"}, {"query": 2, "status": "pass"}]}}
        required = {"a": [1, 2], "b": [1]}
        self.assertEqual(len(support_regressions(tests, required, full_selection=True)), 2)
        self.assertEqual(len(support_regressions(tests, required, full_selection=False)), 1)

    def test_test_tree_content_changes_invalidate_pin(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            tests = root / "py-polars/tests"
            tests.mkdir(parents=True)
            (root / "py-polars/pyproject.toml").write_text("[project]\n")
            test = tests / "test_example.py"
            test.write_text("original\n")
            original = upstream_digest(root)
            test.write_text("changed\n")
            self.assertNotEqual(upstream_digest(root), original)
            test.write_text("original\n")
            self.assertEqual(upstream_digest(root), original)


if __name__ == "__main__":
    unittest.main()
