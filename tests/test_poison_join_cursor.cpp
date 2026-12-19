// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

// The rows a join adds for its poisoned keys (SPEC.md 2.7, *Joins*), made by
// `PoisonJoinCursor` a slice at a time: only the slices a consumer asks for
// are made, each bounded by rows and bytes, and every uncertain pair is made
// once.

#include <ibex/core/column.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/ir/poison_carrying.hpp>
#include <ibex/parser/lower.hpp>
#include <ibex/parser/parser.hpp>
#include <ibex/runtime/extern_registry.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/lazy_table.hpp>
#include <ibex/runtime/ops.hpp>
#include <ibex/runtime/poison.hpp>
#include <ibex/runtime/table_compare.hpp>

#include <catch2/catch_message.hpp>
#include <catch2/catch_test_macros.hpp>
#include <catch2/matchers/catch_matchers.hpp>
#include <catch2/matchers/catch_matchers_string.hpp>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "poison_join_cursor.hpp"

using namespace ibex;

namespace {

constexpr std::int64_t kPoisoned = std::numeric_limits<std::int64_t>::min();
constexpr std::int64_t kNull = kPoisoned + 1;

/// A key column from `values` (`kPoisoned`: poisoned by `site`; `kNull`: null).
auto key_column(runtime::Table& table, const std::string& name,
                const std::vector<std::int64_t>& values, const std::string& site) -> void {
    Column<std::int64_t> column;
    runtime::ValidityBitmap valid(values.size(), true);
    runtime::PoisonSet set;
    bool any_null = false;
    for (std::size_t i = 0; i < values.size(); ++i) {
        const bool missing = values[i] == kPoisoned || values[i] == kNull;
        column.push_back(missing ? 0 : values[i]);
        if (missing) {
            valid.set(i, false);
            any_null = true;
        }
        if (values[i] == kPoisoned) {
            set.rows.push_back(static_cast<runtime::PoisonRow>(i));
            set.sites.push_back(runtime::intern_panic_site(site));
        }
    }
    table.add_column(name, std::move(column));
    if (any_null) {
        table.columns.back().validity =
            runtime::Nullness(std::move(valid), runtime::poison::make(std::move(set)));
    }
}

/// `{k, <payload> = 0..n-1}`.
auto side(const std::vector<std::int64_t>& keys, const std::string& payload,
          const std::string& site) -> runtime::Table {
    runtime::Table table;
    key_column(table, "k", keys, site);
    Column<std::int64_t> ids;
    for (std::size_t i = 0; i < keys.size(); ++i) {
        ids.push_back(static_cast<std::int64_t>(i));
    }
    table.add_column(payload, std::move(ids));
    return table;
}

auto int_at(const runtime::Table& table, const std::string& name, std::size_t row) -> std::int64_t {
    return std::get<Column<std::int64_t>>(*table.find_entry(name)->column)[row];
}

auto poisoned_rows(const runtime::PoisonPtr& set) -> std::size_t {
    return set == nullptr ? 0 : set->rows.size();
}

auto split(const runtime::Table& left, const runtime::Table& right, ir::JoinKind kind,
           runtime::PoisonJoinLimits limits) -> runtime::PoisonKeySplit {
    auto made = runtime::split_poisoned_keys(left, right, kind, {ir::JoinKey{"k"}}, {}, limits);
    REQUIRE(made.has_value());
    REQUIRE(made->has_value());
    return std::move(made->value());  // NOLINT(bugprone-unchecked-optional-access)
}

/// Every slice left, by size.
auto drain(runtime::PoisonJoinCursor& cursor) -> std::vector<runtime::Table> {
    std::vector<runtime::Table> slices;
    while (true) {
        auto slice = cursor.next();
        REQUIRE(slice.has_value());
        if (!slice->has_value()) {
            return slices;
        }
        slices.push_back(std::move(slice->value()));
    }
}

}  // namespace

TEST_CASE("a poisoned key's matches are made only as slices are asked for",
          "[poison][join][cursor]") {
    // One poisoned row against ten rows it may match: three to a slice.
    const auto left = side({kPoisoned}, "a", "left key");
    const auto right = side(std::vector<std::int64_t>(10, 7), "b", "unused");
    auto parts = split(left, right, ir::JoinKind::Inner, {.rows = 3, .bytes = 1U << 20U});
    CHECK(parts.left.rows() == 0);
    CHECK(parts.right.rows() == 10);

    auto first = parts.rest.next();
    REQUIRE(first.has_value());
    REQUIRE(first->has_value());
    const runtime::Table& slice = first->value();  // NOLINT(bugprone-unchecked-optional-access)
    CHECK(slice.rows() == 3);
    CHECK(parts.rest.rows_generated() == 3);  // the other seven were never made
    for (std::size_t row = 0; row < 3; ++row) {
        CHECK(int_at(slice, "k", row) == 7);  // the key of the row it matched
        CHECK(int_at(slice, "b", row) == static_cast<std::int64_t>(row));
    }
    CHECK(poisoned_rows(slice.row_state.poisoned) == 3);  // each may not exist

    std::vector<std::size_t> sizes;
    for (const auto& rest : drain(parts.rest)) {
        sizes.push_back(rest.rows());
    }
    CHECK(sizes == std::vector<std::size_t>{3, 3, 1});
    CHECK(parts.rest.rows_generated() == 10);
}

TEST_CASE("a slice is bounded by bytes, and one wider row is a slice of its own",
          "[poison][join][cursor]") {
    const auto left = side({kPoisoned}, "a", "left key");
    auto right = side({7, 7, 7, 7}, "b", "unused");
    right.add_column("s", Column<std::string>{"a", "a", std::string(1000, 'x'), "a"});
    auto parts = split(left, right, ir::JoinKind::Inner, {.rows = 100, .bytes = 300});

    auto first = parts.rest.next();
    REQUIRE(first.has_value());
    REQUIRE(first->has_value());
    CHECK(first->value().rows() == 2);        // NOLINT(bugprone-unchecked-optional-access)
    CHECK(parts.rest.rows_generated() == 3);  // the wide row, made, waits

    std::vector<std::size_t> sizes;
    for (const auto& rest : drain(parts.rest)) {
        sizes.push_back(rest.rows());
    }
    CHECK(sizes == std::vector<std::size_t>{1, 1});
}

TEST_CASE("a poisoned key's duplicate matches cross slice boundaries intact",
          "[poison][join][cursor]") {
    const auto left = side({kPoisoned, 1}, "a", "left key");
    const auto right = side({1, 1, 2, 2, kNull, 2}, "b", "unused");
    for (const std::size_t rows : {std::size_t{1}, std::size_t{2}, std::size_t{1000}}) {
        INFO("slice rows " << rows);
        auto parts = split(left, right, ir::JoinKind::Inner, {.rows = rows, .bytes = 1U << 20U});
        std::vector<std::pair<std::int64_t, std::int64_t>> made;
        made.reserve(right.rows());
        for (const auto& slice : drain(parts.rest)) {
            CHECK(slice.rows() <= rows);
            for (std::size_t row = 0; row < slice.rows(); ++row) {
                made.emplace_back(int_at(slice, "k", row), int_at(slice, "b", row));
            }
        }
        // Each non-null right row once, in the right side's order.
        CHECK(made == std::vector<std::pair<std::int64_t, std::int64_t>>{
                          {1, 0}, {1, 1}, {2, 2}, {2, 3}, {2, 5}});
    }
}

TEST_CASE("an inner join with both keys poisoned makes each uncertain pair once",
          "[poison][join][cursor]") {
    // left {1, P} join right {1, P}: the clean pair, P_L with the right 1,
    // the left 1 with P_R, and P_L with P_R, unplaced and its key unknown.
    const auto left = side({1, kPoisoned}, "a", "left key");
    const auto right = side({1, kPoisoned}, "b", "right key");
    auto joined = runtime::join_tables(left, right, ir::JoinKind::Inner, {ir::JoinKey{"k"}});
    REQUIRE(joined.has_value());
    CHECK(joined->rows() == 4);
    CHECK(poisoned_rows(joined->row_state.poisoned) == 3);
    CHECK(poisoned_rows(joined->row_state.unplaced) == 1);
    const auto* key = joined->find_entry("k");
    REQUIRE(key != nullptr);
    CHECK(poisoned_rows(key->validity.poison) == 1);
    for (std::size_t row = 0; row < joined->rows(); ++row) {
        const bool unknown = runtime::is_null(*key, row);
        CHECK(unknown == (int_at(*joined, "a", row) == 1 && int_at(*joined, "b", row) == 1));
        if (!unknown) {
            CHECK(int_at(*joined, "k", row) == 1);
        }
    }
}

TEST_CASE("a known null key matches nothing, poisoned keys or not", "[poison][join][cursor]") {
    // Keys (k, j): the left row's k is poisoned and its j null, so it can
    // match nothing: a left join keeps it, certainly; an inner join drops it.
    runtime::Table left;
    key_column(left, "k", {kPoisoned}, "left key");
    key_column(left, "j", {kNull}, "unused");
    runtime::Table right;
    key_column(right, "k", {1}, "unused");
    key_column(right, "j", {0}, "unused");  // the value under the left's null
    const std::vector<ir::JoinKey> keys{ir::JoinKey{"k"}, ir::JoinKey{"j"}};
    auto kept = runtime::join_tables(left, right, ir::JoinKind::Left, keys);
    REQUIRE(kept.has_value());
    CHECK(kept->rows() == 1);
    CHECK(kept->row_state.poisoned == nullptr);
    CHECK(poisoned_rows(kept->find_entry("k")->validity.poison) == 1);
    auto inner = runtime::join_tables(left, right, ir::JoinKind::Inner, keys);
    REQUIRE(inner.has_value());
    CHECK(inner->rows() == 0);

    SECTION("a null key on the other side") {
        runtime::Table l;
        key_column(l, "k", {kPoisoned}, "left key");
        key_column(l, "j", {1}, "unused");
        runtime::Table r;
        key_column(r, "k", {kNull}, "unused");
        key_column(r, "j", {1}, "unused");
        auto unmatched = runtime::join_tables(l, r, ir::JoinKind::Left, keys);
        REQUIRE(unmatched.has_value());
        CHECK(unmatched->rows() == 1);
        CHECK(unmatched->row_state.poisoned == nullptr);  // it exists for certain
    }
}

TEST_CASE("a poisoned Categorical key takes a String key it may match", "[poison][join][cursor]") {
    runtime::Table left;
    Column<Categorical> k;
    k.push_back("a");
    k.push_back("a");  // poisoned below
    left.add_column("k", std::move(k));
    runtime::ValidityBitmap valid(2, true);
    valid.set(1, false);
    runtime::PoisonSet set;
    set.rows.push_back(1);
    set.sites.push_back(runtime::intern_panic_site("left key"));
    left.columns[0].validity =
        runtime::Nullness(std::move(valid), runtime::poison::make(std::move(set)));
    runtime::Table right;
    right.add_column("k", Column<std::string>{"a", "a", "b"});

    auto joined = runtime::join_tables(left, right, ir::JoinKind::Inner, {ir::JoinKey{"k"}});
    REQUIRE(joined.has_value());
    REQUIRE(joined->rows() == 5);  // the known row twice, the poisoned one thrice
    const auto& column = std::get<Column<Categorical>>(*joined->find_entry("k")->column);
    std::vector<std::string> values;
    values.reserve(joined->rows());
    for (std::size_t row = 0; row < joined->rows(); ++row) {
        values.emplace_back(column[row]);
    }
    std::ranges::sort(values);
    CHECK(values == std::vector<std::string>{"a", "a", "a", "a", "b"});
    CHECK(poisoned_rows(joined->row_state.poisoned) == 3);
}

TEST_CASE("a poisoned Categorical key takes the text of another dictionary's key",
          "[poison][join][cursor]") {
    // The two sides' dictionaries differ: codes do not carry across.
    runtime::Table left;
    Column<Categorical> k;
    k.push_back("a");
    k.push_back("a");  // poisoned below
    left.add_column("k", std::move(k));
    runtime::ValidityBitmap valid(2, true);
    valid.set(1, false);
    runtime::PoisonSet set;
    set.rows.push_back(1);
    set.sites.push_back(runtime::intern_panic_site("left key"));
    left.columns[0].validity =
        runtime::Nullness(std::move(valid), runtime::poison::make(std::move(set)));

    const auto values_of = [](const runtime::Table& joined) {
        const auto& column = std::get<Column<Categorical>>(*joined.find_entry("k")->column);
        std::vector<std::string> values;
        values.reserve(joined.rows());
        for (std::size_t row = 0; row < joined.rows(); ++row) {
            values.emplace_back(column[row]);
        }
        std::ranges::sort(values);
        return values;
    };
    SECTION("dictionaries in another order") {
        runtime::Table right;
        Column<Categorical> r;
        r.push_back("b");  // code 0 here, "a" is code 0 on the left
        r.push_back("a");
        r.push_back("a");
        right.add_column("k", std::move(r));
        auto joined = runtime::join_tables(left, right, ir::JoinKind::Inner, {ir::JoinKey{"k"}});
        REQUIRE(joined.has_value());
        CHECK(values_of(*joined) == std::vector<std::string>{"a", "a", "a", "a", "b"});
    }
    SECTION("a larger dictionary on the other side") {
        runtime::Table right;
        Column<Categorical> r;
        r.push_back("a");
        r.push_back("b");
        r.push_back("c");  // code 2, past the left dictionary
        right.add_column("k", std::move(r));
        auto joined = runtime::join_tables(left, right, ir::JoinKind::Inner, {ir::JoinKey{"k"}});
        REQUIRE(joined.has_value());
        CHECK(values_of(*joined) == std::vector<std::string>{"a", "a", "b", "c"});
    }
}

TEST_CASE("semi and anti joins keep a poisoned-key row once", "[poison][join][cursor]") {
    const auto left = side({kPoisoned, 5}, "a", "left key");
    const auto right = side({1, 1}, "b", "unused");
    const std::vector<ir::JoinKey> on_k{ir::JoinKey{"k"}};
    auto semi = runtime::join_tables(left, right, ir::JoinKind::Semi, on_k);
    REQUIRE(semi.has_value());
    CHECK(semi->rows() == 1);  // it may match: once, and it may not exist
    CHECK(poisoned_rows(semi->row_state.poisoned) == 1);
    auto anti = runtime::join_tables(left, right, ir::JoinKind::Anti, on_k);
    REQUIRE(anti.has_value());
    CHECK(anti->rows() == 2);  // 5, and the poisoned row, which may match
    CHECK(poisoned_rows(anti->row_state.poisoned) == 1);

    const auto nothing = side({}, "b", "unused");
    auto alone = runtime::join_tables(left, nothing, ir::JoinKind::Anti, on_k);
    REQUIRE(alone.has_value());
    CHECK(alone->rows() == 2);
    CHECK(alone->row_state.poisoned == nullptr);  // nothing to match: it exists
}

TEST_CASE("a filter after a high-fanout join drops a poisoned key's matches slice by slice",
          "[poison][join][cursor]") {
    // The poisoned row may match every one of 200 000 rows: more than three
    // slices, each dropped by the filter. Keeping one fails with the panic.
    runtime::TableRegistry registry;
    Column<std::int64_t> y;
    Column<std::int64_t> w;
    for (std::int64_t i = 0; i < 200000; ++i) {
        y.push_back(1);
        w.push_back(i);
    }
    runtime::Table k;
    k.add_column("y", std::move(y));
    k.add_column("w", std::move(w));
    registry.emplace("k", std::move(k));
    const std::string prefix =
        "let s = Table { x = [1, 2] }[update { y = case { x == 2 => panic(\"x is 2\"), "
        "else => x } }];\n";
    const auto run = [&](const std::string& query) -> std::expected<runtime::Table, std::string> {
        auto parsed = parser::parse(prefix + query);
        REQUIRE(parsed.has_value());
        auto lowered = parser::lower(*parsed);
        REQUIRE(lowered.has_value());
        return runtime::interpret(**lowered, registry);
    };
    auto dropped = run("(s join k on y)[filter x != 2][select { n = count() }];");
    REQUIRE(dropped.has_value());
    CHECK(int_at(*dropped, "n", 0) == 200000);
    auto kept = run("(s join k on y)[filter w == 7][select { x, w }];");
    REQUIRE_FALSE(kept.has_value());
    CHECK(kept.error() == "panic: x is 2");
}

namespace {

/// `k`: `fanout` rows with `y = 1`, then one with `y = 2`; `w` numbers them.
auto high_fanout_side(std::int64_t fanout = 200000) -> runtime::Table {
    Column<std::int64_t> y;
    Column<std::int64_t> w;
    for (std::int64_t i = 0; i <= fanout; ++i) {
        y.push_back(i < fanout ? 1 : 2);
        w.push_back(i);
    }
    runtime::Table k;
    k.add_column("y", std::move(y));
    k.add_column("w", std::move(w));
    return k;
}

constexpr const char* kPoisonedKeyPrefix =
    "let s = Table { x = [1, 2] }[update { y = case { x == 2 => panic(\"x is 2\"), "
    "else => x } }];\n";

auto lower_query(const std::string& query) -> ir::NodePtr {
    auto parsed = parser::parse(query);
    REQUIRE(parsed.has_value());
    auto lowered = parser::lower(*parsed);
    REQUIRE(lowered.has_value());
    return std::move(*lowered);
}

}  // namespace

TEST_CASE("the operators that stream over a join's poisoned keys", "[poison][join][cursor]") {
    // One rule, `ir::is_chunkwise_step`, for the runtime and the emitter.
    const std::string prefix =
        std::string(R"(extern fn position(x: Series<Int>) -> Series<Int> from "test.hpp";
)") + kPoisonedKeyPrefix;
    const auto chain_join = [&](const std::string& query) {
        const auto plan = lower_query(prefix + query);
        return ir::poison_join_below_chunkwise_chain(*plan) != nullptr;
    };
    CHECK(chain_join("(s join k on y)[filter w != 7];"));
    CHECK(chain_join("(s join k on y)[filter w != 7][select { x, w }];"));
    CHECK(chain_join("(s left join k on y)[update { z = w + 1 }][rename { v = z }];"));
    CHECK(chain_join("(s join k on y)[filter case { w == 7 => panic(\"seven\"), else => true }];"));
    // A column extern sees all rows of its clause at once (SPEC.md 11.3).
    CHECK_FALSE(chain_join("(s join k on y)[filter position(w) != 7];"));
    CHECK_FALSE(chain_join("(s join k on y)[update { z = cumsum(w) }];"));
    CHECK_FALSE(chain_join("(s join k on y)[update { z = w + 1 }, by x];"));
    CHECK_FALSE(chain_join("(s join k on y)[select { n = count() }];"));
    // No poison to carry, or a join that collects its keys.
    CHECK_FALSE(chain_join("(Table { y = [1] } join k on y)[filter w != 7];"));
    CHECK_FALSE(chain_join("(s join k on y expect n:1)[filter w != 7];"));
}

TEST_CASE("a column extern over a join's poisoned keys is called once", "[poison][join][cursor]") {
    // The 400 001 rows the join makes come in several slices; the extern
    // must see them all in one call. Both terms read both sides, so neither
    // moves below the join.
    runtime::TableRegistry registry;
    registry.emplace("k", high_fanout_side());
    std::atomic<std::size_t> calls{0};
    runtime::ExternRegistry externs;
    externs.register_column(
        "position", runtime::ScalarKind::Int,
        [&](const runtime::ExternArgs&,
            std::size_t rows) -> std::expected<runtime::ExternColumn, std::string> {
            ++calls;
            Column<std::int64_t> out;
            out.reserve(rows);
            for (std::size_t i = 0; i < rows; ++i) {
                out.push_back(static_cast<std::int64_t>(i));
            }
            return runtime::ExternColumn{.column = std::move(out), .validity = {}};
        });
    const auto count_kept = [&](const std::string& predicate) {
        const auto plan = lower_query(
            std::string(R"(extern fn position(x: Series<Int>) -> Series<Int> from "test.hpp";
)") + kPoisonedKeyPrefix +
            "(s join k on y)[filter " + predicate + "][select { n = count() }];");
        auto result = runtime::interpret(*plan, registry, nullptr, &externs, nullptr);
        REQUIRE(result.has_value());
        return int_at(*result, "n", 0);
    };
    SECTION("an ordinary filter") {
        CHECK(count_kept("position(x + w) >= 0 && x + w != w + 2") == 200000);
    }
    SECTION("a filter that evaluates a panic") {
        CHECK(count_kept("position(x + w) >= 0 && case { x + w == w + 2 => false, "
                         "x < 0 => panic(\"negative\"), else => true }") == 200000);
    }
    CHECK(calls.load() == 1);
}

TEST_CASE("a compiled join chain filters a poisoned key's matches slice by slice",
          "[poison][join][cursor]") {
    // `ops::join_chain`, what the emitter writes for a join and the chunkwise
    // operators above it: the 200 001 rows the poisoned key may match are
    // filtered as they are made, never gathered into one table.
    runtime::Table left;
    left.add_column("x", Column<std::int64_t>{1, 2});
    key_column(left, "y", {2, kPoisoned}, "x is 2");
    const runtime::Table right = high_fanout_side();
    const std::vector<ir::JoinKey> keys{ir::JoinKey{"y"}};
    const auto x_is_not_2 =
        ops::filter_cmp(ir::CompareOp::Ne, ops::filter_col("x"), ops::filter_int(2));

    const auto drains = runtime::poison_join_drains();
    auto chained =
        ops::join_chain(left, right, ir::JoinKind::Inner, keys, {ops::filter_step(x_is_not_2)});
    CHECK(runtime::poison_join_drains() == drains);
    REQUIRE(chained.rows() == 1);
    CHECK(int_at(chained, "w", 0) == 200000);
    CHECK(chained.row_state.poisoned == nullptr);

    // Keeping one of them keeps a row that may not exist: it fails when the
    // result is collected.
    auto kept = ops::join_chain(left, right, ir::JoinKind::Inner, keys,
                                {ops::filter_step(ops::filter_cmp(
                                     ir::CompareOp::Eq, ops::filter_col("w"), ops::filter_int(7))),
                                 ops::project_step({"x", "w", ir::kRowPoisonColumn})});
    CHECK(runtime::poison_join_drains() == drains);
    CHECK(kept.rows() == 1);
    CHECK_THROWS_WITH(ops::checked_result(std::move(kept)),
                      Catch::Matchers::ContainsSubstring("x is 2"));

    // The whole-table join gathers them all first: the same rows.
    const auto whole = ops::filter(ops::inner_join(left, right, keys), x_is_not_2);
    CHECK(runtime::poison_join_drains() == drains + 1);
    CHECK(whole.rows() == 1);
}

TEST_CASE("chunkwise steps stream a join's poisoned keys to the result", "[poison][join][cursor]") {
    // The clean rows reach the result before the first slice of uncertain
    // ones fails it. Gathering the join's output for the step, which would
    // copy every uncertain row, would fail before any chunk is delivered.
    runtime::TableRegistry registry;
    registry.emplace("k", high_fanout_side());
    std::string step;
    SECTION("an update") {
        step = "[update { z = x + w }]";
    }
    SECTION("a filter") {
        step = "[filter x + w >= w]";
    }
    const auto plan = lower_query(std::string(kPoisonedKeyPrefix) + "(s join k on y)" + step + ";");
    runtime::ExecutionContext exec;
    exec.operator_grain_policy.poison_join_slice_rows = 50000;
    std::vector<std::size_t> sizes;
    auto result = runtime::interpret_chunks(
        *plan, registry, nullptr, nullptr, exec,
        [&](const runtime::Table& chunk) -> std::expected<void, std::string> {
            sizes.push_back(chunk.rows());
            return {};
        });
    REQUIRE_FALSE(result.has_value());
    CHECK(result.error() == "panic: x is 2");
    CHECK(sizes == std::vector<std::size_t>{200000});
}

TEST_CASE("the uncertain rows held at once do not grow with a poisoned key's fanout",
          "[poison][join][cursor][memory]") {
    // The poisoned row may match every row of `k`; a filter above the join
    // drops each match. However many there are, a slice is freed once the
    // filter has read it, and the one the join makes ahead is the one it
    // hands on next: the peak is one slice's budget (no row here is wider
    // than it), whether `k` holds 20 000 matching rows or four times as many.
    // The inputs, the clean result and the output are not counted.
    constexpr std::size_t kSliceBytes = std::size_t{64} << 10U;
    const auto peak_for = [&](std::int64_t fanout) {
        runtime::TableRegistry registry;
        registry.emplace("k", high_fanout_side(fanout));
        const auto plan =
            lower_query(std::string(kPoisonedKeyPrefix) +
                        "(s join k on y)[filter x + w != w + 2][select { n = count() }];");
        runtime::ExecutionContext exec;
        exec.operator_grain_policy.poison_join_slice_bytes = kSliceBytes;
        const auto before = runtime::poison_join_storage();
        runtime::reset_poison_join_storage_peak();
        auto result = runtime::interpret(*plan, registry, nullptr, nullptr, nullptr, exec);
        REQUIRE(result.has_value());
        CHECK(int_at(*result, "n", 0) == fanout);  // the clean rows: x = 1 has y = 1
        const auto after = runtime::poison_join_storage();
        CHECK(after.live == before.live);  // every slice was freed
        return after.peak - before.live;
    };
    const auto small = peak_for(20000);
    const auto large = peak_for(80000);
    CHECK(small > 0);
    CHECK(small <= kSliceBytes);
    CHECK(large == small);
}

TEST_CASE("a compiled join chain holds a bounded number of uncertain rows",
          "[poison][join][cursor][memory]") {
    // `ops::join_chain` with the default slice budget: the peak stays at the
    // same few slices as the fanout grows fourfold. The whole-table join,
    // which gathers every slice before the filter, holds them all.
    runtime::Table left;
    left.add_column("x", Column<std::int64_t>{1, 2});
    key_column(left, "y", {2, kPoisoned}, "x is 2");
    const std::vector<ir::JoinKey> keys{ir::JoinKey{"y"}};
    const auto x_is_not_2 =
        ops::filter_cmp(ir::CompareOp::Ne, ops::filter_col("x"), ops::filter_int(2));
    const auto peak_of = [](const auto& run) {
        const auto before = runtime::poison_join_storage();
        runtime::reset_poison_join_storage_peak();
        const runtime::Table result = run();
        CHECK(result.rows() == 1);
        const auto after = runtime::poison_join_storage();
        CHECK(after.live == before.live);
        return after.peak - before.live;
    };
    const auto chained = [&](std::int64_t fanout) {
        const runtime::Table right = high_fanout_side(fanout);
        return peak_of([&] {
            return ops::join_chain(left, right, ir::JoinKind::Inner, keys,
                                   {ops::filter_step(x_is_not_2)});
        });
    };
    const auto small = chained(200000);
    const auto large = chained(800000);
    CHECK(small > 0);
    CHECK(small <= runtime::OperatorGrainPolicy{}.poison_join_slice_bytes);
    CHECK(large == small);

    const runtime::Table right = high_fanout_side(800000);
    const auto whole =
        peak_of([&] { return ops::filter(ops::inner_join(left, right, keys), x_is_not_2); });
    CHECK(whole > 4 * large);
}

namespace {

/// The cursor's slices for `left` join `right` on `keys`, with its index
/// budget `index_bytes` (zero: every poisoned row scans), and how many rows
/// it compared.
struct Drained {
    std::vector<runtime::Table> slices;
    std::size_t tried = 0;
};
auto drain_with(const runtime::Table& left, const runtime::Table& right, ir::JoinKind kind,
                const std::vector<ir::JoinKey>& keys, std::size_t index_bytes) -> Drained {
    auto made = runtime::split_poisoned_keys(
        left, right, kind, keys, {},
        {.rows = 4, .bytes = std::size_t{1} << 20U, .index_bytes = index_bytes});
    REQUIRE(made.has_value());
    REQUIRE(made->has_value());
    auto& cursor = made->value().rest;  // NOLINT(bugprone-unchecked-optional-access)
    Drained out;
    out.slices = drain(cursor);
    out.tried = cursor.rows_tried();
    return out;
}

/// The index changes which rows are compared, never what is made: the same
/// slices, row for row, with the same poison.
void check_same(const Drained& scanned, const Drained& indexed) {
    REQUIRE(indexed.slices.size() == scanned.slices.size());
    for (std::size_t i = 0; i < scanned.slices.size(); ++i) {
        INFO("slice " << i);
        const auto mismatch = runtime::compare_tables(scanned.slices[i], indexed.slices[i]);
        CHECK_FALSE(mismatch.has_value());
        CHECK(poisoned_rows(indexed.slices[i].row_state.poisoned) ==
              poisoned_rows(scanned.slices[i].row_state.poisoned));
        CHECK(poisoned_rows(indexed.slices[i].row_state.unplaced) ==
              poisoned_rows(scanned.slices[i].row_state.unplaced));
    }
}

/// A key column of `T` from `values` (of `V`), nullopt a null.
template <typename T, typename V = T>
void add_key(runtime::Table& table, const std::string& name,
             const std::vector<std::optional<V>>& values) {
    Column<T> column;
    runtime::ValidityBitmap valid(values.size(), true);
    bool any_null = false;
    for (std::size_t i = 0; i < values.size(); ++i) {
        if (values[i].has_value()) {
            column.push_back(*values[i]);  // NOLINT(bugprone-unchecked-optional-access)
        } else {
            column.push_back(V{});
            valid.set(i, false);
            any_null = true;
        }
    }
    table.add_column(name, std::move(column));
    if (any_null) {
        table.columns.back().validity = runtime::Nullness(std::move(valid), nullptr);
    }
}

}  // namespace

TEST_CASE("an index on known key components makes the rows a scan makes",
          "[poison][join][cursor][index]") {
    // Keys { g, y }: rows whose `y` is poisoned repeat the pattern "g known",
    // so the second of them indexes the other side on `g`.
    const std::vector<ir::JoinKey> keys{ir::JoinKey{"g"}, ir::JoinKey{"y"}};
    const auto run = [&](const runtime::Table& left, const runtime::Table& right,
                         ir::JoinKind kind) {
        const auto scanned = drain_with(left, right, kind, keys, 0);
        const auto indexed = drain_with(left, right, kind, keys, std::size_t{1} << 20U);
        check_same(scanned, indexed);
        CHECK(indexed.tried < scanned.tried);
    };
    SECTION("integer keys, every kind") {
        runtime::Table left;
        add_key<std::int64_t>(left, "g", {1, 2, 1, 3, 2, 1, std::nullopt});
        key_column(left, "y", {kPoisoned, kPoisoned, 5, kPoisoned, kPoisoned, 7, kPoisoned},
                   "left y");
        runtime::Table right;
        add_key<std::int64_t>(right, "g", {1, 1, 2, std::nullopt, 3, 1, 2, 1});
        key_column(right, "y", {5, 6, 7, 8, 9, 5, kNull, 7}, "unused");
        for (const auto kind :
             {ir::JoinKind::Inner, ir::JoinKind::Left, ir::JoinKind::Semi, ir::JoinKind::Anti}) {
            INFO("kind " << static_cast<int>(kind));
            run(left, right, kind);
        }
    }
    SECTION("poison on both sides of an inner join") {
        runtime::Table left;
        add_key<std::int64_t>(left, "g", {1, 2, 1, 2});
        key_column(left, "y", {kPoisoned, kPoisoned, 5, 6}, "left y");
        runtime::Table right;
        add_key<std::int64_t>(right, "g", {1, 2, 1, 2, 1});
        key_column(right, "y", {5, kPoisoned, kPoisoned, 6, 7}, "right y");
        run(left, right, ir::JoinKind::Inner);
    }
    SECTION("a Categorical key against a String key") {
        runtime::Table left;
        add_key<Categorical, std::string>(left, "g", {"a", "b", "a", "c"});
        key_column(left, "y", {kPoisoned, kPoisoned, kPoisoned, 1}, "left y");
        runtime::Table right;
        add_key<std::string>(right, "g", {"a", "b", "b", std::nullopt, "a", "c"});
        key_column(right, "y", {1, 2, 3, 4, 5, 6}, "unused");
        run(left, right, ir::JoinKind::Inner);
    }
    SECTION("double keys: -0 equals 0, NaN equals nothing") {
        const double nan = std::numeric_limits<double>::quiet_NaN();
        runtime::Table left;
        add_key<double>(left, "g", {0.0, -0.0, nan, 1.5, 0.0});
        key_column(left, "y", {kPoisoned, kPoisoned, kPoisoned, kPoisoned, 3}, "left y");
        runtime::Table right;
        add_key<double>(right, "g", {-0.0, 0.0, nan, 1.5, 2.5, 0.0});
        key_column(right, "y", {1, 2, 3, 4, 5, 3}, "unused");
        run(left, right, ir::JoinKind::Inner);
        run(left, right, ir::JoinKind::Left);
    }
}

TEST_CASE("a poisoned row's index is built for a repeated pattern, within its budget",
          "[poison][join][cursor][index]") {
    // 1000 rows on the right, 10 values of `g`: each poisoned row agrees
    // with 100 of them.
    const std::vector<ir::JoinKey> keys{ir::JoinKey{"g"}, ir::JoinKey{"y"}};
    runtime::Table right;
    {
        std::vector<std::optional<std::int64_t>> g;
        std::vector<std::int64_t> y;
        for (std::int64_t i = 0; i < 1000; ++i) {
            g.emplace_back(i % 10);
            y.push_back(i);
        }
        add_key<std::int64_t>(right, "g", g);
        key_column(right, "y", y, "unused");
    }
    const auto left_with = [](std::size_t poisoned) {
        runtime::Table left;
        std::vector<std::optional<std::int64_t>> g;
        std::vector<std::int64_t> y;
        for (std::size_t i = 0; i < poisoned; ++i) {
            g.emplace_back(static_cast<std::int64_t>(i % 10));
            y.push_back(kPoisoned);
        }
        add_key<std::int64_t>(left, "g", g);
        key_column(left, "y", y, "left y");
        return left;
    };
    SECTION("one poisoned row scans") {
        CHECK(drain_with(left_with(1), right, ir::JoinKind::Inner, keys, 1U << 20U).tried == 1000);
    }
    SECTION("the second row with the pattern reads the index") {
        const auto indexed = drain_with(left_with(5), right, ir::JoinKind::Inner, keys, 1U << 20U);
        CHECK(indexed.tried == 1000 + (4 * 100));
        check_same(drain_with(left_with(5), right, ir::JoinKind::Inner, keys, 0), indexed);
    }
    SECTION("an index over the budget scans") {
        CHECK(drain_with(left_with(5), right, ir::JoinKind::Inner, keys, 1000).tried == 5000);
    }
    SECTION("an index whose hashes exceed the budget scans") {
        // Its chain (4 bytes a row) fits; its ten hashes do not.
        CHECK(drain_with(left_with(5), right, ir::JoinKind::Inner, keys, 4000 + 60).tried == 5000);
    }
}

namespace {

/// `p`, a lazy source: `x` = 0..299 999, decoded in units of 50 000 rows,
/// so the probe side reaches the join as six chunks. Decoding unit
/// `fail_unit` fails.
class ProbeUnitReader final : public runtime::LazySourceReader {
   public:
    static constexpr std::size_t kRows = 50000;
    static constexpr std::size_t kUnits = 6;

    explicit ProbeUnitReader(std::size_t fail_unit) : fail_unit_(fail_unit) {}

    auto decode_units() -> std::vector<runtime::SourceUnit> override {
        std::vector<runtime::SourceUnit> units;
        units.reserve(kUnits);
        for (std::size_t u = 0; u < kUnits; ++u) {
            units.push_back({.start = u * kRows, .rows = kRows});
        }
        return units;
    }

    auto decode(const std::vector<std::string>& /*names*/, const runtime::Selection* selection,
                const runtime::SourceUnit* unit, const runtime::ExecutionContext& /*exec*/)
        -> std::expected<runtime::Table, std::string> override {
        const runtime::SourceUnit whole{.start = 0, .rows = kRows * kUnits};
        if (unit == nullptr) {
            unit = &whole;
        }
        if (unit->start / kRows == fail_unit_) {
            return std::unexpected("unit " + std::to_string(fail_unit_) + " failed");
        }
        Column<std::int64_t> x;
        x.reserve(unit->rows);
        for (std::size_t row = unit->start; row < unit->start + unit->rows; ++row) {
            if (selection == nullptr || std::ranges::find(*selection, row) != selection->end()) {
                x.push_back(static_cast<std::int64_t>(row));
            }
        }
        runtime::Table out;
        out.logical_rows = x.size();
        out.add_column("x", std::move(x));
        return out;
    }

   private:
    std::size_t fail_unit_;
};

struct ProbeSources {
    runtime::TableRegistry registry;
    runtime::DeferredScanRegistry deferred;
};

/// `p` (`ProbeUnitReader`), and `d`, the build side: `y` 0 and 1.
auto probe_sources(std::size_t fail_unit = ProbeUnitReader::kUnits) -> ProbeSources {
    ProbeSources out;
    runtime::Table schema;
    schema.add_column("x", Column<std::int64_t>{});
    auto lazy = std::make_shared<runtime::LazyTable>(
        std::move(schema), ProbeUnitReader::kRows * ProbeUnitReader::kUnits,
        [fail_unit] -> std::expected<runtime::LazySourceReaderPtr, std::string> {
            return runtime::LazySourceReaderPtr{std::make_unique<ProbeUnitReader>(fail_unit)};
        });
    out.deferred.emplace("p", runtime::DeferredScan{.lazy = std::move(lazy),
                                                    .conjuncts = {},
                                                    .demand = {"x"},
                                                    .demand_all = false,
                                                    .key_column = {},
                                                    .filter = nullptr});
    runtime::Table d;
    d.add_column("y", Column<std::int64_t>{0, 1});
    d.add_column("v", Column<std::int64_t>{10, 20});
    out.registry.emplace("d", std::move(d));
    return out;
}

}  // namespace

TEST_CASE("a join streams a probe side whose last rows hold poisoned keys",
          "[poison][join][probe]") {
    // `q`'s last row has a poisoned key; its other rows' keys are `x % 3`,
    // and the build side has keys 0 and 1. The probe chunks without poison
    // take the ordinary streaming join and reach the result one by one; the
    // poisoned one comes last and fails it. Gathering the probe side first
    // delivers every clean row as one chunk.
    const auto sources = probe_sources();
    std::string kind;
    std::size_t clean_rows = 0;
    SECTION("inner") {
        kind = "join";
        clean_rows = 200000;
    }
    SECTION("left") {
        kind = "left join";
        clean_rows = 299999;
    }
    SECTION("semi") {
        kind = "semi join";
        clean_rows = 200000;
    }
    SECTION("anti") {
        kind = "anti join";
        clean_rows = 99999;
    }
    const auto plan = lower_query(
        "let q = p[update { y = case { x == 299999 => panic(\"last row\"), else => x % 3 } }];\n"
        "(q " +
        kind + " d on y);");
    const runtime::ExecutionContext exec{.deferred_scans = &sources.deferred,
                                         .execution_profile = nullptr};
    std::vector<std::size_t> sizes;
    auto result = runtime::interpret_chunks(
        *plan, sources.registry, nullptr, nullptr, exec,
        [&](const runtime::Table& chunk) -> std::expected<void, std::string> {
            sizes.push_back(chunk.rows());
            return {};
        });
    REQUIRE_FALSE(result.has_value());
    CHECK(result.error() == "panic: last row");
    CHECK(sizes.size() == ProbeUnitReader::kUnits);
    CHECK(std::ranges::fold_left(sizes, std::size_t{0}, std::plus{}) == clean_rows);
}

TEST_CASE("a streamed probe side's poisoned rows still join every build row",
          "[poison][join][probe]") {
    // The chunk kept for the poison path is joined against the whole build
    // side: a filter that drops the poisoned row's matches leaves the result
    // the clean rows' alone.
    const auto sources = probe_sources();
    const auto plan = lower_query(
        "let q = p[update { y = case { x == 299999 => panic(\"last row\"), else => x % 3 } }];\n"
        "(q join d on y)[filter x + v != 299999 + v][select { n = count(), s = sum(v) }];");
    const runtime::ExecutionContext exec{.deferred_scans = &sources.deferred,
                                         .execution_profile = nullptr};
    auto result = runtime::interpret(*plan, sources.registry, nullptr, nullptr, nullptr, exec);
    REQUIRE(result.has_value());
    CHECK(int_at(*result, "n", 0) == 200000);
    CHECK(int_at(*result, "s", 0) == (100000 * 10) + (100000 * 20));
}

TEST_CASE("a join whose sides both fail reports the probe side's error", "[poison][join][probe]") {
    // As when the probe side is gathered first: its error, raised after its
    // first chunk, wins over the build side's.
    const auto sources = probe_sources(3);
    runtime::ExternRegistry externs;
    externs.register_column("boom", runtime::ScalarKind::Int,
                            [](const runtime::ExternArgs&,
                               std::size_t) -> std::expected<runtime::ExternColumn, std::string> {
                                return std::unexpected("build side failed");
                            });
    const auto plan = lower_query(
        "extern fn boom(v: Series<Int>) -> Series<Int> from \"test.hpp\";\n"
        "let q = p[update { y = case { x == 0 => panic(\"first row\"), else => x % 3 } }];\n"
        "(q join d[update { z = boom(v) }] on y);");
    const runtime::ExecutionContext exec{.deferred_scans = &sources.deferred,
                                         .execution_profile = nullptr};
    auto result = runtime::interpret(*plan, sources.registry, nullptr, &externs, nullptr, exec);
    REQUIRE_FALSE(result.has_value());
    CHECK_THAT(result.error(), Catch::Matchers::ContainsSubstring("unit 3 failed"));
}
