// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

// Poison through the operators that carry it (plans/total-functions-plan.md,
// step 1b.3): a poisoned value that is filtered or projected away does not
// fail the query; one that reaches the result does, with its own panic. Each
// case runs small (serial) and large (morsel-parallel and chunked), since
// those are different gathers and each must carry the poison.

#include <ibex/core/column.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/parser/lower.hpp>
#include <ibex/parser/parser.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/poison.hpp>

#include <catch2/catch_message.hpp>
#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>

#include <cstddef>
#include <cstdint>
#include <expected>
#include <string>
#include <utility>
#include <vector>

using namespace ibex;

namespace {

auto run(const std::string& source,
         const runtime::TableRegistry& registry) -> std::expected<runtime::Table, std::string> {
    auto parsed = parser::parse(source);
    if (!parsed) {
        return std::unexpected(parsed.error().message);
    }
    auto lowered = parser::lower(*parsed);
    if (!lowered) {
        return std::unexpected(lowered.error().message);
    }
    return runtime::interpret(**lowered, registry);
}

// `t` with `x = 0..n-1` and `p = x`, where `p` is poisoned at `rows` by the
// panic "p at <row>" (a null plus the poison entry, as a carried field leaves
// it).
auto poisoned_table(std::size_t n, const std::vector<std::uint32_t>& rows) -> runtime::Table {
    Column<std::int64_t> x;
    Column<std::int64_t> p;
    for (std::size_t i = 0; i < n; ++i) {
        x.push_back(static_cast<std::int64_t>(i));
        p.push_back(static_cast<std::int64_t>(i));
    }
    runtime::ValidityBitmap valid(n, true);
    runtime::PoisonSet set;
    for (const auto row : rows) {
        valid.set(row, false);
        set.rows.push_back(row);
        set.sites.push_back(runtime::intern_panic_site("p at " + std::to_string(row)));
    }
    runtime::Table t;
    t.add_column("x", std::move(x));
    t.add_column("p", std::move(p));
    t.columns[1].validity =
        runtime::Nullness(std::move(valid), runtime::poison::make(std::move(set)));
    return t;
}

}  // namespace

TEST_CASE("poison is carried through filter, select, rename and update", "[poison][flow]") {
    const std::size_t n = GENERATE(std::size_t{10}, std::size_t{3'000'000});
    const std::uint32_t a = 3;
    const std::uint32_t b = n == 10 ? 7 : 2'500'001;
    runtime::TableRegistry registry;
    registry.emplace("t", poisoned_table(n, {a, b}));
    const auto x_is = [](std::uint32_t row) { return "x == " + std::to_string(row); };
    INFO("rows: " << n);

    SECTION("a filter that drops every poisoned row succeeds") {
        auto out = run("t[filter !(" + x_is(a) + ") && !(" + x_is(b) + ")];", registry);
        REQUIRE(out.has_value());
        CHECK(out->rows() == n - 2);
    }
    SECTION("a filter that keeps one reports it") {
        auto out = run("t[filter x > " + std::to_string(a) + "];", registry);
        REQUIRE_FALSE(out.has_value());
        CHECK(out.error() == "panic: p at " + std::to_string(b));
    }
    SECTION("the first poisoned row in result order is reported") {
        auto out = run("t[filter x >= 0];", registry);
        REQUIRE_FALSE(out.has_value());
        CHECK(out.error() == "panic: p at " + std::to_string(a));
    }
    SECTION("projecting the column away succeeds") {
        auto out = run("t[select { x }];", registry);
        REQUIRE(out.has_value());
        CHECK(out->rows() == n);
    }
    SECTION("a rename keeps it") {
        auto out = run("t[rename { q = p }];", registry);
        REQUIRE_FALSE(out.has_value());
        CHECK(out.error() == "panic: p at " + std::to_string(a));
    }
    SECTION("an update that does not read it keeps it, and a later filter drops it") {
        auto kept = run("t[update { y = x + 1 }];", registry);
        REQUIRE_FALSE(kept.has_value());
        auto dropped = run("t[update { y = x + 1 }][filter !(" + x_is(a) + ") && !(" + x_is(b) +
                               ")][select { y }];",
                           registry);
        REQUIRE(dropped.has_value());
        CHECK(dropped->rows() == n - 2);
    }
}

TEST_CASE("a panic in an update is carried to a later filter", "[poison][flow][panic]") {
    const std::size_t n = GENERATE(std::size_t{10}, std::size_t{3'000'000});
    runtime::TableRegistry registry;
    registry.emplace("t", poisoned_table(n, {}));
    INFO("rows: " << n);
    const std::string update = "t[update { r = case { x == 4 => panic(\"x is 4\"), else => x } }]";

    auto dropped = run(update + "[filter x != 4];", registry);
    REQUIRE(dropped.has_value());
    CHECK(dropped->rows() == n - 1);

    auto kept = run(update + "[filter x != 5];", registry);
    REQUIRE_FALSE(kept.has_value());
    CHECK(kept.error() == "panic: x is 4");

    auto projected = run(update + "[select { x }];", registry);
    REQUIRE(projected.has_value());

    // A consumer that reads `r` does not carry poison yet, so the field is
    // collected where it is computed.
    auto read = run(update + "[update { s = r + 1 }][filter x != 4][select { s }];", registry);
    REQUIRE_FALSE(read.has_value());
    CHECK(read.error() == "panic: x is 4");
}
