// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

// The no-answer check (SPEC.md §7.1 "When a default is needed"): a partial
// call that states no fallback and is not proved to have an answer is an error.

#include <ibex/ir/builder.hpp>
#include <ibex/ir/no_answer.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/ir/schema.hpp>
#include <ibex/parser/lower.hpp>
#include <ibex/parser/parser.hpp>

#include <catch2/catch_test_macros.hpp>

#include <cstddef>
#include <memory>
#include <string>
#include <utility>
#include <vector>

using namespace ibex;

namespace {

// The calls the script is rejected for, one per line of the error; none when
// it lowers.
auto warnings(const std::string& source) -> std::vector<std::string> {
    auto parsed = parser::parse(source);
    REQUIRE(parsed.has_value());
    auto lowered = parser::lower_script(*parsed);
    if (lowered.has_value()) {
        return {};
    }
    REQUIRE(lowered.error().no_answer);
    std::vector<std::string> lines;
    const std::string& message = lowered.error().message;
    for (std::size_t start = 0; start <= message.size();) {
        const auto end = message.find('\n', start);
        lines.push_back(message.substr(start, end == std::string::npos ? end : end - start));
        if (end == std::string::npos) {
            break;
        }
        start = end + 1;
    }
    return lines;
}

// `x` may be null; `y` is never null (a literal column without one).
constexpr const char* kTable =
    "let t = Table { g = [1, 1, 2], x = [1, null, 3], y = [1, 2, 3] };\n";

auto one_warning_about(const std::string& source, const std::string& call) -> bool {
    const auto found = warnings(std::string(kTable) + source);
    return found.size() == 1 && found.front().starts_with(call + " may have no answer");
}

// As `one_warning_about`, for a script that makes its own table.
auto lone_warning(const std::string& source, const std::string& call) -> bool {
    const auto found = warnings(source);
    return found.size() == 1 && found.front().starts_with(call + " may have no answer");
}

}  // namespace

TEST_CASE("an aggregate needs a default unless its column and group are proved", "[no_answer]") {
    CHECK(one_warning_about("t[select { m = min(x) }, by g];", "min(x)"));
    CHECK(warnings(std::string(kTable) + "t[select { m = min(y) }, by g];").empty());
    // A filter proves the column present.
    CHECK(warnings(std::string(kTable) + "t[filter !is_null(x)][select { m = min(x) }, by g];")
              .empty());
    // Stated fallbacks.
    for (const char* stated : {"min(x, default = 0)", "min(x, default = null)",
                               "min(x, default = panic(\"none\"))", "coalesce(min(x), 0)"}) {
        INFO(stated);
        CHECK(warnings(std::string(kTable) + "t[select { m = " + stated + " }, by g];").empty());
    }
    // Statistics that need several values are not proved per group.
    CHECK(one_warning_about("t[select { s = std(y) }, by g];", "std(y)"));
    // Totals need nothing: a count, and a sum (0 over no values).
    CHECK(warnings(std::string(kTable) + "t[select { n = count(), c = count(x) }, by g];").empty());
    CHECK(warnings(std::string(kTable) + "t[select { s = sum(x) }, by g];").empty());
    CHECK(warnings(std::string(kTable) + "t[filter g == 9][select { s = sum(x) }];").empty());
    CHECK(warnings(std::string(kTable) + "t[update { s = sum(x) }, by g];").empty());
}

TEST_CASE("an ungrouped aggregate needs an input with a row", "[no_answer]") {
    // The literal has rows; a filter proves none.
    CHECK(warnings(std::string(kTable) + "t[select { m = min(y) }];").empty());
    const auto filtered =
        warnings(std::string(kTable) + "t[filter g == 9][select { m = min(y) }];");
    REQUIRE(filtered.size() == 1);
    CHECK(filtered.front().find("its input may have no rows") != std::string::npos);
    // In an update the row's own group holds it.
    CHECK(warnings(std::string(kTable) + "t[filter g == 9][update { m = min(y) }];").empty());
    CHECK(one_warning_about("t[update { m = mean(x) }, by g];", "mean(x)"));
}

TEST_CASE("lag and lead need a default outside a top-level filter comparison", "[no_answer]") {
    CHECK(one_warning_about("t[update { v = Int64(x, default = lag(y, 1)) }];", "lag(y, ..)"));
    CHECK(one_warning_about("t[update { l = lag(y, 1) }];", "lag(y, ..)"));
    CHECK(warnings(std::string(kTable) + "t[update { l = lag(y, 1, default = 0) }];").empty());
    CHECK(warnings(std::string(kTable) + "t[filter y > lag(y, 1) && g == 1];").empty());
    CHECK(warnings(std::string(kTable) + "t[filter y > coalesce(lag(y, 1), 0)];").empty());
    CHECK(one_warning_about("t[filter y > abs(lag(y, 1))];", "lag(y, ..)"));
    CHECK(one_warning_about("t[filter !(y > lead(y, 1))];", "lead(y, ..)"));
    CHECK(one_warning_about("t[filter y > lag(y, 1) || g == 1];", "lag(y, ..)"));
}

TEST_CASE("a rolling function needs a present column, or two values", "[no_answer]") {
    constexpr const char* kFrame =
        "let f = as_timeframe(Table { ts = [1, 2, 3], x = [1, null, 3], y = [1.0, 2.0, 3.0] }, "
        "\"ts\");\n";
    const auto found = warnings(std::string(kFrame) +
                                "f[window 2ns, update { a = rolling_mean(x), b = rolling_min(y), "
                                "c = rolling_std(y), d = rolling_std(y, default = 0.0) }];");
    REQUIRE(found.size() == 2);
    CHECK(found[0].starts_with("rolling_mean(x)"));
    CHECK(found[1].starts_with("rolling_std(y)"));
}

TEST_CASE("min_row_count is a sound lower bound", "[no_answer]") {
    const auto plan_of = [](const std::string& source) {
        auto parsed = parser::parse(source);
        REQUIRE(parsed.has_value());
        auto lowered = parser::lower(*parsed);
        REQUIRE(lowered.has_value());
        return std::move(*lowered);
    };
    CHECK(ir::min_row_count(*plan_of("Table { x = [1, 2, 3] }[order { x }];")) == 3);
    CHECK(ir::min_row_count(*plan_of("Table { x = [1, 2, 3] }[filter x > 1];")) == 0);
    CHECK(ir::min_row_count(
              *plan_of("Table { x = [1, 2, 3] }[filter x > 9, select { n = count() }];")) == 1);
    CHECK(ir::min_row_count(*plan_of("Table { x = [1, 2, 3] }[head 2];")) == 2);
}

TEST_CASE("a generator's column is never null", "[no_answer]") {
    const std::string gen =
        "let t = Table(1000)[update { a = rand_int(0, 9), v = rand_normal(0.0, 1.0), "
        "i = seq(0, 1000), r = rep(3, 1000) }];\n";
    CHECK(warnings(gen + "t[select { m = median(v), x = max(i), y = min(r) }, by a];").empty());
    CHECK(warnings(gen + "t[select { m = mean(v) }];").empty());
    CHECK(warnings(gen + "t[update { w = v * 2.0 }][select { m = max(w) }, by a];").empty());
    // A rolling window holds its own row, so the column alone decides.
    CHECK(warnings(gen + "t[update { p = rolling_mean(v, 5) }];").empty());
    // Present values do not give a filtered input a row.
    const auto filtered = warnings(gen + "t[filter v > 5.0][select { m = max(v) }];");
    REQUIRE(filtered.size() == 1);
    CHECK(filtered.front().find("its input may have no rows") != std::string::npos);
}

TEST_CASE("an ungrouped statistic over enough present rows has its values", "[no_answer]") {
    const std::string gen =
        "let t = Table(1000)[update { a = rand_int(0, 9), v = rand_normal(0.0, 1.0), "
        "w = rand_normal(0.0, 1.0) }];\n";
    CHECK(warnings(gen + "t[select { s = std(v), c = cov(v, w), k = skew(v), z = kurtosis(v) }];")
              .empty());
    // Per group the size is unknown; corr may meet a constant side; a filter
    // gives no row bound; a short table gives too few.
    CHECK(lone_warning(gen + "t[select { s = std(v) }, by a];", "std(v)"));
    CHECK(lone_warning(gen + "t[select { r = corr(v, w) }];", "corr(v, w)"));
    CHECK(lone_warning(gen + "t[filter v > 0.0][select { s = std(v) }];", "std(v)"));
    CHECK(
        lone_warning("let s = Table(3)[update { v = rand_normal(0.0, 1.0) }];\n"
                     "s[select { z = kurtosis(v) }];",
                     "kurtosis(v)"));
    // A column that may be null can lose rows.
    CHECK(one_warning_about("t[select { s = std(x) }];", "std(x)"));
}

TEST_CASE("a statement that is not the script's last is checked too", "[no_answer]") {
    // A compiled program gives only the last table expression, but a call in
    // an earlier one is the user's code all the same.
    const auto found = warnings(std::string(kTable) +
                                "t[select { m = min(x) }, by g];\n"
                                "t[select { n = count() }, by g];");
    REQUIRE(found.size() == 1);
    CHECK(found.front().starts_with("min(x) may have no answer"));
    CHECK(warnings(std::string(kTable) + "t[select { m = min(x, default = null) }, by g];\n"
                                         "t[select { n = count() }, by g];")
              .empty());
}

TEST_CASE("a fallback on one output does not excuse another that is returned", "[no_answer]") {
    // `a` is returned as it is, so min(x) is a call with no answer even though
    // `b` reads it behind a coalesce.
    CHECK(one_warning_about("t[select { a = min(x) }, by g][update { b = coalesce(a, 0) }];",
                            "min(x)"));
    // Overwriting `a` with its coalesce leaves no bare copy to return.
    CHECK(warnings(std::string(kTable) +
                   "t[select { a = min(x) }, by g][update { a = coalesce(a, 0) }];")
              .empty());
    // A bare read next to a covered one is still bare.
    CHECK(one_warning_about(
        "t[select { a = min(x) }, by g][update { a = coalesce(a, 0), c = a + 1 }];", "min(x)"));
}

TEST_CASE("an update's guard is checked like a filter", "[no_answer]") {
    CHECK(one_warning_about("t[where is_null(lag(y, 1)) update { y = 777 }];", "lag(y, ..)"));
    CHECK(warnings(std::string(kTable) +
                   "t[where is_null(lag(y, 1, default = null)) update { y = 777 }];")
              .empty());
}

TEST_CASE("a table inside a scalar binding is checked too", "[no_answer]") {
    CHECK(one_warning_about("let v = scalar(t[update { z = lag(y, 1) }][head 1], z);\nt;",
                            "lag(y, ..)"));
    CHECK(warnings(std::string(kTable) +
                   "let v = scalar(t[update { z = lag(y, 1, default = 0) }][head 1], z);\n"
                   "t;")
              .empty());
}

TEST_CASE("coalesce of one argument states no fallback", "[no_answer][parser]") {
    CHECK_FALSE(parser::parse("Table { x = [1] }[update { y = coalesce(x) }];").has_value());
    // `default = null` still means the aggregate's own null.
    CHECK(
        warnings(std::string(kTable) + "t[select { m = min(x, default = null) }, by g];").empty());
}

TEST_CASE("an aggregate stays bare unless every read and the column are covered", "[no_answer]") {
    // A guarded overwrite leaves the other rows' null in place.
    CHECK(one_warning_about(
        "t[select { a = min(x) }, by g][where g == 1 update { a = coalesce(a, 0) }];", "min(x)"));
    // A column the user named like the lowering's temporaries is still theirs.
    CHECK(one_warning_about(
        "t[select { _aggregate = min(x) }, by g][update { b = coalesce(_aggregate, 0) }];",
        "min(x)"));
    // Even one spelled exactly like a temporary: provenance is recorded by
    // the lowering, not read off the name.
    CHECK(one_warning_about(
        "t[select { _agg0 = min(x) }, by g][update { z = coalesce(_agg0, 0) }];", "min(x)"));
}

TEST_CASE("a preflight takes unknown columns to be present", "[no_answer]") {
    const std::string script =
        "extern fn read_fake() -> DataFrame from \"fake.hpp\";\n"
        "read_fake()[select { m = min(x) }, by g];\n";
    // Exact: nothing says x holds no null, so the call is flagged.
    CHECK_FALSE(warnings(script).empty());
    // Before the source is opened: only what no data could fix.
    auto parsed = parser::parse(script);
    REQUIRE(parsed.has_value());
    CHECK(parser::lower_script(*parsed, {}, {}, true).has_value());
    auto lag = parser::parse(
        "extern fn read_fake() -> DataFrame from \"fake.hpp\";\n"
        "read_fake()[update { y = lag(x, 1) }];\n");
    REQUIRE(lag.has_value());
    CHECK_FALSE(parser::lower_script(*lag, {}, {}, true).has_value());
}

namespace {

// `min(x)` over the source `t`, grouped by `g` or not.
auto min_over_t(bool grouped) -> ir::NodePtr {
    ir::Builder builder;
    std::vector<ir::ColumnRef> keys;
    if (grouped) {
        keys.push_back(ir::ColumnRef{.name = "g"});
    }
    auto aggregate = builder.aggregate(
        std::move(keys),
        {ir::AggSpec{
            .func = ir::AggFunc::Min, .column = ir::ColumnRef{.name = "x"}, .alias = "m"}});
    aggregate->add_child(builder.scan("t"));
    return aggregate;
}

// What reading a file or a materialized table reports: `x` holds no null in
// this data, and there are `rows` rows of it.
auto observed_t(std::size_t rows) -> ir::SchemaInfo {
    auto info = ir::SchemaInfo::known(
        {ir::SchemaField{
             .name = "g", .type = ir::ColumnType::Int64, .nulls = ir::Nullability::Never},
         ir::SchemaField{
             .name = "x", .type = ir::ColumnType::Int64, .nulls = ir::Nullability::Never}});
    info.set_min_rows(rows);
    info.set_observed(true);
    return info;
}

auto stated_t(ir::Nullability x_nulls, std::size_t rows) -> std::shared_ptr<const ir::SchemaInfo> {
    auto info = ir::SchemaInfo::known(
        {ir::SchemaField{
             .name = "g", .type = ir::ColumnType::Int64, .nulls = ir::Nullability::Never},
         ir::SchemaField{.name = "x", .type = ir::ColumnType::Int64, .nulls = x_nulls}});
    info.set_min_rows(rows);
    return std::make_shared<const ir::SchemaInfo>(std::move(info));
}

}  // namespace

TEST_CASE("what was observed in data proves no answer", "[no_answer]") {
    // The same facts, declared, prove the call.
    ir::SourceSchemas declared;
    auto as_declared = observed_t(3);
    as_declared.set_observed(false);
    declared.insert_or_assign("t", as_declared);
    CHECK(ir::calls_without_answer(*min_over_t(true), declared).empty());
    CHECK(ir::calls_without_answer(*min_over_t(false), declared).empty());

    // Observed, they do not: a script that runs on today's file is not
    // rejected tomorrow because a column gained a null or the file emptied.
    ir::SourceSchemas observed;
    observed.insert_or_assign("t", observed_t(3));
    CHECK(ir::calls_without_answer(*min_over_t(true), observed).size() == 1);
    CHECK(ir::calls_without_answer(*min_over_t(false), observed).size() == 1);

    // The types survive: only nullability and the row floor are erased.
    const auto erased = ir::declared_facts(observed);
    const auto* x = erased.at("t").find("x");
    REQUIRE(x != nullptr);
    CHECK(x->type == ir::ColumnType::Int64);
    CHECK(x->nulls == ir::Nullability::Maybe);
    CHECK(erased.at("t").min_rows() == 0);
    CHECK_FALSE(erased.at("t").observed());
}

TEST_CASE("an observed schema proves what its declaration and its data agree on", "[no_answer]") {
    // The program states x is never null and there are rows: proved.
    auto agreed = observed_t(3);
    agreed.set_declared(stated_t(ir::Nullability::Never, 2));
    ir::SourceSchemas sources;
    sources.insert_or_assign("t", agreed);
    CHECK(ir::calls_without_answer(*min_over_t(true), sources).empty());
    CHECK(ir::calls_without_answer(*min_over_t(false), sources).empty());
    CHECK(ir::declared_facts(sources).at("t").min_rows() == 2);

    // The program allows a null in x: the data's having none proves nothing.
    auto allowed = observed_t(3);
    allowed.set_declared(stated_t(ir::Nullability::Maybe, 3));
    sources.insert_or_assign("t", allowed);
    CHECK(ir::calls_without_answer(*min_over_t(true), sources).size() == 1);

    // A statement the data contradicts proves nothing either: a stale one
    // cannot make a null column never null.
    auto contradicted = observed_t(0);
    contradicted.set_declared(stated_t(ir::Nullability::Never, 3));
    auto fields = contradicted.fields();
    fields[1].nulls = ir::Nullability::Maybe;
    auto nullable = ir::SchemaInfo::known(std::move(fields));
    nullable.set_observed(true);
    nullable.set_declared(contradicted.declared());
    sources.insert_or_assign("t", nullable);
    CHECK(ir::calls_without_answer(*min_over_t(true), sources).size() == 1);
    CHECK(ir::calls_without_answer(*min_over_t(false), sources).size() == 1);
}
