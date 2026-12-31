// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include <ibex/ir/builder.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/ir/schema.hpp>
#include <ibex/parser/lower.hpp>
#include <ibex/parser/parser.hpp>

#include <catch2/catch_message.hpp>
#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>

#include <chrono>
#include <cstddef>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

using ibex::ir::ColumnType;
using ibex::ir::SchemaInfo;
using ibex::ir::SourceSchemas;

namespace {

// A table "t" with a known three-column schema, used as a leaf source.
auto base_sources() -> SourceSchemas {
    return {{"t", SchemaInfo::known({
                      {.name = "a", .type = ColumnType::Int64},
                      {.name = "b", .type = ColumnType::Float64},
                      {.name = "c", .type = ColumnType::String},
                  })}};
}

auto schema_of(std::string_view src, const SourceSchemas& sources = {}) -> SchemaInfo {
    auto parsed = ibex::parser::parse(src);
    REQUIRE(parsed.has_value());
    auto lowered = ibex::parser::lower(*parsed);
    REQUIRE(lowered.has_value());
    return ibex::ir::infer_schema(*lowered.value(), sources);
}

// Parses and lowers `src`, handing back the owned tree for tests that need to
// mutate it (check_ascriptions, fuse_checked_ascriptions) rather than just
// read its inferred schema.
auto lowered_of(std::string_view src) -> ibex::ir::NodePtr {
    auto parsed = ibex::parser::parse(src);
    REQUIRE(parsed.has_value());
    auto lowered = ibex::parser::lower(*parsed);
    REQUIRE(lowered.has_value());
    return std::move(lowered.value());
}

// Names of the columns in declaration order.
auto names(const SchemaInfo& schema) -> std::vector<std::string> {
    std::vector<std::string> out;
    for (const auto& field : schema.fields()) {
        out.push_back(field.name);
    }
    return out;
}

auto type_of(const SchemaInfo& schema, std::string_view name) -> std::optional<ColumnType> {
    const auto* field = schema.find(name);
    REQUIRE(field != nullptr);
    return field->type;
}

}  // namespace

TEST_CASE("schema: filter passes the child schema through unchanged", "[ir][schema]") {
    auto s = schema_of("t[filter a > 0];", base_sources());
    REQUIRE(s.is_known());
    REQUIRE(names(s) == std::vector<std::string>{"a", "b", "c"});
    REQUIRE(type_of(s, "a") == ColumnType::Int64);
    REQUIRE(type_of(s, "b") == ColumnType::Float64);
    REQUIRE(type_of(s, "c") == ColumnType::String);
}

TEST_CASE("schema: select narrows to the listed columns, carrying types", "[ir][schema]") {
    auto s = schema_of("t[select { c, a }];", base_sources());
    REQUIRE(s.is_known());
    REQUIRE(names(s) == std::vector<std::string>{"c", "a"});
    REQUIRE(type_of(s, "c") == ColumnType::String);
    REQUIRE(type_of(s, "a") == ColumnType::Int64);
}

TEST_CASE("schema: update adds derived columns with inferred types", "[ir][schema]") {
    auto s = schema_of("t[update { d = a, e = 5 }];", base_sources());
    REQUIRE(s.is_known());
    REQUIRE(names(s) == std::vector<std::string>{"a", "b", "c", "d", "e"});
    REQUIRE(type_of(s, "d") == ColumnType::Int64);  // copy of a
    REQUIRE(type_of(s, "e") == ColumnType::Int64);  // integer literal
}

TEST_CASE("schema: an unguarded update's fields read the fields before them", "[ir][schema]") {
    // `z` reads the `a` the field before it wrote, a Float64, and `e` the
    // column `d` it added.
    auto s =
        schema_of("t[update { a = Float64(a) / 2, z = a + 1, d = a, e = d }];", base_sources());
    REQUIRE(s.is_known());
    CHECK(type_of(s, "z") == ColumnType::Float64);
    CHECK(type_of(s, "e") == ColumnType::Float64);
    CHECK_FALSE(ibex::ir::check_column_refs(*lowered_of("t[update { d = a * 2, e = d + 1 }];"),
                                            base_sources(), {}, true)
                    .has_value());
}

TEST_CASE("schema: a guarded update's fields read its input", "[ir][schema]") {
    const auto s =
        schema_of("t[where a > 1 update { a = Float64(a) / 2, z = a + 1 }];", base_sources());
    REQUIRE(s.is_known());
    CHECK(type_of(s, "z") == ColumnType::Int64);
    const auto error = ibex::ir::check_column_refs(
        *lowered_of("t[where a > 1 update { d = a * 2, e = d + 1 }];"), base_sources(), {}, true);
    CHECK(error.value_or("") == "update: column 'd' not found in input");
}

TEST_CASE("schema: a case takes its type from every value arm, else included", "[ir][schema]") {
    // The else arm is the last argument: a panic arm leaves it the only typed one.
    auto s = schema_of(
        "t[update { d = case { a == 2 => panic(\"two\"), else => a }, "
        "e = case { a == 2 => 1, else => b } }];",
        base_sources());
    REQUIRE(s.is_known());
    REQUIRE(type_of(s, "d") == ColumnType::Int64);
    REQUIRE(type_of(s, "e") == ColumnType::Float64);  // 1 and b: the numeric join
}

TEST_CASE("schema: rename relabels columns, keeping the rest", "[ir][schema]") {
    auto s = schema_of("t[rename { x = a }];", base_sources());
    REQUIRE(s.is_known());
    REQUIRE(names(s) == std::vector<std::string>{"x", "b", "c"});
    REQUIRE(type_of(s, "x") == ColumnType::Int64);
}

TEST_CASE("schema: aggregate yields group keys plus aggregate outputs", "[ir][schema]") {
    auto s = schema_of("t[select { a, total = sum(b), n = count() }, by a];", base_sources());
    REQUIRE(s.is_known());
    REQUIRE(names(s) == std::vector<std::string>{"a", "total", "n"});
    REQUIRE(type_of(s, "a") == ColumnType::Int64);
    REQUIRE(type_of(s, "n") == ColumnType::Int64);        // count -> Int64
    REQUIRE(type_of(s, "total") == ColumnType::Float64);  // sum(b) preserves Float64
}

TEST_CASE("schema: aggregate resolves sum and mean result types", "[ir][schema]") {
    auto s = schema_of("t[select { a, si = sum(a), sf = sum(b), avg = mean(a) }, by a];",
                       base_sources());
    REQUIRE(s.is_known());
    REQUIRE(type_of(s, "si") == ColumnType::Int64);     // sum preserves Int64
    REQUIRE(type_of(s, "sf") == ColumnType::Float64);   // sum preserves Float64
    REQUIRE(type_of(s, "avg") == ColumnType::Float64);  // mean is always Float64
}

// --- Unique constraints -------------------------------------------------
//
// Each of these asserts a proof carried by construction, so what matters is
// that it survives the plan the LOWERER emits -- `schema_of` parses and lowers,
// which is the point. A constraint proved against a hand-built IR shape the
// lowerer never produces would be worth nothing (the same mistake that left
// `reorder_inner_joins_for_aggregates` dead behind a test that passed).

TEST_CASE("schema: a group-by proves its keys unique", "[ir][schema]") {
    auto s = schema_of("t[select { a, total = sum(b) }, by a];", base_sources());
    REQUIRE(s.is_unique_within({"a"}));
    // A wider set containing the key is unique too -- it can only split groups.
    REQUIRE(s.is_unique_within({"a", "total"}));
    // The aggregate value is not a key: two groups can sum to the same number.
    REQUIRE_FALSE(s.is_unique_within({"total"}));
}

TEST_CASE("schema: an ungrouped aggregate proves at most one row", "[ir][schema]") {
    auto s = schema_of("t[select { total = sum(b) }];", base_sources());
    // The empty key: no column is needed to tell its rows apart.
    REQUIRE(s.unique_keys().size() == 1);
    REQUIRE(s.unique_keys().front().empty());
    REQUIRE(s.is_unique_within({}));
    REQUIRE(s.is_unique_within({"anything"}));
}

TEST_CASE("schema: a group-by key stays unique through filter and select", "[ir][schema]") {
    // The row-wise operators a real plan puts between an aggregate and a join.
    // If the proof does not survive them it never reaches the estimator.
    auto s = schema_of("t[filter b > 0, select { a, total = sum(b) }, by a][filter total > 1];",
                       base_sources());
    REQUIRE(s.is_unique_within({"a"}));
}

TEST_CASE("schema: projecting the group key away drops the proof", "[ir][schema]") {
    auto s = schema_of("t[select { a, total = sum(b) }, by a][select { total }];", base_sources());
    REQUIRE(s.unique_keys().empty());
}

TEST_CASE("schema: overwriting a unique column drops the proof", "[ir][schema]") {
    // `update` keeps the column's name but replaces its values, and nothing
    // says the new ones are still distinct.
    auto s = schema_of("t[select { a, total = sum(b) }, by a][update { a = 1 }];", base_sources());
    REQUIRE_FALSE(s.is_unique_within({"a"}));
    auto kept =
        schema_of("t[select { a, total = sum(b) }, by a][update { z = 1 }];", base_sources());
    REQUIRE(kept.is_unique_within({"a"}));  // an unrelated column is no threat
}

TEST_CASE("schema: renaming a unique column renames the proof", "[ir][schema]") {
    auto s = schema_of("t[select { a, total = sum(b) }, by a][rename { k = a }];", base_sources());
    REQUIRE(s.is_unique_within({"k"}));
    REQUIRE_FALSE(s.is_unique_within({"a"}));
}

TEST_CASE("schema: distinct proves every column together unique", "[ir][schema]") {
    // `distinct a, b` lowers to Distinct(Project(a, b)), so the proof covers
    // exactly the projected columns.
    auto s = schema_of("t[distinct { a, b }];", base_sources());
    REQUIRE(s.is_unique_within({"a", "b"}));
    REQUIRE_FALSE(s.is_unique_within({"a"}));
}

TEST_CASE("schema: an inner join keeps a proof both sides can support", "[ir][schema]") {
    // Both sides unique on `a`, so the join matches at most one row against at
    // most one row: neither side's rows can duplicate, and `a` stays unique.
    auto s =
        schema_of("t[select { a, x = sum(b) }, by a] join t[select { a, y = sum(b) }, by a] on a;",
                  base_sources());
    REQUIRE(s.is_known());
    REQUIRE(s.is_unique_within({"a"}));
}

TEST_CASE("schema: a join with a non-unique left loses the right's proof", "[ir][schema]") {
    // This is the soundness edge. `revenue` is unique on `a`, but `t` is not:
    // several `t` rows can match one revenue row, duplicating it. So `a` is NOT
    // unique in the output, even though it is unique on the side it came from.
    // (The join's *size* is still bounded here -- that is what the estimator
    // uses -- but a bound on rows is not a proof about keys.)
    auto s = schema_of("t join t[select { a, total = sum(b) }, by a] on a;", base_sources());
    REQUIRE(s.is_known());
    REQUIRE(s.unique_keys().empty());
}

TEST_CASE("schema: a mapped join carries the right's proof under its own name", "[ir][schema]") {
    // The old rule refused every mapped join outright. The right key column is
    // retained natively, so the proof it carries is still about an output
    // column -- `right_id`.
    //
    // Both sides also carry `val`, which is a collision now that the planner
    // no longer renames one silently; the suffix clause is incidental to the
    // proof being tested, but without it there is no output schema at all.
    ibex::ir::JoinNode join(
        ibex::ir::NodeId{3}, ibex::ir::JoinKind::Inner,
        std::vector<ibex::ir::JoinKey>{{"left_id", "right_id"}}, std::nullopt,
        ibex::ir::JoinSuffixPolicy{.present = true, .left = "_l", .right = "_r"});
    join.add_child(std::make_unique<ibex::ir::ScanNode>(ibex::ir::NodeId{1}, "left"));
    join.add_child(std::make_unique<ibex::ir::ScanNode>(ibex::ir::NodeId{2}, "right"));

    SchemaInfo left = SchemaInfo::known({{.name = "left_id", .type = ColumnType::Int64},
                                         {.name = "val", .type = ColumnType::Float64}});
    left.add_unique_key({"left_id"});
    SchemaInfo right = SchemaInfo::known({{.name = "right_id", .type = ColumnType::Int64},
                                          {.name = "val", .type = ColumnType::Float64}});
    right.add_unique_key({"right_id"});

    auto s = ibex::ir::infer_schema(join, SourceSchemas{{"left", left}, {"right", right}});
    REQUIRE(s.is_known());
    CHECK(s.is_unique_within({"left_id"}));
    CHECK(s.is_unique_within({"right_id"}));
}

TEST_CASE("schema: a proof on a renamed right column follows the rename", "[ir][schema]") {
    // `code` collides, and the suffix clause emits the right one as
    // `code_right`; the right's proof is about that output column, not the
    // left `code`. An empty left suffix keeps the left name untouched, which
    // is what makes the two spellings distinguishable here.
    ibex::ir::JoinNode join(
        ibex::ir::NodeId{3}, ibex::ir::JoinKind::Inner,
        std::vector<ibex::ir::JoinKey>{{"id", "id"}}, std::nullopt,
        ibex::ir::JoinSuffixPolicy{.present = true, .left = "", .right = "_right"});
    join.add_child(std::make_unique<ibex::ir::ScanNode>(ibex::ir::NodeId{1}, "left"));
    join.add_child(std::make_unique<ibex::ir::ScanNode>(ibex::ir::NodeId{2}, "right"));

    SchemaInfo left = SchemaInfo::known(
        {{.name = "id", .type = ColumnType::Int64}, {.name = "code", .type = ColumnType::String}});
    left.add_unique_key({"id"});
    SchemaInfo right = SchemaInfo::known(
        {{.name = "id", .type = ColumnType::Int64}, {.name = "code", .type = ColumnType::String}});
    right.add_unique_key({"code"});

    auto s = ibex::ir::infer_schema(join, SourceSchemas{{"left", left}, {"right", right}});
    REQUIRE(s.is_known());
    CHECK(s.is_unique_within({"code_right"}));
    CHECK_FALSE(s.is_unique_within({"code"}));
}

TEST_CASE("schema: a join between two non-unique sides proves nothing", "[ir][schema]") {
    // A self-join collides on every non-key column, so it needs the clause.
    auto s = schema_of("t join t on a suffix { \"\", \"_right\" };", base_sources());
    REQUIRE(s.is_known());
    REQUIRE(s.unique_keys().empty());
}

TEST_CASE("schema: update infers arithmetic result types", "[ir][schema]") {
    auto s = schema_of("t[update { i = a * 2, f = a * b, d = a / a }];", base_sources());
    REQUIRE(s.is_known());
    REQUIRE(type_of(s, "i") == ColumnType::Int64);    // Int * Int literal -> Int64
    REQUIRE(type_of(s, "f") == ColumnType::Float64);  // Int * Float -> Float64
    REQUIRE(type_of(s, "d") == ColumnType::Float64);  // division -> Float64
}

// --- Fused nodes --------------------------------------------------------
//
// canonicalize fuses `Project(Filter(x))` and `Project(Update(Filter(x)))` --
// the shape of an ordinary scan leaf -- so these arms are not a corner case:
// while they were Unknown, no real plan's leaf had a schema, and every pass
// gated on a Known input silently declined on every query.

TEST_CASE("schema: a fused filter+select reports the projection's columns", "[ir][schema]") {
    // R5 fuses this into FilterProject; the schema must not change with it.
    auto s = schema_of("t[filter a > 0, select { c, a }];", base_sources());
    REQUIRE(s.is_known());
    REQUIRE(names(s) == std::vector<std::string>{"c", "a"});
    REQUIRE(type_of(s, "c") == ColumnType::String);
    REQUIRE(type_of(s, "a") == ColumnType::Int64);
}

TEST_CASE("schema: a fused filter+update+select types its computed fields", "[ir][schema]") {
    // R6 fuses this into FilterUpdateProject. The update's fields are visible
    // only through the projection, so the update has to be typed first.
    // Chained blocks, since `select` and `update` are mutually exclusive within
    // one (SPEC C5) -- the fusion is what brings them back together.
    auto s = schema_of("t[filter a > 0][update { d = a * b }][select { a, d }];", base_sources());
    REQUIRE(s.is_known());
    REQUIRE(names(s) == std::vector<std::string>{"a", "d"});
    REQUIRE(type_of(s, "d") == ColumnType::Float64);  // Int * Float -> Float64
}

TEST_CASE("schema: a fused node carries a unique key through", "[ir][schema]") {
    auto s = schema_of("t[select { a, total = sum(b) }, by a][filter total > 0, select { a }];",
                       base_sources());
    REQUIRE(s.is_unique_within({"a"}));
}

TEST_CASE("schema: an unknown source produces an unknown schema", "[ir][schema]") {
    auto s = schema_of("t[filter a > 0];");  // no source schema injected
    REQUIRE_FALSE(s.is_known());
}

TEST_CASE("schema: select fixes the column set even over an unknown child", "[ir][schema]") {
    auto s = schema_of("t[select { a, b }];");  // unknown source
    REQUIRE(s.is_known());
    REQUIRE(names(s) == std::vector<std::string>{"a", "b"});
    REQUIRE(type_of(s, "a") == std::nullopt);
    REQUIRE(type_of(s, "b") == std::nullopt);
}

TEST_CASE("schema: a Table literal is known from its column literals", "[ir][schema]") {
    auto s = schema_of(R"(Table { a = [1, 2], b = [1.5, 2.5], c = ["x", "y"] };)");
    REQUIRE(s.is_known());
    REQUIRE(names(s) == std::vector<std::string>{"a", "b", "c"});
    REQUIRE(type_of(s, "a") == ColumnType::Int64);
    REQUIRE(type_of(s, "b") == ColumnType::Float64);
    REQUIRE(type_of(s, "c") == ColumnType::String);
}

TEST_CASE("schema: scan resolves from the source environment", "[ir][schema]") {
    const ibex::ir::ScanNode scan(ibex::ir::NodeId{1}, "t");
    REQUIRE_FALSE(ibex::ir::infer_schema(scan).is_known());  // empty env -> Unknown
    auto s = ibex::ir::infer_schema(scan, base_sources());
    REQUIRE(s.is_known());
    REQUIRE(names(s) == std::vector<std::string>{"a", "b", "c"});
}

TEST_CASE("schema: join unions both sides, deduplicating shared keys", "[ir][schema]") {
    ibex::ir::JoinNode join(ibex::ir::NodeId{3}, ibex::ir::JoinKind::Inner,
                            std::vector<ibex::ir::JoinKey>{{"a", "a"}});
    join.add_child(std::make_unique<ibex::ir::ScanNode>(ibex::ir::NodeId{1}, "t"));
    join.add_child(std::make_unique<ibex::ir::ScanNode>(ibex::ir::NodeId{2}, "u"));

    SourceSchemas sources{
        {"t", SchemaInfo::known({{.name = "a", .type = ColumnType::Int64},
                                 {.name = "b", .type = ColumnType::Float64}})},
        {"u", SchemaInfo::known({{.name = "a", .type = ColumnType::Int64},
                                 {.name = "c", .type = ColumnType::String}})},
    };
    auto s = ibex::ir::infer_schema(join, sources);
    REQUIRE(s.is_known());
    REQUIRE(names(s) == std::vector<std::string>{"a", "b", "c"});  // shared "a" appears once
    REQUIRE(type_of(s, "c") == ColumnType::String);
}

TEST_CASE("schema: mapped join retains both differently named keys", "[ir][schema]") {
    ibex::ir::JoinNode join(
        ibex::ir::NodeId{3}, ibex::ir::JoinKind::Inner,
        std::vector<ibex::ir::JoinKey>{{"left_id", "right_id"}}, std::nullopt,
        ibex::ir::JoinSuffixPolicy{.present = true, .left = "", .right = "_right"});
    join.add_child(std::make_unique<ibex::ir::ScanNode>(ibex::ir::NodeId{1}, "left"));
    join.add_child(std::make_unique<ibex::ir::ScanNode>(ibex::ir::NodeId{2}, "right"));

    SourceSchemas sources{
        {"left", SchemaInfo::known({{.name = "left_id", .type = ColumnType::Int64},
                                    {.name = "value", .type = ColumnType::Float64}})},
        {"right", SchemaInfo::known({{.name = "right_id", .type = ColumnType::Int64},
                                     {.name = "value", .type = ColumnType::String}})},
    };
    auto s = ibex::ir::infer_schema(join, sources);
    REQUIRE(s.is_known());
    REQUIRE(names(s) == std::vector<std::string>{"left_id", "value", "right_id", "value_right"});
}

TEST_CASE("schema: ascription recovers a known schema over an unknown child", "[ir][schema]") {
    // The key unlock: `as` defeats an Unknown source so downstream is checkable.
    auto s = schema_of("t as DataFrame<{ x: Int64, y: Float64 }>;");  // unknown source
    REQUIRE(s.is_known());
    REQUIRE(names(s) == std::vector<std::string>{"x", "y"});
    REQUIRE(type_of(s, "x") == ColumnType::Int64);
    REQUIRE(type_of(s, "y") == ColumnType::Float64);
}

TEST_CASE("schema: ascription hides physical extras even with a wildcard", "[ir][schema]") {
    auto s = schema_of("t as DataFrame<{ a: Int64, * }>;", base_sources());
    REQUIRE(s.is_known());
    REQUIRE_FALSE(s.is_open());
    REQUIRE(names(s) == std::vector<std::string>{"a"});
}

TEST_CASE("schema: melt yields id columns plus variable/value", "[ir][schema]") {
    ibex::ir::MeltNode melt(ibex::ir::NodeId{2}, {"a"}, {"b"});  // id=a, measure=b
    melt.add_child(std::make_unique<ibex::ir::ScanNode>(ibex::ir::NodeId{1}, "t"));
    auto s = ibex::ir::infer_schema(melt, base_sources());  // t = {a:Int64, b:Float64, c:String}
    REQUIRE(s.is_known());
    REQUIRE(names(s) == std::vector<std::string>{"a", "variable", "value"});
    REQUIRE(type_of(s, "a") == ColumnType::Int64);
    REQUIRE(type_of(s, "variable") == ColumnType::String);
    REQUIRE(type_of(s, "value") == ColumnType::Float64);  // measure b is Float64
}

TEST_CASE("schema: cov yields 'column' plus one Float64 per numeric column", "[ir][schema]") {
    ibex::ir::CovNode cov(ibex::ir::NodeId{2});
    cov.add_child(std::make_unique<ibex::ir::ScanNode>(ibex::ir::NodeId{1}, "t"));
    auto s = ibex::ir::infer_schema(cov, base_sources());
    REQUIRE(s.is_known());
    REQUIRE(names(s) == std::vector<std::string>{"column", "a", "b"});  // c (String) excluded
    REQUIRE(type_of(s, "column") == ColumnType::String);
    REQUIRE(type_of(s, "a") == ColumnType::Float64);
    REQUIRE(type_of(s, "b") == ColumnType::Float64);
}

TEST_CASE("schema: resample is open when the input has no known time index", "[ir][schema]") {
    const std::vector<ibex::ir::ColumnRef> group_by{{.name = "a"}};
    const std::vector<ibex::ir::AggSpec> aggs{
        {.func = ibex::ir::AggFunc::Sum, .column = {.name = "b"}, .alias = "total", .param = 0.0}};
    ibex::ir::ResampleNode rs(ibex::ir::NodeId{2}, std::chrono::seconds{1}, group_by, aggs);
    rs.add_child(std::make_unique<ibex::ir::ScanNode>(ibex::ir::NodeId{1}, "t"));
    auto s = ibex::ir::infer_schema(rs, base_sources());  // t has no time index
    REQUIRE(s.is_known());
    REQUIRE(s.is_open());  // the time-bucket column cannot be named
    REQUIRE(s.find("a") != nullptr);
    REQUIRE(type_of(s, "total") == ColumnType::Float64);  // sum(b), b is Float64
}

TEST_CASE("schema: as_timeframe designates the time index (promoting it to Timestamp)",
          "[ir][schema]") {
    SourceSchemas sources{
        {"src", SchemaInfo::known({{.name = "ts", .type = ColumnType::Int64},
                                   {.name = "px", .type = ColumnType::Float64}})}};
    ibex::ir::AsTimeframeNode atf(ibex::ir::NodeId{2}, "ts");
    atf.add_child(std::make_unique<ibex::ir::ScanNode>(ibex::ir::NodeId{1}, "src"));
    auto s = ibex::ir::infer_schema(atf, sources);
    REQUIRE(s.is_known());
    REQUIRE(s.time_index() == "ts");
    REQUIRE(type_of(s, "ts") == ColumnType::Timestamp);  // promoted from Int64
    REQUIRE(type_of(s, "px") == ColumnType::Float64);
}

TEST_CASE("schema: as_timeframe keeps the index type it does not convert", "[ir][schema]") {
    // Only integers are converted at run time: a Date index stays a Date, and
    // a column of unknown type may be one.
    const auto type = GENERATE(as<std::optional<ColumnType>>{}, ColumnType::Date,
                               ColumnType::Timestamp, std::nullopt);
    SourceSchemas sources{{"src", SchemaInfo::known({{.name = "day", .type = type}})}};
    ibex::ir::AsTimeframeNode atf(ibex::ir::NodeId{2}, "day");
    atf.add_child(std::make_unique<ibex::ir::ScanNode>(ibex::ir::NodeId{1}, "src"));
    auto s = ibex::ir::infer_schema(atf, sources);
    REQUIRE(s.is_known());
    REQUIRE(s.time_index() == "day");
    REQUIRE(s.find("day") != nullptr);
    REQUIRE(s.find("day")->type == type);
}

TEST_CASE("schema: a query may name the time index of bars whose input is unknown",
          "[ir][schema]") {
    // Lowering checks the names.
    const auto is_accepted = [](const std::string& query) {
        const auto parsed =
            ibex::parser::parse("unknown[resample 1h, select { n = count() }]" + query);
        REQUIRE(parsed.has_value());
        return ibex::parser::lower(*parsed).has_value();
    };
    for (const char* query :
         {"[select { ts, n }];", "[filter ts > n, select { ts }];", "[order ts];",
          "[update { m = n }][select { ts, m }];", "[rename { at = ts }][select { at, n }];",
          "[head 3][select { ts }];"}) {
        INFO(query);
        CHECK(is_accepted(query));
    }
    // Only one name can be that of the index, and it can be dropped.
    CHECK_FALSE(is_accepted("[select { ts, other }];"));
    CHECK_FALSE(is_accepted("[select { n }][select { ts }];"));
    CHECK_FALSE(is_accepted("[select { m = sum(n), k = count() }][select { ts }];"));
}

TEST_CASE("schema: resample over a time-indexed input is closed", "[ir][schema]") {
    SourceSchemas sources{
        {"src", SchemaInfo::known({{.name = "ts", .type = ColumnType::Int64},
                                   {.name = "sym", .type = ColumnType::String},
                                   {.name = "px", .type = ColumnType::Float64}})}};
    auto atf = std::make_unique<ibex::ir::AsTimeframeNode>(ibex::ir::NodeId{2}, "ts");
    atf->add_child(std::make_unique<ibex::ir::ScanNode>(ibex::ir::NodeId{1}, "src"));

    const std::vector<ibex::ir::ColumnRef> group_by{{.name = "sym"}};
    const std::vector<ibex::ir::AggSpec> aggs{
        {.func = ibex::ir::AggFunc::Mean, .column = {.name = "px"}, .alias = "avg", .param = 0.0}};
    ibex::ir::ResampleNode rs(ibex::ir::NodeId{3}, std::chrono::seconds{1}, group_by, aggs);
    rs.add_child(std::move(atf));

    auto s = ibex::ir::infer_schema(rs, sources);
    REQUIRE(s.is_known());
    REQUIRE_FALSE(s.is_open());  // now closed — bucket column named after the index
    REQUIRE(names(s) == std::vector<std::string>{"ts", "sym", "avg"});
    REQUIRE(type_of(s, "ts") == ColumnType::Timestamp);
    REQUIRE(type_of(s, "sym") == ColumnType::String);
    REQUIRE(type_of(s, "avg") == ColumnType::Float64);  // mean(px)
    REQUIRE(s.time_index() == "ts");
}

TEST_CASE("schema: resample proves its bucket column and aggregates null-free", "[ir][schema]") {
    using ibex::ir::Nullability;
    SourceSchemas sources{
        {"src", SchemaInfo::known(
                    {{.name = "ts", .type = ColumnType::Timestamp, .nulls = Nullability::Never},
                     {.name = "px", .type = ColumnType::Float64, .nulls = Nullability::Never},
                     {.name = "opt", .type = ColumnType::Float64, .nulls = Nullability::Maybe}},
                    /*open=*/false, "ts")}};
    const std::vector<ibex::ir::AggSpec> aggs{
        {.func = ibex::ir::AggFunc::Count, .column = {.name = ""}, .alias = "n", .param = 0.0},
        {.func = ibex::ir::AggFunc::Mean, .column = {.name = "px"}, .alias = "avg", .param = 0.0},
        {.func = ibex::ir::AggFunc::Mean, .column = {.name = "opt"}, .alias = "gap", .param = 0.0}};
    auto rs = std::make_unique<ibex::ir::ResampleNode>(ibex::ir::NodeId{2}, std::chrono::seconds{1},
                                                       std::vector<ibex::ir::ColumnRef>{}, aggs);
    rs->add_child(std::make_unique<ibex::ir::ScanNode>(ibex::ir::NodeId{1}, "src"));

    // The empty name keeps the time index, whatever it is called.
    ibex::ir::ProjectNode project(ibex::ir::NodeId{3},
                                  {{.name = ""}, {.name = "n"}, {.name = "avg"}, {.name = "gap"}});
    project.add_child(std::move(rs));
    const auto s = ibex::ir::infer_schema(project, sources);
    REQUIRE(names(s) == std::vector<std::string>{"ts", "n", "avg", "gap"});
    REQUIRE_FALSE(s.is_open());
    REQUIRE(s.time_index() == "ts");
    REQUIRE(s.find("ts")->non_null());
    REQUIRE(s.find("n")->non_null());
    REQUIRE(s.find("avg")->non_null());
    REQUIRE_FALSE(s.find("gap")->non_null());

    // An input without a known time index leaves the kept column unnamed.
    ibex::ir::ProjectNode unnamed(ibex::ir::NodeId{5}, {{.name = ""}, {.name = "a"}});
    unnamed.add_child(std::make_unique<ibex::ir::ScanNode>(ibex::ir::NodeId{4}, "t"));
    REQUIRE(ibex::ir::infer_schema(unnamed, base_sources()).is_open());
}

TEST_CASE("schema: comparison/logical/null-test expressions type as Bool", "[ir][schema]") {
    auto col = [](std::string name) {
        return ibex::ir::make_expr_ptr(
            ibex::ir::Expr{.node = ibex::ir::ColumnRef{.name = std::move(name)}});
    };
    std::vector<ibex::ir::FieldSpec> fields;
    fields.push_back(
        {.alias = "gt",
         .expr = ibex::ir::Expr{.node = ibex::ir::CompareExpr{.op = ibex::ir::CompareOp::Gt,
                                                              .left = col("a"),
                                                              .right = col("b")}}});
    fields.push_back(
        {.alias = "both",
         .expr = ibex::ir::Expr{.node = ibex::ir::LogicalExpr{.op = ibex::ir::LogicalOp::And,
                                                              .left = col("a"),
                                                              .right = col("b")}}});
    fields.push_back({.alias = "present",
                      .expr = ibex::ir::Expr{
                          .node = ibex::ir::IsNullExpr{.operand = col("a"), .negated = true}}});
    ibex::ir::UpdateNode update(ibex::ir::NodeId{2}, std::move(fields));
    update.add_child(std::make_unique<ibex::ir::ScanNode>(ibex::ir::NodeId{1}, "t"));
    auto s = ibex::ir::infer_schema(update, base_sources());
    REQUIRE(s.is_known());
    REQUIRE(type_of(s, "gt") == ColumnType::Bool);
    REQUIRE(type_of(s, "both") == ColumnType::Bool);
    REQUIRE(type_of(s, "present") == ColumnType::Bool);
}

TEST_CASE("schema: an unmodelled operator falls back to unknown", "[ir][schema]") {
    ibex::ir::TransposeNode transpose(ibex::ir::NodeId{2});
    transpose.add_child(std::make_unique<ibex::ir::ScanNode>(ibex::ir::NodeId{1}, "t"));
    // Even with a known child, transpose's output columns are data-dependent.
    REQUIRE_FALSE(ibex::ir::infer_schema(transpose, base_sources()).is_known());
}

TEST_CASE("schema: like infers a Bool column", "[ir][schema]") {
    auto s = schema_of(R"(t[update { m = like(c, "%x%") }];)", base_sources());
    REQUIRE(s.is_known());
    REQUIRE(names(s) == std::vector<std::string>{"a", "b", "c", "m"});
    REQUIRE(type_of(s, "m") == ColumnType::Bool);
}

namespace {

// A join of scans over "left" and "right", so the check can be driven by the
// two source schemas alone.
auto join_of(std::vector<ibex::ir::JoinKey> keys,
             ibex::ir::JoinKind kind = ibex::ir::JoinKind::Inner,
             ibex::ir::JoinSuffixPolicy suffix = {}) -> ibex::ir::JoinNode {
    ibex::ir::JoinNode join(ibex::ir::NodeId{3}, kind, std::move(keys), std::nullopt,
                            std::move(suffix));
    join.add_child(std::make_unique<ibex::ir::ScanNode>(ibex::ir::NodeId{1}, "left"));
    join.add_child(std::make_unique<ibex::ir::ScanNode>(ibex::ir::NodeId{2}, "right"));
    return join;
}

auto two_sources(SchemaInfo left, SchemaInfo right) -> SourceSchemas {
    return {{"left", std::move(left)}, {"right", std::move(right)}};
}

}  // namespace

TEST_CASE("check_joins: a key absent from one side is named with its side", "[ir][schema]") {
    auto join = join_of({{"id", "id"}});
    auto sources = two_sources(SchemaInfo::known({{.name = "id", .type = ColumnType::Int64}}),
                               SchemaInfo::known({{.name = "other", .type = ColumnType::Int64},
                                                  {.name = "v", .type = ColumnType::Float64}}));
    auto err = ibex::ir::check_joins(join, sources);
    REQUIRE(err.has_value());
    REQUIRE(err->find("'id'") != std::string::npos);
    REQUIRE(err->find("right side") != std::string::npos);
    REQUIRE(err->find("other, v") != std::string::npos);
}

TEST_CASE("check_joins: a mapped key is checked against its own side", "[ir][schema]") {
    // left_id exists on the left and right_id on the right, so the join is
    // fine; swapping the mapping is what must fail.
    auto sources =
        two_sources(SchemaInfo::known({{.name = "left_id", .type = ColumnType::Int64}}),
                    SchemaInfo::known({{.name = "right_id", .type = ColumnType::Int64}}));
    auto ok = join_of({{"left_id", "right_id"}});
    REQUIRE_FALSE(ibex::ir::check_joins(ok, sources).has_value());

    auto swapped = join_of({{"right_id", "left_id"}});
    auto err = ibex::ir::check_joins(swapped, sources);
    REQUIRE(err.has_value());
    REQUIRE(err->find("left side") != std::string::npos);
}

TEST_CASE("check_joins: the two sides of a key must agree on type", "[ir][schema]") {
    auto join = join_of({{"id", "id"}});
    auto sources = two_sources(SchemaInfo::known({{.name = "id", .type = ColumnType::Int64}}),
                               SchemaInfo::known({{.name = "id", .type = ColumnType::String}}));
    auto err = ibex::ir::check_joins(join, sources);
    REQUIRE(err.has_value());
    REQUIRE(err->find("Int64") != std::string::npos);
    REQUIRE(err->find("String") != std::string::npos);
}

TEST_CASE("check_joins: widths that share a runtime kind are compatible", "[ir][schema]") {
    // The runtime carries one integer width, so Int32 and Int64 keys meet as
    // the same physical column. Rejecting this pair statically would reject a
    // join the executor runs.
    auto join = join_of({{"id", "id"}});
    auto sources = two_sources(SchemaInfo::known({{.name = "id", .type = ColumnType::Int32}}),
                               SchemaInfo::known({{.name = "id", .type = ColumnType::Int64}}));
    REQUIRE_FALSE(ibex::ir::check_joins(join, sources).has_value());
}

TEST_CASE("check_joins: only unknown types or schemas defer to the runtime", "[ir][schema]") {
    auto join = join_of({{"id", "id"}});
    // No type on the right: the column is known to exist, nothing more.
    auto untyped = two_sources(SchemaInfo::known({{.name = "id", .type = ColumnType::Int64}}),
                               SchemaInfo::known({{.name = "id", .type = std::nullopt}}));
    REQUIRE_FALSE(ibex::ir::check_joins(join, untyped).has_value());

    // Extra physical columns in an open schema are anonymous until named by an
    // ascription, so they cannot be used as join keys.
    auto open =
        two_sources(SchemaInfo::known({{.name = "id", .type = ColumnType::Int64}}),
                    SchemaInfo::known({{.name = "v", .type = std::nullopt}}, /*open=*/true));
    auto open_error = ibex::ir::check_joins(join, open);
    REQUIRE(open_error.has_value());
    REQUIRE(open_error->find("join key 'id' not found on the right side") != std::string::npos);

    // Naming the key makes it usable while the rest of the physical schema may
    // remain open.
    auto named_open = two_sources(SchemaInfo::known({{.name = "id", .type = ColumnType::Int64}}),
                                  SchemaInfo::known({{.name = "id", .type = ColumnType::Int64}},
                                                    /*open=*/true));
    REQUIRE_FALSE(ibex::ir::check_joins(join, named_open).has_value());

    // An unknown source proves nothing either way.
    SourceSchemas one{{"left", SchemaInfo::known({{.name = "id", .type = ColumnType::Int64}})}};
    REQUIRE_FALSE(ibex::ir::check_joins(join, one).has_value());
}

TEST_CASE("check_joins: an unresolved output collision is reported here", "[ir][schema]") {
    // infer_schema falls to Unknown on a collision, so this is the only place
    // the diagnostic can come from before execution.
    auto join = join_of({{"id", "id"}});
    auto sources = two_sources(SchemaInfo::known({{.name = "id", .type = ColumnType::Int64},
                                                  {.name = "v", .type = ColumnType::Float64}}),
                               SchemaInfo::known({{.name = "id", .type = ColumnType::Int64},
                                                  {.name = "v", .type = ColumnType::Float64}}));
    REQUIRE_FALSE(ibex::ir::infer_schema(join, sources).is_known());
    auto err = ibex::ir::check_joins(join, sources);
    REQUIRE(err.has_value());
    REQUIRE(err->find("v") != std::string::npos);

    // With suffixes it resolves, and the check passes.
    auto suffixed =
        join_of({{"id", "id"}}, ibex::ir::JoinKind::Inner,
                ibex::ir::JoinSuffixPolicy{.present = true, .left = "_l", .right = "_r"});
    REQUIRE_FALSE(ibex::ir::check_joins(suffixed, sources).has_value());
}

TEST_CASE("check_joins: a join nested below another operator is still checked", "[ir][schema]") {
    auto join = std::make_unique<ibex::ir::JoinNode>(ibex::ir::NodeId{3}, ibex::ir::JoinKind::Inner,
                                                     std::vector<ibex::ir::JoinKey>{{"id", "id"}});
    join->add_child(std::make_unique<ibex::ir::ScanNode>(ibex::ir::NodeId{1}, "left"));
    join->add_child(std::make_unique<ibex::ir::ScanNode>(ibex::ir::NodeId{2}, "right"));
    ibex::ir::HeadNode head(ibex::ir::NodeId{4}, std::size_t{5});
    head.add_child(std::move(join));

    auto sources = two_sources(SchemaInfo::known({{.name = "id", .type = ColumnType::Int64}}),
                               SchemaInfo::known({{.name = "id", .type = ColumnType::String}}));
    REQUIRE(ibex::ir::check_joins(head, sources).has_value());
}

TEST_CASE("schema: a declared expect carries the proofs a join cannot prove", "[ir][schema]") {
    // Neither side has a proven unique key here, so inference alone carries
    // nothing. `expect n:1` says each left row matches at most one right row,
    // which is exactly what keeps a left-side unique key unique in the output.
    // The executor checks the declaration, so relying on it cannot describe a
    // result that was actually produced -- a run whose data disagrees fails.
    auto sources = two_sources(SchemaInfo::known({{.name = "id", .type = ColumnType::Int64},
                                                  {.name = "cust", .type = ColumnType::Int64}}),
                               SchemaInfo::known({{.name = "cust", .type = ColumnType::Int64},
                                                  {.name = "tier", .type = ColumnType::Int64}}));
    sources["left"].add_unique_key({"id"});

    auto plain = join_of({{"cust", "cust"}});
    CHECK(ibex::ir::infer_schema(plain, sources).unique_keys().empty());

    ibex::ir::JoinNode declared(ibex::ir::NodeId{3}, ibex::ir::JoinKind::Inner,
                                std::vector<ibex::ir::JoinKey>{{"cust", "cust"}}, std::nullopt, {},
                                ibex::ir::NullMatch::Never,
                                ibex::ir::JoinExpect{.left = ibex::ir::JoinMultiplicity::Many,
                                                     .right = ibex::ir::JoinMultiplicity::One});
    declared.add_child(std::make_unique<ibex::ir::ScanNode>(ibex::ir::NodeId{1}, "left"));
    declared.add_child(std::make_unique<ibex::ir::ScanNode>(ibex::ir::NodeId{2}, "right"));

    const auto out = ibex::ir::infer_schema(declared, sources);
    CHECK(out.is_unique_within({"id"}));
}

// ── Nullability ──────────────────────────────────────────────────────────
//
// `Nullability::Never` is a proof, so every test below is really two
// assertions: that the rule fires where it is argued, and that it does *not*
// fire where the argument runs out. The second is the one that keeps a
// downstream pass honest, so it is written out rather than left implied.

namespace {

using ibex::ir::Nullability;

auto nulls_of(const SchemaInfo& schema, std::string_view name) -> Nullability {
    const auto* field = schema.find(name);
    REQUIRE(field != nullptr);
    return field->nulls;
}

// `t` again, but with `a` declared null-free at the source -- the shape a
// reader footer or an adapter supplies. `b` and `c` stay unproven, so every
// test has both a proof to carry and a non-proof to preserve.
auto nullable_sources() -> SourceSchemas {
    return {{"t", SchemaInfo::known({
                      {.name = "a", .type = ColumnType::Int64, .nulls = Nullability::Never},
                      {.name = "b", .type = ColumnType::Float64},
                      {.name = "c", .type = ColumnType::String},
                  })}};
}

}  // namespace

TEST_CASE("schema: a source's nullability survives the row-shaping operators", "[ir][schema]") {
    for (const auto* query : {"t[order { a asc }];", "t[head 5];", "t[select { a, b }];",
                              "t[rename { z = a }][rename { a = z }];"}) {
        CAPTURE(query);
        auto s = schema_of(query, nullable_sources());
        REQUIRE(s.is_known());
        CHECK(nulls_of(s, "a") == Nullability::Never);
        CHECK(nulls_of(s, "b") == Nullability::Maybe);
    }
}

TEST_CASE("schema: nullable alternatives prevent a static non-null assertion", "[ir][schema]") {
    for (const auto* query : {"t[update { b = case { a == 1 => 1.0, else => b } }]",
                              "t[where a == 1 update { b = 1.0 }]"}) {
        CAPTURE(query);
        auto plan = lowered_of(std::string(query) + " as DataFrame<{ b: Float64 }>;");
        REQUIRE(ibex::ir::check_ascriptions(*plan, nullable_sources()).has_value());
        CHECK_FALSE(ibex::ir::node_cast<ibex::ir::AscribeNode>(*plan).checked());
    }
    auto present = schema_of("t[where a == 1 update { a = 2 }];", nullable_sources());
    CHECK(nulls_of(present, "a") == Nullability::Never);
}

TEST_CASE("schema: a Table literal is null-free only without null elements", "[ir][schema]") {
    // `Never` here is a proof a later pass may fold `is null` against, so a
    // literal list written with `null` elements must not claim it.
    auto s = schema_of("Table { a = [1, 2], b = [1, null], c = [null, null] };");
    REQUIRE(s.is_known());
    CHECK(nulls_of(s, "a") == Nullability::Never);
    CHECK(nulls_of(s, "b") == Nullability::Maybe);
    CHECK(nulls_of(s, "c") == Nullability::Maybe);
}

TEST_CASE("schema: a leading null does not retype the column", "[ir][schema]") {
    // The type is read off element 0, which for these columns is a null. It
    // holds a placeholder of the column's own type, so the answer is the type
    // the first *written* value implies -- not the Int64 a default-constructed
    // placeholder would give. Only an all-null column falls back to Int64.
    auto s = schema_of(
        "Table { f = [null, 1.5], s = [null, \"a\"], b = [null, true], n = [null, null] };");
    REQUIRE(s.is_known());
    CHECK(type_of(s, "f") == ColumnType::Float64);
    CHECK(type_of(s, "s") == ColumnType::String);
    CHECK(type_of(s, "b") == ColumnType::Bool);
    CHECK(type_of(s, "n") == ColumnType::Int64);
}

TEST_CASE("schema: a filter proves the columns its predicate had to read", "[ir][schema]") {
    // A null `b` makes `b > 0` null, and null is not true, so no row with a
    // null `b` survives. `c` is untouched by the predicate and stays unproven.
    auto s = schema_of("t[filter b > 0];", nullable_sources());
    REQUIRE(s.is_known());
    CHECK(nulls_of(s, "b") == Nullability::Never);
    CHECK(nulls_of(s, "c") == Nullability::Maybe);
}

TEST_CASE("schema: a filter's proof reaches through arithmetic and conjunction", "[ir][schema]") {
    auto s = schema_of("t[filter b * 2 > 0 && c == \"x\"];", nullable_sources());
    REQUIRE(s.is_known());
    CHECK(nulls_of(s, "b") == Nullability::Never);
    CHECK(nulls_of(s, "c") == Nullability::Never);
}

TEST_CASE("schema: a filter proves nothing under a disjunction", "[ir][schema]") {
    // A row surviving `b > 0 || c == "x"` may have satisfied either branch, so
    // neither column is proved. Under `&&` both branches are true at once and
    // both are proved -- the contrast is the whole rule.
    auto disjunction = schema_of("t[filter b > 0 || c == \"x\"];", nullable_sources());
    REQUIRE(disjunction.is_known());
    CHECK(nulls_of(disjunction, "b") == Nullability::Maybe);
    CHECK(nulls_of(disjunction, "c") == Nullability::Maybe);
}

TEST_CASE("schema: is_not_null proves its column and is_null does not", "[ir][schema]") {
    auto positive = schema_of("t[filter is_not_null(b)];", nullable_sources());
    CHECK(nulls_of(positive, "b") == Nullability::Never);

    // `is_null(b)` is true exactly for the rows this proof would exclude.
    auto negative = schema_of("t[filter is_null(b)];", nullable_sources());
    CHECK(nulls_of(negative, "b") == Nullability::Maybe);
}

TEST_CASE("schema: a negated null test proves its column", "[ir][schema]") {
    // `!is_null(x)` says exactly what `is_not_null(x)` says: a null test is
    // total, so negating one is still a statement about presence, not the
    // ordinary `!` that proves nothing.
    //
    // This is not an exotic spelling to accommodate. dplyr's `filter(!is.na(x))`
    // is *the* idiom for it, and `is.na()` lowers to `is_null()`, so a frontend
    // cannot reach `is_not_null` from what its users write.
    auto s = schema_of("t[filter !is_null(b)];", nullable_sources());
    CHECK(nulls_of(s, "b") == Nullability::Never);

    // The double negative is the `is_null` case again, and proves nothing.
    auto doubled = schema_of("t[filter !is_not_null(b)];", nullable_sources());
    CHECK(nulls_of(doubled, "b") == Nullability::Maybe);

    // And an ordinary negated comparison still proves nothing: it is true for
    // no null `b`, but false for one, and neither row is kept.
    auto compared = schema_of("t[filter !(b > 0)];", nullable_sources());
    CHECK(nulls_of(compared, "b") == Nullability::Maybe);
}

TEST_CASE("schema: a filter proves nothing about a column a null-consumer read", "[ir][schema]") {
    // `coalesce(b, 0) > 0` is true for a null `b`, so surviving says nothing
    // about `b`. Reading the argument list without minding the callee would
    // claim it does.
    auto s = schema_of("t[filter coalesce(b, 0.0) > 0];", nullable_sources());
    CHECK(nulls_of(s, "b") == Nullability::Maybe);
}

TEST_CASE("schema: a computed field is null-free when its operands are", "[ir][schema]") {
    auto s = schema_of("t[update { lit = 5, from_proved = a * 2, from_unproved = b * 2 }];",
                       nullable_sources());
    REQUIRE(s.is_known());
    CHECK(nulls_of(s, "lit") == Nullability::Never);
    CHECK(nulls_of(s, "from_proved") == Nullability::Never);
    CHECK(nulls_of(s, "from_unproved") == Nullability::Maybe);
}

TEST_CASE("schema: fill_null makes a column null-free whatever it replaced", "[ir][schema]") {
    auto s = schema_of("t[update { filled = fill_null(b, 0.0), coalesced = coalesce(b, 0.0) }];",
                       nullable_sources());
    CHECK(nulls_of(s, "filled") == Nullability::Never);
    CHECK(nulls_of(s, "coalesced") == Nullability::Never);
}

TEST_CASE("schema: a typed NULL is not null-free", "[ir][schema]") {
    auto s = schema_of("t[update { none = Int64(NULL), sum = a + Int64(NULL), some = 1 }];",
                       nullable_sources());
    CHECK(nulls_of(s, "none") == Nullability::Maybe);
    CHECK(nulls_of(s, "sum") == Nullability::Maybe);
    CHECK(nulls_of(s, "some") == Nullability::Never);
}

TEST_CASE("schema: relabelling a time zone keeps the column's proof", "[ir][schema]") {
    auto s = schema_of(
        "t[update { proved = in_timezone(a, \"Asia/Tokyo\"), "
        "unproved = in_timezone(b, \"Asia/Tokyo\"), "
        "shifted = with_timezone(a, \"Asia/Tokyo\") }];",
        nullable_sources());
    CHECK(nulls_of(s, "proved") == Nullability::Never);
    CHECK(nulls_of(s, "unproved") == Nullability::Maybe);
    CHECK(nulls_of(s, "shifted") == Nullability::Maybe);
}

TEST_CASE("schema: a running total is null-free when its argument is", "[ir][schema]") {
    auto s = schema_of(
        "t[update { total = cumsum(a * 2), product = cumprod(a), unproved = cumsum(b), "
        "shifted = cumsum(lag(a, 1, default = null)) }];",
        nullable_sources());
    CHECK(nulls_of(s, "total") == Nullability::Never);
    CHECK(nulls_of(s, "product") == Nullability::Never);
    CHECK(nulls_of(s, "unproved") == Nullability::Maybe);
    CHECK(nulls_of(s, "shifted") == Nullability::Maybe);
}

TEST_CASE("schema: an order-dependent call is not proved by its argument", "[ir][schema]") {
    // `a` is null-free, but `lag(a)` is null in the first row regardless: the
    // rule has to turn on the function's shape, not just its arguments.
    auto s = schema_of("t[update { prev = lag(a) }];", nullable_sources());
    CHECK(nulls_of(s, "prev") == Nullability::Maybe);
}

TEST_CASE("schema: assigning over a column replaces its proof", "[ir][schema]") {
    // `a` arrives proved; the update overwrites it with an unproven expression,
    // and the proof must not outlive the values it described.
    auto s = schema_of("t[update { a = b * 2 }];", nullable_sources());
    CHECK(nulls_of(s, "a") == Nullability::Maybe);
}

TEST_CASE("schema: a grouped count and a grouped sum are null-free", "[ir][schema]") {
    auto s = schema_of("t[select { c, n = count(), sa = sum(a), sb = sum(b) }, by c];",
                       nullable_sources());
    REQUIRE(s.is_known());
    CHECK(nulls_of(s, "n") == Nullability::Never);
    CHECK(nulls_of(s, "sa") == Nullability::Never);
    // A sum over no values is 0, so a nullable input does not make it null.
    CHECK(nulls_of(s, "sb") == Nullability::Never);
    // The key column holds one of the values it grouped, so it carries that
    // column's own proof -- here, none.
    CHECK(nulls_of(s, "c") == Nullability::Maybe);
}

TEST_CASE("schema: an ungrouped aggregate proves only its count", "[ir][schema]") {
    // The single row is emitted even over an empty input, where `min(a)` has
    // no value to return however null-free `a` is. `count()` is 0 there, which
    // is a value.
    auto s = schema_of("t[select { n = count(), m = min(a) }];", nullable_sources());
    CHECK(nulls_of(s, "n") == Nullability::Never);
    CHECK(nulls_of(s, "m") == Nullability::Maybe);
}

TEST_CASE("schema: an inner join proves its key columns null-free", "[ir][schema]") {
    // Under the default `nulls never` a null key matches nothing, so every row
    // that survived an inner join has a value in every key -- a proof neither
    // input carried.
    auto join = join_of({{"id", "id"}});
    auto sources = two_sources(SchemaInfo::known({{.name = "id", .type = ColumnType::Int64},
                                                  {.name = "lv", .type = ColumnType::Float64}}),
                               SchemaInfo::known({{.name = "id", .type = ColumnType::Int64},
                                                  {.name = "rv", .type = ColumnType::Float64}}));
    auto s = ibex::ir::infer_schema(join, sources);
    REQUIRE(s.is_known());
    CHECK(nulls_of(s, "id") == Nullability::Never);
    CHECK(nulls_of(s, "lv") == Nullability::Maybe);
}

TEST_CASE("schema: `nulls equal` withdraws the inner join's key proof", "[ir][schema]") {
    // The proof rests on a null key matching nothing. `nulls equal` is exactly
    // the option that makes it match.
    ibex::ir::JoinNode join(ibex::ir::NodeId{3}, ibex::ir::JoinKind::Inner,
                            std::vector<ibex::ir::JoinKey>{{"id", "id"}}, std::nullopt, {},
                            ibex::ir::NullMatch::Equal);
    join.add_child(std::make_unique<ibex::ir::ScanNode>(ibex::ir::NodeId{1}, "left"));
    join.add_child(std::make_unique<ibex::ir::ScanNode>(ibex::ir::NodeId{2}, "right"));
    auto sources = two_sources(SchemaInfo::known({{.name = "id", .type = ColumnType::Int64}}),
                               SchemaInfo::known({{.name = "id", .type = ColumnType::Int64}}));
    CHECK(nulls_of(ibex::ir::infer_schema(join, sources), "id") == Nullability::Maybe);
}

TEST_CASE("schema: a left join withdraws every proof on its right side", "[ir][schema]") {
    // This is the case the plan opened with: the right columns are null for
    // every unmatched left row, whatever the right input's own schema said.
    auto join = join_of({{"id", "id"}}, ibex::ir::JoinKind::Left);
    auto sources = two_sources(
        SchemaInfo::known(
            {{.name = "id", .type = ColumnType::Int64, .nulls = Nullability::Never},
             {.name = "lv", .type = ColumnType::Float64, .nulls = Nullability::Never}}),
        SchemaInfo::known(
            {{.name = "id", .type = ColumnType::Int64, .nulls = Nullability::Never},
             {.name = "rv", .type = ColumnType::Float64, .nulls = Nullability::Never}}));
    auto s = ibex::ir::infer_schema(join, sources);
    REQUIRE(s.is_known());
    CHECK(nulls_of(s, "lv") == Nullability::Never);
    CHECK(nulls_of(s, "rv") == Nullability::Maybe);
    // The same-name key folds into one column taken from the left, which is
    // present in every row a left join emits.
    CHECK(nulls_of(s, "id") == Nullability::Never);
}

TEST_CASE("schema: a right join's folded key takes the right side's proof", "[ir][schema]") {
    // A right join emits rows with no left row at all, and the executor fills
    // the folded key column from the right key there -- so it is not simply "a
    // left column, and the left may be missing".
    //
    // Nor is it "both sides", which is the trap: a right join keeps no
    // left-only row, and a matched row's key matched, which under `nulls
    // never` is already a proof. The left's key column never reaches the
    // output unproved, so only the right's proof is load-bearing.
    auto both = join_of({{"id", "id"}}, ibex::ir::JoinKind::Right);
    auto proved =
        two_sources(SchemaInfo::known(
                        {{.name = "id", .type = ColumnType::Int64, .nulls = Nullability::Never},
                         {.name = "lv", .type = ColumnType::Float64, .nulls = Nullability::Never}}),
                    SchemaInfo::known(
                        {{.name = "id", .type = ColumnType::Int64, .nulls = Nullability::Never}}));
    auto s = ibex::ir::infer_schema(both, proved);
    REQUIRE(s.is_known());
    CHECK(nulls_of(s, "id") == Nullability::Never);
    CHECK(nulls_of(s, "lv") == Nullability::Maybe);  // no left row for an unmatched right row

    // Withdraw the right key's proof and the folded column loses its own.
    auto one_sided = proved;
    one_sided["right"] = SchemaInfo::known({{.name = "id", .type = ColumnType::Int64}});
    CHECK(nulls_of(ibex::ir::infer_schema(both, one_sided), "id") == Nullability::Maybe);

    // Withdraw the *left* key's instead and the proof stands: the rows that
    // could have carried a null in are exactly the ones a right join drops.
    auto left_unproved = proved;
    left_unproved["left"] = SchemaInfo::known(
        {{.name = "id", .type = ColumnType::Int64}, {.name = "lv", .type = ColumnType::Float64}});
    CHECK(nulls_of(ibex::ir::infer_schema(both, left_unproved), "id") == Nullability::Never);

    // The mirror, and the reason this is not just "the preserved side's
    // proof": an outer join keeps both sides' unmatched rows, so an unproved
    // left key does reach the output.
    auto outer = join_of({{"id", "id"}}, ibex::ir::JoinKind::Outer);
    CHECK(nulls_of(ibex::ir::infer_schema(outer, left_unproved), "id") == Nullability::Maybe);
    // And a left join, which drops the right-only rows, ignores the right's.
    auto left_join = join_of({{"id", "id"}}, ibex::ir::JoinKind::Left);
    CHECK(nulls_of(ibex::ir::infer_schema(left_join, one_sided), "id") == Nullability::Never);
}

TEST_CASE("schema: a mapped key in a right join is an ordinary left column", "[ir][schema]") {
    // Differently-named keys are both emitted natively, so nothing folds and
    // nothing is filled from the other side: `left_id` is null for an unmatched
    // right row like any other left column.
    auto join = join_of({{"left_id", "right_id"}}, ibex::ir::JoinKind::Right);
    auto sources = two_sources(
        SchemaInfo::known(
            {{.name = "left_id", .type = ColumnType::Int64, .nulls = Nullability::Never}}),
        SchemaInfo::known(
            {{.name = "right_id", .type = ColumnType::Int64, .nulls = Nullability::Never}}));
    auto s = ibex::ir::infer_schema(join, sources);
    CHECK(nulls_of(s, "left_id") == Nullability::Maybe);
    CHECK(nulls_of(s, "right_id") == Nullability::Never);
}

TEST_CASE("schema: a semi join keeps the left's proofs and an anti join its key", "[ir][schema]") {
    auto sources =
        two_sources(SchemaInfo::known(
                        {{.name = "id", .type = ColumnType::Int64},
                         {.name = "lv", .type = ColumnType::Float64, .nulls = Nullability::Never}}),
                    SchemaInfo::known({{.name = "id", .type = ColumnType::Int64}}));

    // Semi emits whole left rows, and only matched ones -- so the key is proved
    // for the same reason an inner join's is.
    auto semi = join_of({{"id", "id"}}, ibex::ir::JoinKind::Semi);
    auto s = ibex::ir::infer_schema(semi, sources);
    CHECK(nulls_of(s, "id") == Nullability::Never);
    CHECK(nulls_of(s, "lv") == Nullability::Never);

    // Anti keeps the rows that matched *nothing*, which is what a null key
    // does under `nulls never`. The key proof must not carry over.
    auto anti = join_of({{"id", "id"}}, ibex::ir::JoinKind::Anti);
    auto a = ibex::ir::infer_schema(anti, sources);
    CHECK(nulls_of(a, "id") == Nullability::Maybe);
    CHECK(nulls_of(a, "lv") == Nullability::Never);
}

TEST_CASE("schema: an ascription with `?` asserts nothing and erases nothing", "[ir][schema]") {
    // `T?` makes no claim about nulls -- but the ascription is an identity on
    // the data, so it must not take away the proof its input arrived with.
    auto s = schema_of("t as DataFrame<{ a: Int64?, b: Float64? }>;", nullable_sources());
    REQUIRE(s.is_known());
    CHECK(nulls_of(s, "a") == Nullability::Never);
    CHECK(nulls_of(s, "b") == Nullability::Maybe);
}

TEST_CASE("schema: a parameter check preserves the time index and unique keys", "[ir][schema]") {
    auto input = SchemaInfo::known(
        {{.name = "ts", .type = ColumnType::Timestamp}, {.name = "x", .type = ColumnType::Int64}},
        false, "ts");
    input.add_unique_key({"ts"});
    ibex::ir::Builder builder;
    auto check =
        builder.ascribe({{.name = "x", .type = ColumnType::Int64, .nulls = Nullability::Never}},
                        /*open=*/false, /*narrows=*/false);
    check->add_child(builder.scan("t"));
    const auto result = ibex::ir::infer_schema(*check, {{"t", input}});
    CHECK(result.time_index() == input.time_index());
    CHECK(result.is_unique_within({"ts"}));
    CHECK(nulls_of(result, "x") == Nullability::Never);
}

TEST_CASE("schema: a time index renamed by select is still the index", "[ir][schema]") {
    const SourceSchemas sources{
        {"t", SchemaInfo::known({{.name = "ts", .type = ColumnType::Timestamp},
                                 {.name = "x", .type = ColumnType::Int64}},
                                false, "ts")}};
    CHECK(schema_of("t[select { time = ts, x }];", sources).time_index() == "time");
    CHECK(schema_of("t[distinct { time = ts }];", sources).time_index() == "time");
    CHECK(schema_of("t[select { time = ts, ts }];", sources).time_index() == "ts");
    CHECK_FALSE(schema_of("t[select { a = ts, b = ts }];", sources).time_index().has_value());
    CHECK_FALSE(schema_of("t[select { time = x }];", sources).time_index().has_value());
}

TEST_CASE("schema: date arithmetic yields days or dates", "[ir][schema]") {
    const SourceSchemas sources{
        {"t", SchemaInfo::known({{.name = "a", .type = ColumnType::Date},
                                 {.name = "n", .type = ColumnType::Int32},
                                 {.name = "x", .type = ColumnType::Float64}})}};
    const auto s = schema_of(
        "t[select { gap = a - a, later = a + n, also = 1 + a, earlier = a - 1, bad = a + x }];",
        sources);
    CHECK(type_of(s, "gap") == ColumnType::Int64);
    CHECK(type_of(s, "later") == ColumnType::Date);
    CHECK(type_of(s, "also") == ColumnType::Date);
    CHECK(type_of(s, "earlier") == ColumnType::Date);
    REQUIRE(s.find("bad") != nullptr);
    CHECK_FALSE(s.find("bad")->type.has_value());
}

TEST_CASE("schema: timestamp arithmetic yields nanoseconds or timestamps", "[ir][schema]") {
    const SourceSchemas sources{
        {"t", SchemaInfo::known({{.name = "p", .type = ColumnType::Timestamp},
                                 {.name = "a", .type = ColumnType::Date}})}};
    const auto s = schema_of(
        "t[select { gap = p - p, later = p + 5m, also = 1h + p, bad = p - a }];", sources);
    CHECK(type_of(s, "gap") == ColumnType::Int64);
    CHECK(type_of(s, "later") == ColumnType::Timestamp);
    CHECK(type_of(s, "also") == ColumnType::Timestamp);
    REQUIRE(s.find("bad") != nullptr);
    CHECK_FALSE(s.find("bad")->type.has_value());
}

TEST_CASE("schema: an unmarked ascribed column is asserted non-null", "[ir][schema]") {
    // Without `?` the ascription asserts the column holds no null, and checks
    // it, so the column is proved whatever the input could say.
    auto s = schema_of("t as DataFrame<{ a: Int64, b: Float64 }>;", nullable_sources());
    REQUIRE(s.is_known());
    CHECK(nulls_of(s, "a") == Nullability::Never);
    CHECK(nulls_of(s, "b") == Nullability::Never);

    // The assertion is settled before execution only where the input already
    // proves it; `b` is not proved by `nullable_sources`, so the data is checked.
    auto tree = lowered_of("t as DataFrame<{ a: Int64, b: Float64 }>;");
    REQUIRE(ibex::ir::check_ascriptions(*tree, nullable_sources()).has_value());
    CHECK_FALSE(static_cast<const ibex::ir::AscribeNode&>(*tree).checked());
    auto proved = lowered_of("t as DataFrame<{ a: Int64 }>;");
    REQUIRE(ibex::ir::check_ascriptions(*proved, nullable_sources()).has_value());
    CHECK(static_cast<const ibex::ir::AscribeNode&>(*proved).checked());
}

TEST_CASE("schema: a literal column is null-free", "[ir][schema]") {
    auto s = schema_of("Table { x = [1, 2, 3] };");
    REQUIRE(s.is_known());
    CHECK(nulls_of(s, "x") == Nullability::Never);
}

TEST_CASE("schema: rbind keeps a proof only when every operand supports it", "[ir][schema]") {
    // The result takes child[0]'s column set, but not its rows: `x` is null-free
    // in the first operand and unproven in the second, and the concatenation
    // holds both operands' rows. Riding the proof along with the schema, as the
    // types do, would be wrong here.
    auto s = schema_of(
        "rbind(t, u);",
        SourceSchemas{
            {"t", SchemaInfo::known(
                      {{.name = "x", .type = ColumnType::Int64, .nulls = Nullability::Never},
                       {.name = "y", .type = ColumnType::Int64, .nulls = Nullability::Never}})},
            {"u", SchemaInfo::known(
                      {{.name = "x", .type = ColumnType::Int64},
                       {.name = "y", .type = ColumnType::Int64, .nulls = Nullability::Never}})},
        });
    REQUIRE(s.is_known());
    CHECK(nulls_of(s, "x") == Nullability::Maybe);
    CHECK(nulls_of(s, "y") == Nullability::Never);
}

TEST_CASE("schema: a negation has one operand, and the fold must not read two", "[ir][schema]") {
    // `LogicalExpr` carries a null `right` for `Not`. Handing both operands to
    // the fold unconditionally segfaulted the transpiler on the first `!expr`
    // it met -- caught by the parity suite, not by any unit test, because no
    // unit test had put a negation in a computed field.
    auto s =
        schema_of("t[update { neg = !(b > 0), both = !(a > 0) && a > 1 }];", nullable_sources());
    REQUIRE(s.is_known());
    CHECK(nulls_of(s, "neg") == Nullability::Maybe);
    CHECK(nulls_of(s, "both") == Nullability::Never);
    // And in predicate position, where the proof rules read the same node.
    CHECK(schema_of("t[filter !(b > 0)];", nullable_sources()).is_known());
}

namespace {

// The join matrix. Both inputs carry `k` (the equijoin key) and one non-key
// column; `variant` says whether the inputs arrive with their key proved.
struct JoinNullabilityCase {
    ibex::ir::JoinKind kind;
    const char* label;
    Nullability key;
    Nullability left_value;
    Nullability right_value;  // ignored for semi/anti, which emit no right columns
};

auto join_matrix_sources(Nullability key_nulls) -> SourceSchemas {
    return two_sources(
        SchemaInfo::known(
            {{.name = "k", .type = ColumnType::Int64, .nulls = key_nulls},
             {.name = "lv", .type = ColumnType::Float64, .nulls = Nullability::Never}}),
        SchemaInfo::known(
            {{.name = "k", .type = ColumnType::Int64, .nulls = key_nulls},
             {.name = "rv", .type = ColumnType::Float64, .nulls = Nullability::Never}}));
}

}  // namespace

TEST_CASE("schema: join nullability across every kind, inputs proved", "[ir][schema]") {
    // Both inputs arrive fully null-free, so anything Maybe here was produced
    // by the join: a side that may be unmatched is filled with nulls.
    const JoinNullabilityCase cases[] = {
        {.kind = ibex::ir::JoinKind::Inner,
         .label = "inner",
         .key = Nullability::Never,
         .left_value = Nullability::Never,
         .right_value = Nullability::Never},
        {.kind = ibex::ir::JoinKind::Left,
         .label = "left",
         .key = Nullability::Never,
         .left_value = Nullability::Never,
         .right_value = Nullability::Maybe},
        // The folded key survives a right join only because *both* sides are
        // proved: unmatched right rows take their key from the right column.
        {.kind = ibex::ir::JoinKind::Right,
         .label = "right",
         .key = Nullability::Never,
         .left_value = Nullability::Maybe,
         .right_value = Nullability::Never},
        {.kind = ibex::ir::JoinKind::Outer,
         .label = "outer",
         .key = Nullability::Never,
         .left_value = Nullability::Maybe,
         .right_value = Nullability::Maybe},
        {.kind = ibex::ir::JoinKind::Semi,
         .label = "semi",
         .key = Nullability::Never,
         .left_value = Nullability::Never,
         .right_value = Nullability::Never},
        {.kind = ibex::ir::JoinKind::Anti,
         .label = "anti",
         .key = Nullability::Never,
         .left_value = Nullability::Never,
         .right_value = Nullability::Never},
        // `asof` keeps every left row whether or not a right row precedes it,
        // so its right columns null out exactly as a left join's do.
        {.kind = ibex::ir::JoinKind::Asof,
         .label = "asof",
         .key = Nullability::Never,
         .left_value = Nullability::Never,
         .right_value = Nullability::Maybe},
    };

    const auto sources = join_matrix_sources(Nullability::Never);
    for (const auto& test : cases) {
        CAPTURE(test.label);
        auto join = join_of({{"k", "k"}}, test.kind);
        const auto s = ibex::ir::infer_schema(join, sources);
        REQUIRE(s.is_known());
        CHECK(nulls_of(s, "k") == test.key);
        CHECK(nulls_of(s, "lv") == test.left_value);
        const bool left_only =
            test.kind == ibex::ir::JoinKind::Semi || test.kind == ibex::ir::JoinKind::Anti;
        CHECK((s.find("rv") != nullptr) == !left_only);
        if (!left_only) {
            CHECK(nulls_of(s, "rv") == test.right_value);
        }
    }
}

TEST_CASE("schema: join nullability across every kind, key unproved", "[ir][schema]") {
    // Neither input proves its key, so a `Never` here is the join's own doing:
    // under `nulls never` a null key matches nothing, so a join that emits only
    // matched rows has a value in every key it emitted.
    const JoinNullabilityCase cases[] = {
        {.kind = ibex::ir::JoinKind::Inner,
         .label = "inner",
         .key = Nullability::Never,
         .left_value = Nullability::Never,
         .right_value = Nullability::Never},
        {.kind = ibex::ir::JoinKind::Semi,
         .label = "semi",
         .key = Nullability::Never,
         .left_value = Nullability::Never,
         .right_value = Nullability::Never},
        // Anti keeps the rows that matched *nothing*, which is what a null key
        // does. The proof must not carry over.
        {.kind = ibex::ir::JoinKind::Anti,
         .label = "anti",
         .key = Nullability::Maybe,
         .left_value = Nullability::Never,
         .right_value = Nullability::Never},
        {.kind = ibex::ir::JoinKind::Left,
         .label = "left",
         .key = Nullability::Maybe,
         .left_value = Nullability::Never,
         .right_value = Nullability::Maybe},
        {.kind = ibex::ir::JoinKind::Right,
         .label = "right",
         .key = Nullability::Maybe,
         .left_value = Nullability::Maybe,
         .right_value = Nullability::Never},
        {.kind = ibex::ir::JoinKind::Outer,
         .label = "outer",
         .key = Nullability::Maybe,
         .left_value = Nullability::Maybe,
         .right_value = Nullability::Maybe},
        {.kind = ibex::ir::JoinKind::Asof,
         .label = "asof",
         .key = Nullability::Maybe,
         .left_value = Nullability::Never,
         .right_value = Nullability::Maybe},
    };

    const auto sources = join_matrix_sources(Nullability::Maybe);
    for (const auto& test : cases) {
        CAPTURE(test.label);
        auto join = join_of({{"k", "k"}}, test.kind);
        const auto s = ibex::ir::infer_schema(join, sources);
        REQUIRE(s.is_known());
        CHECK(nulls_of(s, "k") == test.key);
        CHECK(nulls_of(s, "lv") == test.left_value);
        if (test.kind != ibex::ir::JoinKind::Semi && test.kind != ibex::ir::JoinKind::Anti) {
            CHECK(nulls_of(s, "rv") == test.right_value);
        }
    }
}

TEST_CASE("schema: an outer join's folded key needs both sides", "[ir][schema]") {
    // An outer join can be missing either side, so the folded key column draws
    // from both and one unproved side is enough to withdraw the claim. The
    // asymmetry is what a single-sided rule would get wrong.
    auto join = join_of({{"k", "k"}}, ibex::ir::JoinKind::Outer);
    auto sources = join_matrix_sources(Nullability::Never);
    CHECK(nulls_of(ibex::ir::infer_schema(join, sources), "k") == Nullability::Never);

    sources["right"] = SchemaInfo::known(
        {{.name = "k", .type = ColumnType::Int64}, {.name = "rv", .type = ColumnType::Float64}});
    CHECK(nulls_of(ibex::ir::infer_schema(join, sources), "k") == Nullability::Maybe);
}

TEST_CASE("schema: a cross join preserves both sides' proofs", "[ir][schema]") {
    // Every row pairs with every row, so no row is ever missing a side and
    // nothing is filled. No keys either, so there is no key proof to make.
    auto join = join_of({}, ibex::ir::JoinKind::Cross);
    auto sources = two_sources(
        SchemaInfo::known(
            {{.name = "lv", .type = ColumnType::Float64, .nulls = Nullability::Never}}),
        SchemaInfo::known({{.name = "rv", .type = ColumnType::Float64, .nulls = Nullability::Never},
                           {.name = "ru", .type = ColumnType::Float64}}));
    const auto s = ibex::ir::infer_schema(join, sources);
    REQUIRE(s.is_known());
    CHECK(nulls_of(s, "lv") == Nullability::Never);
    CHECK(nulls_of(s, "rv") == Nullability::Never);
    CHECK(nulls_of(s, "ru") == Nullability::Maybe);
}

// fuse_checked_ascriptions: [[project_ascribe_as_scan_metadata]] -- once
// check_ascriptions proves Ascribe(Scan), fusion replaces the pair with a
// bare Scan carrying the ascription as ScanNode::ascribed_schema(), so no
// later pass has to special-case a checked Ascribe node at all.

TEST_CASE("fuse_checked_ascriptions: a checked Ascribe(Scan) fuses into a bare Scan",
          "[ir][schema][fuse_checked_ascriptions]") {
    auto tree = lowered_of("t as DataFrame<{ a: Int64?, b: Float64? }>;");
    REQUIRE(tree->kind() == ibex::ir::NodeKind::Ascribe);
    auto ok = ibex::ir::check_ascriptions(*tree, base_sources());
    REQUIRE(ok.has_value());

    tree = ibex::ir::fuse_checked_ascriptions(std::move(tree));

    REQUIRE(tree->kind() == ibex::ir::NodeKind::Scan);
    const auto& scan = static_cast<const ibex::ir::ScanNode&>(*tree);
    CHECK(scan.source_name() == "t");
    REQUIRE(scan.ascribed_schema().has_value());
    REQUIRE(scan.ascribed_schema()->fields.size() == 2);
    CHECK(scan.ascribed_schema()->fields[0].name == "a");
    CHECK(scan.ascribed_schema()->fields[0].type == ColumnType::Int64);
    CHECK(scan.ascribed_schema()->fields[1].name == "b");
    CHECK(scan.ascribed_schema()->fields[1].type == ColumnType::Float64);
    // A fused Scan carries no children of its own -- the Ascribe wrapper
    // is gone, not just marked done.
    CHECK(tree->children().empty());
}

TEST_CASE("fuse_checked_ascriptions: an unchecked ascription is left exactly as it was",
          "[ir][schema][fuse_checked_ascriptions]") {
    // No sources given, so the child's schema is unknown and check_ascriptions
    // has nothing to prove it against -- checked() stays false.
    auto tree = lowered_of("t as DataFrame<{ x: Int64, y: Float64 }>;");
    REQUIRE(tree->kind() == ibex::ir::NodeKind::Ascribe);
    auto ok = ibex::ir::check_ascriptions(*tree, {});
    REQUIRE(ok.has_value());

    tree = ibex::ir::fuse_checked_ascriptions(std::move(tree));

    REQUIRE(tree->kind() == ibex::ir::NodeKind::Ascribe);
    REQUIRE(tree->children().size() == 1);
    CHECK(tree->children().front()->kind() == ibex::ir::NodeKind::Scan);
}

TEST_CASE("fuse_checked_ascriptions: a checked ascription over a non-Scan child is untouched",
          "[ir][schema][fuse_checked_ascriptions]") {
    // The grammar permits `base as DataFrame<{...}>` for any base, not just a
    // bare source name -- here `base` is a Filter over the scan. The rule is
    // deliberately narrow to the direct Ascribe(Scan) shape, so this must
    // survive fusion unchanged even though the ascription itself is checked.
    auto tree = lowered_of("t[filter a > 0] as DataFrame<{ a: Int64?, b: Float64?, c: String? }>;");
    REQUIRE(tree->kind() == ibex::ir::NodeKind::Ascribe);
    auto ok = ibex::ir::check_ascriptions(*tree, base_sources());
    REQUIRE(ok.has_value());
    REQUIRE(static_cast<const ibex::ir::AscribeNode&>(*tree).checked());

    tree = ibex::ir::fuse_checked_ascriptions(std::move(tree));

    REQUIRE(tree->kind() == ibex::ir::NodeKind::Ascribe);
    REQUIRE(tree->children().size() == 1);
    CHECK(tree->children().front()->kind() == ibex::ir::NodeKind::Filter);
}

TEST_CASE("fuse_checked_ascriptions: infer_schema is unchanged by fusion",
          "[ir][schema][fuse_checked_ascriptions]") {
    // Highest-risk correctness surface: every schema-aware pass depends on
    // infer_schema, so a fused Scan must report byte-identical field names,
    // types and nullability to what the pre-fusion Ascribe(Scan) tree did.
    auto pre = lowered_of("t as DataFrame<{ a: Int64?, b: Float64? }>;");
    auto post = lowered_of("t as DataFrame<{ a: Int64?, b: Float64? }>;");
    REQUIRE(ibex::ir::check_ascriptions(*post, nullable_sources()).has_value());
    post = ibex::ir::fuse_checked_ascriptions(std::move(post));
    REQUIRE(post->kind() == ibex::ir::NodeKind::Scan);

    const auto before = ibex::ir::infer_schema(*pre, nullable_sources());
    const auto after = ibex::ir::infer_schema(*post, nullable_sources());
    REQUIRE(before.is_known());
    REQUIRE(after.is_known());
    CHECK(names(before) == names(after));
    for (const auto& name : names(before)) {
        CHECK(type_of(before, name) == type_of(after, name));
        CAPTURE(name);
        CHECK(nulls_of(before, name) == nulls_of(after, name));
    }
}

TEST_CASE("schema: the merge form checks its keys as the tuple form does", "[ir][schema]") {
    // `update = expr` once dropped its `by`, so a missing key went unseen.
    for (const char* source : {"t[where a > 1 update = u, by missing];",
                               "t[where a > 1 update { (x) = u }, by missing];"}) {
        INFO(source);
        const auto error =
            ibex::ir::check_column_refs(*lowered_of(source), base_sources(), {}, true);
        CHECK(error.value_or("") == "by: column 'missing' not found in input");
    }
}
