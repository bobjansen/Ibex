// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen
#include <ibex/parser/lower.hpp>
#include <ibex/parser/parser.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/table_compare.hpp>

#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdint>
#include <limits>
#include <map>
#include <memory>
#include <numeric>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "../src/runtime/aggregate_chunked_internal.hpp"
#include "../src/runtime/interpreter_internal.hpp"
#include "../src/runtime/physical_plan.hpp"
#include "../src/runtime/runtime_internal.hpp"

using namespace ibex;

namespace {
class AggregateChunks final : public runtime::Operator {
   public:
    explicit AggregateChunks(std::vector<runtime::Chunk> chunks, bool require_release = false)
        : chunks_(std::move(chunks)), require_release_(require_release) {}
    auto next() -> std::expected<std::optional<runtime::Chunk>, std::string> override {
        if (require_release_ && !previous_.expired()) {
            return std::unexpected("aggregate retained an input chunk instead of reducing it");
        }
        if (pos_ == chunks_.size())
            return std::optional<runtime::Chunk>{};
        if (require_release_)
            previous_ = chunks_[pos_].columns[1].column;
        return std::optional<runtime::Chunk>{std::move(chunks_[pos_++])};
    }

   private:
    std::vector<runtime::Chunk> chunks_;
    std::size_t pos_ = 0;
    bool require_release_ = false;
    std::weak_ptr<runtime::ColumnValue> previous_;
};
auto aggregate_chunks(std::vector<runtime::Chunk> chunks, const std::vector<ir::ColumnRef>& keys,
                      const std::vector<ir::AggSpec>& aggs, bool require_release = false,
                      std::size_t threads = 1) {
    runtime::ExecutionContext exec;
    exec.parallel_threads = threads;
    exec.parallel_min_rows = 0;
    return runtime::MaterializeOperator(
               runtime::make_chunked_aggregate_operator(
                   std::make_unique<AggregateChunks>(std::move(chunks), require_release), &keys,
                   &aggs, exec, {}, std::nullopt))
        .run();
}
void sorted(runtime::Chunk& c, std::vector<ir::OrderKey> keys = {{.name = "k"}}) {
    c.set_properties(runtime::TableProperties::sorted_by(std::move(keys)));
}
auto ints(const runtime::Table& t, const char* name) -> const Column<std::int64_t>& {
    return std::get<Column<std::int64_t>>(*t.find(name));
}
}  // namespace

TEST_CASE("categorical aggregate reads borrowed numeric columns without detaching",
          "[aggregate][arrow][adopt]") {
    auto doubles = std::make_shared<std::vector<double>>(std::initializer_list<double>{1, 2, 3, 4});
    auto integers = std::make_shared<std::vector<std::int64_t>>(
        std::initializer_list<std::int64_t>{1, 2, 3, 4});
    runtime::Chunk chunk;
    Column<Categorical> first;
    Column<Categorical> second;
    for (const auto* key : {"a", "b", "a", "b"}) {
        first.push_back(key);
        second.push_back("day");
    }
    chunk.add_column("k", std::move(first));
    chunk.add_column("day", std::move(second));
    chunk.add_column("d", Column<double>::from_external(doubles, doubles->data(), doubles->size()));
    chunk.add_column(
        "i", Column<std::int64_t>::from_external(integers, integers->data(), integers->size()));
    const auto double_column = chunk.columns[2].column;
    const auto integer_column = chunk.columns[3].column;
    auto result =
        aggregate_chunks({chunk}, {{.name = "k"}, {.name = "day"}},
                         {{.func = ir::AggFunc::Mean, .column = {.name = "d"}, .alias = "average"},
                          {.func = ir::AggFunc::Sum, .column = {.name = "i"}, .alias = "total"}});
    REQUIRE(result.has_value());
    REQUIRE(result->rows() == 2);
    const auto& borrowed_double = std::get<Column<double>>(std::as_const(*double_column));
    const auto& borrowed_int = std::get<Column<std::int64_t>>(std::as_const(*integer_column));
    REQUIRE(borrowed_double.is_external());
    REQUIRE(borrowed_int.is_external());
    REQUIRE(borrowed_double.data() == doubles->data());
    REQUIRE(borrowed_int.data() == integers->data());
    const auto& averages = std::get<Column<double>>(*result->find("average"));
    REQUIRE(averages[0] == 2.0);
    REQUIRE(averages[1] == 3.0);
    REQUIRE(ints(*result, "total")[0] == 4);
    REQUIRE(ints(*result, "total")[1] == 6);
}

TEST_CASE("duplicate ordering keys do not imply grouping contiguity", "[aggregate][audit]") {
    runtime::Chunk c;
    c.add_column("k", Column<std::int64_t>{1, 1, 1});
    c.add_column("v", Column<std::int64_t>{1, 2, 1});
    sorted(c, {{.name = "k"}, {.name = "k"}});
    auto out = aggregate_chunks({c}, {{.name = "k"}, {.name = "v"}},
                                {{.func = ir::AggFunc::Count, .column = {}, .alias = "n"}});
    REQUIRE(out.has_value());
    REQUIRE(out->rows() == 2);
    REQUIRE(ints(*out, "n")[0] == 2);
}

TEST_CASE("sorted aggregate preserves null keys introduced in later chunks", "[aggregate][audit]") {
    runtime::Chunk first;
    first.add_column("k", Column<std::int64_t>{0});
    first.add_column("v", Column<std::int64_t>{10});
    sorted(first);
    runtime::Chunk later;
    later.add_column("k", Column<std::int64_t>{0, 0});
    later.columns[0].validity = ibex::runtime::Nullness::fresh(runtime::ValidityBitmap(2, false));
    later.add_column("v", Column<std::int64_t>{20, 30});
    sorted(later);
    std::size_t preceding_groups = 0;
    SECTION("null begins at chunk boundary") {}
    SECTION("null begins after an output batch") {
        Column<std::int64_t> keys;
        Column<std::int64_t> values;
        preceding_groups = 8192;
        for (std::int64_t k = -8192; k <= 0; ++k) {
            keys.push_back(k);
            values.push_back(10);
        }
        first.columns.clear();
        first.add_column("k", std::move(keys));
        first.add_column("v", std::move(values));
    }
    SECTION("null begins inside later chunk") {
        later.columns[0].validity->set(0, true);
    }
    runtime::Chunk tail;
    tail.add_column("k", Column<std::int64_t>{0});
    tail.columns[0].validity = ibex::runtime::Nullness::fresh(runtime::ValidityBitmap(1, false));
    tail.add_column("v", Column<std::int64_t>{50});
    sorted(tail);
    const bool first_later_valid = (*later.columns[0].validity)[0];
    auto out =
        aggregate_chunks({first, later, tail}, {{.name = "k"}},
                         {{.func = ir::AggFunc::Sum, .column = {.name = "v"}, .alias = "s"}});
    REQUIRE(out.has_value());
    REQUIRE(out->rows() == preceding_groups + 2);
    REQUIRE_FALSE(runtime::is_null(*out->find_entry("k"), preceding_groups));
    REQUIRE(runtime::is_null(*out->find_entry("k"), preceding_groups + 1));
    REQUIRE(ints(*out, "s")[preceding_groups] == (first_later_valid ? 30 : 10));
    REQUIRE(ints(*out, "s")[preceding_groups + 1] == (first_later_valid ? 80 : 100));
}

TEST_CASE("streamed min and max skip NaN across chunks", "[aggregate][nan]") {
    // Each group's NaN arrives in a different chunk from its numbers, so the
    // per-chunk fold and the merge both meet the NaN-first case. Group 3 is
    // all NaN; group 5 is {-inf, NaN}.
    const double nan = std::numeric_limits<double>::quiet_NaN();
    const double inf = std::numeric_limits<double>::infinity();
    const bool keys_sorted = GENERATE(false, true);
    const std::size_t threads = GENERATE(std::size_t{1}, std::size_t{4});
    INFO("sorted " << keys_sorted << " threads " << threads);
    runtime::Chunk first;
    runtime::Chunk second;
    if (keys_sorted) {
        first.add_column("k", Column<std::int64_t>{1, 2, 3});
        first.add_column("v", Column<double>{nan, 2.0, nan});
        second.add_column("k", Column<std::int64_t>{3, 4, 4, 5, 5});
        second.add_column("v", Column<double>{nan, 4.0, 6.0, -inf, nan});
        sorted(first);
        sorted(second);
    } else {
        first.add_column("k", Column<std::int64_t>{1, 2, 3, 5, 2});
        first.add_column("v", Column<double>{nan, 2.0, nan, nan, 5.0});
        second.add_column("k", Column<std::int64_t>{1, 4, 2, 3, 1, 4, 5});
        second.add_column("v", Column<double>{1.0, 4.0, nan, nan, 3.0, 6.0, -inf});
    }
    auto out =
        aggregate_chunks({first, second}, {{.name = "k"}},
                         {{.func = ir::AggFunc::Min, .column = {.name = "v"}, .alias = "lo"},
                          {.func = ir::AggFunc::Max, .column = {.name = "v"}, .alias = "hi"}},
                         false, threads);
    REQUIRE(out.has_value());
    // Group 1 holds 1 and 3 unsorted, 1 alone sorted (its later rows would
    // break the order); every other group is the same either way.
    const std::map<std::int64_t, std::pair<double, double>> expected{
        {1, keys_sorted ? std::pair{nan, nan} : std::pair{1.0, 3.0}},
        {2, keys_sorted ? std::pair{2.0, 2.0} : std::pair{2.0, 5.0}},
        {3, {nan, nan}},
        {4, {4.0, 6.0}},
        {5, {-inf, -inf}}};
    const auto& k = ints(*out, "k");
    const auto& lo = std::get<Column<double>>(*out->find("lo"));
    const auto& hi = std::get<Column<double>>(*out->find("hi"));
    REQUIRE(k.size() == expected.size());
    const auto same = [](double actual, double wanted) {
        return std::isnan(wanted) ? std::isnan(actual) : actual == wanted;
    };
    for (std::size_t row = 0; row < k.size(); ++row) {
        INFO("group " << k[row]);
        const auto& [want_lo, want_hi] = expected.at(k[row]);
        CHECK(same(lo[row], want_lo));
        CHECK(same(hi[row], want_hi));
    }
}

TEST_CASE("sorted string extrema use the supported aggregate path", "[aggregate][audit]") {
    runtime::Chunk c;
    c.add_column("k", Column<std::int64_t>{1, 1, 2});
    c.add_column("v", Column<std::string>{"b", "a", "c"});
    sorted(c);
    auto out =
        aggregate_chunks({c}, {{.name = "k"}},
                         {{.func = ir::AggFunc::Min, .column = {.name = "v"}, .alias = "lo"},
                          {.func = ir::AggFunc::Max, .column = {.name = "v"}, .alias = "hi"}});
    REQUIRE(out.has_value());
    REQUIRE(std::get<Column<std::string>>(*out->find("lo"))[0] == "a");
    REQUIRE(std::get<Column<std::string>>(*out->find("hi"))[0] == "b");
}

TEST_CASE("boolean first and last work without another materializing aggregate",
          "[aggregate][audit]") {
    runtime::Chunk c;
    c.add_column("k", Column<std::int64_t>{1, 1, 2});
    c.add_column("v", Column<bool>{true, false, true});
    SECTION("hash") {}
    SECTION("sorted") {
        sorted(c);
    }
    auto out =
        aggregate_chunks({c}, {{.name = "k"}},
                         {{.func = ir::AggFunc::First, .column = {.name = "v"}, .alias = "f"},
                          {.func = ir::AggFunc::Last, .column = {.name = "v"}, .alias = "l"}});
    REQUIRE(out.has_value());
    REQUIRE(std::get<Column<bool>>(*out->find("f"))[0]);
    REQUIRE_FALSE(std::get<Column<bool>>(*out->find("l"))[0]);
}

TEST_CASE("count distinct treats signed zeros as equal", "[aggregate][audit]") {
    runtime::Table t;
    t.add_column("k", Column<std::int64_t>{1, 1, 1});
    t.add_column("v", Column<double>{0.0, -0.0, 1.0});
    std::vector<ir::ColumnRef> keys{{.name = "k"}};
    std::vector<ir::AggSpec> aggs{
        {.func = ir::AggFunc::CountDistinct, .column = {.name = "v"}, .alias = "n"}};
    SECTION("streaming") {
        runtime::Chunk c;
        c.columns = std::move(t.columns);
        auto out = aggregate_chunks({c}, keys, aggs);
        REQUIRE(out.has_value());
        REQUIRE(ints(*out, "n")[0] == 2);
    }
    SECTION("materialized") {
        auto out = runtime::aggregate_table(t, keys, aggs);
        REQUIRE(out.has_value());
        REQUIRE(ints(*out, "n")[0] == 2);
    }
}

TEST_CASE("global count keeps an empty columnless input", "[aggregate][audit]") {
    auto parsed = parser::parse("Table(0)[select { n=count() }];");
    REQUIRE(parsed.has_value());
    auto lowered = parser::lower(*parsed);
    REQUIRE(lowered.has_value());
    auto out = runtime::interpret(**lowered, {});
    REQUIRE(out.has_value());
    REQUIRE(out->rows() == 1);
    REQUIRE(ints(*out, "n")[0] == 0);
}

TEST_CASE("Boolean first last skip nulls and preserve all-null groups",
          "[aggregate][audit][bool]") {
    const bool global = GENERATE(false, true);
    const bool all_null = GENERATE(false, true);
    runtime::Table t;
    t.add_column("k", Column<std::int64_t>{1, 1, 1, 1, 2, 2});
    t.add_column("v", Column<bool>{false, true, false, true, true, false});
    t.columns[1].validity = ibex::runtime::Nullness::fresh(runtime::ValidityBitmap(6, false));
    if (!all_null) {
        t.columns[1].validity->set(1, true);
        t.columns[1].validity->set(2, true);
    }
    std::vector<ir::ColumnRef> keys;
    if (!global)
        keys.push_back({.name = "k"});
    std::vector<ir::AggSpec> aggs{
        {.func = ir::AggFunc::First, .column = {.name = "v"}, .alias = "f"},
        {.func = ir::AggFunc::Last, .column = {.name = "v"}, .alias = "l"}};
    std::expected<runtime::Table, std::string> out;
    SECTION("streaming across chunks") {
        const bool ordered = GENERATE(false, true);
        std::vector<runtime::Chunk> chunks;
        for (std::size_t begin = 0; begin < 6; begin += 2) {
            runtime::Chunk c;
            Column<std::int64_t> k;
            Column<bool> v;
            for (std::size_t row = begin; row < begin + 2; ++row) {
                k.push_back(ints(t, "k")[row]);
                v.push_back(std::get<Column<bool>>(*t.find("v"))[row]);
            }
            c.add_column("k", std::move(k));
            c.add_column("v", std::move(v));
            c.columns[1].validity =
                ibex::runtime::Nullness::fresh(runtime::ValidityBitmap(2, false));
            for (std::size_t row = 0; row < 2; ++row) {
                c.columns[1].validity->set(row, (*t.columns[1].validity)[begin + row]);
            }
            if (ordered)
                sorted(c);
            chunks.push_back(std::move(c));
        }
        // A materializing fallback keeps the first column alive while fetching
        // the next chunk; streaming must release it after reducing its rows.
        out = aggregate_chunks(std::move(chunks), keys, aggs, true);
    }
    SECTION("materialized") {
        out = runtime::aggregate_table(t, keys, aggs);
    }
    REQUIRE(out.has_value());
    REQUIRE(out->rows() == (global ? 1 : 2));
    REQUIRE(runtime::is_null(*out->find_entry("f"), 0) == all_null);
    REQUIRE(runtime::is_null(*out->find_entry("l"), 0) == all_null);
    if (!all_null) {
        REQUIRE(std::get<Column<bool>>(*out->find("f"))[0]);
        REQUIRE_FALSE(std::get<Column<bool>>(*out->find("l"))[0]);
    }
    if (!global) {
        REQUIRE(runtime::is_null(*out->find_entry("f"), 1));
        REQUIRE(runtime::is_null(*out->find_entry("l"), 1));
    }
}

// The serial Int64 path numbers groups without a hash map while their keys
// arrive in strictly increasing order, and builds the map only when a key goes
// backwards. Whatever the shape, the result must be the hash answer: groups in
// first-appearance order, every row counted once in its own group.
TEST_CASE("serial int64 aggregate defers its index until a key goes backwards",
          "[aggregate][audit]") {
    using Keys = std::vector<std::vector<std::int64_t>>;  // one inner vector per chunk
    const auto runs = [](std::int64_t from, std::int64_t to, std::int64_t length) {
        std::vector<std::int64_t> keys;
        for (std::int64_t k = from; k < to; ++k) {
            for (std::int64_t r = 0; r < 1 + (k % length); ++r) {
                keys.push_back(k);
            }
        }
        return keys;
    };
    std::vector<std::int64_t> backwards = runs(0, 3000, 4);
    for (const std::int64_t k : {17, 2999, 4000, 4000, 3, 5000, 0}) {
        backwards.push_back(k);
    }
    std::vector<std::int64_t> later = runs(100, 200, 3);  // all below chunk 1's max
    later.push_back(9000);
    const Keys shape =
        GENERATE_COPY(Keys{runs(0, 5000, 4)},                       // sorted, never backwards
                      Keys{backwards},                              // backwards mid-chunk
                      Keys{runs(0, 3000, 4), later},                // backwards in a later chunk
                      Keys{runs(0, 2000, 3), runs(2000, 4000, 5)},  // sorted across chunks
                      Keys{{std::numeric_limits<std::int64_t>::min(), -1, -1, 7, -1}});
    std::vector<runtime::Chunk> chunks;
    std::vector<std::int64_t> order;
    std::map<std::int64_t, std::pair<std::int64_t, std::int64_t>> expected;  // count, sum
    std::int64_t value = 0;
    for (const auto& chunk_keys : shape) {
        Column<std::int64_t> keys;
        Column<std::int64_t> values;
        for (const std::int64_t k : chunk_keys) {
            keys.push_back(k);
            values.push_back(++value);
            if (!expected.contains(k)) {
                order.push_back(k);
            }
            expected[k].first += 1;
            expected[k].second += value;
        }
        runtime::Chunk c;
        c.add_column("k", std::move(keys));
        c.add_column("v", std::move(values));
        chunks.push_back(std::move(c));
    }
    auto out =
        aggregate_chunks(std::move(chunks), {{.name = "k"}},
                         {{.func = ir::AggFunc::Count, .column = {}, .alias = "n"},
                          {.func = ir::AggFunc::Sum, .column = {.name = "v"}, .alias = "s"}});
    REQUIRE(out.has_value());
    REQUIRE(out->rows() == order.size());
    const auto& k = ints(*out, "k");
    const auto& n = ints(*out, "n");
    const auto& s = ints(*out, "s");
    std::size_t wrong = 0;
    for (std::size_t g = 0; g < order.size(); ++g) {
        wrong += k[g] == order[g] && n[g] == expected[order[g]].first &&
                         s[g] == expected[order[g]].second
                     ? 0U
                     : 1U;
    }
    CHECK(wrong == 0);
}

// A grouped First/Last over a Categorical keeps the input's codes in its slots
// and emits them against the input's dictionary, as long as every chunk shares
// that dictionary. A chunk over another dictionary sends the aggregate back to
// boxed strings, decoding what it already held -- the answer must not move.
TEST_CASE("categorical first and last keep codes, and survive a dictionary change",
          "[aggregate][audit][categorical]") {
    const bool with_nulls = GENERATE(false, true);
    const bool second_dictionary = GENERATE(false, true);
    const auto workers = GENERATE(std::size_t{1}, std::size_t{2});
    constexpr std::size_t repeats = 64;
    using Cat = Column<Categorical>;
    const auto shared_dict = std::make_shared<std::vector<std::string>>(
        std::vector<std::string>{"a", "b", "c", "d", "e"});
    const auto shared_index = std::make_shared<Cat::index_map>();
    for (std::size_t i = 0; i < shared_dict->size(); ++i) {
        shared_index->emplace((*shared_dict)[i], static_cast<Cat::code_type>(i));
    }
    // Rows: k = 1 2 1 3 | 2 1 3 4, v = a b x x | c d x e, where x is null when
    // `with_nulls` and otherwise the value named in `filler`.
    const std::vector<std::int64_t> k1{1, 2, 1, 3};
    const std::vector<std::int64_t> k2{2, 1, 3, 4};
    const std::vector<std::string> v1{"a", "b", "c", "e"};
    const std::vector<std::string> v2{"c", "d", "b", "e"};
    const auto make_chunk = [&](const std::vector<std::int64_t>& keys,
                                const std::vector<std::string>& values, bool own_dictionary,
                                std::vector<bool> valid) {
        runtime::Chunk c;
        Column<std::int64_t> k;
        Cat v = own_dictionary ? Cat{} : Cat{shared_dict, shared_index, Cat::codes_storage{}};
        runtime::ValidityBitmap validity(keys.size() * repeats, true);
        for (std::size_t row = 0; row < keys.size(); ++row) {
            for (std::size_t i = 0; i < repeats; ++i) {
                k.push_back(keys[row]);
                v.push_back(values[row]);
                validity.set((row * repeats) + i, valid[row]);
            }
        }
        c.add_column("k", std::move(k));
        if (with_nulls) {
            c.add_column("v", std::move(v), ibex::runtime::Nullness::fresh(std::move(validity)));
        } else {
            c.add_column("v", std::move(v));
        }
        return c;
    };
    std::vector<runtime::Chunk> chunks;
    chunks.push_back(make_chunk(k1, v1, false, {true, true, false, false}));
    chunks.push_back(make_chunk(k2, v2, second_dictionary, {true, true, false, true}));
    const std::vector<ir::ColumnRef> keys{{.name = "k"}};
    const std::vector<ir::AggSpec> aggs{
        {.func = ir::AggFunc::First, .column = {.name = "v"}, .alias = "f"},
        {.func = ir::AggFunc::Last, .column = {.name = "v"}, .alias = "l"},
        {.func = ir::AggFunc::Count, .column = {}, .alias = "n"}};
    runtime::ParallelPipelineStats stats;
    runtime::ExecutionContext exec;
    exec.parallel_threads = workers;
    exec.parallel_stats = &stats;
    runtime::physical::AggregateParallelism parallelism;
    parallelism.accumulation.worker_cap = workers;
    parallelism.phase_policy.accumulation_morsel_rows = 32;
    // Each chunk alone, released before the next: the dictionary change
    // happens inside the aggregate.
    parallelism.phase_policy.stream_batch_rows = 0;
    auto out =
        runtime::MaterializeOperator(runtime::make_chunked_aggregate_operator(
                                         std::make_unique<AggregateChunks>(std::move(chunks), true),
                                         &keys, &aggs, exec, parallelism, std::nullopt))
            .run();
    REQUIRE(out.has_value());
    CHECK(stats.parallel_fields.load() == (workers == 1 ? 0 : 2));
    REQUIRE(out->rows() == 4);
    const std::array<std::int64_t, 4> counts{3 * repeats, 2 * repeats, 2 * repeats, repeats};
    for (std::size_t g = 0; g < 4; ++g) {
        CHECK(ints(*out, "k")[g] == static_cast<std::int64_t>(g + 1));
        CHECK(ints(*out, "n")[g] == counts[g]);
    }
    const auto& f = std::get<Cat>(*out->find("f"));
    const auto& l = std::get<Cat>(*out->find("l"));
    if (with_nulls) {
        const std::vector<std::string> want_f{"a", "b", "", "e"};
        const std::vector<std::string> want_l{"d", "c", "", "e"};
        for (std::size_t g = 0; g < 4; ++g) {
            INFO("group " << g);
            CHECK(runtime::is_null(*out->find_entry("f"), g) == (g == 2));
            CHECK(runtime::is_null(*out->find_entry("l"), g) == (g == 2));
            if (g != 2) {
                CHECK(std::string(f[g]) == want_f[g]);
                CHECK(std::string(l[g]) == want_l[g]);
            }
        }
    } else {
        const std::vector<std::string> want_f{"a", "b", "e", "e"};
        const std::vector<std::string> want_l{"d", "c", "b", "e"};
        for (std::size_t g = 0; g < 4; ++g) {
            INFO("group " << g);
            CHECK(std::string(f[g]) == want_f[g]);
            CHECK(std::string(l[g]) == want_l[g]);
        }
    }
    // Over one dictionary the output shares it: the codes were kept, not the
    // strings re-hashed into a new dictionary.
    if (!second_dictionary) {
        CHECK(f.dictionary_ptr() == shared_dict);
        CHECK(l.dictionary_ptr() == shared_dict);
    }
}

TEST_CASE("text partials retain row order, lexical extrema and nulls",
          "[aggregate][parallel][text]") {
    const bool categorical = GENERATE(false, true);
    const std::string grouping = GENERATE("global", "int", "categorical");
    CAPTURE(categorical, grouping);
    constexpr std::size_t repeats = 64;
    const std::array<std::int64_t, 9> keys{2, 1, 3, 2, 1, 3, 2, 1, 3};
    const std::array<std::string_view, 9> values{"z", "Z", "bad", "", "z", "bad", "b", "A", "bad"};
    const std::array<bool, 9> valid{true, true, false, true, false, false, true, true, false};
    runtime::Chunk chunk;
    Column<std::int64_t> ints;
    Column<Categorical> cats, cat_values;
    Column<std::string> strings;
    runtime::ValidityBitmap validity(keys.size() * repeats, true);
    for (std::size_t row = 0; row < keys.size(); ++row) {
        for (std::size_t i = 0; i < repeats; ++i) {
            ints.push_back(keys[row]);
            cats.push_back(std::to_string(keys[row]));
            cat_values.push_back(values[row]);
            strings.push_back(values[row]);
            validity.set((row * repeats) + i, valid[row]);
        }
    }
    if (grouping == "categorical") {
        chunk.add_column("k", std::move(cats));
    } else {
        chunk.add_column("k", std::move(ints));
    }
    if (categorical) {
        chunk.add_column("v", std::move(cat_values),
                         ibex::runtime::Nullness::fresh(std::move(validity)));
    } else {
        chunk.add_column("v", std::move(strings),
                         ibex::runtime::Nullness::fresh(std::move(validity)));
    }
    const auto by = grouping == "global" ? std::vector<ir::ColumnRef>{}
                                         : std::vector<ir::ColumnRef>{{.name = "k"}};
    const std::vector<ir::AggSpec> aggs{
        {.func = ir::AggFunc::First, .column = {.name = "v"}, .alias = "f"},
        {.func = ir::AggFunc::Last, .column = {.name = "v"}, .alias = "l"},
        {.func = ir::AggFunc::Min, .column = {.name = "v"}, .alias = "lo"},
        {.func = ir::AggFunc::Max, .column = {.name = "v"}, .alias = "hi"}};
    auto reference = aggregate_chunks({chunk}, by, aggs);
    REQUIRE(reference.has_value());

    runtime::ParallelPipelineStats stats;
    runtime::ExecutionContext exec;
    exec.parallel_threads = 2;
    exec.parallel_stats = &stats;
    runtime::physical::AggregateParallelism parallelism;
    parallelism.accumulation.worker_cap = 2;
    parallelism.phase_policy.accumulation_morsel_rows = 32;
    auto out = runtime::MaterializeOperator(
                   runtime::make_chunked_aggregate_operator(
                       std::make_unique<AggregateChunks>(std::vector{std::move(chunk)}), &by, &aggs,
                       exec, parallelism, std::nullopt))
                   .run();
    REQUIRE(out.has_value());
    CHECK(stats.parallel_fields.load() == 1);
    CHECK_FALSE(runtime::compare_tables(*reference, *out).has_value());
    CHECK(runtime::text_cell(*out->find("f"), 0) == "z");
    CHECK(runtime::text_cell(*out->find("l"), 0) == (by.empty() ? "A" : "b"));
    CHECK(runtime::text_cell(*out->find("lo"), 0).empty());
    CHECK(runtime::text_cell(*out->find("hi"), 0) == "z");
    if (!by.empty()) {
        REQUIRE(out->rows() == 3);
        CHECK(runtime::text_cell(*out->find("lo"), 1) == "A");
        CHECK(runtime::text_cell(*out->find("hi"), 1) == "Z");
        for (const auto& agg : aggs) {
            CHECK(runtime::is_null(*out->find_entry(agg.alias), 2));
        }
    }
}

// A global (no `by`) First/Last over text keeps the first and the last non-null
// value, across chunks as well as within one. The ungrouped text path once
// overwrote on every row -- First answered Last -- and had no Last at all, so
// Last was null.
TEST_CASE("global text first and last keep the first and last non-null value",
          "[aggregate][audit]") {
    const bool categorical = GENERATE(false, true);
    const bool with_nulls = GENERATE(false, true);
    const bool chunked = GENERATE(false, true);
    // Values: x y z | w v; with nulls the first row of each chunk and the last
    // row overall are null, so the answers move to y and w.
    const std::vector<std::vector<std::string>> parts{{"x", "y", "z"}, {"w", "v"}};
    const auto make_chunk = [&](const std::vector<std::string>& values, bool last_part) {
        runtime::Chunk c;
        if (categorical) {
            Column<Categorical> v;
            for (const auto& s : values) {
                v.push_back(s);
            }
            c.add_column("v", std::move(v));
        } else {
            Column<std::string> v;
            for (const auto& s : values) {
                v.push_back(s);
            }
            c.add_column("v", std::move(v));
        }
        if (with_nulls) {
            c.columns[0].validity =
                ibex::runtime::Nullness::fresh(runtime::ValidityBitmap(values.size(), true));
            c.columns[0].validity->set(0, false);
            if (last_part) {
                c.columns[0].validity->set(values.size() - 1, false);
            }
        }
        return c;
    };
    std::vector<runtime::Chunk> chunks;
    if (chunked) {
        chunks.push_back(make_chunk(parts[0], false));
        chunks.push_back(make_chunk(parts[1], true));
    } else {
        // One chunk: the nulls land on rows 0 and 4 only.
        auto c = make_chunk({"x", "y", "z", "w", "v"}, true);
        chunks.push_back(std::move(c));
    }
    const std::vector<ir::ColumnRef> keys;
    const std::vector<ir::AggSpec> aggs{
        {.func = ir::AggFunc::First, .column = {.name = "v"}, .alias = "f"},
        {.func = ir::AggFunc::Last, .column = {.name = "v"}, .alias = "l"}};
    auto out = aggregate_chunks(std::move(chunks), keys, aggs);
    REQUIRE(out.has_value());
    REQUIRE(out->rows() == 1);
    const auto text = [&](const char* name) -> std::string {
        const auto& col = *out->find(name);
        if (const auto* cat = std::get_if<Column<Categorical>>(&col)) {
            return std::string((*cat)[0]);
        }
        return std::string(std::get<Column<std::string>>(col)[0]);
    };
    CHECK_FALSE(runtime::is_null(*out->find_entry("f"), 0));
    CHECK_FALSE(runtime::is_null(*out->find_entry("l"), 0));
    if (!with_nulls) {
        CHECK(text("f") == "x");
        CHECK(text("l") == "v");
    } else if (chunked) {
        // Chunk 1 is (null) y z, chunk 2 is (null) (null): w is null too.
        CHECK(text("f") == "y");
        CHECK(text("l") == "z");
    } else {
        CHECK(text("f") == "y");
        CHECK(text("l") == "w");
    }
}

TEST_CASE("null-preserving edge aggregates select rows rather than present values",
          "[aggregate][first_null]") {
    const bool grouped = GENERATE(false, true);
    const bool first_valid = GENERATE(false, true);
    const bool last_valid = GENERATE(false, true);
    const bool empty = GENERATE(false, true);
    runtime::Table t;
    t.add_column("k", Column<std::int64_t>{1, 1, 1, 2, 2, 2});
    t.add_column("i", Column<std::int64_t>{10, 20, 30, 40, 50, 60});
    t.add_column("d", Column<double>{1, 2, 3, 4, 5, 6});
    t.add_column("b", Column<bool>{true, false, true, false, true, false});
    t.add_column("s", Column<std::string>{"a", "b", "c", "d", "e", "f"});
    Column<Categorical> cat;
    for (const auto* value : {"a", "b", "c", "d", "e", "f"}) {
        cat.push_back(value);
    }
    t.add_column("c", std::move(cat));
    t.add_column("date", Column<Date>{Date{1}, Date{2}, Date{3}, Date{4}, Date{5}, Date{6}});
    t.add_column("ts", Column<Timestamp>{Timestamp{1}, Timestamp{2}, Timestamp{3}, Timestamp{4},
                                         Timestamp{5}, Timestamp{6}});
    for (std::size_t i = 1; i < t.columns.size(); ++i) {
        auto& validity = t.columns[i].validity;
        validity = ibex::runtime::Nullness::fresh(runtime::ValidityBitmap(6, true));
        validity->set(0, first_valid);
        validity->set(2, last_valid);
        // The second group is entirely null.
        for (std::size_t row = 3; row < 6; ++row) {
            validity->set(row, false);
        }
    }
    std::string source = empty ? "t[filter k < 0]" : "t";
    source += "[select { ";
    if (grouped) {
        source += "k, ";
    }
    for (const auto* name : {"i", "d", "b", "s", "c", "date", "ts"}) {
        source += std::string(name) + "f = first_null(" + name + "), " + name + "l = last_null(" +
                  name + "), ";
    }
    source += grouped ? "}, by k];" : "}];";
    auto parsed = parser::parse(source);
    REQUIRE(parsed.has_value());
    auto lowered = parser::lower(*parsed);
    REQUIRE(lowered.has_value());
    runtime::TableRegistry registry;
    registry.emplace("t", std::move(t));
    auto result = runtime::interpret(**lowered, registry);
    INFO((result.has_value() ? "" : result.error()));
    REQUIRE(result.has_value());
    REQUIRE(result->rows() == (grouped ? (empty ? 0 : 2) : 1));
    for (const auto* name : {"i", "d", "b", "s", "c", "date", "ts"}) {
        const std::string f = std::string(name) + "f";
        const std::string l = std::string(name) + "l";
        if (result->rows() == 0) {
            continue;
        }
        CHECK(runtime::is_null(*result->find_entry(f), 0) == (empty || !first_valid));
        CHECK(runtime::is_null(*result->find_entry(l), 0) == (empty || !grouped || !last_valid));
        if (grouped && !empty) {
            CHECK(runtime::is_null(*result->find_entry(f), 1));
            CHECK(runtime::is_null(*result->find_entry(l), 1));
        }
    }
    if (!empty && first_valid) {
        CHECK(ints(*result, "if")[0] == 10);
        CHECK(std::get<Column<double>>(*result->find("df"))[0] == 1.0);
        CHECK(std::get<Column<bool>>(*result->find("bf"))[0]);
        CHECK(std::get<Column<std::string>>(*result->find("sf"))[0] == "a");
        CHECK(std::get<Column<Categorical>>(*result->find("cf"))[0] == "a");
    }
    if (!empty && (!grouped || !last_valid)) {
        CHECK(ints(*result, "il")[0] == 0);
        CHECK(std::get<Column<double>>(*result->find("dl"))[0] == 0.0);
        CHECK(std::get<Column<std::string>>(*result->find("sl"))[0].empty());
        CHECK(std::get<Column<Categorical>>(*result->find("cl"))[0].empty());
    }
    if (grouped && !empty && last_valid) {
        CHECK(ints(*result, "il")[0] == 30);
        CHECK(std::get<Column<std::string>>(*result->find("sl"))[0] == "c");
    }
}

TEST_CASE("grouped ordered endpoints match a full stable sort across worker ranges",
          "[aggregate][ordered_endpoints]") {
    const bool ascending = GENERATE(false, true);
    const bool nulls_first = GENERATE(false, true);
    const unsigned workers = GENERATE(1U, 4U);
    constexpr std::size_t rows = 4096;
    Column<std::int64_t> groups;
    Column<double> keys;
    Column<std::int64_t> values;
    runtime::ValidityBitmap group_valid(rows, true);
    runtime::ValidityBitmap key_valid(rows, true);
    runtime::ValidityBitmap value_valid(rows, true);
    const std::array samples{-0.0, 0.0, 2.0, -1.0, std::numeric_limits<double>::quiet_NaN()};
    for (std::size_t i = 0; i < rows; ++i) {
        groups.push_back(static_cast<std::int64_t>(i % 7) - 2);
        keys.push_back(samples[i % samples.size()]);
        values.push_back(static_cast<std::int64_t>(i));
        group_valid.set(i, i % 13 != 0);
        key_valid.set(i, i % 11 != 0);
        value_valid.set(i, i % 3 != 0);
    }
    runtime::TableRegistry registry;
    auto& input = registry["t"];
    if (GENERATE(false, true)) {
        using Cat = Column<Categorical>;
        Cat::codes_storage codes(rows);
        for (std::size_t i = 0; i < rows; ++i)
            codes[i] = static_cast<Cat::code_type>(i % 4);
        // Two physical codes represent the same logical group.
        input.add_column("g", Cat{{"b", "a", "b", "c"}, std::move(codes)}, std::move(group_valid));
    } else {
        input.add_column("g", std::move(groups), std::move(group_valid));
    }
    if (GENERATE(false, true)) {
        input.add_column("k", std::move(keys), std::move(key_valid));
    } else {
        input.add_column("k", std::move(keys));
    }
    input.add_column("v", std::move(values), std::move(value_valid));
    runtime::ExecutionContext exec;
    exec.parallel_threads = workers;
    exec.parallel_min_rows = 256;
    const std::vector<ir::OrderKey> order{
        {.name = "k", .ascending = ascending, .nulls_first = nulls_first}};
    auto sorted = runtime::order_table(input, order, exec);
    REQUIRE(sorted.has_value());
    const auto reference = runtime::aggregate_table(
        *sorted, {{.name = "g"}},
        {{.func = ir::AggFunc::FirstNull, .column = {.name = "v"}, .alias = "lo"},
         {.func = ir::AggFunc::LastNull, .column = {.name = "v"}, .alias = "hi"}},
        &exec);
    REQUIRE(reference.has_value());
    std::string direction = ascending ? "asc" : "desc";
    if (nulls_first) {
        direction += "_nulls_first";
    }
    auto parsed = parser::parse("t[order k " + direction +
                                "][select { g, lo = first_null(v), hi = last_null(v) }, by g];");
    REQUIRE(parsed.has_value());
    auto lowered = parser::lower(*parsed);
    REQUIRE(lowered.has_value());
    const auto result = runtime::interpret(**lowered, registry, nullptr, nullptr, nullptr, exec);
    REQUIRE(result.has_value());
    const auto mismatch = runtime::compare_tables(*reference, *result);
    INFO((mismatch ? mismatch->message() : ""));
    CHECK_FALSE(mismatch.has_value());

    // Broadcast both endpoints to each original row, as required by over().
    // Compare buffers and validity against a stable sort followed by restore.
    const auto evaluate = [&](const std::string& program) {
        auto ast = parser::parse(program);
        REQUIRE(ast.has_value());
        auto plan = parser::lower(*ast);
        REQUIRE(plan.has_value());
        auto table = runtime::interpret(**plan, registry, nullptr, nullptr, nullptr, exec);
        REQUIRE(table.has_value());
        return std::move(*table);
    };
    const auto by_sort =
        evaluate("t[update orig = seq()][order {k " + direction +
                 ", orig asc}][update {lo = first_null(v), hi = last_null(v)}, by g]"
                 "[order orig asc][select {lo, hi}];");
    const auto flags = std::to_string((ascending ? 0 : 1) + (nulls_first ? 0 : 2));
    const auto by_scan = evaluate("t[update {lo = __ibex_grouped_endpoint(v, 0, k, " + flags +
                                  "), hi = __ibex_grouped_endpoint(v, 1, k, " + flags +
                                  ")}, by g][select {lo, hi}];");
    const auto broadcast_mismatch = runtime::compare_tables(by_sort, by_scan);
    INFO((broadcast_mismatch ? broadcast_mismatch->message() : ""));
    CHECK_FALSE(broadcast_mismatch.has_value());

    // Reuse the tie-heavy data for independent pairs of grouping keys. The
    // unmasked group values include distinct codes for the same label.
    std::string group_by = "g";
    std::string output_keys = "g";
    if (GENERATE(false, true)) {
        Column<std::int64_t> desks;
        for (std::size_t row = 0; row < rows; ++row)
            desks.push_back(static_cast<std::int64_t>(row % 3) << 34);
        input.add_column("desk", std::move(desks));
        input.add_column("symbol", *input.find("g"));
        group_by = "{desk, symbol}";
        output_keys = "desk, symbol";
    }
    const auto update = "t[update {lo = __ibex_grouped_endpoint(v, 0, k, " + flags +
                        "), hi = __ibex_grouped_endpoint(v, 1, k, " + flags + ")}, by " + group_by +
                        "]";
    const auto collect = "[select {" + output_keys +
                         ", a = first_null(lo), b = first_null(hi)}, by " + group_by + "];";
    const auto compact = evaluate(update + collect);
    registry["broadcast"] = evaluate(update + ";");
    const auto expanded = evaluate(std::string{"broadcast"} + collect);
    const auto compact_mismatch = runtime::compare_tables(expanded, compact);
    INFO((compact_mismatch ? compact_mismatch->message() : ""));
    CHECK_FALSE(compact_mismatch.has_value());
}

TEST_CASE("an endpoint can read a previous grouped assignment", "[aggregate][ordered_endpoints]") {
    runtime::TableRegistry registry;
    auto& input = registry["t"];
    input.add_column("g", Column<std::int64_t>{2, 1, 2, 1});
    input.add_column("k", Column<std::int64_t>{3, 4, 1, 2});
    input.add_column("x", Column<std::int64_t>{30, 40, 10, 20});
    auto parsed = parser::parse(
        "t[update {x = __ibex_grouped_endpoint(x, 0, k, 0), "
        "y = __ibex_grouped_endpoint(x, 1, k, 0)}, by g]"
        "[select {g, a = first_null(x), b = first_null(y)}, by g];");
    REQUIRE(parsed.has_value());
    auto plan = parser::lower(*parsed);
    REQUIRE(plan.has_value());
    const auto result = runtime::interpret(**plan, registry);
    REQUIRE(result.has_value());
    REQUIRE(result->rows() == 2);
    CHECK(ints(*result, "a")[0] == 10);
    CHECK(ints(*result, "b")[0] == 10);
    CHECK(ints(*result, "a")[1] == 20);
    CHECK(ints(*result, "b")[1] == 20);
}

TEST_CASE("null-preserving aggregates compose and broadcast nulls", "[aggregate][first_null]") {
    runtime::Table t;
    t.add_column("k", Column<std::int64_t>{1, 1, 1});
    t.add_column("x", Column<std::int64_t>{10, 20, 30});
    t.columns[1].validity = ibex::runtime::Nullness::fresh(runtime::ValidityBitmap(3, true));
    t.columns[1].validity->set(0, false);
    const auto source =
        GENERATE("t[select { a = first_null(x) + sum(x), z = last_null(x + 1) }];",
                 "t[update { a = first_null(x) + sum(x), z = last_null(x + 1) }, by k];");
    auto parsed = parser::parse(source);
    REQUIRE(parsed.has_value());
    auto lowered = parser::lower(*parsed);
    REQUIRE(lowered.has_value());
    runtime::TableRegistry registry;
    registry.emplace("t", std::move(t));
    auto result = runtime::interpret(**lowered, registry);
    INFO((result.has_value() ? "" : result.error()));
    REQUIRE(result.has_value());
    for (std::size_t row = 0; row < result->rows(); ++row) {
        CHECK(runtime::is_null(*result->find_entry("a"), row));
        CHECK(ints(*result, "z")[row] == 31);
    }
}

TEST_CASE("resample null-preserving edges keep bucket boundary nulls", "[aggregate][first_null]") {
    runtime::Table t;
    t.add_column("ts", Column<Timestamp>{Timestamp{0}, Timestamp{1}, Timestamp{10}, Timestamp{11}});
    t.add_column("x", Column<std::int64_t>{1, 2, 3, 4});
    t.columns[1].validity = ibex::runtime::Nullness::fresh(runtime::ValidityBitmap(4, true));
    t.columns[1].validity->set(0, false);
    t.columns[1].validity->set(3, false);
    t.set_properties(runtime::TableProperties::time_frame("ts"));
    auto parsed =
        parser::parse("t[resample 10ns, select { f = first_null(x), l = last_null(x) }];");
    REQUIRE(parsed.has_value());
    auto lowered = parser::lower(*parsed);
    REQUIRE(lowered.has_value());
    runtime::TableRegistry registry;
    registry.emplace("t", std::move(t));
    auto result = runtime::interpret(**lowered, registry);
    INFO((result.has_value() ? "" : result.error()));
    REQUIRE(result.has_value());
    REQUIRE(result->rows() == 2);
    CHECK(runtime::is_null(*result->find_entry("f"), 0));
    CHECK(ints(*result, "l")[0] == 2);
    CHECK(ints(*result, "f")[1] == 3);
    CHECK(runtime::is_null(*result->find_entry("l"), 1));
}

namespace {
/// The aggregate of `columns` cut into chunks of `chunk_rows`. Chunks of 8192
/// rows or more are folded in morsels, smaller ones a group at a time, so the
/// chunk size picks the path.
auto sorted_aggregate(const std::vector<runtime::ColumnEntry>& columns,
                      const std::vector<ir::ColumnRef>& keys, const std::vector<ir::AggSpec>& aggs,
                      std::size_t chunk_rows, std::size_t threads) -> runtime::Table {
    runtime::Table table;
    for (const auto& entry : columns) {
        if (entry.validity.has_value()) {
            table.add_column(entry.name, runtime::ColumnValue(*entry.column),
                             runtime::ValidityBitmap(*entry.validity));
        } else {
            table.add_column(entry.name, runtime::ColumnValue(*entry.column));
        }
    }
    std::vector<ir::OrderKey> order;
    for (const auto& key : keys) {
        order.push_back({.name = key.name});
    }
    std::vector<runtime::Chunk> chunks;
    for (std::size_t begin = 0; begin < table.rows(); begin += chunk_rows) {
        const std::size_t end = std::min(table.rows(), begin + chunk_rows);
        runtime::Chunk chunk;
        std::vector<std::size_t> rows(end - begin);
        std::iota(rows.begin(), rows.end(), begin);
        for (const auto& entry : table.columns) {
            chunk.add_column(entry.name, runtime::gather_column(*entry.column, rows.data(),
                                                                rows.size(), nullptr));
            if (entry.validity.has_value()) {
                runtime::ValidityBitmap bits(rows.size(), true);
                for (std::size_t r = 0; r < rows.size(); ++r) {
                    bits.set(r, (*entry.validity)[rows[r]]);
                }
                chunk.columns.back().validity = runtime::Nullness::fresh(std::move(bits));
            }
        }
        sorted(chunk, order);
        chunks.push_back(std::move(chunk));
    }
    runtime::ExecutionContext exec;
    exec.parallel_threads = threads;
    runtime::physical::AggregateParallelism par;
    par.accumulation.worker_cap = threads;
    par.phase_policy.accumulation_morsel_rows = 1000;
    auto out =
        runtime::MaterializeOperator(runtime::make_chunked_aggregate_operator(
                                         std::make_unique<AggregateChunks>(std::move(chunks)),
                                         &keys, &aggs, exec, par, std::nullopt))
            .run();
    REQUIRE(out.has_value());
    return std::move(*out);
}

void require_same_values(const runtime::Table& expected, const runtime::Table& actual) {
    REQUIRE(actual.rows() == expected.rows());
    REQUIRE(actual.columns.size() == expected.columns.size());
    for (const auto& want : expected.columns) {
        INFO("column " << want.name);
        const auto* got = actual.find_entry(want.name);
        REQUIRE(got != nullptr);
        REQUIRE(got->column->index() == want.column->index());
        std::size_t differing = 0;
        for (std::size_t r = 0; r < expected.rows(); ++r) {
            const bool null = runtime::is_null(want, r);
            if (null != runtime::is_null(*got, r)) {
                ++differing;
            } else if (!null) {
                const auto a = runtime::scalar_from_column(*want.column, r);
                const auto b = runtime::scalar_from_column(*got->column, r);
                const auto* x = std::get_if<double>(&a);
                const auto* y = std::get_if<double>(&b);
                const bool same = x != nullptr && y != nullptr
                                      ? std::abs(*x - *y) <= 1e-9 * (1.0 + std::abs(*x))
                                      : a == b;
                differing += same ? 0 : 1;
            }
        }
        REQUIRE(differing == 0);
    }
}
}  // namespace

TEST_CASE("sorted aggregate over large chunks matches the group-at-a-time path",
          "[aggregate][sorted]") {
    constexpr std::size_t kRows = 40'000;
    // Rows per group: unique keys, runs shorter than a morsel (1000 rows), runs
    // that end exactly on its edge, runs over several morsels, one group, and
    // a mix whose lengths grow so the edges fall everywhere.
    const std::size_t run = GENERATE(as<std::size_t>{}, 1, 7, 1000, 3700, 100'000, 0);
    const std::size_t threads = GENERATE(as<std::size_t>{}, 1, 4);
    const std::size_t chunk_rows = GENERATE(as<std::size_t>{}, 8192, 15'001, 40'000);
    CAPTURE(run, threads, chunk_rows);

    Column<std::int64_t> k;
    Column<std::string> name;
    Column<Categorical> cat;
    Column<Date> day;
    ibex::detail::NoInitVector<std::int32_t> narrow;
    Column<std::int64_t> part;
    Column<std::int64_t> i;
    Column<double> d;
    runtime::ValidityBitmap i_valid;
    std::int64_t group = 0;
    std::size_t in_group = 0;
    std::size_t length = run == 0 ? 1 : run;
    for (std::size_t r = 0; r < kRows; ++r) {
        if (in_group == length) {
            in_group = 0;
            ++group;
            length = run == 0 ? length + 13 : run;
        }
        ++in_group;
        k.push_back(group);
        name.push_back("group-" + std::to_string(1'000'000 + group));
        cat.push_back("c" + std::to_string(group % 97));
        day.push_back(Date{static_cast<std::int32_t>(group)});
        narrow.push_back(static_cast<std::int32_t>(group));
        part.push_back(static_cast<std::int64_t>(in_group / 50));
        i.push_back(static_cast<std::int64_t>((r * 7919) % 1009));
        d.push_back(static_cast<double>((r * 104'729) % 2003) / 4.0);
        // Every third group is all null; the others have gaps.
        i_valid.push_back(group % 3 != 1 && r % 5 != 0);
    }
    const std::vector<runtime::ColumnEntry> columns = [&] {
        runtime::Table t;
        t.add_column("k", std::move(k));
        t.add_column("name", std::move(name));
        t.add_column("cat", std::move(cat));
        t.add_column("day", std::move(day));
        t.add_column("narrow", Column<std::int64_t>::from_compact_int32(std::move(narrow)));
        t.add_column("part", std::move(part));
        t.add_column("i", std::move(i), std::move(i_valid));
        t.add_column("d", std::move(d));
        return t.columns;
    }();

    std::vector<ir::AggSpec> aggs{
        {.func = ir::AggFunc::Count, .column = {}, .alias = "n"},
    };
    const std::vector<std::pair<ir::AggFunc, std::string>> funcs{
        {ir::AggFunc::Sum, "sum"},   {ir::AggFunc::Mean, "mean"},  {ir::AggFunc::Min, "min"},
        {ir::AggFunc::Max, "max"},   {ir::AggFunc::Stddev, "std"}, {ir::AggFunc::First, "first"},
        {ir::AggFunc::Last, "last"},
    };
    for (const auto& [func, alias] : funcs) {
        for (const char* column : {"i", "d"}) {
            aggs.push_back(
                {.func = func, .column = {.name = column}, .alias = alias + "_" + column});
        }
    }
    SECTION("aggregates that merge") {}
    SECTION("higher moments, which do not") {
        aggs.push_back({.func = ir::AggFunc::Skew, .column = {.name = "d"}, .alias = "skew"});
        aggs.push_back({.func = ir::AggFunc::Kurtosis, .column = {.name = "i"}, .alias = "kurt"});
    }
    for (const auto& keys :
         std::vector<std::vector<ir::ColumnRef>>{{{.name = "k"}},
                                                 {{.name = "name"}},
                                                 {{.name = "cat"}},
                                                 {{.name = "day"}},
                                                 {{.name = "narrow"}},
                                                 {{.name = "k"}, {.name = "part"}}}) {
        const auto expected = sorted_aggregate(columns, keys, aggs, 501, 1);
        const auto actual = sorted_aggregate(columns, keys, aggs, chunk_rows, threads);
        require_same_values(expected, actual);
        REQUIRE(actual.ordering().has_value());
        REQUIRE(actual.ordering()->size() == keys.size());
    }
}

TEST_CASE("sorted aggregate keeps null keys met inside a large chunk", "[aggregate][sorted]") {
    // The first chunk's key has no nulls, which is what admits the sorted path;
    // the second, large one ends in a null group.
    runtime::Chunk first;
    first.add_column("k", Column<std::int64_t>{0});
    first.add_column("v", Column<std::int64_t>{1});
    sorted(first);
    Column<std::int64_t> k;
    Column<std::int64_t> v;
    runtime::ValidityBitmap valid;
    for (std::int64_t r = 0; r < 9000; ++r) {
        k.push_back(r < 8000 ? r / 2 : 0);
        v.push_back(1);
        valid.push_back(r < 8000);
    }
    runtime::Chunk later;
    later.add_column("k", std::move(k));
    later.columns[0].validity = runtime::Nullness::fresh(std::move(valid));
    later.add_column("v", std::move(v));
    sorted(later);
    runtime::Chunk tail;
    tail.add_column("k", Column<std::int64_t>{7});
    tail.add_column("v", Column<std::int64_t>{5});
    sorted(tail);
    auto out =
        aggregate_chunks({first, later, tail}, {{.name = "k"}},
                         {{.func = ir::AggFunc::Sum, .column = {.name = "v"}, .alias = "s"}});
    REQUIRE(out.has_value());
    REQUIRE(out->rows() == 4002);
    REQUIRE(ints(*out, "s")[0] == 3);
    REQUIRE(ints(*out, "s")[3999] == 2);
    REQUIRE_FALSE(runtime::is_null(*out->find_entry("k"), 3999));
    REQUIRE(runtime::is_null(*out->find_entry("k"), 4000));
    REQUIRE(ints(*out, "s")[4000] == 1000);
    REQUIRE(ints(*out, "k")[4001] == 7);
    REQUIRE(ints(*out, "s")[4001] == 5);
}
