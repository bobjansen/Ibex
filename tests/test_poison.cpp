// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

// The poison side table (SPEC.md 7.1, "Poison values"): the
// row-space operations that carry it through operators, and Nullness.

#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/poison.hpp>

#include <catch2/catch_test_macros.hpp>

#include <array>
#include <cstddef>
#include <cstdint>
#include <span>
#include <stdexcept>
#include <vector>

using ibex::runtime::Nullness;
using ibex::runtime::PanicSiteId;
using ibex::runtime::PoisonPtr;
using ibex::runtime::PoisonSet;
using ibex::runtime::ValidityBitmap;
namespace poison = ibex::runtime::poison;

namespace {

auto set_of(std::vector<std::uint64_t> rows, std::vector<PanicSiteId> sites) -> PoisonPtr {
    return poison::make(PoisonSet{.rows = std::move(rows), .sites = std::move(sites)});
}

auto rows_of(const PoisonPtr& p) -> std::vector<std::uint64_t> {
    return p == nullptr ? std::vector<std::uint64_t>{} : p->rows;
}

auto sites_of(const PoisonPtr& p) -> std::vector<PanicSiteId> {
    return p == nullptr ? std::vector<PanicSiteId>{} : p->sites;
}

}  // namespace

TEST_CASE("poison: an empty set is spelled nullptr", "[poison]") {
    CHECK(poison::make(PoisonSet{}) == nullptr);
    CHECK(poison::all_rows(0, 1) == nullptr);
    const auto all = poison::all_rows(3, 7);
    REQUIRE(all != nullptr);
    CHECK(all->well_formed());
    CHECK(rows_of(all) == std::vector<std::uint64_t>{0, 1, 2});
    CHECK(sites_of(all) == std::vector<PanicSiteId>{7, 7, 7});
    CHECK(all->site_of(1) == PanicSiteId{7});
    CHECK_FALSE(all->site_of(3).has_value());
}

TEST_CASE("poison: well_formed rejects unsorted, duplicate and ragged sets", "[poison]") {
    CHECK(PoisonSet{.rows = {1, 4}, .sites = {0, 0}}.well_formed());
    CHECK_FALSE(PoisonSet{.rows = {4, 1}, .sites = {0, 0}}.well_formed());
    CHECK_FALSE(PoisonSet{.rows = {1, 1}, .sites = {0, 0}}.well_formed());
    CHECK_FALSE(PoisonSet{.rows = {1}, .sites = {0, 0}}.well_formed());
}

TEST_CASE("poison: slice renumbers from the start of the range", "[poison]") {
    const auto p = set_of({1, 4, 5, 9}, {0, 1, 2, 3});
    const auto s = poison::slice(p, 4, 9);
    CHECK(rows_of(s) == std::vector<std::uint64_t>{0, 1});
    CHECK(sites_of(s) == std::vector<PanicSiteId>{1, 2});
    CHECK(poison::slice(p, 6, 9) == nullptr);
    CHECK(poison::slice(nullptr, 0, 10) == nullptr);
}

TEST_CASE("poison: gather follows the index, fan-out included", "[poison]") {
    const auto p = set_of({1, 3}, {5, 6});
    const std::array<std::uint32_t, 5> idx{3, 0, 1, 1, 2};
    const auto g = poison::gather(p, std::span<const std::uint32_t>(idx));
    REQUIRE(g != nullptr);
    CHECK(g->well_formed());
    CHECK(rows_of(g) == std::vector<std::uint64_t>{0, 2, 3});
    CHECK(sites_of(g) == std::vector<PanicSiteId>{6, 5, 5});
    const std::array<std::uint32_t, 2> none{0, 2};
    CHECK(poison::gather(p, std::span<const std::uint32_t>(none)) == nullptr);
}

TEST_CASE("poison: concat offsets each later chunk", "[poison]") {
    CHECK(poison::concat({}) == nullptr);
    const std::array<poison::Part, 2> none{poison::Part{.offset = 0, .set = nullptr},
                                           poison::Part{.offset = 4, .set = nullptr}};
    CHECK(poison::concat(none) == nullptr);
    const std::array<poison::Part, 4> parts{
        poison::Part{.offset = 0, .set = nullptr},
        poison::Part{.offset = 0, .set = set_of({2}, {1})},
        poison::Part{.offset = 4, .set = nullptr},
        poison::Part{.offset = 7, .set = set_of({0, 3}, {2, 3})}};
    const auto out = poison::concat(parts);
    REQUIRE(out != nullptr);
    CHECK(out->well_formed());
    CHECK(rows_of(out) == std::vector<std::uint64_t>{2, 7, 10});
    CHECK(sites_of(out) == std::vector<PanicSiteId>{1, 2, 3});
}

TEST_CASE("poison: concat leaves its parts untouched", "[poison]") {
    const PoisonPtr first = set_of({1}, {7});
    const std::array<poison::Part, 2> parts{poison::Part{.offset = 0, .set = first},
                                            poison::Part{.offset = 3, .set = first}};
    const auto out = poison::concat(parts);
    CHECK(rows_of(out) == std::vector<std::uint64_t>{1, 4});
    CHECK(rows_of(first) == std::vector<std::uint64_t>{1});
    // One poisoned part at offset 0 is that part, shared.
    const std::array<poison::Part, 2> alone{poison::Part{.offset = 0, .set = first},
                                            poison::Part{.offset = 5, .set = nullptr}};
    CHECK(poison::concat(alone) == first);
}

TEST_CASE("poison: a row past 2^32 keeps its number", "[poison]") {
    const std::size_t offset = std::size_t{1} << 32;
    const std::array<poison::Part, 2> parts{
        poison::Part{.offset = 0, .set = set_of({1}, {7})},
        poison::Part{.offset = offset, .set = set_of({5}, {8})}};
    const auto out = poison::concat(parts);
    CHECK(rows_of(out) == std::vector<std::uint64_t>{1, offset + 5});
    CHECK(out->well_formed());
    const auto tail = poison::slice(out, offset, offset + 6);
    REQUIRE(tail != nullptr);
    CHECK(rows_of(tail) == std::vector<std::uint64_t>{5});
}

TEST_CASE("poison: merge is a union and the leftmost input names the site", "[poison]") {
    const auto left = set_of({1, 3}, {1, 1});
    const auto right = set_of({0, 3, 4}, {2, 2, 2});
    const std::array<PoisonPtr, 3> inputs{left, nullptr, right};
    const auto m = poison::merge(inputs);
    REQUIRE(m != nullptr);
    CHECK(m->well_formed());
    CHECK(rows_of(m) == std::vector<std::uint64_t>{0, 1, 3, 4});
    CHECK(sites_of(m) == std::vector<PanicSiteId>{2, 1, 1, 2});

    const std::array<PoisonPtr, 2> flipped{right, left};
    CHECK(sites_of(poison::merge(flipped)) == std::vector<PanicSiteId>{2, 1, 2, 2});

    const std::array<PoisonPtr, 2> one{nullptr, left};
    CHECK(poison::merge(one) == left);  // shared, not copied
    const std::array<PoisonPtr, 2> none{nullptr, nullptr};
    CHECK(poison::merge(none) == nullptr);
}

TEST_CASE("poison: keep_if filters rows and shares an unchanged set", "[poison]") {
    const auto p = set_of({0, 2, 5}, {1, 2, 3});
    const auto even = poison::keep_if(p, [](std::size_t r) { return r % 2 == 0; });
    CHECK(rows_of(even) == std::vector<std::uint64_t>{0, 2});
    CHECK(poison::keep_if(p, [](std::size_t) { return true; }) == p);
    CHECK(poison::keep_if(p, [](std::size_t) { return false; }) == nullptr);
}

TEST_CASE("poison: panic sites are interned by message", "[poison]") {
    const auto a = ibex::runtime::intern_panic_site("poison test: a");
    const auto b = ibex::runtime::intern_panic_site("poison test: b");
    CHECK(a != b);
    CHECK(ibex::runtime::intern_panic_site("poison test: a") == a);
    CHECK(ibex::runtime::panic_site(b).message == "poison test: b");
    CHECK(ibex::runtime::panic_error("x") == "panic: x");
}

TEST_CASE("poison: Nullness keeps poison and refuses to drop it", "[poison]") {
    const Nullness clean = Nullness::fresh(ValidityBitmap{true, false});
    CHECK_FALSE(clean.poisoned());
    CHECK_NOTHROW(clean.expect_unpoisoned());
    CHECK(Nullness::rebuilt_from(clean, ValidityBitmap{false}).has_value());

    Nullness poisoned(ValidityBitmap{true, false}, set_of({1}, {0}));
    CHECK(poisoned.poisoned());
    CHECK_THROWS_AS(poisoned.expect_unpoisoned(), std::logic_error);
    CHECK_THROWS_AS(Nullness::rebuilt_from(poisoned, ValidityBitmap{false}), std::logic_error);

    const Nullness copy = poisoned;  // NOLINT(performance-unnecessary-copy-initialization)
    CHECK(copy.poison == poisoned.poison);
    poisoned.reset();
    CHECK_FALSE(poisoned.has_value());
    CHECK_FALSE(poisoned.poisoned());
}

TEST_CASE("poison: select_words renumbers the kept rows densely", "[poison]") {
    // Words relative to row 100: word 0 keeps rows 100, 102; word 1 keeps 164..166.
    const std::array<std::uint64_t, 2> words{0b101U, 0b111U};
    const auto p = set_of({50, 100, 101, 102, 165, 300}, {1, 2, 3, 4, 5, 6});
    const auto kept = poison::select_words(p, words.data(), words.size(), 100, 10);
    CHECK(rows_of(kept) == std::vector<std::uint64_t>{10, 11, 13});
    CHECK(sites_of(kept) == std::vector<PanicSiteId>{2, 4, 5});

    PoisonPtr acc;
    poison::add(acc, set_of({4}, {9}));
    poison::add(acc, kept);
    poison::add(acc, nullptr);
    CHECK(rows_of(acc) == std::vector<std::uint64_t>{4, 10, 11, 13});
}
