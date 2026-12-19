// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

// Unit tests for the forward poison pass (`ir::mark_poison_carrying`): what
// it collects where, read off the marked plan.

#include <ibex/ir/node.hpp>
#include <ibex/ir/poison_carrying.hpp>
#include <ibex/parser/lower.hpp>
#include <ibex/parser/parser.hpp>

#include <catch2/catch_message.hpp>
#include <catch2/catch_test_macros.hpp>

#include <string>
#include <utility>
#include <vector>

using namespace ibex;

namespace {

/// `source` lowered and marked, with `t`'s column `x` poisoned.
auto marked(const std::string& source) -> ir::NodePtr {
    auto parsed = parser::parse(source);
    REQUIRE(parsed.has_value());
    auto plan = parser::lower(*parsed);
    REQUIRE(plan.has_value());
    const ir::SourcePoison sources{{"t", {"x"}}};
    ir::mark_poison_carrying(**plan, &sources);
    return std::move(*plan);
}

// NOLINTNEXTLINE(misc-no-recursion)
auto find(const ir::Node& node, ir::NodeKind kind) -> const ir::Node* {
    if (node.kind() == kind) {
        return &node;
    }
    for (const auto& child : node.children()) {
        if (child == nullptr) {
            continue;
        }
        if (const auto* found = find(*child, kind)) {
            return found;
        }
    }
    return nullptr;
}

/// The collector right below `melt`, or nullptr.
auto collector_under_melt(const ir::Node& root) -> const ir::CollectPoisonNode* {
    const auto* melt = find(root, ir::NodeKind::Melt);
    REQUIRE(melt != nullptr);
    REQUIRE(melt->children().size() == 1);
    const auto& below = *melt->children().front();
    return below.kind() == ir::NodeKind::CollectPoison
               ? &ir::node_cast<ir::CollectPoisonNode>(below)
               : nullptr;
}

}  // namespace

TEST_CASE("a guarded merge whose source's columns are unknown may poison every column",
          "[poison][analysis]") {
    // The guard reads `x`, which may hold poison: the rows it leaves
    // undecided poison each column the merge assigns. Which those are, the
    // plan does not say (`u` is a source), so `melt`, which has no rule of
    // its own, collects every column, not only the ones it can name.
    const auto plan = marked("t[where x > 1 update = u][melt x];");
    const auto* collect = collector_under_melt(*plan);
    REQUIRE(collect != nullptr);
    CHECK(collect->every_column());
    CHECK_FALSE(collect->all());
}

TEST_CASE("a guarded merge whose source's columns are known names them", "[poison][analysis]") {
    const auto plan = marked("t[where x > 1 update = Table { w = [1, 2, 3] }][melt x];");
    const auto* collect = collector_under_melt(*plan);
    REQUIRE(collect != nullptr);
    CHECK_FALSE(collect->every_column());
    const std::vector<std::string> names(collect->columns().begin(), collect->columns().end());
    CHECK(names == std::vector<std::string>{"w", "x"});
}

TEST_CASE("a projection resolves the columns it cannot name into the ones it keeps",
          "[poison][analysis]") {
    // After `select { x, w }` only `x` and `w` can hold poison: `melt` names
    // them and collects no other.
    const auto plan = marked("t[where x > 1 update = u][select { x, w }][melt x];");
    const auto* collect = collector_under_melt(*plan);
    REQUIRE(collect != nullptr);
    CHECK_FALSE(collect->every_column());
    const std::vector<std::string> names(collect->columns().begin(), collect->columns().end());
    CHECK(names == std::vector<std::string>{"w", "x"});
}

TEST_CASE("a guard that cannot be poisoned makes a merge pass on only its source's poison",
          "[poison][analysis]") {
    const auto plan = marked("t[where y > 1 update = u][melt x];");
    const auto* collect = collector_under_melt(*plan);
    REQUIRE(collect != nullptr);
    CHECK_FALSE(collect->every_column());
    const std::vector<std::string> names(collect->columns().begin(), collect->columns().end());
    CHECK(names == std::vector<std::string>{"x"});
}

TEST_CASE("a guarded tuple-only update collects what its guard reads without carrying",
          "[poison][analysis]") {
    // `rank` has no carrying rule: the poisoned `x` it reads is collected
    // below the update, whether or not the update has an ordinary field to
    // decide its guard through.
    for (const char* source :
         {"t[where rank(x) > 1 update = u];", "t[where rank(x) > 1 update { (a, b) = u }];",
          "t[where rank(x) > 1 update { a = y }];"}) {
        INFO(source);
        const auto plan = marked(source);
        const auto* update = find(*plan, ir::NodeKind::Update);
        REQUIRE(update != nullptr);
        REQUIRE(update->children().size() == 1);
        const auto& below = *update->children().front();
        REQUIRE(below.kind() == ir::NodeKind::CollectPoison);
        const auto& collect = ir::node_cast<ir::CollectPoisonNode>(below);
        CHECK(collect.columns() == std::vector<std::string>{"x"});
    }
}

TEST_CASE("a tuple field does not change how a sibling field is placed", "[poison][analysis]") {
    // `sum(x)` over the poisoned `x` is a stage whose poison carries by
    // group, with or without a tuple field beside it: nothing is collected
    // below the update, and the field carries.
    for (const char* source : {"t[where y > 1 update { s = sum(x) }, by g];",
                               "t[where y > 1 update { s = sum(x), (a, b) = u }, by g];"}) {
        INFO(source);
        const auto plan = marked(source);
        const auto* node = find(*plan, ir::NodeKind::Update);
        REQUIRE(node != nullptr);
        const auto& update = ir::node_cast<ir::UpdateNode>(*node);
        CHECK(update.children().front()->kind() != ir::NodeKind::CollectPoison);
        REQUIRE(update.fields().size() == 1);
        CHECK(update.fields().front().carry_poison);
    }
}
