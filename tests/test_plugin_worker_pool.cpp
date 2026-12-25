// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

// A plugin has its own copy of the runtime, so it has to be told about the
// host's worker pool and which threads belong to it.

#include <ibex/core/time_zone.hpp>
#include <ibex/runtime/extern_registry.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/worker_pool.hpp>

#include <catch2/catch_message.hpp>
#include <catch2/catch_test_macros.hpp>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <dlfcn.h>
#include <latch>

using namespace ibex;

namespace {

// Never closed: the registered functions live in it.
void load_plugin(runtime::ExternRegistry& registry) {
    void* const handle = dlopen(IBEX_NESTED_BATCH_PLUGIN, RTLD_NOW | RTLD_LOCAL);
    INFO((handle == nullptr ? dlerror() : "loaded"));
    REQUIRE(handle != nullptr);
    using Register = void (*)(runtime::ExternRegistry*);
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast)
    const auto entry = reinterpret_cast<Register>(dlsym(handle, "ibex_register"));
    REQUIRE(entry != nullptr);
    entry(&registry);
}

template <typename T>
auto call(const runtime::ExternFunction& function) -> T {
    const auto value = function.func(runtime::ExternArgs{});
    return std::get<T>(std::get<runtime::ScalarValue>(value.value()));
}

}  // namespace

TEST_CASE("a plugin recognises the host's pool workers", "[worker_pool][plugin]") {
    runtime::ExternRegistry registry;
    load_plugin(registry);
    const auto* const on_worker = registry.find("test::on_worker");
    REQUIRE(on_worker != nullptr);
    CHECK_FALSE(call<bool>(*on_worker));
    std::atomic<bool> on_pool{false};
    runtime::process_worker_pool()
        .submit(1, [&](std::size_t) { on_pool = call<bool>(*on_worker); })
        .wait();
    CHECK(on_pool);
}

// Hangs when it fails: with every worker waiting inside the plugin, only the
// waiters themselves can run what they wait for.
TEST_CASE("a plugin can fan out from every pool worker at once", "[worker_pool][plugin]") {
    runtime::ExternRegistry registry;
    load_plugin(registry);
    const auto* const nested = registry.find("test::nested_batch");
    REQUIRE(nested != nullptr);
    auto& pool = runtime::process_worker_pool();
    const std::size_t workers = pool.size();
    const auto expected = static_cast<std::int64_t>(std::min<std::size_t>(workers, 2) * workers);
    std::latch all_busy(static_cast<std::ptrdiff_t>(workers));
    std::atomic<std::int64_t> ran{0};
    pool.submit(workers,
                [&](std::size_t) {
                    all_busy.arrive_and_wait();
                    ran += call<std::int64_t>(*nested);
                })
        .wait();
    CHECK(ran == expected);
}

TEST_CASE("a time zone a plugin names is the same zone in the host", "[timezone][plugin]") {
    // One the plugin does not know about, so that the two tables would differ.
    const auto ours = intern_zone("Test/Host");
    runtime::ExternRegistry registry;
    load_plugin(registry);
    const auto* const zone_id = registry.find("test::zone_id");
    REQUIRE(zone_id != nullptr);
    const auto id = static_cast<ZoneId>(call<std::int64_t>(*zone_id));
    CHECK(id != ours);
    CHECK(zone_name(id) == "Test/Plugin");
    CHECK(zone_name(ours) == "Test/Host");
}
