// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

// A plugin whose function fans out over the process pool, as the Parquet
// reader does. test_plugin_worker_pool.cpp calls it from the pool's workers.

#include <ibex/core/scalar_value.hpp>
#include <ibex/runtime/extern_registry.hpp>
#include <ibex/runtime/worker_pool.hpp>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <string>

extern "C" IBEX_PLUGIN_EXPORT void ibex_register(ibex::runtime::ExternRegistry* registry) {
    using ibex::runtime::ExternValue;
    using ibex::runtime::ScalarValue;
    registry->register_scalar(
        "test::nested_batch", ibex::ScalarKind::Int,
        [](const ibex::runtime::ExternArgs&) -> std::expected<ExternValue, std::string> {
            std::atomic<std::int64_t> ran{0};
            auto batch =
                ibex::runtime::process_worker_pool().submit(2, [&ran](std::size_t) { ++ran; });
            batch.wait();
            return ExternValue{ScalarValue{ran.load()}};
        });
    registry->register_scalar(
        "test::on_worker", ibex::ScalarKind::Bool,
        [](const ibex::runtime::ExternArgs&) -> std::expected<ExternValue, std::string> {
            return ExternValue{ScalarValue{ibex::runtime::on_worker_pool_thread()}};
        });
}
