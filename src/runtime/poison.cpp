// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include <ibex/ir/poison_carrying.hpp>
#include <ibex/runtime/poison.hpp>

#include <cstddef>
#include <cstdio>
#include <cstdlib>
#include <deque>
#include <limits>
#include <mutex>
#include <source_location>
#include <stdexcept>
#include <string>
#include <string_view>

namespace ibex::runtime {

namespace {

struct SiteTable {
    std::mutex mutex;
    // A deque, so a reference handed out by `panic_site` stays valid while
    // later sites are added.
    std::deque<PanicSite> sites;
};

auto site_table() -> SiteTable& {
    static SiteTable table;
    return table;
}

}  // namespace

auto intern_panic_site(std::string_view message) -> PanicSiteId {
    auto& table = site_table();
    const std::scoped_lock lock(table.mutex);
    for (std::size_t i = 0; i < table.sites.size(); ++i) {
        if (table.sites[i].message == message) {
            return static_cast<PanicSiteId>(i);
        }
    }
    if (table.sites.size() > std::numeric_limits<PanicSiteId>::max()) {
        throw std::length_error("too many distinct panic messages in one process");
    }
    table.sites.push_back(PanicSite{.message = std::string(message)});
    return static_cast<PanicSiteId>(table.sites.size() - 1);
}

auto panic_site(PanicSiteId id) -> const PanicSite& {
    auto& table = site_table();
    const std::scoped_lock lock(table.mutex);
    return table.sites.at(id);
}

auto operator_panic(PanicSiteId site, std::source_location caller) -> std::string {
    auto error = panic_error(panic_site(site).message);
    static const char* const strict =
        std::getenv("IBEX_POISON_STRICT");  // NOLINT(concurrency-mt-unsafe)
    if (strict != nullptr) {
        (void)std::fprintf(stderr, "IBEX_POISON_STRICT: %s:%u raised \"%s\" outside a collector\n",
                           caller.file_name(), static_cast<unsigned>(caller.line()), error.c_str());
        if (std::string_view(strict) != "log") {
            std::abort();
        }
    }
    return error;
}

auto poison_optimizations() -> bool {
    return ir::poison_optimizations();
}

}  // namespace ibex::runtime
