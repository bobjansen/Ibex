// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include <ibex/runtime/poison.hpp>

#include <cstddef>
#include <deque>
#include <limits>
#include <mutex>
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

}  // namespace ibex::runtime
