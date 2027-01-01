// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include <ibex/runtime/compression.hpp>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <libdeflate.h>
#include <memory>
#include <new>
#include <optional>
#include <stdexcept>
#include <string_view>
#include <vector>

namespace ibex::runtime {

namespace {

/// The size that a gzip file ends with: that of the contents of its last part, below 4 GB.
auto stored_size(std::string_view data) -> std::size_t {
    std::size_t size = 0;
    for (const char byte : data.substr(data.size() - 4)) {
        size = (size >> 8U) | (std::size_t{static_cast<std::uint8_t>(byte)} << 24U);
    }
    return size;
}

}  // namespace

auto compression_of(std::string_view data) -> std::optional<std::string_view> {
    using namespace std::string_view_literals;
    if (data.starts_with("\x1f\x8b"sv)) {
        return "gzip";
    }
    if (data.starts_with("\x28\xb5\x2f\xfd"sv)) {
        return "zstd";
    }
    if (data.starts_with("\xfd\x37zXZ\0"sv)) {
        return "xz";
    }
    if (data.starts_with("PK\x03\x04"sv)) {
        return "zip";
    }
    if (data.starts_with("BZh"sv) && data.substr(4).starts_with("1AY&SY"sv)) {
        return "bzip2";
    }
    return std::nullopt;
}

auto gunzip(std::string_view data) -> std::vector<char> {
    const std::unique_ptr<libdeflate_decompressor, decltype(&libdeflate_free_decompressor)> decoder(
        libdeflate_alloc_decompressor(), &libdeflate_free_decompressor);
    if (decoder == nullptr) {
        throw std::bad_alloc();
    }
    constexpr std::size_t kSmallest = 18;  // a header, an empty block and a trailer
    if (data.size() < kSmallest) {
        throw std::runtime_error("it is damaged or not complete");
    }
    // The stored size is right for a file of one part. Damage can make it any
    // number, so it only counts up to a usual compression.
    std::vector<char> out(std::clamp(stored_size(data), data.size(), data.size() * 64));
    std::size_t size = 0;
    while (true) {
        std::size_t taken = 0;
        std::size_t made = 0;
        const libdeflate_result result =
            libdeflate_gzip_decompress_ex(decoder.get(), data.data(), data.size(),
                                          out.data() + size, out.size() - size, &taken, &made);
        if (result == LIBDEFLATE_INSUFFICIENT_SPACE) {
            out.resize(out.size() * 2);
            continue;
        }
        if (result != LIBDEFLATE_SUCCESS) {
            throw std::runtime_error("it is damaged or not complete");
        }
        size += made;
        data.remove_prefix(taken);
        // Tapes and some tools fill a file up with zeros.
        if (data.find_first_not_of('\0') == std::string_view::npos) {
            break;
        }
        if (compression_of(data) != "gzip") {
            throw std::runtime_error("there is other data after its end");
        }
    }
    out.resize(size);
    return out;
}

}  // namespace ibex::runtime
