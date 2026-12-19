// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include <ibex/core/decimal.hpp>
#include <ibex/core/scalar_value.hpp>
#include <ibex/core/time.hpp>
#include <ibex/format.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/table_format.hpp>

#include <algorithm>
#include <array>
#include <charconv>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <ostream>
#include <sstream>
#include <string>
#include <string_view>
#include <system_error>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

namespace ibex::runtime {

namespace {

auto normalize_float_text(std::string text) -> std::string {
    const auto trim_mantissa = [](std::string& mantissa) {
        const auto dot = mantissa.find('.');
        if (dot != std::string::npos) {
            while (!mantissa.empty() && mantissa.back() == '0') {
                mantissa.pop_back();
            }
            if (!mantissa.empty() && mantissa.back() == '.') {
                mantissa.pop_back();
            }
        }
        if (mantissa == "-0") {
            mantissa = "0";
        }
    };

    const auto exp_pos = text.find_first_of("eE");
    if (exp_pos == std::string::npos) {
        trim_mantissa(text);
        return text;
    }

    std::string mantissa = text.substr(0, exp_pos);
    trim_mantissa(mantissa);

    std::string exponent = text.substr(exp_pos + 1);
    char sign = '\0';
    std::size_t idx = 0;
    if (!exponent.empty() && (exponent[0] == '+' || exponent[0] == '-')) {
        sign = exponent[0];
        idx = 1;
    }
    while (idx < exponent.size() && exponent[idx] == '0') {
        ++idx;
    }
    const std::string digits = idx < exponent.size() ? exponent.substr(idx) : "0";

    std::string out = std::move(mantissa);
    out.push_back('e');
    if (sign == '-') {
        out.push_back('-');
    }
    out.append(digits);
    return out;
}

}  // namespace

auto format_date(Date date) -> std::string {
    using namespace std::chrono;
    const sys_days day = sys_days{days{date.days}};
    const year_month_day ymd{day};
    return ibex::formatting::format("{:04}-{:02}-{:02}", static_cast<int>(ymd.year()),
                                    static_cast<unsigned>(ymd.month()),
                                    static_cast<unsigned>(ymd.day()));
}

auto format_timestamp(Timestamp ts) -> std::string {
    using namespace std::chrono;
    const sys_time<nanoseconds> tp{nanoseconds{ts.nanos}};
    const auto day = floor<days>(tp);
    const year_month_day ymd{day};
    const auto tod = tp - day;
    const hh_mm_ss<nanoseconds> hms{tod};
    return ibex::formatting::format(
        "{:04}-{:02}-{:02} {:02}:{:02}:{:02}.{:09}", static_cast<int>(ymd.year()),
        static_cast<unsigned>(ymd.month()), static_cast<unsigned>(ymd.day()), hms.hours().count(),
        hms.minutes().count(), hms.seconds().count(), hms.subseconds().count());
}

auto format_float_mixed(double value) -> std::string {
    if (std::isnan(value)) {
        return "nan";
    }
    if (std::isinf(value)) {
        return value > 0 ? "inf" : "-inf";
    }
    std::array<char, 128> buffer{};
    auto [ptr, ec] = std::to_chars(buffer.data(), buffer.data() + buffer.size(), value,
                                   std::chars_format::general, 7);
    if (ec == std::errc{}) {
        return normalize_float_text(std::string(buffer.data(), ptr));
    }
    return normalize_float_text(ibex::formatting::format("{:.7g}", value));
}

auto quote_and_escape(std::string_view text) -> std::string {
    std::string out;
    out.reserve(text.size() + 2);
    out.push_back('"');
    for (const char ch : text) {
        switch (ch) {
            case '\\':
                out.append("\\\\");
                break;
            case '"':
                out.append("\\\"");
                break;
            case '\n':
                out.append("\\n");
                break;
            case '\t':
                out.append("\\t");
                break;
            case '\r':
                out.append("\\r");
                break;
            default:
                out.push_back(ch);
                break;
        }
    }
    out.push_back('"');
    return out;
}

auto format_cell(const ColumnEntry& entry, std::size_t row) -> std::string {
    if (is_null(entry, row)) {
        return "null";
    }
    const auto& column = *entry.column;
    return std::visit(
        [row](const auto& col) -> std::string {
            using T = std::decay_t<decltype(col)>::value_type;
            if constexpr (std::is_same_v<T, Date>) {
                return format_date(col[row]);
            } else if constexpr (std::is_same_v<T, Timestamp>) {
                return format_timestamp(col[row]);
            } else if constexpr (std::is_same_v<T, std::string_view>) {
                return quote_and_escape(col[row]);
            } else if constexpr (std::is_same_v<T, double>) {
                return format_float_mixed(col[row]);
            } else if constexpr (std::is_same_v<T, Decimal>) {
                return decimal::to_string(col[row].units, decimal_type_of(col).scale);
            } else {
                return ibex::formatting::format("{}", col[row]);
            }
        },
        column);
}

namespace {

void render_table(const Table& table, std::ostream& out, std::size_t max_rows) {
    if (table.columns.empty()) {
        // A column-less frame may still carry a logical row count (e.g. from
        // `Table(n)`); report it rather than the bare "<empty>".
        if (table.rows() > 0) {
            ibex::formatting::print(out, "rows: {}\n(no columns)\n", table.rows());
        } else {
            ibex::formatting::print(out, "<empty>\n");
        }
        return;
    }
    ibex::formatting::print(out, "rows: {}\n", table.rows());

    const std::size_t col_count = table.columns.size();
    const std::size_t shown_rows = std::min(table.rows(), max_rows);

    std::vector<std::size_t> widths(col_count);
    std::vector<std::vector<std::string>> cells(col_count);
    for (std::size_t c = 0; c < col_count; ++c) {
        widths[c] = table.columns[c].name.size();
        cells[c].reserve(shown_rows);
        for (std::size_t r = 0; r < shown_rows; ++r) {
            auto cell = format_cell(table.columns[c], r);
            widths[c] = std::max(widths[c], cell.size());
            cells[c].push_back(std::move(cell));
        }
    }

    const auto print_sep = [&] {
        ibex::formatting::print(out, "+");
        for (std::size_t c = 0; c < col_count; ++c) {
            ibex::formatting::print(out, "{:-<{}}+", "", widths[c] + 2);
        }
        ibex::formatting::print(out, "\n");
    };

    print_sep();
    ibex::formatting::print(out, "|");
    for (std::size_t c = 0; c < col_count; ++c) {
        ibex::formatting::print(out, " {:<{}} |", table.columns[c].name, widths[c]);
    }
    ibex::formatting::print(out, "\n");
    print_sep();

    for (std::size_t r = 0; r < shown_rows; ++r) {
        ibex::formatting::print(out, "|");
        for (std::size_t c = 0; c < col_count; ++c) {
            ibex::formatting::print(out, " {:<{}} |", cells[c][r], widths[c]);
        }
        ibex::formatting::print(out, "\n");
    }
    print_sep();

    if (table.rows() > shown_rows) {
        ibex::formatting::print(out, "... ({} more rows)\n", table.rows() - shown_rows);
    }
}

}  // namespace

// The table is rendered into memory and handed to `out` in one write. Rendering
// straight into std::cout cost one write per cell, border and newline (~100 for
// a 4-column, 10-row table); a terminal on Linux buffers those, but the Windows
// console takes each as a separate, slow write (milliseconds per table).
void format_table(const Table& table, std::ostream& out, std::size_t max_rows) {
    std::ostringstream buffer;
    render_table(table, buffer, max_rows);
    out << buffer.view();
}

auto format_scalar(const ScalarValue& value) -> std::string {
    return std::visit(
        [](const auto& v) -> std::string {
            using T = std::decay_t<decltype(v)>;
            if constexpr (std::is_same_v<T, NullScalar>) {
                return "null";
            } else if constexpr (std::is_same_v<T, Date>) {
                return format_date(v);
            } else if constexpr (std::is_same_v<T, Timestamp>) {
                return format_timestamp(v);
            } else if constexpr (std::is_same_v<T, double>) {
                return format_float_mixed(v);
            } else if constexpr (std::is_same_v<T, DecimalValue>) {
                return decimal::to_string(v);
            } else {
                return ibex::formatting::format("{}", v);
            }
        },
        value);
}

}  // namespace ibex::runtime
