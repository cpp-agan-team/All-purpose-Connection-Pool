#pragma once

#include <chrono>
#include <limits>
#include <string>
#include <string_view>

namespace ucp::detail {

inline char lower_hex_digit(unsigned int value) noexcept {
    return static_cast<char>(value < 10 ? ('0' + value) : ('a' + (value - 10)));
}

inline std::string escape_json_string(std::string_view value) {
    std::string out;
    out.reserve(value.size());
    for (const unsigned char ch : value) {
        switch (ch) {
            case '\\':
                out += "\\\\";
                break;
            case '"':
                out += "\\\"";
                break;
            case '\n':
                out += "\\n";
                break;
            case '\r':
                out += "\\r";
                break;
            case '\t':
                out += "\\t";
                break;
            case '\b':
                out += "\\b";
                break;
            case '\f':
                out += "\\f";
                break;
            default:
                if (ch < 0x20U) {
                    out += "\\u00";
                    out += lower_hex_digit((ch >> 4U) & 0xFU);
                    out += lower_hex_digit(ch & 0xFU);
                } else {
                    out.push_back(static_cast<char>(ch));
                }
                break;
        }
    }
    return out;
}

template <class Clock, class Duration>
typename Clock::time_point saturated_time_add(
    typename Clock::time_point base,
    Duration duration) noexcept {
    using time_point = typename Clock::time_point;
    if (duration <= Duration::zero()) {
        return base;
    }
    const auto remaining = time_point::max() - base;
    if (duration >= std::chrono::duration_cast<Duration>(remaining)) {
        return time_point::max();
    }
    return base + duration;
}

template <class Rep, class Period>
std::chrono::duration<Rep, Period> saturated_duration_multiply_by_two(
    std::chrono::duration<Rep, Period> value,
    std::chrono::duration<Rep, Period> ceiling) noexcept {
    if (value <= std::chrono::duration<Rep, Period>::zero()) {
        return value;
    }
    if (value >= ceiling) {
        return ceiling;
    }
    const auto max_value = std::chrono::duration<Rep, Period>::max();
    if (value > max_value / 2) {
        return ceiling;
    }
    auto doubled = value * 2;
    if (doubled < value || doubled > ceiling) {
        return ceiling;
    }
    return doubled;
}

} // namespace ucp::detail
