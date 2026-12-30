#pragma once

#include <charconv>
#include <stdexcept>
#include <string_view>

namespace TaskOrbit {
/// Parses a decimal input in [low,high] without shared state.
/// Returns its unsigned value or throws invalid_argument on malformed or out-of-range input.
inline unsigned number(std::string_view input, unsigned low, unsigned high) {
    unsigned value{};
    if (input.empty()) {
        throw std::invalid_argument("empty argument");
    }
    const auto end = input.data() + input.size();
    const auto result = std::from_chars(input.data(), end, value);
    if (result.ec != std::errc{} || result.ptr != end || value < low || value > high) {
        throw std::invalid_argument("invalid numeric argument");
    }
    return value;
}
}
