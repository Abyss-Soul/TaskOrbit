#pragma once
#include "Arguments.hpp"
#include <algorithm>
#include <array>
#include <bit>
#include <chrono>
#include <cstdint>
#include <vector>

namespace TaskOrbit {
/// Returns monotonic nanoseconds for local elapsed-time measurements.
/// Concurrent, no parameters. No shared writes.
inline std::uint64_t now() noexcept {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::steady_clock::now().time_since_epoch()).count();
}

/// Scrambles an input word for independent summation. Pure and concurrent.
/// Returns a deterministic mixed word using unsigned modular arithmetic.
inline std::uint64_t mix(std::uint64_t value) noexcept {
    value = (value ^ (value >> 30)) * 0xbf58476d1ce4e5b9ull;
    value = (value ^ (value >> 27)) * 0x94d049bb133111ebull;
    return value ^ (value >> 31);
}

struct Digest {
    std::uint64_t count{}, sum{}, mixed{};

    /// Incorporates one input word into private modular sums.
    /// Single owner only. No return value.
    void accept(std::uint64_t word) noexcept {
        ++count;
        sum += word;
        mixed += TaskOrbit::mix(word);
    }

    /// Adds another immutable digest into this private total after join.
    /// No concurrent mutation. No return value.
    void add(const TaskOrbit::Digest& other) noexcept {
        count += other.count;
        sum += other.sum;
        mixed += other.mixed;
    }

    /// Compares all fields with other after publication. Concurrent readers only.
    /// Returns true for matching counts and both sums.
    bool operator==(const TaskOrbit::Digest& other) const = default;
};

struct Histogram {
    std::array<std::uint64_t, 1024> bins{};
    std::uint64_t count{};

    /// Adds elapsed nanoseconds ns to a private log histogram with 16 subdivisions.
    /// No concurrent writers or readers. No return value.
    void record(std::uint64_t ns) noexcept {
        const unsigned shift = ns < 32 ? 0 : std::bit_width(ns) - 5;
        ++bins[shift * 16 + (ns >> shift)];
        ++count;
    }

    /// Merges immutable source after worker join. Exclusive destination.
    /// No return value.
    void add(const TaskOrbit::Histogram& source) noexcept {
        for (unsigned i = 0; i < bins.size(); ++i) {
            bins[i] += source.bins[i];
        }
        count += source.count;
    }

    /// Returns the upper bin edge in ns for permille [1,1000], or -1 if unavailable.
    /// Concurrent readers after join. P99.9 requires 100000 samples.
    std::int64_t quantile(unsigned permille) const noexcept {
        if (!count || !permille || permille > 1000 || (permille == 999 && count < 100000)) {
            return -1;
        }
        auto target = count / 1000 * permille + (count % 1000 * permille + 999) / 1000;
        for (unsigned i = 0; i < bins.size(); ++i) {
            if (bins[i] >= target) {
                const auto shift = i < 32 ? 0 : i / 16 - 1;
                return i >= 960 ? INT64_MAX :
                    static_cast<std::int64_t>(((std::uint64_t(i) - shift * 16 + 1) << shift) - 1);
            }
            target -= bins[i];
        }
        return -1;
    }
};

struct Plan {
    std::uint64_t length, rate;
    std::string_view profile;
    std::vector<std::uint64_t> cumulative;

    /// Builds a private schedule for seconds at input rate base, using mode flat,
    /// recover or burst. No concurrent access or return. Throws on allocation failure.
    Plan(unsigned seconds, unsigned base, std::string_view mode)
        : length(seconds), rate(base), profile(mode), cumulative(seconds + 1) {
        for (unsigned s = 0; s < seconds; ++s) {
            const bool high = mode == "recover" ? s >= 30 && s < 35 : s % 60 >= 55;
            cumulative[s + 1] = cumulative[s] +
                (mode == "flat" ? rate : rate * (high ? 12 : 7) / 10);
        }
    }

    /// Returns cumulative due items at elapsed ns, clamped to the measured window.
    /// Concurrent readers of an immutable plan.
    std::uint64_t due(std::uint64_t ns) const noexcept {
        const auto i = ns / 1000000000;
        if (i >= length) {
            return cumulative.back();
        }
        return cumulative[i] + ns % 1000000000 * (cumulative[i + 1] - cumulative[i]) / 1000000000;
    }

    /// Returns the original scheduled ns for one-based sequence n, or zero if invalid.
    /// Concurrent readers of an immutable plan.
    std::uint64_t arrival(std::uint64_t n) const noexcept {
        if (!n || n > cumulative.back()) {
            return 0;
        }
        const auto i = std::lower_bound(cumulative.begin(), cumulative.end(), n) - cumulative.begin();
        const auto frequency = cumulative[i] - cumulative[i - 1];
        return (i - 1) * 1000000000ull +
            ((n - cumulative[i - 1]) * 1000000000 + frequency - 1) / frequency;
    }
};
}
