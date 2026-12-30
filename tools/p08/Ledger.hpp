#pragma once

#include "Metrics.hpp"
#include <ctime>
#include <iostream>
#include <limits>
#include <span>

namespace TaskOrbit::P08 {
inline constexpr unsigned budget = 8192;
inline constexpr unsigned full = 10000000;

struct Options {
    std::string_view queue, pattern;
    unsigned writers, readers, items, seed;
    std::string_view mode;
    unsigned warm, minimum;
};

/// Parses nine immutable arguments after argv[0]. Concurrent with independent callers.
/// Returns validated options or throws invalid_argument before any workers are started.
inline TaskOrbit::P08::Options options(int argc, const char* const* argv) {
    if (argc != 10) {
        throw std::invalid_argument("queue wave|native P C items seed clean|sample|audit warm_s min_s");
    }
    const TaskOrbit::P08::Options o{argv[1], argv[2], TaskOrbit::number(argv[3], 1, 127),
        TaskOrbit::number(argv[4], 1, 127), TaskOrbit::number(argv[5], 1, TaskOrbit::P08::full),
        TaskOrbit::number(argv[6], 0, UINT32_MAX), argv[7], TaskOrbit::number(argv[8], 0, 60),
        TaskOrbit::number(argv[9], 0, 300)};
    if ((o.pattern != "wave" && o.pattern != "native") ||
        (o.mode != "clean" && o.mode != "sample" && o.mode != "audit") ||
        o.writers + o.readers > 128 || std::max(o.writers, o.readers) > o.items ||
        (o.queue != "lprq" && o.queue != "faa" && o.queue != "control" &&
         o.queue != "mutex" && o.queue != "orbit")) {
        throw std::invalid_argument("invalid P08 scenario");
    }
    return o;
}

/// Splits n items among workers. Pure, count > 0 and 0 <= i <= count.
/// Returns the first offset for worker i, or the end for i == count.
constexpr unsigned offset(unsigned n, unsigned count, unsigned i) noexcept {
    return (n / count) * i + std::min(i, n % count);
}

/// Rotates extra items starting at base modulo count. Pure, lane < count.
/// Returns the local slot for this worker, evenly distributing all waves.
constexpr unsigned slot(unsigned base, unsigned count, unsigned lane) noexcept {
    return (lane + count - base % count) % count;
}

struct Times {
    TaskOrbit::Histogram samples;
    long double total{};
    std::uint64_t maximum{};

    /// Records elapsed nanoseconds ns in a private distribution. No result.
    void record(std::uint64_t ns) noexcept {
        samples.record(ns);
        total += ns;
        maximum = std::max(maximum, ns);
    }

    /// Adds the immutable distribution other after join. Exclusive target. No result.
    void merge(const TaskOrbit::P08::Times& other) noexcept {
        samples.add(other.samples);
        total += other.total;
        maximum = std::max(maximum, other.maximum);
    }

    /// Returns a quantile upper edge in ns for permille or -1 for insufficient samples.
    /// Requires a frozen distribution. Concurrent readers are allowed.
    std::int64_t percentile(unsigned permille) const noexcept {
        if (permille == 990 && samples.count < 10000) return -1;
        return samples.quantile(permille);
    }

    /// Writes group name and ns statistics to exclusive output out after join.
    /// No result. Missing statistics are -1. Stream exceptions propagate.
    void print(std::ostream& out, std::string_view name) const {
        out << "latency," << name << ',' << samples.count << ','
            << (samples.count ? total / samples.count : -1);
        for (auto p : {500u, 900u, 950u, 990u, 999u}) out << ',' << percentile(p);
        out << ',' << (samples.count ? static_cast<long double>(maximum) : -1) << '\n';
    }
};

struct alignas(128) Record {
    TaskOrbit::Digest digest;
    TaskOrbit::P08::Times success, failure;
    std::uint64_t calls{}, wait{}, finish{};
};

/// Verifies each decoded ID once in its own wave. Read-only after worker joins.
/// Accepts result words, their xor key and positive wave size. Returns false on
/// a duplicate, foreign value, missing item or crossed wave. Scratch allocation may throw.
inline bool exact(std::span<const std::uint64_t> result, std::uint64_t key, unsigned wave) {
    if (result.empty() || !wave) return false;
    std::vector<bool> seen(result.size());
    for (std::size_t i = 0; i < result.size(); ++i) {
        const auto id = result[i] ^ key;
        if (id >= result.size() || id / wave != i / wave || seen[id]) return false;
        seen[id] = true;
    }
    return true;
}

/// Merges equal-length sorted arrival and departure times after join. No mutation.
/// Returns peak signed net completions, treating ties as arrivals first.
inline std::int64_t peak(std::span<const std::uint64_t> arrivals,
                         std::span<const std::uint64_t> departures) noexcept {
    std::int64_t high = 0;
    std::size_t done = 0;
    for (std::size_t i = 0; i < arrivals.size(); ++i) {
        while (done < departures.size() && departures[done] < arrivals[i]) ++done;
        high = std::max(high, static_cast<std::int64_t>(i + 1) - static_cast<std::int64_t>(done));
    }
    return high;
}
}
