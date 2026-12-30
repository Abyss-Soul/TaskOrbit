#pragma once
#include "Ledger.hpp"
#include <charconv>
#include <cmath>
#include <iomanip>
#include <map>
#include <sstream>
#include <string>
#include <string_view>
#include <tuple>
#include <type_traits>

namespace TaskOrbit::P08 {
/// Checks a screening invariant ok for one immutable CSV input. Concurrent.
/// No result. Throws invalid_argument on a malformed or incomplete observation.
inline void require(bool ok) {
    if (!ok) throw std::invalid_argument("inconsistent P08 screen");
}

/// Pops one comma-delimited token from private text into value. No result.
/// Rejects missing tokens, out-of-range integers and partial conversions.
template<class Field>
void field(std::string_view& text, Field& value) {
    const auto comma = text.find(',');
    const auto token = text.substr(0, comma);
    TaskOrbit::P08::require(!token.empty());
    if constexpr (std::is_same_v<Field, std::string>) {
        value = token;
    } else if constexpr (std::is_floating_point_v<Field>) {
        std::istringstream input{std::string(token)};
        TaskOrbit::P08::require((input >> std::noskipws >> value) && input.eof() && std::isfinite(value));
    } else {
        const auto end = token.data() + token.size();
        const auto parsed = std::from_chars(token.data(), end, value);
        TaskOrbit::P08::require(parsed.ec == std::errc{} && parsed.ptr == end);
    }
    text.remove_prefix(comma == text.npos ? text.size() : comma + 1);
}

/// Reads one unquoted row from exclusive in into fields. No result.
/// Rejects an unexpected tag, missing or additional fields, and partial numbers.
template<class... Fields>
void row(std::istream& in, std::string_view tag, Fields&... fields) {
    std::string line;
    TaskOrbit::P08::require(std::getline(in, line) && line.starts_with(tag) &&
        line.size() > tag.size() && line[tag.size()] == ',' && line.back() != ',');
    auto rest = std::string_view(line).substr(tag.size() + 1);
    (TaskOrbit::P08::field(rest, fields), ...);
    TaskOrbit::P08::require(rest.empty());
}

/// Counts timed attempts from the fixed mask for worker id and seed.
/// Pure and concurrent. Calls include all successes and failures.
inline std::uint64_t timed(unsigned seed, unsigned id, std::uint64_t calls) noexcept {
    const auto key = TaskOrbit::mix(seed) ^ (std::uint64_t{id} << 32);
    const auto tail = calls % 4093;
    auto hits = calls / 4093 * 128;
    for (unsigned j = 0; j < tail; j += 32) {
        const auto width = std::min(32u, 4093 - j);
        hits += j + TaskOrbit::mix(key ^ j) % width < tail;
    }
    return hits;
}

struct Observation {
    std::string queue, pattern, mode;
    unsigned writers{}, readers{}, seed{};
    std::uint64_t sum{}, mixed{}, empty{}, added{}, discarded{}, returned{}, upper{};
    double rate{}, cost{}, sampledReadSuccess{}, otherReadSuccess{};
    std::int64_t push{}, pop{};
};

/// Validates one full, preheated 10M run from exclusive in. No worker activity.
/// Returns clean or sampled metrics, or independent audit evidence. Throws on mismatch.
inline TaskOrbit::P08::Observation observe(std::istream& in) {
    TaskOrbit::P08::Observation o;
    unsigned items{}, warm{}, minimum{};
    TaskOrbit::P08::row(in, "case", o.queue, o.pattern, o.writers, o.readers,
                        items, o.seed, o.mode, warm, minimum);
    const bool direct = o.queue == "control";
    const bool sampled = o.mode == "sample";
    const bool audit = o.mode == "audit";
    TaskOrbit::P08::require(items == TaskOrbit::P08::full && warm == 2 && !minimum &&
        o.writers && o.readers && o.writers <= 64 && o.readers <= 64 &&
        (direct || o.queue == "faa" || o.queue == "lprq") &&
        (o.pattern == "native" || o.pattern == "wave") &&
        (o.mode == "clean" || (!direct && (sampled || (audit && o.pattern == "native")))));
    std::uint64_t ns{}, n{}, writes{}, reads{}, last{}, joined{};
    TaskOrbit::P08::row(in, "warm", ns, n);
    TaskOrbit::P08::require(ns >= 2000000000 && n && n % 1000000 == 0);
    std::uint64_t timedWrites{}, timedReads{};
    for (unsigned i = 0; i < o.writers + o.readers; ++i) {
        const bool write = i < o.writers;
        const auto count = write ? o.writers : o.readers;
        const auto lane = write ? i : i - o.writers;
        std::uint64_t calls{}, wait{}, finish{};
        unsigned id{};
        TaskOrbit::P08::row(in, "worker", id, n, calls, wait, finish);
        TaskOrbit::P08::require(i == id && n == items / count + (lane < items % count) &&
            n <= calls && calls <= (1ull << 40) && wait <= finish &&
            (o.pattern == "wave" || wait == 0));
        (write ? writes : reads) += calls;
        if (sampled) (write ? timedWrites : timedReads) += TaskOrbit::P08::timed(o.seed, i, calls);
        joined = std::max(joined, finish);
        if (!write) last = std::max(last, finish);
    }
    unsigned seed{}, sent{}, received{};
    double cpu{};
    TaskOrbit::P08::row(in, "run", seed, sent, received, o.sum, o.mixed, ns, cpu, n);
    TaskOrbit::P08::require(seed == o.seed && sent == items && received == items &&
        ns && last == ns && n == joined - last && cpu > 0);
    if (audit) {
        TaskOrbit::P08::row(in, "peak", o.returned, o.upper);
        TaskOrbit::P08::require(o.returned <= o.upper && o.upper <= items);
    }
    if (!direct) {
        TaskOrbit::P08::row(in, "growth", o.added, o.discarded);
        TaskOrbit::P08::require(o.added <= items && o.discarded <= writes * o.writers);
    }
    std::array<std::uint64_t, 7> counts{};
    std::array<std::tuple<double, std::array<std::int64_t, 5>, double>, 7> groups{};
    unsigned k = 0;
    for (std::string_view name : {"push", "pop", "pressure", "empty", "write_all", "read_all", "all"}) {
        std::string group;
        double mean{}, maximum{};
        std::int64_t p50{}, p90{}, p95{}, p99{}, p999{};
        TaskOrbit::P08::row(in, "latency", group, n, mean, p50, p90, p95, p99, p999, maximum);
        TaskOrbit::P08::require(group == name && (sampled || !n) && n <= writes + reads &&
            (n ? mean >= 0 && maximum >= mean && p50 >= 0 && p50 <= p90 && p90 <= p95 :
                 mean == -1 && maximum == -1 && p50 == -1 && p90 == -1 && p95 == -1) &&
            (n < 10000 ? p99 == -1 : p99 >= p95) && (n < 100000 ? p999 == -1 : p999 >= p99));
        if (n) {
            TaskOrbit::P08::require(maximum <= joined && maximum < 0x1p64 && std::trunc(maximum) == maximum);
            TaskOrbit::Histogram limit;
            limit.record(static_cast<std::uint64_t>(maximum));
            TaskOrbit::P08::require(std::max({p95, p99, p999}) <= limit.quantile(1000));
        }
        groups[k] = std::tuple{mean, std::array{p50, p90, p95, p99, p999}, maximum};
        if (k < 2 && sampled) {
            TaskOrbit::P08::require(n >= 10000 && n <= items);
            (k ? o.pop : o.push) = p99;
        }
        counts[k++] = n;
    }
    TaskOrbit::P08::require(counts[4] == timedWrites && counts[5] == timedReads &&
        groups[4] == groups[0] && (counts[3] || groups[5] == groups[1]) &&
        counts[2] == 0 && counts[3] <= reads - items &&
        counts[4] == counts[0] && counts[5] == counts[1] + counts[3] &&
        counts[6] == counts[4] + counts[5]);
    if (sampled) {
        TaskOrbit::P08::require(counts[5] < reads);
        for (const auto triple : {std::array{1, 3, 5}, std::array{4, 5, 6}}) {
            const auto [a, b, joint] = triple;
            const auto mean = (counts[a] * std::get<0>(groups[a]) + counts[b] * std::get<0>(groups[b])) /
                              counts[joint];
            TaskOrbit::P08::require(std::abs(mean - std::get<0>(groups[joint])) <= 1e-12 * std::max(1., mean) &&
                std::max(std::get<2>(groups[a]), std::get<2>(groups[b])) == std::get<2>(groups[joint]));
        }
        o.sampledReadSuccess = static_cast<double>(counts[1]) / counts[5];
        o.otherReadSuccess = static_cast<double>(items - counts[1]) / (reads - counts[5]);
    }
    std::uint64_t pushes{}, pops{}, pressure{}, sum{}, mixed{}, elapsed{};
    double seconds{};
    TaskOrbit::P08::row(in, "total", sent, received, pushes, pops, pressure, o.empty,
                        sum, mixed, elapsed, seconds, o.rate, o.cost);
    TaskOrbit::P08::require(sent == items && received == items && pushes == writes &&
        writes == items && !pressure && pops == reads && o.empty == reads - items &&
        (!direct || !o.empty) && sum == o.sum && mixed == o.mixed && elapsed == ns &&
        seconds == cpu && std::abs(o.rate * ns / (1e9 * items) - 1) < 1e-10 &&
        std::abs(o.cost * 10 / cpu - 1) < 1e-10);
    return o;
}

/// Summarizes the three preregistered rounds for one point (1..6) and pattern
/// (0 wave, 1 native), using h symmetric workers per side at point 6. Exclusive
/// input/output. Rejects missing pairs or wrong seeds before writing. No result. Flushed output reports stream errors.
inline void screen(std::istream& in, std::ostream& out, unsigned point, unsigned pattern, unsigned h) {
    TaskOrbit::P08::require(point && point <= 6 && pattern <= 1 && h && h <= 64);
    const unsigned writers[]{1, 1, 4, 2, 4, h}, readers[]{1, 4, 1, 2, 4, h};
    const auto base = 70800007 + 10000 * point + 1000 * pattern;
    std::map<std::tuple<unsigned, std::string, std::string>, TaskOrbit::P08::Observation> runs;
    for (unsigned i = 0; i < (pattern ? 21u : 15u); ++i) {
        const auto run = TaskOrbit::P08::observe(in);
        TaskOrbit::P08::require(run.writers == writers[point - 1] && run.readers == readers[point - 1] &&
            run.pattern == (pattern ? "native" : "wave") &&
            runs.emplace(std::tuple(run.seed, run.queue, run.mode), run).second);
    }
    TaskOrbit::P08::require(in.peek() == std::char_traits<char>::eof() && !in.bad());
    std::ostringstream table;
    table << std::setprecision(15)
          << "pattern,P,C,queue,round,items_s,cpu_s_M,push99_ns,pop99_ns,control_items_s,sampled_items_s,"
             "sampled_read_success,other_read_success,sample_over_clean\n";
    for (const auto* queue : {"lprq", "faa"}) {
        std::array<std::array<double, 3>, 9> values{};
        for (unsigned i = 0; i < 3; ++i) {
            const auto seed = base + 100 * (i + 1);
            const auto& control = runs.at({seed, "control", "clean"});
            const auto& clean = runs.at({seed, queue, "clean"});
            const auto& sample = runs.at({seed, queue, "sample"});
            for (const auto* other : {&clean, &sample, pattern ? &runs.at({seed, queue, "audit"}) : &control}) {
                TaskOrbit::P08::require(other->sum == control.sum && other->mixed == control.mixed);
            }
            values[0][i] = clean.rate;
            values[1][i] = clean.cost;
            values[2][i] = static_cast<double>(sample.push);
            values[3][i] = static_cast<double>(sample.pop);
            values[4][i] = control.rate;
            values[5][i] = sample.rate;
            values[6][i] = sample.sampledReadSuccess;
            values[7][i] = sample.otherReadSuccess;
            values[8][i] = sample.rate / clean.rate;
        }
        for (unsigned i = 0; i < 4; ++i) {
            table << (pattern ? "native" : "wave") << ',' << writers[point - 1] << ','
                  << readers[point - 1] << ',' << queue << ','
                  << (i < 3 ? std::to_string(i + 1) : "median");
            for (auto& series : values) {
                if (i == 3) std::sort(series.begin(), series.end());
                table << ',' << series[i == 3 ? 1 : i];
            }
            table << '\n';
        }
    }
    out << table.str() << std::flush;
}
}
