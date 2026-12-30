#pragma once
#include "Adapters.hpp"
#include <barrier>
#include <semaphore>

namespace TaskOrbit::P08 {
struct Result {
    TaskOrbit::Digest written, read;
    TaskOrbit::P08::Times push, pop, blocked, empty;
    std::uint64_t ns{}, callsIn{}, callsOut{};
    double cpu{};

    /// Incorporates one completed worker record r by direction write after join.
    /// Exclusive receiver. No result.
    void add(const TaskOrbit::P08::Record& r, bool write) noexcept {
        (write ? written : read).add(r.digest);
        (write ? push : pop).merge(r.success);
        (write ? blocked : empty).merge(r.failure);
        (write ? callsIn : callsOut) += r.calls;
    }

    /// Prints merged ns distributions and aggregate counters to exclusive out.
    /// No result. Stream errors propagate. One item means one successful read.
    void print(std::ostream& out) const {
        auto in = push;
        auto leave = pop;
        in.merge(blocked);
        leave.merge(empty);
        push.print(out, "push");
        pop.print(out, "pop");
        blocked.print(out, "pressure");
        empty.print(out, "empty");
        in.print(out, "write_all");
        leave.print(out, "read_all");
        in.merge(leave);
        in.print(out, "all");
        out << "total," << written.count << ',' << read.count << ',' << callsIn << ','
            << callsOut << ',' << callsIn - written.count << ',' << callsOut - read.count
            << ',' << read.sum << ',' << read.mixed << ',' << ns << ',' << cpu << ','
            << read.count * 1e9 / ns << ',' << cpu * 1e6 / read.count << '\n';
    }
};

struct alignas(128) Progress {
    std::atomic<unsigned> delivered{};
};

template<class Queue>
class Trial {
    const TaskOrbit::P08::Options o;
    const unsigned count, wave;
    const std::uint64_t key;
    Queue queue;
    std::vector<std::uint64_t> input, output, offered, accepted, consumed;
    std::vector<TaskOrbit::P08::Record> records;
    std::vector<TaskOrbit::P08::Progress> progress;
    std::barrier<> boundary;
    std::latch ready, go{1};
    std::atomic<bool> failed{};
    std::atomic<unsigned> remaining;
    std::clock_t cpuEnd{};
    std::binary_semaphore complete{0};

    /// Runs one worker id's private quotas. Concurrent peers use different ids.
    /// No return. Marks failures and withdraws from future wave barriers on error.
    void work(unsigned id) noexcept {
        auto& r = records[id];
        const bool write = id < o.writers;
        const bool sampled = o.mode == "sample";
        const unsigned n = write ? o.writers : o.readers;
        const unsigned lane = write ? id : id - o.writers;
        std::array<unsigned char, 4093> sample{};
        if (sampled) {
            for (unsigned j = 0; j < sample.size(); j += 32) {
                const auto width = std::min<std::size_t>(32, sample.size() - j);
                sample[j + TaskOrbit::mix(key ^ (std::uint64_t{id} << 32) ^ j) % width] = 1;
            }
        }
        ready.count_down();
        go.wait();
        try {
            for (unsigned base = 0; base < o.items; base += wave) {
                const auto size = std::min(wave, o.items - base);
                const auto slot = TaskOrbit::P08::slot(base, n, lane);
                const auto end = base + TaskOrbit::P08::offset(size, n, slot + 1);
                for (auto i = base + TaskOrbit::P08::offset(size, n, slot); i < end;) {
                    if ((r.calls & 4095) == 0 && failed.load(std::memory_order_relaxed)) {
                        boundary.arrive_and_drop();
                        return;
                    }
                    if (r.calls == (1ull << 40)) throw std::length_error("P08 counter limit");
                    auto* word = &input[i];
                    const bool measure = sampled && sample[r.calls % sample.size()] != 0;
                    ++r.calls;
                    const auto start = measure || !offered.empty() ? TaskOrbit::now() : 0;
                    const bool ok = TaskOrbit::P08::transfer(queue, write, word, id);
                    if (measure) {
                        (ok ? r.success : r.failure).record(TaskOrbit::now() - start);
                    }
                    if (!ok) continue;
                    if (!offered.empty()) {
                        (write ? accepted : consumed)[i] = TaskOrbit::now();
                        if (write) offered[i] = start;
                    }
                    const auto index = reinterpret_cast<std::uintptr_t>(word) -
                                       reinterpret_cast<std::uintptr_t>(input.data());
                    if (index >= input.size() * sizeof(*word) || index % sizeof(*word)) {
                        throw std::logic_error("foreign handle");
                    }
                    const auto value = input[index / sizeof(*word)];
                    r.digest.accept(value);
                    if (!write) {
                        output[i] = value;
                        if ((r.digest.count & 255) == 0) {
                            progress[id].delivered.store(r.digest.count, std::memory_order_relaxed);
                        }
                    }
                    ++i;
                }
                if (base + size < o.items) {
                    if (!write) progress[id].delivered.store(r.digest.count, std::memory_order_relaxed);
                    const auto start = TaskOrbit::now();
                    boundary.arrive_and_wait();
                    r.wait += TaskOrbit::now() - start;
                }
            }
            r.finish = TaskOrbit::now();
            if (!write && remaining.fetch_sub(1) == 1) {
                cpuEnd = std::clock();
                complete.release();
            }
        } catch (...) {
            failed.store(true);
            boundary.arrive_and_drop();
        }
    }

    /// Supervises active workers from the coordinator. No parameters or return.
    /// Reports the first stalled run and terminates the process after ten seconds.
    void monitor() {
        unsigned last = 0;
        auto since = TaskOrbit::now();
        while (remaining.load() && !failed.load()) {
            if (complete.try_acquire_for(std::chrono::milliseconds(200))) return;
            unsigned total = 0;
            for (unsigned id = o.writers; id < count; ++id) {
                total += progress[id].delivered.load(std::memory_order_relaxed);
            }
            if (total != last) {
                since = TaskOrbit::now();
                last = total;
            } else if (TaskOrbit::now() - since > 10000000000ull && remaining.load()) {
                std::cerr << "P08 stalled, completed blocks cover " << total << " deliveries\n";
                std::_Exit(124);
            }
        }
    }

public:
    /// Prepares immutable inputs and worker storage for validated options args.
    /// Exclusive setup. No result. Construction may throw on resource exhaustion.
    explicit Trial(TaskOrbit::P08::Options args)
        : o(args), count(o.writers + o.readers),
          wave(o.pattern == "wave" ? TaskOrbit::P08::budget : o.items),
          key(TaskOrbit::mix(o.seed)), queue(count), input(o.items), output(o.items),
          offered(o.mode == "audit" ? o.items : 0), accepted(offered.size()),
          consumed(offered.size()), records(count), progress(count), boundary(count),
          ready(count), remaining(o.readers) {
        for (unsigned id = 0; id < count; ++id) {
            const auto tag = std::uintptr_t{id} * 2 + 1;
            if (reinterpret_cast<std::uintptr_t>(reinterpret_cast<void*>(tag)) != tag) {
                throw std::runtime_error("unsupported thread marker");
            }
        }
        for (unsigned i = 0; i < input.size(); ++i) {
            if (reinterpret_cast<std::uintptr_t>(&input[i]) & 1) {
                throw std::runtime_error("unaligned input");
            }
            input[i] = key ^ i;
        }
    }

    /// Runs once from an exclusive coordinator and adds a fully verified trial to total.
    /// Writes optional detail to out. Returns duration in ns. Setup, worker, timer,
    /// accounting and stream failures propagate. No credit for a partial trajectory.
    std::uint64_t run(TaskOrbit::P08::Result& total, std::ostream* out) {
        std::vector<std::jthread> threads;
        threads.reserve(count);
        try {
            for (unsigned i = 0; i < count; ++i) {
                threads.emplace_back(&TaskOrbit::P08::Trial<Queue>::work, this, i);
            }
        } catch (...) {
            failed.store(true);
            go.count_down();
            throw;
        }
        ready.wait();
        const auto cpuStart = std::clock();
        const auto begin = TaskOrbit::now();
        go.count_down();
        monitor();
        threads.clear();
        if (failed.load()) throw std::runtime_error("P08 worker failed");
        if constexpr (!std::is_same_v<Queue, TaskOrbit::P08::Direct>) {
            if (queue.dequeue(0) != nullptr) throw std::runtime_error("residual item");
        }
        std::uint64_t end = begin, joined = begin;
        TaskOrbit::Digest sent, received;
        for (unsigned i = 0; i < count; ++i) {
            const auto& r = records[i];
            (i < o.writers ? sent : received).add(r.digest);
            if (i >= o.writers) end = std::max(end, r.finish);
            joined = std::max(joined, r.finish);
        }
        if (end == begin || cpuStart == std::clock_t(-1) || cpuEnd <= cpuStart ||
            sent != received || sent.count != o.items || !TaskOrbit::P08::exact(output, key, wave)) {
            throw std::runtime_error("invalid time, quota, digest, ID or wave");
        }
        const auto cpu = static_cast<double>(cpuEnd - cpuStart) / CLOCKS_PER_SEC;
        total.ns += end - begin;
        total.cpu += cpu;
        for (unsigned i = 0; i < count; ++i) {
            const auto& r = records[i];
            total.add(r, i < o.writers);
            if (out) {
                *out << "worker," << i << ',' << r.digest.count << ',' << r.calls << ','
                     << r.wait << ',' << r.finish - begin << '\n';
            }
        }
        if (out) {
            *out << "run," << o.seed << ',' << sent.count << ',' << received.count << ','
                 << received.sum << ',' << received.mixed << ',' << end - begin << ',' << cpu << ',' << joined - end << '\n';
            if (!offered.empty()) {
                std::sort(offered.begin(), offered.end());
                std::sort(accepted.begin(), accepted.end());
                std::sort(consumed.begin(), consumed.end());
                *out << "peak," << TaskOrbit::P08::peak(accepted, consumed) << ','
                     << TaskOrbit::P08::peak(offered, consumed) << '\n';
            }
            if constexpr (requires { queue.collectMetrics(); }) {
                const auto metrics = queue.collectMetrics();
                *out << "growth," << metrics["appendNode"] - 1 << ',' << metrics["wasteNode"] << '\n';
            }
        }
        return end - begin;
    }
};

/// Runs complete trajectories using validated options o, excluding warm-up from out.
/// Exclusive coordinator and stream. No result. Propagates setup and trial errors.
template<class Queue>
void measure(TaskOrbit::P08::Options o, std::ostream& out) {
    TaskOrbit::P08::Result warm, total;
    auto pre = o;
    pre.items = std::min(o.items, 1000000u);
    pre.seed ^= 0x80000000u;
    while (warm.ns < o.warm * 1000000000ull) {
        TaskOrbit::P08::Trial<Queue>(pre).run(warm, nullptr);
        ++pre.seed;
    }
    out << "warm," << warm.ns << ',' << warm.read.count << '\n';
    do {
        TaskOrbit::P08::Trial<Queue>(o).run(total, &out);
        ++o.seed;
    } while (total.ns < o.minimum * 1000000000ull);
    total.print(out);
}
}
