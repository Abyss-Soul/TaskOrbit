#pragma once
#include <TaskOrbit/LockFreeQueue.hpp>
#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <chrono>
#include <cstdlib>
#include <functional>
#include <iostream>
#include <random>
#include <thread>
#include <vector>
#ifdef TASKORBIT_TRACE
#include "Ring.hpp"
#endif

namespace TaskOrbit {
struct Payload {
    std::uint64_t index, inverse, tag;
};

struct Account {
    std::uint64_t empty{}, pressure{}, links{}, retries{}, retired{}, reused{}, blocked{};
    std::vector<std::uint64_t> received;
};

struct Load {
    unsigned producers, consumers, items, seed, timeout, capacity = 0;
};

struct Trial {
    TaskOrbit::Load config;
    TaskOrbit::LockFreeQueue queue;
    std::vector<TaskOrbit::Payload> published;
    std::vector<TaskOrbit::Account> accounts;
    std::atomic<unsigned> delivered{}, done{};
    std::atomic<bool> failed{};
#ifdef TASKORBIT_TRACE
    inline static thread_local TaskOrbit::Account* local = nullptr;

    /// Collects event in the calling worker's ledger, ignoring both coordinates.
    /// Concurrent on distinct ledgers. No return value.
    static void count(TaskOrbit::Detail::Event event, std::uint64_t, std::uint64_t) noexcept {
        auto& a = *TaskOrbit::Trial::local;
        a.links += event == TaskOrbit::Detail::Event::Linked;
        a.retired += event == TaskOrbit::Detail::Event::Retired;
        a.retries += event == TaskOrbit::Detail::Event::Retry;
        a.reused += event == TaskOrbit::Detail::Event::Reuse;
        a.blocked += event == TaskOrbit::Detail::Event::Blocked;
    }
#endif

    /// Creates private ledgers and a bounded queue from validated load.
    /// Exclusive setup. No return value. May throw on allocation failure.
    explicit Trial(TaskOrbit::Load load)
        : config(load), queue(load.capacity ? load.capacity : std::bit_ceil(load.producers + load.consumers),
                              load.producers + load.consumers, 12, 12),
          published(load.items), accounts(load.producers + load.consumers) {}

    /// Runs worker id with its own account concurrently with all peers.
    /// No return value. Marks failed on bad status or a torn published record.
    void work(unsigned id) {
        auto& a = accounts[id];
#ifdef TASKORBIT_TRACE
        TaskOrbit::Trial::local = &a;
        TaskOrbit::Detail::observer = TaskOrbit::Trial::count;
#endif
        std::minstd_rand random(config.seed + id);
        auto token = queue.tryRegister();
        if (!token) {
            failed.store(true);
            return;
        }
        std::array<std::uint64_t, 16> batch{};
        if (id < config.producers) {
            unsigned next = id;
            while (next < config.items && !failed.load(std::memory_order_relaxed)) {
                const unsigned size = 1 + random() % batch.size();
                unsigned n = 0;
                while (n < size && next < config.items) {
                    published[next] = {next, ~std::uint64_t(next), next ^ config.seed};
                    batch[n++] = next;
                    next += config.producers;
                }
                auto input = std::span(batch).first(n);
                while (!input.empty() && !failed.load(std::memory_order_relaxed)) {
                    const auto sent = queue.tryPushBulk(*token, input);
                    if (sent.count > input.size() || sent.status != (sent.count == input.size()
                        ? TaskOrbit::Status::Ok : TaskOrbit::Status::NoSegment)) {
                        failed.store(true);
                        return;
                    }
                    input = input.subspan(sent.count);
                    a.pressure += !input.empty();
                    if (!sent.count || (random() & 255u) == 0) {
                        std::this_thread::yield();
                    }
                }
            }
            done.fetch_add(1, std::memory_order_relaxed);
        } else {
            while (delivered.load(std::memory_order_relaxed) < config.items &&
                   !failed.load(std::memory_order_relaxed)) {
                const unsigned n = 1 + random() % batch.size();
                const auto got = queue.tryPopBulk(*token, std::span(batch).first(n));
                if (got.count > n || got.status != (got.count == n
                    ? TaskOrbit::Status::Ok : TaskOrbit::Status::Empty)) {
                    failed.store(true);
                    return;
                }
                a.empty += got.count < n;
                for (unsigned i = 0; i < got.count; ++i) {
                    const auto v = batch[i];
                    if (v >= config.items || published[v].index != v ||
                        published[v].inverse != ~v || published[v].tag != (v ^ config.seed)) {
                        failed.store(true);
                        return;
                    }
                    a.received.push_back(v);
                }
                if (got.count) {
                    delivered.fetch_add(got.count, std::memory_order_relaxed);
                } else {
                    std::this_thread::yield();
                }
                if (random() % 1024 == 0) {
                    std::this_thread::sleep_for(std::chrono::microseconds(100));
                }
            }
        }
    }

    /// Checks each ID after join, accumulating counters into exclusive totals.
    /// No concurrent access. Returns false on duplicates, missing or illegal IDs.
    bool reconcile(TaskOrbit::Account& totals) const {
        std::vector<bool> seen(config.items);
        for (const auto& a : accounts) {
            totals.pressure += a.pressure;
            totals.empty += a.empty;
            totals.links += a.links;
            totals.retired += a.retired;
            totals.retries += a.retries;
            totals.reused += a.reused;
            totals.blocked += a.blocked;
            for (auto id : a.received) {
                if (id >= seen.size() || seen[id]) {
                    return false;
                }
                seen[id] = true;
            }
        }
        return std::find(seen.begin(), seen.end(), false) == seen.end();
    }

    /// Starts workers and watches successful deliveries. Exclusive driver only.
    /// No parameters. Returns false on failed accounting, aborts after a stall.
    bool run() {
        std::vector<std::jthread> workers;
        try {
            for (unsigned id = 0; id < accounts.size(); ++id) {
                workers.emplace_back(&TaskOrbit::Trial::work, this, id);
            }
        } catch (...) {
            failed.store(true);
            throw;
        }
        auto last = std::chrono::steady_clock::now();
        unsigned previous = 0;
        while (!failed.load() && (done.load() < config.producers || delivered.load() < config.items)) {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
            const auto now = std::chrono::steady_clock::now();
            const auto current = delivered.load();
            if (current != previous) {
                previous = current;
                last = now;
            } else if (now - last >= std::chrono::seconds(config.timeout)) {
                std::cerr << "stalled seed=" << config.seed << " delivered=" << previous
                          << " producers_done=" << done.load() << std::endl;
                std::abort();
            }
        }
        workers.clear();
        auto t = queue.tryRegister();
        std::uint64_t out{};
        TaskOrbit::Account totals;
        const bool valid = !failed.load() && t && delivered.load() == config.items &&
            queue.tryPop(*t, out) == TaskOrbit::Status::Empty && reconcile(totals);
        std::cout << config.seed << ',' << config.producers << ',' << config.consumers << ','
                  << delivered.load() << ',' << totals.empty << ',' << totals.pressure << ','
                  << totals.links << ',' << totals.retries << ',' << totals.retired << ','
                  << totals.reused << ',' << totals.blocked << ',' << valid << std::endl;
        return valid;
    }
};
}
