#include "Model.hpp"
#include <TaskOrbit/LockFreeQueue.hpp>
#include <array>
#include <atomic>
#include <barrier>
#include <gtest/gtest.h>
#include <iostream>
#include <thread>
#include <unordered_set>
#include <stdexcept>
#include <functional>

namespace TaskOrbit {
struct Call {
    std::uint64_t start{}, finish{};
    std::array<std::uint64_t, 2> values{};
    TaskOrbit::Batch result{};
};

/// Executes one single or bulk call for worker id on shared queue after gate.
/// Producers precede consumers by ID. Uses shared clock, writes only private call.
/// No return value. All workers must have a registration slot.
void invoke(TaskOrbit::LockFreeQueue& queue, std::barrier<>& gate, std::atomic<std::uint64_t>& clock,
            TaskOrbit::Call& call, unsigned id, unsigned producers, bool bulk) {
    auto token = queue.tryRegister();
    gate.arrive_and_wait();
    ASSERT_TRUE(token);
    call.start = ++clock;
    if (bulk) {
        call.result = id < producers ? queue.tryPushBulk(*token, call.values)
                                     : queue.tryPopBulk(*token, call.values);
    } else {
        const auto status = id < producers ? queue.tryPush(*token, call.values[0])
                                           : queue.tryPop(*token, call.values[0]);
        call.result = {status == TaskOrbit::Status::Ok ? 1u : 0u, status};
    }
    call.finish = ++clock;
}

/// Collects naturally overlapping complete histories with private thread records.
/// No parameters or result. Reports the first impossible history with its final drain.
TEST(Model, Natural) {
    for (unsigned producers : {1u, 2u}) {
        for (unsigned consumers : {1u, 2u}) {
            const auto threads = producers + consumers;
            for (unsigned round = 0; round < 1000; ++round) {
                TaskOrbit::LockFreeQueue q(4, threads, 6, 6);
                std::deque<std::uint64_t> initial;
                auto t = q.tryRegister();
                const unsigned n = std::array{0u, 1u, 4u, 5u}[round % 4];
                for (unsigned i = 0; i < n; ++i) {
                    initial.push_back(20 + i);
                    ASSERT_EQ(q.tryPush(*t, initial.back()), TaskOrbit::Status::Ok);
                }
                t.reset();
                std::array<TaskOrbit::Call, 4> calls{};
                std::barrier gate(threads);
                std::atomic<std::uint64_t> clock{};
                std::vector<std::jthread> workers;
                try {
                    for (unsigned i = 0; i < threads; ++i) {
                        calls[i].values = {i * 2u, i * 2u + 1};
                        workers.emplace_back(TaskOrbit::invoke, std::ref(q), std::ref(gate),
                            std::ref(clock), std::ref(calls[i]), i, producers, ((round / 4 + i) & 1) != 0);
                    }
                } catch (...) {
                    for (auto i = workers.size(); i < threads; ++i) {
                        gate.arrive_and_drop();
                    }
                    throw;
                }
                workers.clear();
                std::vector<TaskOrbit::Operation> history;
                for (unsigned i = 0; i < threads; ++i) {
                    const auto& c = calls[i];
                    const unsigned requested = 1 + ((round / 4 + i) & 1);
                    ASSERT_GT(c.finish, c.start);
                    ASSERT_LE(c.result.count, requested);
                    for (unsigned k = 0; k < c.result.count; ++k) {
                        history.push_back({c.start, c.finish, i, i < producers ?
                            TaskOrbit::Action::Push : TaskOrbit::Action::Pop, c.values[k]});
                    }
                    if (c.result.count < requested) {
                        ASSERT_GE(i, producers);
                        ASSERT_EQ(c.result.status, TaskOrbit::Status::Empty);
                        history.push_back({c.start, c.finish, i, TaskOrbit::Action::Empty, 0});
                    } else {
                        ASSERT_EQ(c.result.status, TaskOrbit::Status::Ok);
                    }
                }
                auto reader = q.tryRegister();
                ASSERT_TRUE(reader);
                std::vector<std::uint64_t> drain;
                std::uint64_t out{};
                TaskOrbit::Status status;
                while ((status = q.tryPop(*reader, out)) == TaskOrbit::Status::Ok) {
                    drain.push_back(out);
                    ASSERT_LE(drain.size(), 9u);
                }
                ASSERT_EQ(status, TaskOrbit::Status::Empty);
                if (!TaskOrbit::explains(history, initial, drain)) {
                    for (const auto& op : history) {
                        std::cerr << op.start << ',' << op.finish << ',' << op.thread << ','
                                  << static_cast<int>(op.action) << ',' << op.value << '\n';
                    }
                    FAIL() << producers << "P " << consumers << "C round " << round
                           << " drain " << ::testing::PrintToString(drain);
                }
            }
        }
    }
}

/// Enumerates call, effect and return events of one two-item producer and single peers.
/// Private state only. Input phases, fifo and operations describe a partial history.
/// Initial is the starting item count. Seen stores equivalent completed outcomes.
/// Returns complete schedule count for producers of total workers at event time.
std::uint64_t explore(unsigned producers, unsigned total, unsigned time, unsigned initial,
                      std::array<unsigned, 4> phases, std::deque<std::uint64_t>& fifo,
                      std::array<TaskOrbit::Operation, 5>& operations,
                      std::unordered_set<std::uint64_t>& seen) {
    if (total > phases.size()) {
        throw std::invalid_argument("too many model actors");
    }
    if (time == total * 3 + 1) {
        // Replay only the forced precedence and the final sequence, independent of effect times.
        // At most 25 precedence bits and ten three-bit results in this fixed script.
        std::uint64_t key = 1;
        for (unsigned i = 0; i <= total; ++i) {
            const auto& op = operations[i];
            for (unsigned j = 0; j <= total; ++j) {
                key = (key << 1) | (operations[j].finish < op.start);
            }
            if (op.action != TaskOrbit::Action::Push) {
                key = (key << 3) | (op.action == TaskOrbit::Action::Empty ? 0 : op.value & 7);
            }
        }
        for (const auto value : fifo) {
            key = (key << 3) | (value & 7);
        }
        if (!seen.insert(key).second) {
            return 1;
        }
        std::vector<TaskOrbit::Operation> h;
        for (unsigned i = 0; i <= total; ++i) {
            h.push_back(operations[i]);
        }
        if (!TaskOrbit::explains(h, std::deque<std::uint64_t>(initial, 77), {fifo.begin(), fifo.end()})) {
            throw std::logic_error("generated legal execution rejected");
        }
        return 1;
    }
    std::uint64_t paths = 0;
    for (unsigned i = 0; i < total; ++i) {
        const auto phase = phases[i];
        const unsigned last = i == 0 ? 3 : 2;
        if (phase > last) {
            continue;
        }
        auto& op = operations[i ? i + 1 : (phase == 2 ? 1 : 0)];
        const bool push = i < producers;
        const bool effect = phase && phase < last;
        if (!phase) {
            op.start = time;
            if (!i) {
                operations[1].start = time;
            }
        } else if (phase == last) {
            op.finish = time;
            if (!i) {
                operations[1].finish = time;
            }
        } else {
            op.thread = i;
            if (push) {
                op.action = TaskOrbit::Action::Push;
                op.value = 2 * i + phase;
                fifo.push_back(op.value);
            } else if (!fifo.empty()) {
                op.action = TaskOrbit::Action::Pop;
                op.value = fifo.front();
                fifo.pop_front();
            } else {
                op.action = TaskOrbit::Action::Empty;
            }
        }
        ++phases[i];
        paths += TaskOrbit::explore(producers, total, time + 1, initial, phases, fifo, operations, seen);
        --phases[i];
        if (effect && push) {
            fifo.pop_back();
        } else if (effect && op.action == TaskOrbit::Action::Pop) {
            fifo.push_front(op.value);
        }
    }
    return paths;
}

/// Exhausts small abstract schedules independently of the queue in one thread.
/// No parameters or return value. Checks exact multinomial totals and oracle acceptance.
TEST(Model, Enumerate) {
    for (unsigned p : {1u, 2u}) {
        for (unsigned c : {1u, 2u}) {
            std::array<TaskOrbit::Operation, 5> ops{};
            for (unsigned n : {0u, 1u, 4u, 5u}) {
                std::deque<std::uint64_t> fifo(n, 77);
                std::unordered_set<std::uint64_t> seen;
                const auto paths = TaskOrbit::explore(p, p + c, 0, n, {}, fifo, ops, seen);
                std::cout << p << "P" << c << "C n=" << n << " histories=" << paths
                          << " distinct=" << seen.size() << '\n';
                EXPECT_THROW(TaskOrbit::explore(p, 5, 0, n, {}, fifo, ops, seen), std::invalid_argument);
                EXPECT_EQ(paths, (std::array{35u, 4200u, 1201200u}[p + c - 2]));
                EXPECT_EQ(fifo.size(), n);
            }
        }
    }
}
}
