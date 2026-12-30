#include <gtest/gtest.h>
#include <cstdlib>
#include "p08/Trial.hpp"
#include "Model.hpp"
#include <sstream>
#include <sys/wait.h>

namespace TaskOrbit::P08 {
struct Script;
inline TaskOrbit::P08::Script* script{};

struct Script {
    bool stale{};
    std::atomic<bool> failed{};
    bool stopped[4]{};
    unsigned next{1};
    std::atomic<bool> hit[5]{};
    std::atomic<bool> resume[4]{};
    std::jthread workers[3];

    /// Installs a single test schedule before creating any workers.
    /// Exclusive process, no arguments or result.
    Script() { TaskOrbit::P08::script = this; }

    /// Releases all pauses and joins existing workers even during partial setup.
    /// Coordinator only after it ceases issuing requests. No inputs or result.
    ~Script() {
        for (unsigned i = 0; i < 4; ++i) release(i);
        for (auto& worker : workers) {
            if (worker.joinable()) worker.join();
        }
        TaskOrbit::P08::script = nullptr;
    }

    /// Releases pause i if present or future. Single controller per event.
    /// Safe during worker execution. Idempotent, no result.
    void release(unsigned i) {
        resume[i].store(true);
        resume[i].notify_all();
    }

    /// Cancels a failed history. Any worker may release all current or future
    /// peers. No arguments or result. Repeated calls are safe.
    void cancel() noexcept {
        failed.store(true);
        for (auto& event : hit) {
            event.store(true);
            event.notify_all();
        }
        for (unsigned i = 0; i < 4; ++i) release(i);
    }

    /// Suspends the first worker at index i until released by its peer.
    /// One writer per index. No result. Requires a live script and matching peer.
    void pause(unsigned i) {
        if (!stopped[i]) {
            stopped[i] = true;
            hit[i].store(true);
            hit[i].notify_all();
            resume[i].wait(false);
        }
    }

    /// Drives a fixed real-thread history from step, ticket and worker id.
    /// Participants may block at distinct latches. No return or external mutation.
    void event(unsigned step, std::uint64_t ticket, int id) {
        if (stale) {
            if (step == 2 && id == 0 && ticket == 0) pause(0);
            if (step == 3 && id == 1 && ticket == 0) pause(1);
            if (step == 6 && id == 3 && ticket == 4) pause(2);
        } else if (step == 1 && ticket < 4 && id == static_cast<int>(ticket % 2)) {
            pause(ticket);
        } else if (step == 4 && id == 0) {
            hit[4].store(true);
            hit[4].notify_all();
        } else if (step == 3 && id == 2 && ticket == next && ticket <= 3) {
            ++next;
            release(ticket - 1);
            hit[ticket + 1].wait(false);
        }
    }
};

/// Inserts value through an exclusive participant id on the shared two-slot queue.
/// Requires the active script. No result. Cancels all peers on worker failure.
void insert(::LPRQueue<std::uint64_t, false, 2, false>& queue, std::uint64_t* value, int id) try {
    queue.enqueue(value, id);
} catch (...) {
    TaskOrbit::P08::script->cancel();
}

/// Uses exclusive participant id to read queue and write the private result slot.
/// Requires the active script. No return. Cancels on failure. Read result after join.
void remove(::LPRQueue<std::uint64_t, false, 2, false>& queue, std::uint64_t*& result, int id) try {
    result = queue.dequeue(id);
} catch (...) {
    TaskOrbit::P08::script->cancel();
}

struct Replay {
    ::LPRQueue<std::uint64_t, false, 2, false>* ring{};
    ::FAAArrayQueue<std::uint64_t, false, 2, false>* array{};
    std::uint64_t words[4]{11, 22, 33, 44};
    unsigned cancel{}, links{}, scenario{}, snapshots{};
    std::uint64_t* old{};
};
inline thread_local TaskOrbit::P08::Replay replay;

void probe(unsigned step, std::uint64_t ticket, int id) {
    if (TaskOrbit::P08::script) TaskOrbit::P08::script->event(step, ticket, id);
    auto& r = TaskOrbit::P08::replay;
    if (step == 5 && r.array && id == 1 && r.scenario == 5) {
        r.scenario = 0;
        r.array->enqueue(&r.words[1], 2);
        EXPECT_EQ(r.array->dequeue(3), &r.words[0]);
    }
    if (step == 4 && r.array && r.scenario == 4) {
        ++r.links;
        for (int i = 0; i < 3; ++i) EXPECT_EQ(r.array->dequeue(1), &r.words[i]);
    }
    if (!r.ring) return;
    if (step == 4) ++r.links;
    if (r.scenario == 1 && step == 1 && id == 0 && r.cancel < 2) {
        ++r.cancel;
        EXPECT_EQ(r.ring->dequeue(1), nullptr);
    }
    if (r.scenario == 2 && step == 2 && id == 0 && ticket == 0) {
        r.old = r.ring->dequeue(1);
    }
    if (r.scenario == 2 && step == 3 && id == 1) {
        if (ticket == 4) ++r.snapshots;
        if (ticket == 0 && !r.cancel++) {
            r.ring->enqueue(&r.words[1], 2);
            EXPECT_EQ(r.ring->dequeue(3), &r.words[1]);
            r.ring->enqueue(&r.words[2], 2);
            EXPECT_EQ(r.ring->dequeue(3), &r.words[2]);
            r.ring->enqueue(&r.words[3], 2);
        }
    }
    if (r.scenario == 3 && step == 4 && id == 0) {
        EXPECT_EQ(r.ring->dequeue(1), &r.words[0]);
        EXPECT_EQ(r.ring->dequeue(1), &r.words[1]);
        EXPECT_EQ(r.ring->dequeue(1), &r.words[2]);
    }
}
}

/// Forces two writers to lose alternating tickets while one dequeue remains pending.
/// Requires exclusive script installation and three worker ids. No inputs or result.
TEST(P08, BoundedClose) {
    auto q = std::make_unique<::LPRQueue<std::uint64_t, false, 2, false>>(3);
    std::uint64_t a = 1, b = 2;
    TaskOrbit::P08::Script schedule;
    schedule.workers[0] = std::jthread(TaskOrbit::P08::insert, std::ref(*q), &a, 0);
    schedule.hit[0].wait(false);
    schedule.workers[1] = std::jthread(TaskOrbit::P08::insert, std::ref(*q), &b, 1);
    schedule.hit[1].wait(false);
    EXPECT_EQ(q->dequeue(2), &a);
    schedule.release(3);
    schedule.workers[0].join();
    schedule.workers[1].join();
    ASSERT_FALSE(schedule.failed.load());
    EXPECT_TRUE(schedule.hit[4].load());
    EXPECT_EQ(q->dequeue(2), &b);
    EXPECT_EQ(q->dequeue(2), nullptr);
}

/// Holds a reader across two cycles while a later reader has claimed the new value.
/// Requires exclusive script installation and four ids. No inputs or return.
TEST(P08, StaleReader) {
    auto q = std::make_unique<::LPRQueue<std::uint64_t, false, 2, false>>(4);
    std::uint64_t words[]{1, 2, 3, 4};
    std::uint64_t* old = words;
    std::uint64_t* fresh = nullptr;
    TaskOrbit::P08::Script schedule;
    schedule.stale = true;
    schedule.workers[0] = std::jthread(TaskOrbit::P08::insert, std::ref(*q), words, 0);
    schedule.hit[0].wait(false);
    schedule.workers[1] = std::jthread(TaskOrbit::P08::remove, std::ref(*q), std::ref(old), 1);
    schedule.hit[1].wait(false);
    q->enqueue(&words[1], 2);
    EXPECT_EQ(q->dequeue(3), &words[1]);
    q->enqueue(&words[2], 2);
    EXPECT_EQ(q->dequeue(3), &words[2]);
    q->enqueue(&words[3], 2);
    schedule.workers[2] = std::jthread(TaskOrbit::P08::remove, std::ref(*q), std::ref(fresh), 3);
    schedule.hit[2].wait(false);
    schedule.release(1);
    schedule.workers[1].join();
    schedule.release(2);
    schedule.workers[2].join();
    schedule.release(0);
    schedule.workers[0].join();
    ASSERT_FALSE(schedule.failed.load());
    EXPECT_EQ(old, nullptr);
    EXPECT_EQ(fresh, &words[3]);
    EXPECT_EQ(q->dequeue(1), &words[0]);
    EXPECT_EQ(q->dequeue(1), nullptr);
}

/// Replays cancellation below capacity, stale snapshots and a lagging tail.
/// Single test thread simulates distinct participants. No arguments or result.
TEST(P08, ProgressAndEpoch) {
    for (unsigned scenario = 1; scenario <= 3; ++scenario) {
        auto queue = std::make_unique<::LPRQueue<std::uint64_t, false, 2, false>>(4);
        auto& r = TaskOrbit::P08::replay;
        r = {};
        r.ring = queue.get();
        r.scenario = scenario;
        queue->enqueue(&r.words[0], 0);
        if (scenario == 1) {
            EXPECT_EQ(r.cancel, 2u);
            EXPECT_EQ(r.links, 1u);
            EXPECT_EQ(queue->dequeue(1), &r.words[0]);
        } else if (scenario == 2) {
            EXPECT_EQ(r.snapshots, 1u);
            EXPECT_EQ(r.old, &r.words[3]);
            EXPECT_EQ(queue->dequeue(1), &r.words[0]);
        } else {
            queue->enqueue(&r.words[1], 0);
            queue->enqueue(&r.words[2], 0);
            EXPECT_EQ(r.links, 1u);
        }
        EXPECT_EQ(queue->dequeue(2), nullptr);
        r.ring = nullptr;
    }
}

/// Forces a lagging FAA tail and an overlapping nonempty queue observation.
/// One test thread invokes distinct worker ids at exact steps. No inputs or result.
TEST(P08, HeadBeforeTail) {
    for (unsigned i : {4u, 5u}) {
        auto q = std::make_unique<::FAAArrayQueue<std::uint64_t, false, 2, false>>(4);
        auto& r = TaskOrbit::P08::replay;
        r = {};
        r.scenario = i;
        r.array = q.get();
        q->enqueue(&r.words[0], 0);
        if (i == 4) {
            q->enqueue(&r.words[1], 0);
            q->enqueue(&r.words[2], 0);
            EXPECT_EQ(r.links, 1u);
        } else {
            EXPECT_EQ(q->dequeue(1), &r.words[1]);
        }
        EXPECT_EQ(q->dequeue(0), nullptr);
        r.array = nullptr;
    }
}

/// Checks global quotas including partial final waves with idle workers.
/// Private arithmetic, no arguments or return.
TEST(P08, Quotas) {
    for (auto n : {1u, 4u, 7u, 32u, 48u, 127u}) {
        for (auto items : {8193u, 10000000u}) {
            std::vector<unsigned> totals(n);
            for (unsigned base = 0; base < items; base += 8192) {
                const auto chunk = std::min(8192u, items - base);
                for (unsigned i = 0; i < n; ++i) {
                    const auto j = TaskOrbit::P08::slot(base, n, i);
                    totals[i] += TaskOrbit::P08::offset(chunk, n, j + 1) -
                                 TaskOrbit::P08::offset(chunk, n, j);
                }
            }
            for (unsigned i = 0; i < n; ++i) EXPECT_EQ(totals[i], items / n + (i < items % n));
        }
    }
}

/// Checks valid extremes and invalid scenario arguments before creating threads.
/// Independent immutable cases. No arguments or return value.
TEST(P08, Options) {
    const char* args[]{"test", "lprq", "wave", "127", "1", "10000000", "4294967295",
                       "sample", "60", "300"};
    EXPECT_EQ(TaskOrbit::P08::options(10, args).seed, UINT32_MAX);
    EXPECT_THROW(TaskOrbit::P08::options(9, args), std::invalid_argument);
    EXPECT_THROW(TaskOrbit::P08::options(11, args), std::invalid_argument);
    const char* high[]{"", "", "", "128", "128", "10000001", "4294967296", "", "61", "301"};
    for (auto i : {3, 4, 5, 6, 8, 9}) {
        const auto saved = args[i];
        args[i] = high[i];
        EXPECT_THROW(TaskOrbit::P08::options(10, args), std::invalid_argument);
        args[i] = saved;
    }
    for (auto i : {1, 2, 3, 4, 5, 6, 7, 8, 9}) {
        const auto saved = args[i];
        args[i] = "bad";
        EXPECT_THROW(TaskOrbit::P08::options(10, args), std::invalid_argument);
        args[i] = saved;
    }
    args[4] = "2";
    EXPECT_THROW(TaskOrbit::P08::options(10, args), std::invalid_argument);
    args[3] = "1";
    args[5] = "1";
    EXPECT_THROW(TaskOrbit::P08::options(10, args), std::invalid_argument);
    args[4] = "1";
    args[8] = args[9] = args[6] = "0";
    EXPECT_EQ(TaskOrbit::P08::options(10, args).items, 1u);
    args[2] = "native";
    for (auto mode : {"audit", "clean", "sample"}) {
        args[7] = mode;
        const auto result = TaskOrbit::P08::options(10, args);
        EXPECT_EQ(result.mode, mode);
        EXPECT_EQ(result.pattern, "native");
        EXPECT_EQ(result.seed, 0u);
    }
}

/// Checks remainder allocation, wrong-wave and duplicate IDs, and timestamp ties.
/// Single coordinator. No arguments or return value.
TEST(P08, Ledger) {
    EXPECT_EQ(TaskOrbit::P08::offset(5, 3, 0), 0u);
    EXPECT_EQ(TaskOrbit::P08::offset(5, 3, 1), 2u);
    EXPECT_EQ(TaskOrbit::P08::offset(5, 3, 3), 5u);
    EXPECT_EQ(TaskOrbit::P08::offset(1, 3, 2), 1u);
    std::array<std::uint64_t, 4> data{1, 0, 3, 2};
    EXPECT_TRUE(TaskOrbit::P08::exact(data, 0, 2));
    EXPECT_FALSE(TaskOrbit::P08::exact(data, 0, 0));
    EXPECT_FALSE(TaskOrbit::P08::exact({}, 0, 1));
    EXPECT_FALSE(TaskOrbit::P08::exact(data, 2, 2));
    EXPECT_TRUE(TaskOrbit::P08::exact(data, 2, 4));
    data[2] = 2;
    EXPECT_FALSE(TaskOrbit::P08::exact(data, 0, 4));
    data[2] = UINT64_MAX;
    EXPECT_FALSE(TaskOrbit::P08::exact(data, 0, 4));
    const std::uint64_t a[]{1, 2, 3}, b[]{2, 4, 5};
    EXPECT_EQ(TaskOrbit::P08::peak(a, b), 2);
    EXPECT_EQ(TaskOrbit::P08::peak(b, a), 0);
    EXPECT_EQ(TaskOrbit::P08::peak({}, {}), 0);
}

/// Checks sample thresholds and merged success, failure and all-call statistics.
/// Private samples, no arguments or return value.
TEST(P08, Tails) {
    TaskOrbit::P08::Times a, b;
    EXPECT_EQ(a.percentile(500), -1);
    for (unsigned i = 0; i < 9999; ++i) a.record(5);
    EXPECT_EQ(a.percentile(990), -1);
    b.record(9);
    a.merge(b);
    EXPECT_EQ(a.percentile(990), 5);
    EXPECT_EQ(a.maximum, 9u);
    for (unsigned i = 10000; i < 99999; ++i) a.record(6);
    EXPECT_EQ(a.percentile(999), -1);
    a.record(8);
    EXPECT_EQ(a.percentile(999), 6);
    EXPECT_EQ(a.percentile(0), -1);
    EXPECT_EQ(a.percentile(1001), -1);
    EXPECT_EQ(a.percentile(1000), 9);
    TaskOrbit::P08::Times bands;
    for (unsigned i = 0; i < 100000; ++i) {
        bands.record(i < 50000 ? 1 : i < 90000 ? 2 : i < 95000 ? 3 :
                     i < 99000 ? 4 : i < 99900 ? 5 : 6);
    }
    EXPECT_EQ(bands.percentile(500), 1);
    EXPECT_EQ(bands.percentile(900), 2);
    EXPECT_EQ(bands.percentile(950), 3);
    EXPECT_EQ(bands.percentile(990), 4);
    EXPECT_EQ(bands.percentile(999), 5);
    TaskOrbit::P08::Result result;
    TaskOrbit::P08::Record r;
    r.success.record(1);
    r.failure.record(7);
    r.digest.accept(1);
    r.calls = 2;
    result.add(r, true);
    result.add(r, false);
    result.ns = 42;
    std::ostringstream out;
    result.print(out);
    EXPECT_EQ(out.str().substr(0, out.str().find("total,")),
              "latency,push,1,1,1,1,1,-1,-1,1\n"
              "latency,pop,1,1,1,1,1,-1,-1,1\n"
              "latency,pressure,1,7,7,7,7,-1,-1,7\n"
              "latency,empty,1,7,7,7,7,-1,-1,7\n"
              "latency,write_all,2,4,1,7,7,-1,-1,7\n"
              "latency,read_all,2,4,1,7,7,-1,-1,7\n"
              "latency,all,4,4,1,7,7,-1,-1,7\n");
    EXPECT_NE(out.str().find("total,1,1,2,2,1,1,"), std::string::npos);
}

namespace TaskOrbit::P08 {
/// Checks one adapter with concurrent peers, partial waves and native accounting.
/// No parameters or return. Independent queues only. Test failures use GTest.
template<class Queue>
void checkRun() {
    for (auto mode : {"clean", "sample", "audit"}) {
        const TaskOrbit::P08::Options o{"test", std::string_view(mode) == "audit" ? "native" : "wave",
                                        3, 2, 32769, 101, mode, 0, 0};
        std::ostringstream out;
        TaskOrbit::P08::measure<Queue>(o, out);
        const auto text = out.str();
        EXPECT_NE(text.find("total,32769,32769,"), std::string::npos);
        EXPECT_EQ(text.find("peak,") != std::string::npos, o.mode == "audit");
        EXPECT_EQ(text.find("latency,pop,0,") != std::string::npos, o.mode != "sample");
    }
}

}

namespace TaskOrbit::P08 {
/// Fills both fixed-budget adapters, retries the refused item after draining,
/// and checks FIFO through wrap or reuse. Private fixture. No arguments or result.
template<class Queue>
void fill() {
    Queue q(2);
    std::vector<std::uint64_t> data(TaskOrbit::P08::budget + 1);
    auto* word = data.data();
    EXPECT_FALSE(TaskOrbit::P08::transfer(q, false, word, 1));
    EXPECT_EQ(word, nullptr);
    for (auto& value : std::span(data).first(TaskOrbit::P08::budget)) {
        word = &value;
        ASSERT_TRUE(TaskOrbit::P08::transfer(q, true, word, 0));
    }
    word = &data.back();
    EXPECT_FALSE(TaskOrbit::P08::transfer(q, true, word, 0));
    EXPECT_EQ(word, &data.back());
    for (unsigned i = 0; i < TaskOrbit::P08::budget; ++i) {
        ASSERT_EQ(q.dequeue(1), &data[i]);
    }
    EXPECT_TRUE(TaskOrbit::P08::transfer(q, true, word, 0));
    EXPECT_EQ(q.dequeue(1), &data.back());
    EXPECT_EQ(q.dequeue(1), nullptr);
}
}

/// Checks empty, capacity, rejection and retry with isolated adapters.
/// No shared state, arguments or result.
TEST(P08, Budget) {
    TaskOrbit::P08::fill<TaskOrbit::P08::Orbit>();
    TaskOrbit::P08::fill<TaskOrbit::P08::Mutex>();
}

/// Verifies all five backends with fresh workers, queues and scratch memory.
/// Isolated process, no arguments or return value.
TEST(P08, Backends) {
    TaskOrbit::P08::checkRun<::LPRQueue<std::uint64_t, false, 1024, true>>();
    TaskOrbit::P08::checkRun<::FAAArrayQueue<std::uint64_t, false, 1024, true>>();
    TaskOrbit::P08::checkRun<TaskOrbit::P08::Orbit>();
    TaskOrbit::P08::checkRun<TaskOrbit::P08::Mutex>();
    TaskOrbit::P08::checkRun<TaskOrbit::P08::Direct>();
}

/// Checks command dispatch, independent calibration modes and rejected inputs.
/// Requires the build directory as cwd and exclusive output. No inputs or result.
TEST(P08, Commands) {
    for (const auto* queue : {"control", "mutex", "orbit", "lprq", "faa"}) {
        const auto command = std::string("./TaskOrbitP08 ") + queue + " wave 1 1 32768 3 sample 0 0";
        EXPECT_EQ(std::system(command.c_str()), 0);
    }
    const auto code = std::system("./TaskOrbitP08 unknown native 1 1 10 0 clean 0 0");
    ASSERT_NE(code, -1);
    ASSERT_TRUE(WIFEXITED(code));
    EXPECT_EQ(WEXITSTATUS(code), 2);
}

/// Simulates cancellation with a paused peer. The current script is exclusive.
/// No arguments or result. Both current and future waits must be released.
TEST(P08, Cancelled) {
    TaskOrbit::P08::Script s;
    s.workers[0] = std::jthread(&TaskOrbit::P08::Script::pause, &s, 0);
    s.hit[0].wait(false);
    s.cancel();
    s.workers[0].join();
    s.cancel();
    s.pause(3);
    EXPECT_TRUE(s.failed.load());
    for (auto& event : s.hit) EXPECT_TRUE(event.load());
    for (auto& gate : s.resume) EXPECT_TRUE(gate.load());
}

/// Exercises partial script startup with no second worker. One test owns the hook.
/// No inputs or return. Scope exit must release and join the first producer.
TEST(P08, MissingPeer) {
    auto q = std::make_unique<::LPRQueue<std::uint64_t, false, 2, false>>(3);
    std::uint64_t value = 42;
    {
        TaskOrbit::P08::Script s;
        s.workers[0] = std::jthread(TaskOrbit::P08::insert, std::ref(*q), &value, 0);
        s.hit[0].wait(false);
    }
    EXPECT_EQ(TaskOrbit::P08::script, nullptr);
    EXPECT_EQ(q->dequeue(1), &value);
}

namespace TaskOrbit::P08 {
/// Records two real operations for worker id after the common gate. Each writer
/// publishes from its private pair in words. Uses queue and clock concurrently.
/// Only this worker writes its history. No result. A zero finish records failure.
template<class Queue>
void tracePair(Queue& queue, std::barrier<>& gate, std::atomic<std::uint64_t>& clock,
               TaskOrbit::Operation* history, std::uint64_t* words, unsigned id, bool writer) {
    gate.arrive_and_wait();
    for (unsigned i = 0; i < 2; ++i) {
        auto* p = words + i;
        auto& op = history[i];
        op.thread = id;
        op.start = ++clock;
        try {
            if (writer) queue.enqueue(p, id);
            else p = queue.dequeue(id);
        } catch (...) {
            op.finish = 0;
            return;
        }
        op.finish = ++clock;
        op.action = writer ? TaskOrbit::Action::Push :
                    p ? TaskOrbit::Action::Pop : TaskOrbit::Action::Empty;
        op.value = reinterpret_cast<std::uintptr_t>(p);
    }
}

/// Validates 4000 concurrent histories against the independent sequential oracle.
/// Exclusive fixture. No parameters or return. Reports the first inconsistent trace.
template<class Queue>
void histories() {
    for (unsigned p : {1u, 2u}) {
        for (unsigned c : {1u, 2u}) {
            const auto count = p + c;
            for (unsigned round = 0; round < 1000; ++round) {
                std::array<std::uint64_t, 13> words{};
                auto queue = std::make_unique<Queue>(count);
                std::deque<std::uint64_t> initial;
                const auto filled = std::array{0u, 1u, 4u, 5u}[round % 4];
                for (unsigned i = 0; i < filled; ++i) {
                    initial.push_back(reinterpret_cast<std::uintptr_t>(&words[i]));
                    queue->enqueue(&words[i], 0);
                }
                std::vector<TaskOrbit::Operation> history(2 * count);
                std::atomic<std::uint64_t> clock{};
                std::barrier gate(count);
                std::vector<std::jthread> threads;
                threads.reserve(count);
                try {
                    for (unsigned id = 0; id < count; ++id) {
                        threads.emplace_back(TaskOrbit::P08::tracePair<Queue>, std::ref(*queue),
                            std::ref(gate), std::ref(clock), history.data() + 2 * id,
                            words.data() + 5 + 2 * id, id, id < p);
                    }
                } catch (...) {
                    for (auto i = threads.size(); i < count; ++i) gate.arrive_and_drop();
                    throw;
                }
                threads.clear();
                for (const auto& op : history) {
                    ASSERT_NE(op.finish, 0u) << "worker " << op.thread << " round " << round;
                }
                std::vector<std::uint64_t> drain;
                while (const auto value = queue->dequeue(0)) {
                    drain.push_back(reinterpret_cast<std::uintptr_t>(value));
                    if (drain.size() > filled + 2 * p) break;
                }
                if (drain.size() > filled + 2 * p || !TaskOrbit::explains(history, initial, drain)) {
                    for (const auto& op : history) {
                        std::cerr << op.start << ',' << op.finish << ',' << op.thread << ','
                                  << static_cast<int>(op.action) << ',' << op.value << '\n';
                    }
                    FAIL() << p << "P " << c << "C round " << round
                           << " initial " << ::testing::PrintToString(initial)
                           << " drain " << ::testing::PrintToString(drain);
                }
            }
        }
    }
}
}

/// Checks LPRQ with four-cell segments, including a nonempty second segment.
/// Isolated process. No arguments or result.
TEST(P08, LprqHistories) {
    TaskOrbit::P08::histories<::LPRQueue<std::uint64_t, false, 4, true>>();
}

/// Checks FAAArrayQueue under the identical history model and segment size.
/// Isolated process. No arguments or result.
TEST(P08, FaaHistories) {
    TaskOrbit::P08::histories<::FAAArrayQueue<std::uint64_t, false, 4, true>>();
}
