#pragma once

#include "Metrics.hpp"
#include <TaskOrbit/LockFreeQueue.hpp>
#ifdef TASKORBIT_TRACE
#include "Segment.hpp"
#endif
#include <atomic>
#include <cstdlib>
#include <ctime>
#include <iomanip>
#include <iostream>
#include <latch>
#include <mutex>
#include <random>
#include <thread>

#ifdef TASKORBIT_TRACE
namespace TaskOrbit::Detail {
struct Inspect {
    /// Samples only atomic directory states of a live queue, concurrently with data operations.
    /// Returns Free, InUse, Retired and Checking counts, not a simultaneous snapshot.
    static std::array<std::uint64_t, 4> resources(const TaskOrbit::LockFreeQueue& queue) noexcept {
        std::array<std::uint64_t, 4> counts{};
        const auto ready = queue.ready_.load();
        for (std::uint64_t i = 0; i < ready; ++i) {
            ++counts[queue.entries_[i].state.load()];
        }
        return counts;
    }
};
}
#endif

namespace TaskOrbit {
struct Parameters {
    std::string_view mode;
    unsigned producers, consumers, capacity, initial, limit, input, output, seed,
             warm, seconds, rate, sample;
    std::string_view profile;
};

struct Window {
    std::uint64_t pushed{}, popped{}, writes{}, reads{}, empty{}, pressure{}, partial{}, affected{};
    TaskOrbit::Histogram latency;

    /// Merges immutable source statistics into an exclusive window after joins.
    /// No return value.
    void merge(const TaskOrbit::Window& source) {
        pushed += source.pushed;
        popped += source.popped;
        writes += source.writes;
        reads += source.reads;
        empty += source.empty;
        pressure += source.pressure;
        partial += source.partial;
        affected += source.affected;
        latency.add(source.latency);
    }
};

struct Sample {
    TaskOrbit::Digest in, out;
    TaskOrbit::Histogram push, pop, front, back;
    std::vector<TaskOrbit::Window> windows;
    std::uint64_t firstAfter{};
#ifdef TASKORBIT_TRACE
    TaskOrbit::Histogram growth, preparing;
    std::uint64_t width{}, fqRetry{}, aqRetry{}, fqHelp{}, aqHelp{}, begin{}, prepared{}, links{}, rollbacks{}, scans{}, reclaimed{}, retired{},
                  blocked{}, retries{}, helps{};
    inline static thread_local TaskOrbit::Sample* current = nullptr;

    /// Records event and ring width, ignoring the second coordinate, on diagnostic builds.
    /// Only the owning worker writes this sample. No return value.
    static void observe(TaskOrbit::Detail::Event event, std::uint64_t width, std::uint64_t) noexcept {
        auto& s = *TaskOrbit::Sample::current;
        if (event == TaskOrbit::Detail::Event::Scan) {
            ++s.scans;
            if (!s.begin) {
                s.begin = TaskOrbit::now();
            }
        } else if (event == TaskOrbit::Detail::Event::Prepared) {
            s.prepared = TaskOrbit::now();
            s.preparing.record(s.prepared - s.begin);
        } else if (event == TaskOrbit::Detail::Event::Linked) {
            s.growth.record(TaskOrbit::now() - s.begin);
            ++s.links;
        } else {
            s.rollbacks += event == TaskOrbit::Detail::Event::Rollback;
            s.reclaimed += event == TaskOrbit::Detail::Event::Reuse;
            s.retired += event == TaskOrbit::Detail::Event::Retired;
            s.blocked += event == TaskOrbit::Detail::Event::Blocked;
            if (event == TaskOrbit::Detail::Event::Retry) {
                ++(width == s.width ? s.fqRetry : s.aqRetry);
            }
            if (event == TaskOrbit::Detail::Event::Help) {
                ++(width == s.width ? s.fqHelp : s.aqHelp);
            }
            s.retries += event == TaskOrbit::Detail::Event::Retry;
            s.helps += event == TaskOrbit::Detail::Event::Help;
        }
        if (event == TaskOrbit::Detail::Event::Release) {
            s.begin = 0;
        }
    }
#endif
};

struct Control {
    std::mutex mutex;
    std::vector<std::uint64_t> data;
    std::size_t head{}, used{};

    /// Transfers count words from or to buffer according to write under a mutex.
    /// Concurrent, can block on the mutex. Returns the accepted prefix length.
    std::size_t transfer(bool write, std::uint64_t* buffer, std::size_t count) {
        std::lock_guard<std::mutex> lock(mutex);
        const auto n = std::min(count, write ? data.size() - used : used);
        for (std::size_t j = 0; j < n; ++j) {
            if (write) {
                data[(head + used++) % data.size()] = buffer[j];
            } else {
                buffer[j] = data[head];
                head = (head + 1) % data.size();
                --used;
            }
        }
        return n;
    }
};

struct Measurement {
    TaskOrbit::Parameters args;
    TaskOrbit::Plan plan;
    std::optional<TaskOrbit::LockFreeQueue> queue;
    TaskOrbit::Control reference;
    std::vector<TaskOrbit::Sample> samples;
    std::latch ready, go{1};
    std::atomic<unsigned> phase{}, pending, running{}, heartbeat{};
    std::atomic<bool> reserved{};
    std::atomic<bool> stop{}, failed{};
    std::uint64_t start{}, key, reserveStart{}, reserveEnd{}, allocationTime{}, cpuStart{};
    unsigned prepared{};

    /// Preallocates a private measurement for validated parameters p.
    /// Exclusive setup. No return value. May throw on allocation or bad dimensions.
    explicit Measurement(TaskOrbit::Parameters p)
        : args(p), plan(p.seconds, p.rate, p.profile),
          samples(p.producers + p.consumers), ready(samples.size()), pending(p.producers),
          key(TaskOrbit::mix(p.seed)) {
        const auto begin = TaskOrbit::now();
        if (p.mode == "mutex") {
            reference.data.resize(std::size_t(p.capacity) * p.initial);
        } else if (p.mode != "control") {
            queue.emplace(p.capacity, samples.size(), p.limit, p.initial);
        }
        allocationTime = TaskOrbit::now() - begin;
        for (auto& s : samples) {
            s.windows.resize(p.seconds + 1);
        }
    }

    /// Sends or receives a prefix of n mutable words using worker-private token.
    /// Distinct tokens required. Returns completed length. Mutex mode may block.
    std::size_t transfer(TaskOrbit::Participant* token, bool write, std::uint64_t* words,
                         std::size_t n) {
        if (!token) {
            return args.mode == "control" ? n : reference.transfer(write, words, n);
        }
        TaskOrbit::Batch result{};
        if (args.mode == "single" || args.mode == "pair") {
            const auto status = write ? queue->tryPush(*token, words[0]) : queue->tryPop(*token, words[0]);
            result = {status == TaskOrbit::Status::Ok ? 1u : 0u, status};
        } else {
            result = write ? queue->tryPushBulk(*token, {words, n}) :
                             queue->tryPopBulk(*token, {words, n});
        }
        if (result.count > n || result.status != (result.count == n ? TaskOrbit::Status::Ok :
            (write ? TaskOrbit::Status::NoSegment : TaskOrbit::Status::Empty))) {
            failed.store(true);
            return 0;
        }
        return result.count;
    }

    /// Runs worker id from a common start with private token, buffers and ledgers.
    /// Waits for go. No return value. Marks invalid measurements on delivery errors.
    void work(unsigned id) {
        auto token = queue ? queue->tryRegister() : std::optional<TaskOrbit::Participant>{};
        auto& s = samples[id];
#ifdef TASKORBIT_TRACE
        s.width = args.capacity;
        TaskOrbit::Sample::current = &s;
        TaskOrbit::Detail::observer = TaskOrbit::Sample::observe;
#endif
        const bool writer = id < args.producers;
        const bool paired = args.mode == "control" || args.mode == "pair";
        std::array<std::uint64_t, 256> words{};
        std::array<bool, 4096> probes{};
        std::array<std::uint64_t, 4096> input{};
        for (unsigned j = 0; j < input.size(); ++j) {
            input[j] = key ^ j;
        }
        std::minstd_rand random(args.seed + id);
        for (auto& bit : probes) {
            bit = args.sample && random() % args.sample == 0;
        }
        if (queue && !token) {
            failed.store(true);
        }
        ready.count_down();
        go.wait();
        std::uint64_t next = id + 1, lastBlocked = 0, attempts = 0;
        unsigned announced = UINT32_MAX;
        bool draining = false;
        while (!failed.load() && !stop.load()) {
            const auto tick = phase.load();
            std::uint64_t n = writer ? args.input : args.output;
            if (writer && args.rate) {
                if (next > plan.cumulative.back()) {
                    break;
                }
                const auto available = plan.due(TaskOrbit::now() - start);
                if (next > available) {
                    continue;
                }
                n = std::min(n, 1 + (available - next) / args.producers);
            } else if (writer && tick >= args.seconds) {
                break;
            }
            if (writer) {
                for (unsigned j = 0; j < n; ++j) {
                    const auto sequence = next + j * args.producers;
                    words[j] = input[sequence & 4095] ^ (sequence & ~std::uint64_t{4095});
                }
            }
            const bool probe = probes[attempts++ % probes.size()];
            const auto begin = probe ? TaskOrbit::now() : 0;
            const auto count = transfer(token ? &*token : nullptr, writer, words.data(), n);
            const bool timed = args.rate || probe || args.initial != args.limit;
            auto finish = timed ? TaskOrbit::now() - start : 0;
            auto slot = timed ? std::min<std::uint64_t>(args.seconds, finish / 1000000000)
                                    : phase.load();
            auto& w = s.windows[slot];
            if (probe && slot < args.seconds) {
                (writer ? s.push : s.pop).record(finish + start - begin);
            }
            w.partial += count && count < n;
            if (writer) {
                ++w.writes;
                w.pushed += count;
                if (args.initial != args.limit && !s.firstAfter && count &&
                    reserved.load() && finish >= reserveEnd) {
                    s.firstAfter = finish;
                }
                for (unsigned i = 0; i < count; ++i) {
                    s.in.accept(words[i]);
                }
                next += count * args.producers;
                if (count < n) {
                    ++w.pressure;
                    w.affected += next != lastBlocked;
                    lastBlocked = next;
                }
                if (!paired) {
                    continue;
                }
                const auto readStart = probe ? TaskOrbit::now() : 0;
                if (args.mode == "pair" && count && transfer(&*token, false, words.data(), 1) != 1) {
                    failed.store(true);
                    break;
                }
                finish = timed ? TaskOrbit::now() - start : 0;
                slot = timed ? std::min<std::uint64_t>(args.seconds, finish / 1000000000) : phase.load();
                if (probe && slot < args.seconds) {
                    s.pop.record(finish + start - readStart);
                }
            }
            auto& read = s.windows[slot];
            ++read.reads;
            read.popped += count;
            read.empty += !writer && count < n;
            if (count && announced != tick) {
                heartbeat.fetch_add(1, std::memory_order_relaxed);
                announced = tick;
            }
            for (unsigned i = 0; i < count; ++i) {
                s.out.accept(words[i]);
                if (args.rate && probes[((words[i] ^ key) + id) % probes.size()]) {
                    const auto scheduled = plan.arrival(words[i] ^ key);
                    if (!scheduled || scheduled > finish) {
                        failed.store(true);
                        break;
                    }
                    read.latency.record(finish - scheduled);
                    if (slot < args.seconds && i == 0) {
                        s.front.record(finish - scheduled);
                    }
                    if (slot < args.seconds && i + 1 == count) {
                        s.back.record(finish - scheduled);
                    }
                }
            }
            if (!writer && !count && !pending.load()) {
                if (draining) {
                    break;
                }
                draining = true;
            }
        }
        if (writer) {
            pending.fetch_sub(1);
        }
        running.fetch_sub(1);
    }

    /// Starts and joins workers, adding segments once at midpoint if requested.
    /// Sole controller. Set report for measured output. Returns true only after exact final digest checks.
    bool run(bool report) {
        running.store(samples.size());
        std::vector<std::uint64_t> boundaries(args.seconds + 1);
#ifdef TASKORBIT_TRACE
        std::vector<std::array<std::uint64_t, 4>> resources(args.seconds + 1);
#endif
        std::vector<std::jthread> threads;
        try {
            for (unsigned i = 0; i < samples.size(); ++i) {
                threads.emplace_back(&TaskOrbit::Measurement::work, this, i);
            }
        } catch (...) {
            failed.store(true);
            go.count_down();
            throw;
        }
        unsigned stalled = 0, previous = 0;
        ready.wait();
        cpuStart = std::clock();
        start = TaskOrbit::now();
        go.count_down();
        for (unsigned i = 1; i <= args.seconds; ++i) {
            const auto target = start + i * 1000000000ull;
            const auto now = TaskOrbit::now();
            if (target > now) {
                std::this_thread::sleep_for(std::chrono::nanoseconds(target - now));
            }
            phase.store(i);
            boundaries[i - 1] = TaskOrbit::now() - start;
#ifdef TASKORBIT_TRACE
            if (queue) {
                resources[i - 1] = TaskOrbit::Detail::Inspect::resources(*queue);
            }
#endif
            const auto current = heartbeat.load();
            stalled = current == previous ? stalled + 1 : 0;
            previous = current;
            if (stalled >= 10 && !failed.load()) {
                std::cerr << "stalled at second " << i << " pending=" << pending.load() << std::endl;
                std::abort();
            }
            if (i == args.seconds / 2 && args.initial < args.limit) {
                reserveStart = TaskOrbit::now() - start;
                const auto result = queue->reserveSegments(args.limit);
                reserveEnd = TaskOrbit::now() - start;
                prepared = result.ready;
                reserved.store(true);
                if (result.status != TaskOrbit::Status::Ok) {
                    failed.store(true);
                }
            }
            if (failed.load()) {
                break;
            }
        }
        const double windowCpu = double(std::clock() - cpuStart) / CLOCKS_PER_SEC;
        while (running.load() && !failed.load()) {
            if (TaskOrbit::now() - start > (args.seconds + 120ull) * 1000000000) {
                stop.store(true);
                failed.store(true);
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        threads.clear();
        const auto elapsed = TaskOrbit::now() - start;
        boundaries.back() = elapsed;
#ifdef TASKORBIT_TRACE
        if (queue) {
            resources.back() = TaskOrbit::Detail::Inspect::resources(*queue);
        }
#endif
        const double cpu = double(std::clock() - cpuStart) / CLOCKS_PER_SEC;
        std::vector<TaskOrbit::Window> windows(args.seconds + 1);
        TaskOrbit::Histogram push, pop, front, back;
        TaskOrbit::Digest sent, got;
        std::uint64_t first = UINT64_MAX, minimum = UINT64_MAX, maximum = 0;
        for (const auto& s : samples) {
            sent.add(s.in);
            got.add(s.out);
            push.add(s.push);
            pop.add(s.pop);
            front.add(s.front);
            back.add(s.back);
            const auto delivered = std::max(s.in.count, s.out.count);
            minimum = std::min(minimum, delivered);
            maximum = std::max(maximum, delivered);
            if (s.firstAfter) {
                first = std::min(first, s.firstAfter);
            }
            for (unsigned i = 0; i <= args.seconds; ++i) {
                windows[i].merge(s.windows[i]);
            }
        }
        const bool valid = !failed.load() && sent == got && sent.count &&
            (!args.rate || sent.count == plan.cumulative.back()) &&
            elapsed <= (args.seconds + 120ull) * 1000000000;
        if (report || !valid) {
#ifdef TASKORBIT_TRACE
            TaskOrbit::Histogram preparedTimes, growthTimes;
            std::cout << "thread,links,rollbacks,scans,reused,retired,blocked,retries,helps,prepare99_ns,growth99_ns,fq_retry,aq_retry,fq_help,aq_help\n";
            for (unsigned i = 0; i < samples.size(); ++i) {
                const auto& s = samples[i];
                preparedTimes.add(s.preparing);
                growthTimes.add(s.growth);
                std::cout << i << ',' << s.links << ',' << s.rollbacks << ',' << s.scans << ','
                          << s.reclaimed << ',' << s.retired << ',' << s.blocked << ',' << s.retries
                          << ',' << s.helps << ',' << s.preparing.quantile(990) << ','
                          << s.growth.quantile(990) << ',' << s.fqRetry << ',' << s.aqRetry << ','
                          << s.fqHelp << ',' << s.aqHelp << '\n';
            }
            std::cout << "overall_growth,prepare_n,prepare99_ns,link_n,link99_ns\n"
                      << "all," << preparedTimes.count << ',' << preparedTimes.quantile(990) << ','
                      << growthTimes.count << ',' << growthTimes.quantile(990) << '\n';
#endif
            std::cout << "second,A,E,D,write_calls,read_calls,empty,pressure,partial,affected,samples,p99_ns,p999_ns,boundary_ns,ten_n,ten99_ns,pre30_n,pre30_99_ns"
#ifdef TASKORBIT_TRACE
                         ",free,inuse,retired,checking"
#endif
                         "\n";
            TaskOrbit::Window total;
            std::uint64_t actual = 0;
            TaskOrbit::Histogram measured, ten, pre;
            for (unsigned i = 0; i <= args.seconds; ++i) {
                const auto& w = windows[i];
                if (i == args.seconds) {
                    actual = total.popped;
                    measured = total.latency;
                }
                if (i < 30 && i < args.seconds) {
                    pre.add(w.latency);
                }
                if (i < args.seconds) {
                    ten.add(w.latency);
                }
                const bool mark = (i + 1) % 10 == 0 && i < args.seconds;
                total.merge(w);
                std::cout << i + 1 << ',' << (args.rate ? plan.cumulative[std::min(i + 1, args.seconds)]
                    : total.pushed) << ',' << total.pushed << ',' << total.popped << ',' << w.writes
                    << ',' << w.reads << ',' << w.empty << ',' << w.pressure << ',' << w.partial
                    << ',' << w.affected << ',' << w.latency.count << ',' << w.latency.quantile(990)
                    << ',' << w.latency.quantile(999) << ',' << boundaries[i]
                    << ',' << (mark ? ten.count : 0) << ',' << (mark ? ten.quantile(990) : -1)
                    << ',' << pre.count << ',' << pre.quantile(990);
#ifdef TASKORBIT_TRACE
                for (auto count : resources[i]) {
                    std::cout << ',' << count;
                }
#endif
                std::cout << '\n';
                if (mark) {
                    ten = {};
                }
            }
            std::cout << "mode,P,C,S,I,M,in,out,seed,warm,seconds,rate,sample,profile,D_window,D_final,sum,mix,"
                         "cpu_s,ns,min,max,push_n,push99,pop_n,pop99,e2e_n,e2e99,e2e999,allocation_ns,"
                         "reserve_start,reserve_end,ready,first_after,first_n,first99,last_n,last99,window_cpu_s,valid\n"
                      << args.mode << ',' << args.producers << ',' << args.consumers << ',' << args.capacity
                      << ',' << args.initial << ',' << args.limit << ',' << args.input << ',' << args.output
                      << ',' << args.seed << ',' << args.warm << ',' << args.seconds << ',' << args.rate
                      << ',' << args.sample << ',' << args.profile << ',' << actual << ',' << got.count
                      << ',' << got.sum << ',' << got.mixed << ',' << cpu << ',' << elapsed << ',' << minimum
                      << ',' << maximum << ',' << push.count << ',' << push.quantile(990) << ',' << pop.count
                      << ',' << pop.quantile(990) << ',' << measured.count << ',' << measured.quantile(990)
                      << ',' << measured.quantile(999) << ',' << allocationTime << ',' << reserveStart
                      << ',' << reserveEnd << ',' << (prepared ? prepared : args.initial) << ','
                      << (first == UINT64_MAX ? 0 : first) << ',' << front.count << ',' << front.quantile(990)
                      << ',' << back.count << ',' << back.quantile(990) << ',' << windowCpu << ',' << valid << '\n';
        }
        return valid;
    }
};
}
