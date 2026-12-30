#include <atomic>
#include <cstdint>
#include <gtest/gtest.h>

namespace TaskOrbit {
/// Checks control words at their natural alignment in isolation.
/// No parameters or return value. Reports unsupported atomics.
TEST(Platform, ControlWord) {
    std::atomic<std::uint64_t> word{};
    EXPECT_TRUE(decltype(word)::is_always_lock_free);
    EXPECT_EQ(reinterpret_cast<std::uintptr_t>(&word) % alignof(decltype(word)), 0u);
    EXPECT_EQ(sizeof(word), 8u);
}
}
