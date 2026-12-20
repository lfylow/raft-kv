#include "raftkv/kv/store.hpp"
#include <thread>
#include <vector>

#include <gtest/gtest.h>

using raftkv::kv::KvStore;

TEST(KvStore, GetMissingKeyReturnsNullopt) {
    KvStore store;
    EXPECT_FALSE(store.get("absent").has_value());
}

TEST(KvStore, SetThenGetReturnsValue) {
    KvStore store;
    store.set("foo", "bar");
    auto value = store.get("foo");
    ASSERT_TRUE(value.has_value());
    EXPECT_EQ(*value, "bar");
}

TEST(KvStore, SetOverwritesExistingValue) {
    KvStore store;
    store.set("foo", "bar");
    store.set("foo", "baz");
    EXPECT_EQ(store.get("foo").value(), "baz");
}

TEST(KvStore, DeleteRemovesKey) {
    KvStore store;
    store.set("foo", "bar");
    EXPECT_TRUE(store.del("foo"));
    EXPECT_FALSE(store.get("foo").has_value());
}

TEST(KvStore, DeleteMissingKeyReturnsFalse) {
    KvStore store;
    EXPECT_FALSE(store.del("absent"));
}

TEST(KvStore, ConcurrentReadersAndSnapshots) {
    KvStore store;
    std::vector<std::thread> writers;
    for (int i = 0; i < 4; i++)
        writers.emplace_back([&store, i] {
            auto key = std::to_string(i);
            for (int j = 0; j < 100; j++) {
                store.set(key, std::to_string(j));
                KvStore copy;
                copy.restore(store.snapshot());
                EXPECT_EQ(copy.get(key), store.get(key));
            }
        });
    for (auto& worker : writers)
        worker.join();
}

TEST(KvStore, CapacityIsDeterministicAndReclaimedOnDelete) {
    KvStore store;
    std::string value(8000, 'x');
    for (int i = 0; i < 261; i++)
        ASSERT_TRUE(store.set(std::to_string(i), value));
    EXPECT_FALSE(store.set("overflow", value));
    EXPECT_FALSE(store.get("overflow"));
    KvStore copy;
    copy.restore(store.snapshot());
    EXPECT_FALSE(copy.set("overflow", value));
    EXPECT_TRUE(copy.del("0"));
    EXPECT_TRUE(copy.set("overflow", value));
}
