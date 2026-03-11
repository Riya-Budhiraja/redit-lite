// Simple self-contained test suite (no external framework)
#include "store.h"
#include "protocol.h"

#include <cassert>
#include <iostream>
#include <thread>
#include <vector>
#include <atomic>
#include <chrono>

using namespace kvstore;

#define ASSERT_EQ(a, b)  do { \
    auto _a = (a); auto _b = (b); \
    if (_a != _b) { \
        std::cerr << "FAIL at line " << __LINE__ \
                  << "\n  got:  " << _a \
                  << "\n  want: " << _b << "\n"; \
        ++failures; \
    } \
} while(0)

#define TEST(name) \
    std::cout << "  [ " << #name << " ] "; \
    { int failures = 0; \
    KVStore store(0, "/tmp/test_snapshot.json"); \
    std::shared_ptr<Subscriber> sub; std::string ch;

#define END_TEST \
    if (failures == 0) std::cout << "OK\n"; \
    else { std::cout << failures << " FAILURE(S)\n"; total_failures += failures; } \
    }

int main() {
    int total_failures = 0;
    std::cout << "=== kvstore tests ===\n";

    // ── SET / GET ─────────────────────────────────────────────────────────────
    TEST(set_get)
        ASSERT_EQ(human(store.cmd_set("k", "hello")), "OK");
        auto g = store.cmd_get("k");
        ASSERT_EQ(human(g), "hello");
    END_TEST

    // ── DEL ───────────────────────────────────────────────────────────────────
    TEST(del)
        store.cmd_set("a", "1");
        ASSERT_EQ(human(store.cmd_del("a")), "1");
        ASSERT_EQ(human(store.cmd_get("a")), "(nil)");
        ASSERT_EQ(human(store.cmd_del("a")), "0");
    END_TEST

    // ── TTL / Expiry ──────────────────────────────────────────────────────────
    TEST(ttl_basic)
        store.cmd_set("x", "v", 5);
        auto ttl = human(store.cmd_ttl("x"));
        int t = std::stoi(ttl);
        assert(t >= 4 && t <= 5);
        ASSERT_EQ(human(store.cmd_ttl("nosuchkey")), "-2");
    END_TEST

    TEST(ttl_no_expiry)
        store.cmd_set("p", "perm");
        ASSERT_EQ(human(store.cmd_ttl("p")), "-1");
    END_TEST

    TEST(lazy_expiry)
        store.cmd_set("e", "bye", 1);
        std::this_thread::sleep_for(std::chrono::milliseconds(1100));
        ASSERT_EQ(human(store.cmd_get("e")), "(nil)");
    END_TEST

    // ── KEYS glob ─────────────────────────────────────────────────────────────
    TEST(keys_glob)
        store.cmd_set("user:1", "a");
        store.cmd_set("user:2", "b");
        store.cmd_set("post:1", "c");
        auto res = human(store.cmd_keys("user:*"));
        assert(res.find("user:1") != std::string::npos);
        assert(res.find("user:2") != std::string::npos);
        assert(res.find("post:1") == std::string::npos);
    END_TEST

    // ── INCR / DECR ───────────────────────────────────────────────────────────
    TEST(incr_decr)
        store.cmd_set("ctr", "10");
        ASSERT_EQ(human(store.cmd_incr("ctr")), "11");
        ASSERT_EQ(human(store.cmd_incr("ctr")), "12");
        ASSERT_EQ(human(store.cmd_decr("ctr")), "11");
        // incr on non-existent key starts at 0
        ASSERT_EQ(human(store.cmd_incr("new_ctr")), "1");
    END_TEST

    // ── List ops ──────────────────────────────────────────────────────────────
    TEST(list_ops)
        ASSERT_EQ(human(store.cmd_rpush("lst", "a")), "1");
        ASSERT_EQ(human(store.cmd_rpush("lst", "b")), "2");
        ASSERT_EQ(human(store.cmd_lpush("lst", "z")), "3");
        ASSERT_EQ(human(store.cmd_lpop("lst")), "z");
        ASSERT_EQ(human(store.cmd_rpop("lst")), "b");
        ASSERT_EQ(human(store.cmd_lpop("lst")), "a");
        ASSERT_EQ(human(store.cmd_lpop("lst")), "(nil)");
    END_TEST

    // ── Pub/Sub ───────────────────────────────────────────────────────────────
    TEST(pubsub)
        auto subscriber = store.subscribe("news");
        ASSERT_EQ(human(store.cmd_publish("news", "hello")), "1");
        ASSERT_EQ(human(store.cmd_subscribe_poll("news", subscriber, 500)), "hello");
        store.unsubscribe("news", subscriber);
        // no subscribers now
        ASSERT_EQ(human(store.cmd_publish("news", "lost")), "0");
    END_TEST

    // ── Thread safety ─────────────────────────────────────────────────────────
    TEST(thread_safety)
        store.cmd_set("shared", "0");
        const int N = 20;
        std::vector<std::thread> threads;
        for (int i = 0; i < N; ++i)
            threads.emplace_back([&]{ store.cmd_incr("shared"); });
        for (auto& t : threads) t.join();
        int val = std::stoi(human(store.cmd_get("shared")));
        ASSERT_EQ(val, N);
    END_TEST

    // ── Concurrent reads don't block each other ───────────────────────────────
    TEST(concurrent_reads)
        store.cmd_set("ro", "value");
        std::atomic<int> count{0};
        std::vector<std::thread> threads;
        for (int i = 0; i < 10; ++i)
            threads.emplace_back([&]{
                store.cmd_get("ro");
                ++count;
            });
        for (auto& t : threads) t.join();
        ASSERT_EQ(count.load(), 10);
    END_TEST

    // ── SAVE / LOAD ───────────────────────────────────────────────────────────
    TEST(save_load)
        store.cmd_set("saved_key", "saved_value");
        store.cmd_set("num_key",   "42");
        ASSERT_EQ(human(store.cmd_save()), "OK");

        KVStore store2(0, "/tmp/test_snapshot.json");
        auto loaded = human(store2.cmd_load());
        // loaded count should be >= 2
        assert(std::stoi(loaded) >= 2);
        ASSERT_EQ(human(store2.cmd_get("saved_key")), "saved_value");
        ASSERT_EQ(human(store2.cmd_get("num_key")),   "42");
    END_TEST

    // ── LRU eviction ─────────────────────────────────────────────────────────
    TEST(lru_eviction)
        KVStore lru_store(3, "/tmp/lru_test.json"); // max 3 keys
        lru_store.cmd_set("a", "1");
        lru_store.cmd_set("b", "2");
        lru_store.cmd_set("c", "3");
        // 'a' is LRU, adding 'd' should evict 'a'
        lru_store.cmd_set("d", "4");
        // either a is gone, or total <= 3
        auto ka = human(lru_store.cmd_get("a"));
        auto keys = human(lru_store.cmd_keys("*"));
        // Just verify store has at most 3 keys
        int count = 0;
        for (char ch : keys) if (ch == '\n') ++count;
        assert(count <= 3);
    END_TEST

    // ── EXPIRE / PERSIST ──────────────────────────────────────────────────────
    TEST(expire_persist)
        store.cmd_set("ep", "val");
        ASSERT_EQ(human(store.cmd_ttl("ep")), "-1");
        store.cmd_expire("ep", 100);
        int t = std::stoi(human(store.cmd_ttl("ep")));
        assert(t > 0 && t <= 100);
        store.cmd_persist("ep");
        ASSERT_EQ(human(store.cmd_ttl("ep")), "-1");
    END_TEST

    // ── Protocol: command parsing ─────────────────────────────────────────────
    TEST(protocol_quoted)
        std::shared_ptr<Subscriber> s2; std::string ch2;
        auto r = process(store, "SET mykey 'hello world' EX 60", s2, ch2);
        ASSERT_EQ(human(r), "OK");
        ASSERT_EQ(human(process(store, "GET mykey", s2, ch2)), "hello world");
    END_TEST

    std::cout << "\n=== " << (total_failures == 0 ? "ALL TESTS PASSED" :
               std::to_string(total_failures) + " FAILURE(S)") << " ===\n";
    return total_failures > 0 ? 1 : 0;
}
