#pragma once

#include <string>
#include <unordered_map>
#include <unordered_set>
#include <map>
#include <deque>
#include <vector>
#include <optional>
#include <variant>
#include <mutex>
#include <shared_mutex>
#include <atomic>
#include <thread>
#include <chrono>
#include <functional>
#include <condition_variable>
#include <queue>
#include <list>

namespace kvstore {

using Clock      = std::chrono::steady_clock;
using TimePoint  = std::chrono::time_point<Clock>;
using Seconds    = std::chrono::seconds;

// ── Value types ──────────────────────────────────────────────────────────────
using StringVal  = std::string;
using IntVal     = long long;
using ListVal    = std::deque<std::string>;
using Value      = std::variant<StringVal, IntVal, ListVal>;

enum class ValueType { STRING, INTEGER, LIST };

// ── A stored entry ────────────────────────────────────────────────────────────
struct Entry {
    Value              value;
    ValueType          type;
    std::optional<TimePoint> expires_at;   // nullopt = no expiry
    TimePoint          last_access;        // for LRU

    bool is_expired() const {
        if (!expires_at) return false;
        return Clock::now() > *expires_at;
    }

    long long ttl_seconds() const {
        if (!expires_at) return -1;
        auto now = Clock::now();
        if (now > *expires_at) return -2;
        return std::chrono::duration_cast<Seconds>(*expires_at - now).count();
    }
};

// ── Pub/Sub subscriber queue ──────────────────────────────────────────────────
struct Subscriber {
    std::queue<std::string>  messages;
    std::mutex               mtx;
    std::condition_variable  cv;
};

// ── Stats ─────────────────────────────────────────────────────────────────────
struct Stats {
    size_t   total_keys        = 0;
    uint64_t total_sets        = 0;
    uint64_t total_gets        = 0;
    uint64_t expired_cleaned   = 0;
    uint64_t lru_evictions     = 0;
    size_t   memory_estimate   = 0;   // rough bytes
};

// ─────────────────────────────────────────────────────────────────────────────
class KVStore {
public:
    explicit KVStore(size_t max_keys = 0,
                     std::string snapshot_file = "snapshot.json",
                     std::chrono::milliseconds cleanup_interval =
                         std::chrono::milliseconds(1000));
    ~KVStore();

    // ── Core ──────────────────────────────────────────────────────────────────
    std::string cmd_set(const std::string& key,
                        const std::string& value,
                        std::optional<long long> ex = std::nullopt);
    std::string cmd_get(const std::string& key);
    std::string cmd_del(const std::string& key);
    std::string cmd_keys(const std::string& pattern);
    std::string cmd_ttl(const std::string& key);

    // ── Persistence ───────────────────────────────────────────────────────────
    std::string cmd_save();
    std::string cmd_load();

    // ── Stats ─────────────────────────────────────────────────────────────────
    std::string cmd_stats();

    // ── Integer ops ───────────────────────────────────────────────────────────
    std::string cmd_incr(const std::string& key);
    std::string cmd_decr(const std::string& key);

    // ── List ops ──────────────────────────────────────────────────────────────
    std::string cmd_lpush(const std::string& key, const std::string& val);
    std::string cmd_rpush(const std::string& key, const std::string& val);
    std::string cmd_lpop(const std::string& key);
    std::string cmd_rpop(const std::string& key);

    // ── Pub/Sub ───────────────────────────────────────────────────────────────
    std::string cmd_publish(const std::string& channel, const std::string& msg);
    // Returns next message (blocks until one arrives or timeout_ms elapses)
    std::string cmd_subscribe_poll(const std::string& channel,
                                   std::shared_ptr<Subscriber> sub,
                                   int timeout_ms = 5000);
    std::shared_ptr<Subscriber> subscribe(const std::string& channel);
    void        unsubscribe(const std::string& channel,
                            std::shared_ptr<Subscriber> sub);

    // ── Misc ──────────────────────────────────────────────────────────────────
    std::string cmd_ping();
    std::string cmd_flush();
    std::string cmd_exists(const std::string& key);
    std::string cmd_type(const std::string& key);
    std::string cmd_expire(const std::string& key, long long seconds);
    std::string cmd_persist(const std::string& key);

private:
    // storage
    std::unordered_map<std::string, Entry>   data_;
    mutable std::shared_mutex                rw_mutex_;

    // LRU order: front = least-recently-used
    std::list<std::string>                                lru_list_;
    std::unordered_map<std::string, std::list<std::string>::iterator> lru_map_;

    // expiry heap: (expires_at, key)
    using HeapEntry = std::pair<TimePoint, std::string>;
    std::priority_queue<HeapEntry,
                        std::vector<HeapEntry>,
                        std::greater<HeapEntry>> expiry_heap_;
    std::mutex                                  heap_mutex_;

    // config
    size_t      max_keys_;
    std::string snapshot_file_;
    std::chrono::milliseconds cleanup_interval_;

    // stats
    std::atomic<uint64_t> stat_sets_{0};
    std::atomic<uint64_t> stat_gets_{0};
    std::atomic<uint64_t> stat_expired_{0};
    std::atomic<uint64_t> stat_evicted_{0};

    // pub/sub
    std::unordered_map<std::string,
        std::vector<std::shared_ptr<Subscriber>>> channels_;
    std::mutex channels_mutex_;

    // background cleanup
    std::thread           cleanup_thread_;
    std::atomic<bool>     stop_flag_{false};
    std::condition_variable_any stop_cv_;

    // helpers
    bool        key_expired_locked(const std::string& key);
    void        erase_locked(const std::string& key);
    void        touch_lru_locked(const std::string& key);
    void        evict_lru_locked();
    void        push_expiry(const std::string& key, TimePoint tp);
    void        periodic_cleanup();
    size_t      estimate_memory() const;
    static bool glob_match(const std::string& pattern, const std::string& str);
    static std::string encode_value(const Value& v, ValueType t);
};

} // namespace kvstore
