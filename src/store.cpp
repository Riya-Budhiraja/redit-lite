#include "store.h"

#include <algorithm>
#include <sstream>
#include <fstream>
#include <stdexcept>
#include <iostream>
#include <charconv>

// ── tiny JSON helpers (no external deps) ─────────────────────────────────────
namespace {

std::string json_escape(const std::string& s) {
    std::string out;
    out.reserve(s.size() + 2);
    out += '"';
    for (char c : s) {
        switch (c) {
            case '"':  out += "\\\""; break;
            case '\\': out += "\\\\"; break;
            case '\n': out += "\\n";  break;
            case '\r': out += "\\r";  break;
            case '\t': out += "\\t";  break;
            default:   out += c;
        }
    }
    out += '"';
    return out;
}

// Very small JSON string parser: extracts first string value after a colon.
// Returns false if key not found.
bool json_get_str(const std::string& json, const std::string& key,
                  std::string& out) {
    auto kpos = json.find(json_escape(key));
    if (kpos == std::string::npos) return false;
    auto colon = json.find(':', kpos);
    if (colon == std::string::npos) return false;
    auto start = json.find('"', colon + 1);
    if (start == std::string::npos) return false;
    std::string buf;
    bool escape = false;
    for (size_t i = start + 1; i < json.size(); ++i) {
        char c = json[i];
        if (escape) { buf += c; escape = false; continue; }
        if (c == '\\') { escape = true; continue; }
        if (c == '"') { out = buf; return true; }
        buf += c;
    }
    return false;
}

} // anon namespace

namespace kvstore {

// ─────────────────────────────────────────────────────────────────────────────
// Construction / Destruction
// ─────────────────────────────────────────────────────────────────────────────
KVStore::KVStore(size_t max_keys,
                 std::string snapshot_file,
                 std::chrono::milliseconds cleanup_interval)
    : max_keys_(max_keys),
      snapshot_file_(std::move(snapshot_file)),
      cleanup_interval_(cleanup_interval)
{
    cleanup_thread_ = std::thread([this]{ periodic_cleanup(); });
}

KVStore::~KVStore() {
    stop_flag_.store(true);
    stop_cv_.notify_all();
    if (cleanup_thread_.joinable()) cleanup_thread_.join();
}

// ─────────────────────────────────────────────────────────────────────────────
// SET
// ─────────────────────────────────────────────────────────────────────────────
std::string KVStore::cmd_set(const std::string& key,
                              const std::string& value,
                              std::optional<long long> ex)
{
    std::unique_lock lock(rw_mutex_);

    // Try parse as integer
    long long ival = 0;
    auto [ptr, ec] = std::from_chars(value.data(),
                                     value.data() + value.size(), ival);
    bool is_int = (ec == std::errc{} && ptr == value.data() + value.size());

    std::optional<TimePoint> expires_at;
    if (ex && *ex > 0)
        expires_at = Clock::now() + Seconds(*ex);

    Entry e;
    e.value      = is_int ? Value{ival} : Value{value};
    e.type       = is_int ? ValueType::INTEGER : ValueType::STRING;
    e.expires_at = expires_at;
    e.last_access= Clock::now();

    // LRU bookkeeping
    auto lit = lru_map_.find(key);
    if (lit != lru_map_.end()) lru_list_.erase(lit->second);
    lru_list_.push_back(key);
    lru_map_[key] = std::prev(lru_list_.end());

    data_[key] = std::move(e);

    if (expires_at) push_expiry(key, *expires_at);

    // LRU eviction
    if (max_keys_ > 0 && data_.size() > max_keys_)
        evict_lru_locked();

    stat_sets_.fetch_add(1, std::memory_order_relaxed);
    return "+OK\r\n";
}

// ─────────────────────────────────────────────────────────────────────────────
// GET
// ─────────────────────────────────────────────────────────────────────────────
std::string KVStore::cmd_get(const std::string& key) {
    std::unique_lock lock(rw_mutex_);
    stat_gets_.fetch_add(1, std::memory_order_relaxed);

    auto it = data_.find(key);
    if (it == data_.end()) return "$-1\r\n";  // nil
    if (it->second.is_expired()) {
        erase_locked(key);
        stat_expired_.fetch_add(1, std::memory_order_relaxed);
        return "$-1\r\n";
    }
    if (it->second.type == ValueType::LIST)
        return "-WRONGTYPE not a string\r\n";

    touch_lru_locked(key);
    it->second.last_access = Clock::now();

    std::string s = encode_value(it->second.value, it->second.type);
    return "$" + std::to_string(s.size()) + "\r\n" + s + "\r\n";
}

// ─────────────────────────────────────────────────────────────────────────────
// DEL
// ─────────────────────────────────────────────────────────────────────────────
std::string KVStore::cmd_del(const std::string& key) {
    std::unique_lock lock(rw_mutex_);
    auto it = data_.find(key);
    if (it == data_.end()) return ":0\r\n";
    erase_locked(key);
    return ":1\r\n";
}

// ─────────────────────────────────────────────────────────────────────────────
// KEYS pattern
// ─────────────────────────────────────────────────────────────────────────────
std::string KVStore::cmd_keys(const std::string& pattern) {
    std::shared_lock lock(rw_mutex_);
    std::vector<std::string> matches;
    for (auto& [k, v] : data_) {
        if (!v.is_expired() && glob_match(pattern, k))
            matches.push_back(k);
    }
    std::string resp = "*" + std::to_string(matches.size()) + "\r\n";
    for (auto& m : matches)
        resp += "$" + std::to_string(m.size()) + "\r\n" + m + "\r\n";
    return resp;
}

// ─────────────────────────────────────────────────────────────────────────────
// TTL
// ─────────────────────────────────────────────────────────────────────────────
std::string KVStore::cmd_ttl(const std::string& key) {
    std::shared_lock lock(rw_mutex_);
    auto it = data_.find(key);
    if (it == data_.end()) return ":-2\r\n";
    if (it->second.is_expired()) return ":-2\r\n";
    return ":" + std::to_string(it->second.ttl_seconds()) + "\r\n";
}

// ─────────────────────────────────────────────────────────────────────────────
// SAVE
// ─────────────────────────────────────────────────────────────────────────────
std::string KVStore::cmd_save() {
    std::shared_lock lock(rw_mutex_);
    std::ofstream f(snapshot_file_);
    if (!f) return "-ERR cannot open snapshot file\r\n";

    f << "{\n  \"snapshot\": [\n";
    bool first = true;
    for (auto& [k, e] : data_) {
        if (e.is_expired()) continue;
        if (!first) f << ",\n";
        first = false;
        f << "    {";
        f << "\"key\":" << json_escape(k) << ",";
        f << "\"type\":\"" << (e.type == ValueType::INTEGER ? "integer"
                              : e.type == ValueType::LIST   ? "list"
                              : "string") << "\",";
        if (e.type == ValueType::LIST) {
            f << "\"value\":[";
            bool fi = true;
            for (auto& item : std::get<ListVal>(e.value)) {
                if (!fi) f << ",";
                fi = false;
                f << json_escape(item);
            }
            f << "]";
        } else {
            f << "\"value\":" << json_escape(encode_value(e.value, e.type));
        }
        if (e.expires_at) {
            auto secs = std::chrono::duration_cast<Seconds>(
                *e.expires_at - Clock::now()).count();
            f << ",\"ttl\":" << secs;
        }
        f << "}";
    }
    f << "\n  ]\n}\n";
    return "+OK\r\n";
}

// ─────────────────────────────────────────────────────────────────────────────
// LOAD  (simple line-oriented JSON parser — no external deps)
// ─────────────────────────────────────────────────────────────────────────────
std::string KVStore::cmd_load() {
    std::ifstream f(snapshot_file_);
    if (!f) return "-ERR snapshot file not found\r\n";

    std::string json((std::istreambuf_iterator<char>(f)),
                      std::istreambuf_iterator<char>());

    // Parse each {...} object between "snapshot": [  ... ]
    std::unique_lock lock(rw_mutex_);
    int loaded = 0;
    size_t pos = 0;
    while (true) {
        auto ob = json.find('{', pos);
        if (ob == std::string::npos) break;
        auto cb = json.find('}', ob);
        if (cb == std::string::npos) break;
        std::string obj = json.substr(ob, cb - ob + 1);
        pos = cb + 1;

        std::string key, type, value;
        if (!json_get_str(obj, "key",  key))  continue;
        if (!json_get_str(obj, "type", type)) continue;
        if (type == "list") {
            // skip list restore for simplicity — re-push individually
            continue;
        }
        if (!json_get_str(obj, "value", value)) continue;

        // ttl
        std::optional<long long> ttl;
        auto tp = obj.find("\"ttl\":");
        if (tp != std::string::npos) {
            long long t = 0;
            auto start = obj.begin() + tp + 6;
            auto [p, ec] = std::from_chars(&*start, obj.data() + obj.size(), t);
            if (ec == std::errc{} && t > 0) ttl = t;
        }

        lock.unlock();
        cmd_set(key, value, ttl);
        lock.lock();
        ++loaded;
    }

    return ":" + std::to_string(loaded) + "\r\n";
}

// ─────────────────────────────────────────────────────────────────────────────
// STATS
// ─────────────────────────────────────────────────────────────────────────────
std::string KVStore::cmd_stats() {
    std::shared_lock lock(rw_mutex_);
    size_t live = 0;
    for (auto& [k, e] : data_) if (!e.is_expired()) ++live;

    std::ostringstream oss;
    oss << "+total_keys:"      << live                          << "\r\n"
        << " total_sets:"      << stat_sets_.load()             << "\r\n"
        << " total_gets:"      << stat_gets_.load()             << "\r\n"
        << " expired_cleaned:" << stat_expired_.load()          << "\r\n"
        << " lru_evictions:"   << stat_evicted_.load()          << "\r\n"
        << " memory_estimate:" << estimate_memory() << "B\r\n";
    return oss.str();
}

// ─────────────────────────────────────────────────────────────────────────────
// INCR / DECR
// ─────────────────────────────────────────────────────────────────────────────
std::string KVStore::cmd_incr(const std::string& key) {
    std::unique_lock lock(rw_mutex_);
    auto it = data_.find(key);
    if (it == data_.end()) {
        lock.unlock();
        cmd_set(key, "0");
        lock.lock();
        it = data_.find(key);
    }
    if (it->second.is_expired()) {
        erase_locked(key);
        lock.unlock();
        cmd_set(key, "0");
        lock.lock();
        it = data_.find(key);
    }
    if (it->second.type == ValueType::LIST)
        return "-WRONGTYPE not an integer\r\n";

    long long val = 0;
    if (it->second.type == ValueType::INTEGER)
        val = std::get<IntVal>(it->second.value);
    else {
        const auto& s = std::get<StringVal>(it->second.value);
        auto [p, ec] = std::from_chars(s.data(), s.data() + s.size(), val);
        if (ec != std::errc{}) return "-ERR not an integer\r\n";
    }
    ++val;
    it->second.value = val;
    it->second.type  = ValueType::INTEGER;
    return ":" + std::to_string(val) + "\r\n";
}

std::string KVStore::cmd_decr(const std::string& key) {
    std::unique_lock lock(rw_mutex_);
    auto it = data_.find(key);
    if (it == data_.end()) {
        lock.unlock();
        cmd_set(key, "0");
        lock.lock();
        it = data_.find(key);
    }
    if (it->second.is_expired()) {
        erase_locked(key);
        lock.unlock();
        cmd_set(key, "0");
        lock.lock();
        it = data_.find(key);
    }
    if (it->second.type == ValueType::LIST)
        return "-WRONGTYPE not an integer\r\n";

    long long val = 0;
    if (it->second.type == ValueType::INTEGER)
        val = std::get<IntVal>(it->second.value);
    else {
        const auto& s = std::get<StringVal>(it->second.value);
        auto [p, ec] = std::from_chars(s.data(), s.data() + s.size(), val);
        if (ec != std::errc{}) return "-ERR not an integer\r\n";
    }
    --val;
    it->second.value = val;
    it->second.type  = ValueType::INTEGER;
    return ":" + std::to_string(val) + "\r\n";
}

// ─────────────────────────────────────────────────────────────────────────────
// List ops
// ─────────────────────────────────────────────────────────────────────────────
std::string KVStore::cmd_lpush(const std::string& key, const std::string& val) {
    std::unique_lock lock(rw_mutex_);
    auto it = data_.find(key);
    if (it == data_.end() || it->second.is_expired()) {
        if (it != data_.end()) erase_locked(key);
        Entry e;
        e.value = ListVal{};
        e.type  = ValueType::LIST;
        e.last_access = Clock::now();
        lru_list_.push_back(key);
        lru_map_[key] = std::prev(lru_list_.end());
        data_[key] = std::move(e);
        it = data_.find(key);
    }
    if (it->second.type != ValueType::LIST)
        return "-WRONGTYPE not a list\r\n";
    auto& lst = std::get<ListVal>(it->second.value);
    lst.push_front(val);
    return ":" + std::to_string(lst.size()) + "\r\n";
}

std::string KVStore::cmd_rpush(const std::string& key, const std::string& val) {
    std::unique_lock lock(rw_mutex_);
    auto it = data_.find(key);
    if (it == data_.end() || it->second.is_expired()) {
        if (it != data_.end()) erase_locked(key);
        Entry e;
        e.value = ListVal{};
        e.type  = ValueType::LIST;
        e.last_access = Clock::now();
        lru_list_.push_back(key);
        lru_map_[key] = std::prev(lru_list_.end());
        data_[key] = std::move(e);
        it = data_.find(key);
    }
    if (it->second.type != ValueType::LIST)
        return "-WRONGTYPE not a list\r\n";
    auto& lst = std::get<ListVal>(it->second.value);
    lst.push_back(val);
    return ":" + std::to_string(lst.size()) + "\r\n";
}

std::string KVStore::cmd_lpop(const std::string& key) {
    std::unique_lock lock(rw_mutex_);
    auto it = data_.find(key);
    if (it == data_.end() || it->second.is_expired()) return "$-1\r\n";
    if (it->second.type != ValueType::LIST) return "-WRONGTYPE not a list\r\n";
    auto& lst = std::get<ListVal>(it->second.value);
    if (lst.empty()) return "$-1\r\n";
    std::string v = lst.front();
    lst.pop_front();
    return "$" + std::to_string(v.size()) + "\r\n" + v + "\r\n";
}

std::string KVStore::cmd_rpop(const std::string& key) {
    std::unique_lock lock(rw_mutex_);
    auto it = data_.find(key);
    if (it == data_.end() || it->second.is_expired()) return "$-1\r\n";
    if (it->second.type != ValueType::LIST) return "-WRONGTYPE not a list\r\n";
    auto& lst = std::get<ListVal>(it->second.value);
    if (lst.empty()) return "$-1\r\n";
    std::string v = lst.back();
    lst.pop_back();
    return "$" + std::to_string(v.size()) + "\r\n" + v + "\r\n";
}

// ─────────────────────────────────────────────────────────────────────────────
// Pub/Sub
// ─────────────────────────────────────────────────────────────────────────────
std::shared_ptr<Subscriber> KVStore::subscribe(const std::string& channel) {
    auto sub = std::make_shared<Subscriber>();
    std::lock_guard lg(channels_mutex_);
    channels_[channel].push_back(sub);
    return sub;
}

void KVStore::unsubscribe(const std::string& channel,
                           std::shared_ptr<Subscriber> sub) {
    std::lock_guard lg(channels_mutex_);
    auto it = channels_.find(channel);
    if (it == channels_.end()) return;
    auto& vec = it->second;
    vec.erase(std::remove(vec.begin(), vec.end(), sub), vec.end());
}

std::string KVStore::cmd_publish(const std::string& channel,
                                  const std::string& msg) {
    std::lock_guard lg(channels_mutex_);
    auto it = channels_.find(channel);
    if (it == channels_.end()) return ":0\r\n";
    int count = 0;
    for (auto& sub : it->second) {
        std::lock_guard slg(sub->mtx);
        sub->messages.push(msg);
        sub->cv.notify_one();
        ++count;
    }
    return ":" + std::to_string(count) + "\r\n";
}

std::string KVStore::cmd_subscribe_poll(const std::string&,
                                         std::shared_ptr<Subscriber> sub,
                                         int timeout_ms) {
    std::unique_lock<std::mutex> lk(sub->mtx);
    if (sub->cv.wait_for(lk, std::chrono::milliseconds(timeout_ms),
                         [&]{ return !sub->messages.empty(); })) {
        std::string msg = sub->messages.front();
        sub->messages.pop();
        return "$" + std::to_string(msg.size()) + "\r\n" + msg + "\r\n";
    }
    return "$-1\r\n";  // timeout
}

// ─────────────────────────────────────────────────────────────────────────────
// Misc
// ─────────────────────────────────────────────────────────────────────────────
std::string KVStore::cmd_ping()  { return "+PONG\r\n"; }

std::string KVStore::cmd_flush() {
    std::unique_lock lock(rw_mutex_);
    data_.clear();
    lru_list_.clear();
    lru_map_.clear();
    return "+OK\r\n";
}

std::string KVStore::cmd_exists(const std::string& key) {
    std::shared_lock lock(rw_mutex_);
    auto it = data_.find(key);
    if (it == data_.end() || it->second.is_expired()) return ":0\r\n";
    return ":1\r\n";
}

std::string KVStore::cmd_type(const std::string& key) {
    std::shared_lock lock(rw_mutex_);
    auto it = data_.find(key);
    if (it == data_.end() || it->second.is_expired()) return "+none\r\n";
    switch (it->second.type) {
        case ValueType::STRING:  return "+string\r\n";
        case ValueType::INTEGER: return "+integer\r\n";
        case ValueType::LIST:    return "+list\r\n";
    }
    return "+none\r\n";
}

std::string KVStore::cmd_expire(const std::string& key, long long seconds) {
    std::unique_lock lock(rw_mutex_);
    auto it = data_.find(key);
    if (it == data_.end() || it->second.is_expired()) return ":0\r\n";
    auto tp = Clock::now() + Seconds(seconds);
    it->second.expires_at = tp;
    push_expiry(key, tp);
    return ":1\r\n";
}

std::string KVStore::cmd_persist(const std::string& key) {
    std::unique_lock lock(rw_mutex_);
    auto it = data_.find(key);
    if (it == data_.end() || it->second.is_expired()) return ":0\r\n";
    it->second.expires_at = std::nullopt;
    return ":1\r\n";
}

// ─────────────────────────────────────────────────────────────────────────────
// Private helpers
// ─────────────────────────────────────────────────────────────────────────────
void KVStore::erase_locked(const std::string& key) {
    data_.erase(key);
    auto lit = lru_map_.find(key);
    if (lit != lru_map_.end()) {
        lru_list_.erase(lit->second);
        lru_map_.erase(lit);
    }
}

void KVStore::touch_lru_locked(const std::string& key) {
    auto lit = lru_map_.find(key);
    if (lit == lru_map_.end()) return;
    lru_list_.erase(lit->second);
    lru_list_.push_back(key);
    lit->second = std::prev(lru_list_.end());
}

void KVStore::evict_lru_locked() {
    while (max_keys_ > 0 && data_.size() > max_keys_ && !lru_list_.empty()) {
        std::string lru_key = lru_list_.front();
        erase_locked(lru_key);
        stat_evicted_.fetch_add(1, std::memory_order_relaxed);
    }
}

void KVStore::push_expiry(const std::string& key, TimePoint tp) {
    std::lock_guard lg(heap_mutex_);
    expiry_heap_.push({tp, key});
}

void KVStore::periodic_cleanup() {
    while (!stop_flag_.load()) {
        std::unique_lock<std::shared_mutex> lock(rw_mutex_,
                                                  std::defer_lock);
        // sleep first, then clean
        {
            std::shared_lock dummy(rw_mutex_); // lightweight wait
            dummy.unlock();
            std::unique_lock<std::mutex> cv_lk(heap_mutex_);
            stop_cv_.wait_for(cv_lk, cleanup_interval_,
                              [this]{ return stop_flag_.load(); });
        }
        if (stop_flag_.load()) break;

        auto now = Clock::now();
        std::vector<std::string> to_delete;

        {
            std::lock_guard hg(heap_mutex_);
            while (!expiry_heap_.empty()) {
                auto [tp, key] = expiry_heap_.top();
                if (tp > now) break;
                expiry_heap_.pop();
                to_delete.push_back(key);
            }
        }

        if (to_delete.empty()) continue;

        std::unique_lock wl(rw_mutex_);
        for (auto& key : to_delete) {
            auto it = data_.find(key);
            if (it != data_.end() && it->second.is_expired()) {
                erase_locked(key);
                stat_expired_.fetch_add(1, std::memory_order_relaxed);
            }
        }
    }
}

size_t KVStore::estimate_memory() const {
    size_t total = 0;
    for (auto& [k, e] : data_) {
        total += k.size() + sizeof(Entry);
        if (e.type == ValueType::STRING)
            total += std::get<StringVal>(e.value).size();
        else if (e.type == ValueType::LIST)
            for (auto& s : std::get<ListVal>(e.value)) total += s.size() + 32;
    }
    return total;
}

bool KVStore::glob_match(const std::string& pattern, const std::string& str) {
    const char* p = pattern.c_str();
    const char* s = str.c_str();
    const char* star = nullptr;
    const char* ss   = s;

    while (*s) {
        if (*p == '*') { star = ++p; ss = s; }
        else if (*p == '?' || *p == *s) { ++p; ++s; }
        else if (star) { p = star; s = ++ss; }
        else return false;
    }
    while (*p == '*') ++p;
    return !*p;
}

std::string KVStore::encode_value(const Value& v, ValueType t) {
    if (t == ValueType::INTEGER) return std::to_string(std::get<IntVal>(v));
    if (t == ValueType::STRING)  return std::get<StringVal>(v);
    // LIST — not expected here
    return "";
}

} // namespace kvstore
