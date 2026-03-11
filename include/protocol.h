#pragma once

#include "store.h"
#include <string>
#include <vector>
#include <sstream>
#include <algorithm>
#include <cctype>

namespace kvstore {

// ── Tokenizer: handles quoted strings ────────────────────────────────────────
inline std::vector<std::string> tokenize(const std::string& line) {
    std::vector<std::string> tokens;
    std::string cur;
    bool in_quote = false;
    char quote_ch = 0;

    for (size_t i = 0; i < line.size(); ++i) {
        char c = line[i];
        if (in_quote) {
            if (c == quote_ch) { in_quote = false; }
            else               { cur += c; }
        } else if (c == '"' || c == '\'') {
            in_quote = true;
            quote_ch = c;
        } else if (std::isspace((unsigned char)c)) {
            if (!cur.empty()) { tokens.push_back(cur); cur.clear(); }
        } else {
            cur += c;
        }
    }
    if (!cur.empty()) tokens.push_back(cur);
    return tokens;
}

inline std::string to_upper(std::string s) {
    std::transform(s.begin(), s.end(), s.begin(),
                   [](unsigned char c){ return std::toupper(c); });
    return s;
}

// ── Process one line, return RESP-style response ──────────────────────────────
inline std::string process(KVStore& store,
                            const std::string& line,
                            std::shared_ptr<Subscriber>& active_sub,
                            std::string& active_channel)
{
    auto tokens = tokenize(line);
    if (tokens.empty()) return "";

    std::string cmd = to_upper(tokens[0]);

    // ── SUBSCRIBE (blocking-style) ────────────────────────────────────────────
    if (cmd == "SUBSCRIBE") {
        if (tokens.size() < 2) return "-ERR SUBSCRIBE channel\r\n";
        active_channel = tokens[1];
        active_sub     = store.subscribe(active_channel);
        return "+Subscribed to " + active_channel + "\r\n";
    }

    // If we have an active subscription, poll for next message
    if (active_sub) {
        if (cmd == "UNSUBSCRIBE") {
            store.unsubscribe(active_channel, active_sub);
            active_sub.reset();
            active_channel.clear();
            return "+Unsubscribed\r\n";
        }
        // Any other input: poll with short timeout and return
        return store.cmd_subscribe_poll(active_channel, active_sub, 100);
    }

    // ── Normal commands ───────────────────────────────────────────────────────
    if (cmd == "PING")  return store.cmd_ping();
    if (cmd == "FLUSH" || cmd == "FLUSHALL") return store.cmd_flush();

    if (cmd == "SET") {
        if (tokens.size() < 3) return "-ERR SET key value [EX seconds]\r\n";
        std::optional<long long> ex;
        if (tokens.size() >= 5 && to_upper(tokens[3]) == "EX") {
            try { ex = std::stoll(tokens[4]); }
            catch (...) { return "-ERR invalid EX value\r\n"; }
        }
        return store.cmd_set(tokens[1], tokens[2], ex);
    }

    if (cmd == "GET") {
        if (tokens.size() < 2) return "-ERR GET key\r\n";
        return store.cmd_get(tokens[1]);
    }

    if (cmd == "DEL") {
        if (tokens.size() < 2) return "-ERR DEL key\r\n";
        return store.cmd_del(tokens[1]);
    }

    if (cmd == "KEYS") {
        std::string pat = tokens.size() >= 2 ? tokens[1] : "*";
        return store.cmd_keys(pat);
    }

    if (cmd == "TTL") {
        if (tokens.size() < 2) return "-ERR TTL key\r\n";
        return store.cmd_ttl(tokens[1]);
    }

    if (cmd == "SAVE")  return store.cmd_save();
    if (cmd == "LOAD")  return store.cmd_load();
    if (cmd == "STATS") return store.cmd_stats();

    if (cmd == "INCR") {
        if (tokens.size() < 2) return "-ERR INCR key\r\n";
        return store.cmd_incr(tokens[1]);
    }
    if (cmd == "DECR") {
        if (tokens.size() < 2) return "-ERR DECR key\r\n";
        return store.cmd_decr(tokens[1]);
    }

    if (cmd == "LPUSH") {
        if (tokens.size() < 3) return "-ERR LPUSH key value\r\n";
        return store.cmd_lpush(tokens[1], tokens[2]);
    }
    if (cmd == "RPUSH") {
        if (tokens.size() < 3) return "-ERR RPUSH key value\r\n";
        return store.cmd_rpush(tokens[1], tokens[2]);
    }
    if (cmd == "LPOP") {
        if (tokens.size() < 2) return "-ERR LPOP key\r\n";
        return store.cmd_lpop(tokens[1]);
    }
    if (cmd == "RPOP") {
        if (tokens.size() < 2) return "-ERR RPOP key\r\n";
        return store.cmd_rpop(tokens[1]);
    }

    if (cmd == "PUBLISH") {
        if (tokens.size() < 3) return "-ERR PUBLISH channel message\r\n";
        return store.cmd_publish(tokens[1], tokens[2]);
    }

    if (cmd == "EXISTS") {
        if (tokens.size() < 2) return "-ERR EXISTS key\r\n";
        return store.cmd_exists(tokens[1]);
    }
    if (cmd == "TYPE") {
        if (tokens.size() < 2) return "-ERR TYPE key\r\n";
        return store.cmd_type(tokens[1]);
    }
    if (cmd == "EXPIRE") {
        if (tokens.size() < 3) return "-ERR EXPIRE key seconds\r\n";
        try { return store.cmd_expire(tokens[1], std::stoll(tokens[2])); }
        catch (...) { return "-ERR invalid seconds\r\n"; }
    }
    if (cmd == "PERSIST") {
        if (tokens.size() < 2) return "-ERR PERSIST key\r\n";
        return store.cmd_persist(tokens[1]);
    }

    if (cmd == "HELP") {
        return "+Commands: SET GET DEL KEYS TTL SAVE LOAD STATS PING FLUSH\r\n"
               " INCR DECR LPUSH RPUSH LPOP RPOP PUBLISH SUBSCRIBE UNSUBSCRIBE\r\n"
               " EXISTS TYPE EXPIRE PERSIST\r\n";
    }

    return "-ERR unknown command '" + cmd + "'\r\n";
}

// ── Format RESP response for human-readable output ────────────────────────────
inline std::string human(const std::string& resp) {
    if (resp.empty()) return "";
    if (resp.size() >= 2 && resp.back() == '\n' && resp[resp.size()-2] == '\r') {
        std::string s = resp.substr(0, resp.size() - 2);
        if (s[0] == '+') return s.substr(1);
        if (s[0] == '-') return s;
        if (s[0] == ':') return s.substr(1);
        if (s[0] == '$') {
            auto nl = s.find("\r\n");
            if (nl == std::string::npos) {
                if (s == "$-1") return "(nil)";
                return s;
            }
            auto len_str = s.substr(1, nl-1);
            if (len_str == "-1") return "(nil)";
            return s.substr(nl + 2);
        }
        if (s[0] == '*') {
            // array — return each line
            std::ostringstream out;
            int idx = 1;
            size_t pos = s.find('\n');
            while (pos != std::string::npos && pos < s.size()-1) {
                std::string sub = s.substr(pos+1);
                if (sub[0] == '$') {
                    auto nl2 = sub.find("\r\n");
                    if (nl2 != std::string::npos) {
                        std::string len_s = sub.substr(1, nl2-1);
                        if (len_s != "-1")
                            out << idx++ << ") " << sub.substr(nl2+2, sub.find('\r', nl2+2)-(nl2+2)) << "\n";
                        pos = s.find('\n', pos+nl2+3);
                        continue;
                    }
                }
                pos = s.find('\n', pos+1);
            }
            std::string res = out.str();
            if (!res.empty() && res.back()=='\n') res.pop_back();
            return res.empty() ? "(empty)" : res;
        }
    }
    return resp;
}

} // namespace kvstore
