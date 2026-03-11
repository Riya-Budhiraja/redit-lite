# kvstore — Thread-safe In-Memory Key-Value Store (C++17)

A Redis-inspired in-memory key-value store with TTL, persistence snapshots, pub/sub, LRU eviction, and a TCP server — implemented in pure C++17 with no external dependencies.

---

## Features

| Category | Feature |
|---|---|
| **Core** | `SET`, `GET`, `DEL`, `KEYS` (glob), `TTL` |
| **TTL** | Lazy expiry on access + periodic cleanup every 1 s |
| **Persistence** | `SAVE` / `LOAD` — JSON snapshot, no external libs |
| **Thread Safety** | `std::shared_mutex` (multiple readers / single writer), per-op atomic stats |
| **Transport** | TCP server (configurable port) **or** stdin mode |
| **⭐ INCR/DECR** | Atomic integer increment/decrement |
| **⭐ Lists** | `LPUSH`, `RPUSH`, `LPOP`, `RPOP` |
| **⭐ Pub/Sub** | `SUBSCRIBE channel`, `PUBLISH channel message`, `UNSUBSCRIBE` |
| **⭐ LRU Eviction** | Evict least-recently-used keys when `--max-keys N` is exceeded |
| **Misc** | `STATS`, `PING`, `FLUSH`, `EXISTS`, `TYPE`, `EXPIRE`, `PERSIST` |

---

## Build

```bash
mkdir build && cd build
cmake .. -DCMAKE_BUILD_TYPE=Release
make -j$(nproc)
```

Requires: GCC 9+ or Clang 10+ (C++17), CMake 3.16+, POSIX (Linux/macOS).

---

## Run

### TCP Server (default)
```bash
./kvstore                          # port 6380
./kvstore --port 7000              # custom port
./kvstore --max-keys 1000          # enable LRU eviction
./kvstore --snapshot my.json --load # auto-load on startup
```

Connect with:
```bash
telnet 127.0.0.1 6380
# or
nc 127.0.0.1 6380
```

### Stdin Mode (scripting / testing)
```bash
./kvstore --stdin
./kvstore --stdin < commands.txt
```

---

## Command Reference

### Core
```
SET key value [EX seconds]   → OK
GET key                      → value | (nil)
DEL key                      → 1 | 0
KEYS pattern                 → list  (* = wildcard)
TTL key                      → seconds | -1 (no expiry) | -2 (not found)
EXISTS key                   → 1 | 0
TYPE key                     → string | integer | list | none
EXPIRE key seconds           → 1 | 0
PERSIST key                  → 1 | 0  (remove TTL)
```

### Persistence
```
SAVE   → OK  (snapshot to JSON file)
LOAD   → N   (number of keys restored)
```

### Stats
```
STATS  → total_keys, sets, gets, expired_cleaned, lru_evictions, memory_estimate
```

### Integer Operations (⭐ Bonus)
```
INCR key   → new integer value
DECR key   → new integer value
```
Key is created at 0 if it doesn't exist. Error if value is not an integer.

### List Operations (⭐ Bonus)
```
LPUSH key value   → new list length
RPUSH key value   → new list length
LPOP  key         → value | (nil)
RPOP  key         → new list length
```

### Pub/Sub (⭐ Bonus)
```
SUBSCRIBE channel    → starts listening
PUBLISH channel msg  → N  (number of subscribers notified)
UNSUBSCRIBE          → exits subscribe mode
```

### Misc
```
PING    → PONG
FLUSH   → OK  (delete all keys)
QUIT / EXIT  → disconnect
HELP    → command list
```

---

## Sample Session

```
kvstore> SET user:1 '{"name":"Alice"}' EX 300
OK
kvstore> GET user:1
{"name":"Alice"}
kvstore> TTL user:1
299
kvstore> SET counter 0
OK
kvstore> INCR counter
1
kvstore> INCR counter
2
kvstore> KEYS user:*
1) user:1
kvstore> RPUSH queue job1
1
kvstore> RPUSH queue job2
2
kvstore> LPOP queue
job1
kvstore> DEL user:1
1
kvstore> GET user:1
(nil)
kvstore> STATS
total_keys:2
total_sets:5
total_gets:3
expired_cleaned:0
lru_evictions:0
memory_estimate:156B
kvstore> SAVE
OK
```

---

## Architecture

```
┌─────────────────────────────────────────────────┐
│                   TcpServer                      │
│  accept_loop → per-client thread → process()    │
└────────────────────┬────────────────────────────┘
                     │
┌────────────────────▼────────────────────────────┐
│                  Protocol                        │
│  tokenize() → route to KVStore commands         │
└────────────────────┬────────────────────────────┘
                     │
┌────────────────────▼────────────────────────────┐
│                   KVStore                        │
│                                                  │
│  std::unordered_map<string, Entry>               │
│    └─ Value: string | int64 | deque<string>      │
│    └─ expires_at: optional<TimePoint>            │
│    └─ last_access: TimePoint  (LRU)             │
│                                                  │
│  std::shared_mutex  (readers/writer lock)        │
│  priority_queue<(TimePoint,key)>  (expiry heap)  │
│  std::list + unordered_map  (LRU list)           │
│  Background thread: periodic_cleanup()           │
│                                                  │
│  Pub/Sub: channel → vector<shared_ptr<Sub>>      │
│    └─ Each Sub has queue + mutex + condvar       │
└─────────────────────────────────────────────────┘
```

### Key Design Decisions
- **`std::shared_mutex`** — multiple concurrent GETs, exclusive SET/DEL
- **Expiry min-heap** — O(log n) push, efficient bulk cleanup without scanning all keys
- **Doubly-linked list + hash map** — O(1) LRU eviction
- **`std::variant<string, int64, deque>`** — type-safe value storage, zero heap overhead for small types
- **No external dependencies** — JSON serialization hand-rolled, no Boost/nlohmann

---

## Tests

```bash
cd build && ./kvstore_tests
# or
cd build && ctest -V
```

Test coverage: SET/GET, DEL, TTL lazy expiry, KEYS glob, INCR/DECR, list ops, pub/sub, thread safety (20 concurrent INCRs), SAVE/LOAD roundtrip, LRU eviction, EXPIRE/PERSIST, quoted string protocol parsing.

---

## Options

```
--port PORT        TCP listen port (default: 6380)
--max-keys N       Max keys before LRU eviction (0 = unlimited)
--snapshot FILE    JSON snapshot path (default: snapshot.json)
--stdin            Stdin mode (no TCP server)
--load             Auto-load snapshot at startup
--help             Show help
```
