#include "store.h"
#include "protocol.h"
#include "server.h"

#include <iostream>
#include <string>
#include <cstring>
#include <csignal>

using namespace kvstore;

static KVStore*    g_store  = nullptr;
static TcpServer*  g_server = nullptr;

void handle_signal(int) {
    std::cout << "\n[main] Shutting down...\n";
    if (g_server) g_server->stop();
    if (g_store)  g_store->cmd_save();
    std::exit(0);
}

void print_usage(const char* prog) {
    std::cout
        << "Usage: " << prog << " [OPTIONS]\n\n"
        << "Options:\n"
        << "  --port PORT        TCP port to listen on (default: 6380)\n"
        << "  --max-keys N       LRU eviction when key count exceeds N (0=unlimited)\n"
        << "  --snapshot FILE    Snapshot file path (default: snapshot.json)\n"
        << "  --stdin            Read commands from stdin (no TCP server)\n"
        << "  --load             Auto-load snapshot on startup\n"
        << "  --help             Show this help\n\n"
        << "Commands:\n"
        << "  SET key value [EX seconds]   Set a key with optional TTL\n"
        << "  GET key                      Get a value\n"
        << "  DEL key                      Delete a key\n"
        << "  KEYS pattern                 List keys matching glob pattern\n"
        << "  TTL key                      Remaining TTL in seconds\n"
        << "  INCR/DECR key               Atomic integer increment/decrement\n"
        << "  LPUSH/RPUSH key val         Push to list head/tail\n"
        << "  LPOP/RPOP key               Pop from list head/tail\n"
        << "  PUBLISH channel message     Publish to pub/sub channel\n"
        << "  SUBSCRIBE channel           Subscribe to pub/sub channel\n"
        << "  SAVE                        Snapshot to disk\n"
        << "  LOAD                        Restore from snapshot\n"
        << "  STATS                       Memory & operation stats\n"
        << "  PING                        Health check\n"
        << "  FLUSH                       Delete all keys\n"
        << "  EXPIRE key seconds          Set TTL on existing key\n"
        << "  PERSIST key                 Remove TTL from key\n"
        << "  EXISTS key                  Check if key exists\n"
        << "  TYPE key                    Get value type\n"
        << "  QUIT / EXIT                 Disconnect (TCP) / exit (stdin)\n";
}

int main(int argc, char* argv[]) {
    uint16_t    port          = 6380;
    size_t      max_keys      = 0;
    std::string snapshot_file = "snapshot.json";
    bool        use_stdin     = false;
    bool        auto_load     = false;

    for (int i = 1; i < argc; ++i) {
        if (!strcmp(argv[i], "--help")) { print_usage(argv[0]); return 0; }
        else if (!strcmp(argv[i], "--stdin"))      use_stdin  = true;
        else if (!strcmp(argv[i], "--load"))       auto_load  = true;
        else if (!strcmp(argv[i], "--port") && i+1 < argc)
            port = (uint16_t)std::stoi(argv[++i]);
        else if (!strcmp(argv[i], "--max-keys") && i+1 < argc)
            max_keys = (size_t)std::stoi(argv[++i]);
        else if (!strcmp(argv[i], "--snapshot") && i+1 < argc)
            snapshot_file = argv[++i];
    }

    std::signal(SIGINT,  handle_signal);
    std::signal(SIGTERM, handle_signal);

    KVStore store(max_keys, snapshot_file);
    g_store = &store;

    if (auto_load) {
        std::string res = store.cmd_load();
        std::cout << "[main] LOAD: " << human(res) << " keys restored\n";
    }

    // ── stdin mode ─────────────────────────────────────────────────────────
    if (use_stdin) {
        std::cout << "kvstore> stdin mode. Type HELP for commands.\n";
        std::string line;
        std::shared_ptr<Subscriber> sub;
        std::string channel;

        while (true) {
            if (!sub) std::cout << "kvstore> " << std::flush;
            if (!std::getline(std::cin, line)) break;
            if (line == "quit" || line == "exit" || line == "QUIT" || line == "EXIT")
                break;
            if (line.empty()) continue;

            std::string resp = process(store, line, sub, channel);
            std::cout << human(resp) << "\n";
        }
        store.cmd_save();
        return 0;
    }

    // ── TCP server mode ────────────────────────────────────────────────────
    TcpServer server(store, port);
    g_server = &server;

    if (!server.start()) {
        std::cerr << "[main] Failed to start TCP server\n";
        return 1;
    }

    std::cout << "[main] kvstore running. Press Ctrl+C to stop.\n";
    std::cout << "[main] Connect: telnet 127.0.0.1 " << port
              << "  or  nc 127.0.0.1 " << port << "\n";

    // Block main thread
    while (true) std::this_thread::sleep_for(std::chrono::seconds(60));
    return 0;
}
