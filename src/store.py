"""
Thread-safe in-memory key-value store with TTL, persistence, pub/sub, and LRU eviction.
"""

import time
import threading
import json
import fnmatch
import sys
import os
import heapq
from collections import OrderedDict, deque
from typing import Any, Optional, Dict, List, Tuple
import logging

logger = logging.getLogger(__name__)


class StoreValue:
    """Wrapper for stored values with metadata."""
    __slots__ = ('value', 'vtype', 'expires_at', 'last_access')

    def __init__(self, value: Any, vtype: str, expires_at: Optional[float] = None):
        self.value = value
        self.vtype = vtype          # 'string' | 'list' | 'integer'
        self.expires_at = expires_at
        self.last_access = time.monotonic()

    def is_expired(self) -> bool:
        return self.expires_at is not None and time.monotonic() > self.expires_at

    def ttl(self) -> int:
        if self.expires_at is None:
            return -1
        remaining = self.expires_at - time.monotonic()
        return max(0, int(remaining)) if remaining > 0 else -2

    def touch(self):
        self.last_access = time.monotonic()


class KVStore:
    """
    Thread-safe in-memory key-value store.

    Supports:
    - String/integer/list values
    - TTL-based expiration (lazy + periodic cleanup)
    - SAVE/LOAD persistence snapshots (JSON)
    - Pub/Sub messaging
    - LRU eviction with configurable max_keys
    - INCR/DECR atomic integer ops
    - LPUSH/RPUSH/LPOP/RPOP list operations
    """

    def __init__(self, max_keys: int = 0, snapshot_file: str = "snapshot.json",
                 cleanup_interval: float = 1.0):
        self._data: OrderedDict[str, StoreValue] = OrderedDict()
        self._lock = threading.RLock()
        self.max_keys = max_keys          # 0 = unlimited
        self.snapshot_file = snapshot_file
        self.cleanup_interval = cleanup_interval

        # Stats
        self._total_sets = 0
        self._expired_cleaned = 0
        self._evicted_lru = 0

        # Pub/Sub
        self._pubsub_lock = threading.Lock()
        self._subscribers: Dict[str, List[threading.Queue]] = {}

        # Expiry min-heap: (expires_at, key) — for efficient bulk cleanup
        self._expiry_heap: List[Tuple[float, str]] = []
        self._expiry_heap_lock = threading.Lock()

        # Background cleanup thread
        self._stop_event = threading.Event()
        self._cleanup_thread = threading.Thread(
            target=self._periodic_cleanup, daemon=True, name="kvstore-cleanup"
        )
        self._cleanup_thread.start()

    # ──────────────────────────────────────────────────────────────────────────
    # Core Commands
    # ──────────────────────────────────────────────────────────────────────────

    def set(self, key: str, value: str, ex: Optional[int] = None) -> str:
        """SET key value [EX seconds]"""
        expires_at = time.monot