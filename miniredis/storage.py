# miniredis/storage.py
import time
from typing import Dict, Optional

class Datastore:
    def __init__(self):
        self._store: Dict[bytes, bytes] = {}
        self._expires: Dict[bytes, float] = {}

    def _evict_if_expired(self, key: bytes) -> bool:
        if key in self._expires:
            if time.time() > self._expires[key]:
                del self._store[key]
                del self._expires[key]
                return True
        return False

    def set(self, key: bytes, value: bytes, px: Optional[int] = None) -> None:
        self._store[key] = value
        if px is not None:
            self._expires[key] = time.time() + (px / 1000.0)
        elif key in self._expires:
            del self._expires[key]

    def get(self, key: bytes) -> Optional[bytes]:
        self._evict_if_expired(key)
        return self._store.get(key)
    
    def delete(self, key: bytes) -> int:
        self._evict_if_expired(key)
        if key in self._store:
            del self._store[key]
            if key in self._expires:
                del self._expires[key]
            return 1
        return 0