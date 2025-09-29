import time
from threading import Lock
from typing import Dict, Any, Optional

CACHE_TTL_SECONDS = 60

class CacheService:
    def __init__(self, ttl_seconds: float):
        self._cache: Dict[str, tuple] = {}
        self._ttl = ttl_seconds
        self._lock = Lock()

    def _get_key(self, parameters: Dict[str, Any]) -> str:
        import json
        return json.dumps(sorted(parameters.items()))

    def get(self, parameters: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        key = self._get_key(parameters)
        with self._lock:
            if key in self._cache:
                timestamp_exp, value = self._cache[key]
                if time.time() < timestamp_exp:
                    return value
                del self._cache[key]
        return None

    def set(self, parameters: Dict[str, Any], value: Dict[str, Any]):
        key = self._get_key(parameters)
        with self._lock:
            self._cache[key] = (time.time() + self._ttl, value)

PROXY_CACHE = CacheService(CACHE_TTL_SECONDS)
