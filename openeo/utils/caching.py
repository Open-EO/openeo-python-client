import abc
from typing import Any, Dict, Hashable, Protocol

# Sentinel to distinguish a cache miss from a cached `None` value,
# e.g. `if (value := cache.get(key, default=CACHE_MISS)) is not CACHE_MISS: ...`
CACHE_MISS = object()


class BasicCache(Protocol):
    """
    Basic cache interface/protocol with just a `set` and `get`
    """

    @abc.abstractmethod
    def get(self, key: Hashable, *, default: Any = None) -> Any: ...

    @abc.abstractmethod
    def set(self, key: Hashable, value: Any) -> None: ...


class SimpleDictCache(BasicCache):
    """
    Simple, unbounded, in-memory, dict-based cache.
    """

    def __init__(self):
        self._data: Dict[Hashable, Any] = {}

    def get(self, key: Hashable, *, default: Any = None) -> Any:
        return self._data.get(key, default)

    def set(self, key: Hashable, value: Any) -> None:
        self._data[key] = value

    def clear(self) -> None:
        self._data.clear()
