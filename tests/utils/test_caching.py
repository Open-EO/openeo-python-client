from openeo.utils.caching import CACHE_MISS, SimpleDictCache


class TestSimpleDictCache:

    def test_basics(self):
        cache = SimpleDictCache()
        assert cache.get("foo") is None
        cache.set("foo", "bar")
        assert cache.get("foo") == "bar"

    def test_get_default(self):
        cache = SimpleDictCache()

        assert cache.get("foo") is None
        assert cache.get("foo", default="baz") == "baz"
        assert cache.get("foo") is None

        cache.set("foo", "bar")

        assert cache.get("foo") == "bar"
        assert cache.get("foo", default="baz") == "bar"
        assert cache.get("foo") == "bar"

    def test_cached_none_vs_miss(self):
        cache = SimpleDictCache()

        assert cache.get("foo", default=CACHE_MISS) is CACHE_MISS

        cache.set("foo", None)

        assert cache.get("foo", default=CACHE_MISS) is None

    def test_tuple_key(self):
        cache = SimpleDictCache()

        cache.set(("foo", 1), "bar")

        assert cache.get(("foo", 1)) == "bar"
        assert cache.get(("foo", 2)) is None

    def test_clear(self):
        cache = SimpleDictCache()

        cache.set("foo", "bar")
        assert cache.get("foo") == "bar"

        cache.clear()
        assert cache.get("foo") is None
