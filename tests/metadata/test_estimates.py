import collections
import datetime
import logging
import time
from unittest import mock

import pytest

import openeo
from openeo.metadata import (
    Band,
    BandDimension,
    CollectionMetadata,
    CubeMetadata,
    SpatialDimension,
    TemporalDimension,
    _EstimatedSize,
)
from openeo.metadata._estimates import (
    StacSizeEstimator,
    _cql2_filter_from_properties,
    _RequestFailure,
    with_estimated_dimension_sizes,
)
from openeo.rest.datacube import DataCube
from openeo.rest.graph_building import collection_property
from openeo.util import BBoxDict
from openeo.utils.caching import SimpleDictCache


@pytest.fixture(autouse=True)
def _clear_stac_size_estimation_cache():
    """Avoid leaking (process-wide) STAC request cache between tests."""
    StacSizeEstimator._default_request_cache.clear()


ROOT_URL = "https://stac.test/v1"
COLLECTION_URL = f"{ROOT_URL}/collections/s2"
SEARCH_URL = f"{ROOT_URL}/search"

COLLECTION = {
    "type": "Collection",
    "stac_version": "1.0.0",
    "id": "s2",
    "description": "S2",
    "license": "proprietary",
    "extent": {"spatial": {"bbox": [[-180, -90, 180, 90]]}, "temporal": {"interval": [[None, None]]}},
    "links": [{"rel": "root", "href": ROOT_URL}],
    "item_assets": {"B02": {"gsd": 10}, "B05": {"gsd": 20}},
}
ROOT = {
    "type": "Catalog",
    "stac_version": "1.0.0",
    "id": "root",
    "description": "root",
    "conformsTo": ["https://api.stacspec.org/v1.0.0/item-search"],
    "links": [
        {"rel": "search", "href": SEARCH_URL, "method": "GET"},
        {"rel": "search", "href": SEARCH_URL, "method": "POST"},
    ],
}
ROOT_WITH_FILTER = {
    **ROOT,
    "conformsTo": [
        "https://api.stacspec.org/v1.0.0/item-search",
        "https://api.stacspec.org/v1.0.0-rc.2/item-search#filter",
        "http://www.opengis.net/spec/cql2/1.0/conf/basic-cql2",
        "http://www.opengis.net/spec/cql2/1.0/conf/cql2-json",
    ],
}
CLOUD_FILTER = {"op": "<=", "args": [{"property": "eo:cloud_cover"}, 30]}


def item(datetime="2024-01-10T10:00:00Z", crs="EPSG:32631", **asset_transforms) -> dict:
    """STAC item (as returned by the probe search request) with given `proj:transform` per asset."""
    return {
        "properties": {"datetime": datetime, "proj:code": crs},
        "assets": {k: {"proj:transform": t} for k, t in asset_transforms.items()},
    }


S2_ITEM = item(B02=[10, 0, 0, 0, -10, 0], B05=[20, 0, 0, 0, -20, 0])


@pytest.fixture
def stac(requests_mock):
    requests_mock.get(COLLECTION_URL, json=COLLECTION)
    requests_mock.get(ROOT_URL, json=ROOT)
    requests_mock.post(SEARCH_URL, json={"features": [S2_ITEM]})
    return requests_mock


def _request_histogram(requests_mock):
    """Return a histogram of request URLs in the given `requests_mock`."""
    return collections.Counter(r.url for r in requests_mock.request_history)


def bbox(west=5, south=51, east=5.1, north=51.1, crs=4326) -> BBoxDict:
    return BBoxDict(west=west, south=south, east=east, north=north, crs=crs)


class TestEstimatedSize:
    def test_value_and_str(self):
        assert _EstimatedSize(12345).value == 12345
        assert str(_EstimatedSize(12345)) == "≈12,345"

    def test_lazy_evaluated_once(self):
        calls = []

        def f():
            calls.append(1)
            return 5

        size = _EstimatedSize(f)
        assert calls == []
        assert (size.value, size.value, str(size)) == (5, 5, "≈5")
        assert calls == [1]

    @pytest.mark.parametrize("f", [lambda: None, lambda: 1 / 0])
    def test_unknown(self, f):
        size = _EstimatedSize(f)
        assert size.value is None
        assert str(size) == "?"


class TestStacSizeEstimator:
    def test_spatial_native_crs(self, stac):
        x, y = StacSizeEstimator(COLLECTION_URL).estimate_spatial_dimension_sizes(bbox=bbox())
        # Finest grid (10m): roughly 0.1 degree ~ 7 km (lon), 11 km (lat)
        assert 650 < x < 750
        assert 1050 < y < 1150

    def test_spatial_non_square_resolution(self, stac):
        stac.post(SEARCH_URL, json={"features": [item(a=[10, 0, 0, 0, -20, 0])]})
        x, y = StacSizeEstimator(COLLECTION_URL).estimate_spatial_dimension_sizes(
            bbox=bbox(500000, 5650000, 501000, 5651000, crs=32631)
        )
        assert (x, y) == (100, 50)

    def test_spatial_native_crs_degrees(self, stac):
        stac.post(SEARCH_URL, json={"features": [item(crs="EPSG:4326", a=[0.25, 0, 0, 0, -0.25, 0])]})
        x, y = StacSizeEstimator(COLLECTION_URL).estimate_spatial_dimension_sizes(bbox=bbox(5, 51, 6, 53))
        assert (x, y) == (4, 8)

    def test_spatial_item_level_transform(self, stac):
        feature = item(crs="EPSG:4326", a={})
        feature["properties"]["proj:transform"] = [0.25, 0, 0, 0, -0.25, 0]
        feature["assets"] = {"a": {}}
        stac.post(SEARCH_URL, json={"features": [feature]})
        x, y = StacSizeEstimator(COLLECTION_URL).estimate_spatial_dimension_sizes(bbox=bbox(5, 51, 6, 53))
        assert (x, y) == (4, 8)

    @pytest.mark.parametrize(
        ["crs", "gsd", "expected"],
        [
            # UTM: `gsd` as resolution
            ("EPSG:32631", 10, (732, 1132)),
            # LAEA Europe
            ("EPSG:3035", 10, (775, 1158)),
            # Lon/lat: equal-angle approximation (0.01 degree)
            ("EPSG:4326", 1113.2, (10, 10)),
            # Web Mercator: map units are not ground meters
            ("EPSG:3857", 10, None),
            # Projected CRS in US survey feet
            ("EPSG:2263", 10, None),
        ],
    )
    def test_spatial_gsd(self, stac, crs, gsd, expected):
        """No `proj:transform` in probed items: fall back on `gsd` of the collection, depending on the native CRS."""
        stac.get(COLLECTION_URL, json={**COLLECTION, "item_assets": {"B02": {"gsd": gsd + 10}, "B03": {"gsd": gsd}}})
        stac.post(SEARCH_URL, json={"features": [item(crs=crs)]})
        assert StacSizeEstimator(COLLECTION_URL).estimate_spatial_dimension_sizes(bbox=bbox()) == expected

    def test_spatial_gsd_from_summaries(self, stac):
        stac.get(COLLECTION_URL, json={**COLLECTION, "item_assets": {}, "summaries": {"gsd": [20, 10]}})
        stac.post(SEARCH_URL, json={"features": [item()]})
        x, y = StacSizeEstimator(COLLECTION_URL).estimate_spatial_dimension_sizes(bbox=bbox())
        assert 650 < x < 750

    def test_spatial_gsd_without_crs(self, stac):
        stac.post(SEARCH_URL, json={"features": [{"properties": {}, "assets": {}}]})
        assert StacSizeEstimator(COLLECTION_URL).estimate_spatial_dimension_sizes(bbox=bbox()) is None

    def test_spatial_antimeridian(self, stac):
        x, y = StacSizeEstimator(COLLECTION_URL).estimate_spatial_dimension_sizes(bbox=bbox(179.95, 0, -179.95, 0.1))
        assert x == pytest.approx(1115, rel=0.05)

    @pytest.mark.parametrize(
        "collection",
        [
            {**COLLECTION, "item_assets": "nope"},
            {**COLLECTION, "summaries": {"gsd": ["x"]}, "item_assets": {}},
            {"type": "Feature"},
            {},
        ],
    )
    def test_malformed_metadata(self, stac, collection):
        stac.get(COLLECTION_URL, json=collection)
        stac.post(SEARCH_URL, json={"features": [item()]})
        assert StacSizeEstimator(COLLECTION_URL).estimate_spatial_dimension_sizes(bbox=bbox()) is None

    @pytest.mark.parametrize(
        "features",
        [
            "nope",
            ["nope"],
            [{"properties": "nope", "assets": "nope"}],
            [item(a="bad")],
            [item(a=[10, 0, 0, 0, "x", 0])],
            [item(crs="nope", a=[10, 0, 0, 0, -10, 0])],
        ],
    )
    def test_malformed_items(self, stac, features):
        stac.get(COLLECTION_URL, json={**COLLECTION, "item_assets": {}})
        stac.post(SEARCH_URL, json={"features": features})
        assert StacSizeEstimator(COLLECTION_URL).estimate_spatial_dimension_sizes(bbox=bbox()) is None

    def test_collection_not_found(self, requests_mock):
        requests_mock.get(COLLECTION_URL, status_code=404)
        estimator = StacSizeEstimator(COLLECTION_URL)
        assert estimator.estimate_spatial_dimension_sizes(bbox=bbox()) is None
        assert estimator.estimate_spatial_dimension_sizes(bbox=bbox()) is None
        assert requests_mock.call_count == 1

    def test_temporal_number_matched(self, stac):
        stac.post(SEARCH_URL, json={"numberMatched": 123, "features": [{}] * 5})
        size = StacSizeEstimator(COLLECTION_URL).estimate_temporal_dimension_size(
            bbox=bbox(5, 51, 6, 52), datetime=("2024-01-01", "2024-02-01")
        )
        assert size == 123
        body = stac.last_request.json()
        assert body["collections"] == ["s2"]
        assert body["limit"] == 25
        assert body["bbox"] == [5, 51, 6, 52]
        assert body["datetime"] == "2024-01-01T00:00:00Z/2024-02-01T00:00:00Z"
        assert "fields" in body

    def test_temporal_page_count_and_cache(self, stac):
        stac.post(SEARCH_URL, json={"features": [{}] * 7})
        estimator = StacSizeEstimator(COLLECTION_URL)
        for _ in range(2):
            assert estimator.estimate_temporal_dimension_size(bbox=bbox(), datetime=("2024-01-01", None)) == 7
        assert [r.method for r in stac.request_history].count("POST") == 1
        assert stac.last_request.json()["datetime"] == "2024-01-01T00:00:00Z/.."

    def test_temporal_extrapolate_full_page(self, stac):
        """Full page (PROBAV-like): 2 tiles per day, page cut off halfway a day, item outside interval."""
        days = [f"2015-09-{d:02d}" for d in range(3, 0, -1)] + [f"2015-08-{d:02d}" for d in range(31, 21, -1)]
        datetimes = [f"{d}T00:00:00Z" for d in days for _ in range(2)][:25]
        stac.post(
            SEARCH_URL,
            json={"numberMatched": 162, "features": [{"properties": {"datetime": d}} for d in datetimes]},
        )
        size = StacSizeEstimator(COLLECTION_URL).estimate_temporal_dimension_size(
            bbox=bbox(), datetime=("2015-06-15", "2015-09-03"), exclusive_end="2015-09-03"
        )
        # 12 distinct days (in interval) in page, with 11 gaps of 1 day: daily over 80 days
        assert size == 80

    @pytest.mark.parametrize("number_matched", [{}, {"numberMatched": 1000}])
    def test_temporal_extrapolate_every_other_day(self, stac, number_matched):
        """Full page: extrapolate observation days over the full interval, regardless of `numberMatched`."""
        # Sorted by datetime (descending): every other day, 2 tiles per day, starting at (exclusive) end of interval
        days = [datetime.date(2024, 4, 10) - datetime.timedelta(days=2 * i) for i in range(13)]
        datetimes = [f"{d.isoformat()}T10:00:00Z" for d in days for _ in range(2)][:25]
        stac.post(SEARCH_URL, json={**number_matched, "features": [{"properties": {"datetime": d}} for d in datetimes]})
        size = StacSizeEstimator(COLLECTION_URL).estimate_temporal_dimension_size(
            bbox=bbox(), datetime=("2024-01-01", "2024-04-10")
        )
        # 100 days, observation every other day
        assert size == 50

    @pytest.mark.parametrize(["descending", "expected"], [(True, 49), (False, 13)])
    def test_temporal_extrapolate_open_ended(self, stac, descending, expected):
        """Open ended interval: only extrapolate when page is sorted descending (latest item known)."""
        days = [datetime.date(2024, 4, 8) - datetime.timedelta(days=2 * i) for i in range(13)]
        datetimes = [f"{d.isoformat()}T10:00:00Z" for d in days for _ in range(2)][:25]
        if not descending:
            datetimes = datetimes[::-1]
        stac.post(SEARCH_URL, json={"features": [{"properties": {"datetime": d}} for d in datetimes]})
        size = StacSizeEstimator(COLLECTION_URL).estimate_temporal_dimension_size(
            bbox=bbox(), datetime=("2024-01-02", None)
        )
        # Every other day from 2024-01-02 up to (latest) 2024-04-08: 49 observations
        assert size == expected

    def test_temporal_partial_page_without_number_matched(self, stac):
        datetimes = ["2024-01-03T10:00:00Z", "2024-01-03T10:00:00Z", "2024-01-02T10:00:00Z"]
        stac.post(SEARCH_URL, json={"features": [{"properties": {"datetime": d}} for d in datetimes]})
        size = StacSizeEstimator(COLLECTION_URL).estimate_temporal_dimension_size(
            bbox=bbox(), datetime=("2024-01-01", "2024-04-10")
        )
        assert size == 2

    def test_temporal_no_search_endpoint(self, requests_mock):
        requests_mock.get(COLLECTION_URL, json=COLLECTION)
        requests_mock.get(ROOT_URL, json={**ROOT, "links": []})
        assert StacSizeEstimator(COLLECTION_URL).estimate_temporal_dimension_size(bbox=bbox()) is None

    def test_temporal_search_failure(self, stac):
        stac.post(SEARCH_URL, status_code=500)
        assert StacSizeEstimator(COLLECTION_URL).estimate_temporal_dimension_size(bbox=bbox()) is None

    def test_search_only_post(self, stac):
        stac.get(ROOT_URL, json={**ROOT, "links": [{"rel": "search", "href": SEARCH_URL}, ROOT["links"][0]]})
        assert StacSizeEstimator(COLLECTION_URL).estimate_temporal_dimension_size(bbox=bbox()) is None
        assert [r.method for r in stac.request_history] == ["GET", "GET"]

    def test_default_caching(self, stac):
        estimator1 = StacSizeEstimator(COLLECTION_URL)
        estimator2 = StacSizeEstimator(COLLECTION_URL)

        assert _request_histogram(stac) == {}

        assert estimator1.estimate_temporal_dimension_size(bbox=bbox()) == 1
        assert _request_histogram(stac) == {ROOT_URL: 1, COLLECTION_URL: 1, SEARCH_URL: 1}

        assert estimator2.estimate_temporal_dimension_size(bbox=bbox()) == 1
        assert _request_histogram(stac) == {ROOT_URL: 1, COLLECTION_URL: 1, SEARCH_URL: 2}

    def test_custom_caching(self, stac):
        # Reuse cache between estimator 1 and 2, give estimator 3 its own cache:
        cache1 = SimpleDictCache()
        cache2 = cache1
        cache3 = SimpleDictCache()

        estimator1 = StacSizeEstimator(COLLECTION_URL, cache=cache1)
        estimator2 = StacSizeEstimator(COLLECTION_URL, cache=cache2)
        estimator3 = StacSizeEstimator(COLLECTION_URL, cache=cache3)

        assert _request_histogram(stac) == {}

        assert estimator1.estimate_temporal_dimension_size(bbox=bbox()) == 1
        assert _request_histogram(stac) == {ROOT_URL: 1, COLLECTION_URL: 1, SEARCH_URL: 1}

        assert estimator2.estimate_temporal_dimension_size(bbox=bbox()) == 1
        assert _request_histogram(stac) == {ROOT_URL: 1, COLLECTION_URL: 1, SEARCH_URL: 2}

        assert estimator3.estimate_temporal_dimension_size(bbox=bbox()) == 1
        assert _request_histogram(stac) == {ROOT_URL: 2, COLLECTION_URL: 2, SEARCH_URL: 3}

    def test_failure_caching(self, stac):
        stac.get(COLLECTION_URL, status_code=503)

        estimator1 = StacSizeEstimator(COLLECTION_URL)
        estimator2 = StacSizeEstimator(COLLECTION_URL)
        assert _request_histogram(stac) == {}

        assert estimator1.estimate_temporal_dimension_size(bbox=bbox()) is None
        assert _request_histogram(stac) == {COLLECTION_URL: 1}

        assert estimator2.estimate_temporal_dimension_size(bbox=bbox()) is None
        assert _request_histogram(stac) == {COLLECTION_URL: 1}

    def test_time_budget(self, stac):
        def slow_collection(request, context):
            time.sleep(0.2)
            return COLLECTION

        stac.get(COLLECTION_URL, json=slow_collection)
        estimator = StacSizeEstimator(COLLECTION_URL, time_budget=0.1)
        assert estimator.estimate_temporal_dimension_size(bbox=bbox()) is None
        # No requests after exhausting the time budget
        assert [r.url for r in stac.request_history] == [COLLECTION_URL]

    def test_filter_supported(self, stac):
        stac.get(ROOT_URL, json=ROOT_WITH_FILTER)
        stac.post(SEARCH_URL, json={"features": [{}] * 3})
        estimator = StacSizeEstimator(COLLECTION_URL)
        assert estimator.estimate_temporal_dimension_size(bbox=bbox(), filter=CLOUD_FILTER) == 3
        body = stac.last_request.json()
        assert body["filter"] == CLOUD_FILTER
        assert body["filter-lang"] == "cql2-json"
        # Spatial estimate reuses the same (filtered) probe
        estimator.estimate_spatial_dimension_sizes(bbox=bbox(), filter=CLOUD_FILTER)
        assert [r.method for r in stac.request_history].count("POST") == 1
        # Unfiltered probe is cached separately
        estimator.estimate_temporal_dimension_size(bbox=bbox())
        assert [r.method for r in stac.request_history].count("POST") == 2
        assert "filter" not in stac.last_request.json()

    def test_filter_not_supported(self, stac):
        stac.post(SEARCH_URL, json={"features": [{}] * 3})
        assert StacSizeEstimator(COLLECTION_URL).estimate_temporal_dimension_size(bbox=bbox(), filter=CLOUD_FILTER) == 3
        body = stac.last_request.json()
        assert "filter" not in body and "filter-lang" not in body

    def test_filter_failure_fallback(self, stac):
        stac.get(ROOT_URL, json=ROOT_WITH_FILTER)

        def search(request, context):
            if "filter" in request.json():
                context.status_code = 400
                return {"code": "BadRequest", "description": "unknown property"}
            return {"features": [{}] * 3}

        stac.post(SEARCH_URL, json=search)
        assert StacSizeEstimator(COLLECTION_URL).estimate_temporal_dimension_size(bbox=bbox(), filter=CLOUD_FILTER) == 3
        assert [("filter" in r.json()) for r in stac.request_history if r.method == "POST"] == [True, False]


def _properties(properties=None, **kwargs) -> dict:
    """Build `properties` argument like `load_collection`/`load_stac` do."""
    return DataCube._build_load_properties_argument(properties=properties, **kwargs)


class TestCql2FilterFromProperties:
    PROP = {"property": "eo:cloud_cover"}

    @pytest.mark.parametrize(
        ["properties", "expected"],
        [
            (None, None),
            ({}, None),
            (_properties(max_cloud_cover=30), CLOUD_FILTER),
            (_properties(collection_property("eo:cloud_cover") < 30), {"op": "<", "args": [PROP, 30]}),
            (_properties(collection_property("eo:cloud_cover") > 5), {"op": ">", "args": [PROP, 5]}),
            (_properties({"eo:cloud_cover": lambda v: 30 >= v}), {"op": "<=", "args": [PROP, 30]}),
            (
                _properties({"eo:cloud_cover": lambda v: v.between(10, 50)}),
                {"op": "and", "args": [{"op": ">=", "args": [PROP, 10]}, {"op": "<=", "args": [PROP, 50]}]},
            ),
            (
                _properties({"eo:cloud_cover": lambda v: openeo.processes.and_(v >= 10, v < 50)}),
                {"op": "and", "args": [{"op": ">=", "args": [PROP, 10]}, {"op": "<", "args": [PROP, 50]}]},
            ),
            (
                _properties(collection_property("platform") == "sentinel-2a"),
                {"op": "=", "args": [{"property": "platform"}, "sentinel-2a"]},
            ),
            (
                _properties({"platform": lambda v: v != "sentinel-2c"}),
                {"op": "<>", "args": [{"property": "platform"}, "sentinel-2c"]},
            ),
            (
                _properties({"platform": lambda v: openeo.processes.array_contains(["S2A", "S2B"], v)}),
                {
                    "op": "or",
                    "args": [
                        {"op": "=", "args": [{"property": "platform"}, "S2A"]},
                        {"op": "=", "args": [{"property": "platform"}, "S2B"]},
                    ],
                },
            ),
            (
                _properties({"eo:cloud_cover": lambda v: openeo.processes.not_(v > 50)}),
                {"op": "not", "args": [{"op": ">", "args": [PROP, 50]}]},
            ),
        ],
    )
    def test_translate(self, properties, expected):
        assert _cql2_filter_from_properties(properties) == expected

    def test_multiple_properties(self):
        properties = _properties(
            [collection_property("platform") == "S2B", collection_property("sat:relative_orbit") == 8],
            max_cloud_cover=30,
        )
        assert _cql2_filter_from_properties(properties) == {
            "op": "and",
            "args": [
                {"op": "=", "args": [{"property": "platform"}, "S2B"]},
                {"op": "=", "args": [{"property": "sat:relative_orbit"}, 8]},
                CLOUD_FILTER,
            ],
        }

    @pytest.mark.parametrize(
        "predicate",
        [
            lambda v: v.ln() < 3,
            lambda v: v <= openeo.api.process.Parameter.number("max_cc", description="max"),
            lambda v: openeo.processes.eq(v, "S2A", case_sensitive=False),
            lambda v: openeo.processes.or_(v < 10, v.ln() > 3),
        ],
    )
    def test_untranslatable_properties_are_skipped(self, predicate):
        properties = _properties({"eo:cloud_cover": predicate, "platform": lambda v: v == "S2A"})
        assert _cql2_filter_from_properties(properties) == {"op": "=", "args": [{"property": "platform"}, "S2A"]}
        assert _cql2_filter_from_properties(_properties({"eo:cloud_cover": predicate})) is None

    def test_from_json(self):
        properties = {
            "eo:cloud_cover": {
                "process_graph": {
                    "lte1": {
                        "process_id": "lte",
                        "arguments": {"x": {"from_parameter": "value"}, "y": 30},
                        "result": True,
                    }
                }
            }
        }
        assert _cql2_filter_from_properties(properties) == CLOUD_FILTER


def test_collection_metadata_get_links():
    metadata = CollectionMetadata(
        {
            "id": "S2",
            "links": [
                {"rel": "derived_from", "href": COLLECTION_URL},
                {"rel": "license", "href": "https://license.test", "title": "License"},
                {"rel": "derived_from"},
                "nope",
            ],
        }
    )
    assert [(link.rel, link.href) for link in metadata.get_links()] == [
        ("derived_from", COLLECTION_URL),
        ("license", "https://license.test"),
    ]
    assert [link.href for link in metadata.get_links(rel="derived_from")] == [COLLECTION_URL]
    assert metadata.get_links(rel="self") == []
    assert CollectionMetadata({"id": "S2"}).get_links() == []


def _metadata(bbox=(5, 51, 5.1, 51.1), temporal=("2024-01-01", "2024-02-01")) -> CubeMetadata:
    return CubeMetadata(
        dimensions=[
            SpatialDimension(name="x", extent=[bbox[0], bbox[2]]),
            SpatialDimension(name="y", extent=[bbox[1], bbox[3]]),
            TemporalDimension(name="t", extent=list(temporal)),
            BandDimension(name="bands", bands=[Band(name="B02")]),
        ]
    )


class TestWithEstimatedDimensionSizes:
    def test_lazy_estimates(self, stac):
        stac.post(
            SEARCH_URL, json={"numberMatched": 12, "features": [{**S2_ITEM, "properties": {"proj:code": "EPSG:32631"}}]}
        )
        metadata = with_estimated_dimension_sizes(_metadata(), StacSizeEstimator(COLLECTION_URL))
        assert stac.call_count == 0
        x, y = metadata.spatial_dimensions
        assert isinstance(x.size, _EstimatedSize) and isinstance(y.size, _EstimatedSize)
        assert 650 < x.size.value < 750
        assert str(metadata.temporal_dimension.size) == "≈12"

    def test_properties_filter(self, stac):
        stac.get(ROOT_URL, json=ROOT_WITH_FILTER)
        stac.post(SEARCH_URL, json={"numberMatched": 4, "features": [{}] * 4})
        metadata = with_estimated_dimension_sizes(
            _metadata(), StacSizeEstimator(COLLECTION_URL), properties=_properties(max_cloud_cover=30)
        )
        assert metadata.temporal_dimension.size.value == 4
        assert stac.last_request.json()["filter"] == CLOUD_FILTER

    def test_setup_failure(self, stac):
        metadata = _metadata()
        with mock.patch("openeo.metadata._estimates._bbox_from_dimension_extents", side_effect=RuntimeError("nope")):
            assert with_estimated_dimension_sizes(metadata, StacSizeEstimator(COLLECTION_URL)) is metadata

    @pytest.mark.parametrize(
        ["item_assets", "asset_transforms", "expected"],
        [
            # Only `gsd` in STAC metadata: openEO dimension `step` is preferred
            ({"B02": {"gsd": 1000}}, {}, (4, 8)),
            # No grid info in STAC metadata at all
            ({}, {}, (4, 8)),
            # Proper `proj:transform` in the items takes precedence
            ({}, {"B02": [0.125, 0, 0, 0, -0.125, 0]}, (8, 16)),
        ],
    )
    def test_step_fallback(self, stac, item_assets, asset_transforms, expected):
        stac.get(COLLECTION_URL, json={**COLLECTION, "item_assets": item_assets})
        stac.post(SEARCH_URL, json={"features": [item(crs="EPSG:4326", **asset_transforms)]})
        metadata = CubeMetadata(
            dimensions=[
                SpatialDimension(name="x", extent=[5, 6], crs=4326, step=0.25),
                SpatialDimension(name="y", extent=[51, 53], crs=4326, step=0.25),
            ]
        )
        x, y = with_estimated_dimension_sizes(metadata, StacSizeEstimator(COLLECTION_URL)).spatial_dimensions
        assert (x.size.value, y.size.value) == expected

    def test_html(self, stac):
        stac.post(SEARCH_URL, json={"numberMatched": 12, "features": []})
        html = with_estimated_dimension_sizes(_metadata(), StacSizeEstimator(COLLECTION_URL))._repr_html_()
        assert (
            '<abbr title="Estimate, based on quick STAC metadata probing (actual size may differ)">≈12</abbr>' in html
        )

    def test_source_metadata_unchanged(self, stac):
        original = _metadata()
        with_estimated_dimension_sizes(original, StacSizeEstimator(COLLECTION_URL))
        assert original.temporal_dimension.size is None

    def test_non_concrete_extent(self, stac):
        metadata = _metadata()
        metadata = metadata._clone_and_update(
            dimensions=[SpatialDimension(name="x", extent=[None, None]), *metadata._dimensions[1:]]
        )
        estimated = with_estimated_dimension_sizes(metadata, StacSizeEstimator(COLLECTION_URL))
        assert [getattr(d, "size", None) for d in estimated._dimensions] == [None] * 4
        assert stac.call_count == 0

    @pytest.mark.parametrize("axis", ["x", "y"])
    def test_empty_spatial_intersection(self, stac, axis):
        requested = bbox(
            west=10 if axis == "x" else 5,
            east=11 if axis == "x" else 5.1,
            south=55 if axis == "y" else 51,
            north=56 if axis == "y" else 51.1,
        )
        metadata = _metadata().filter_bbox(requested)
        estimated = with_estimated_dimension_sizes(
            metadata, StacSizeEstimator(COLLECTION_URL), spatial_extent=requested
        )
        assert next(d for d in estimated.spatial_dimensions if d.name == axis).size == 0
        assert estimated.temporal_dimension.size == 0
        assert stac.call_count == 0

    def test_non_concrete_spatial_extent_uses_requested_bbox(self, stac):
        metadata = _metadata()
        metadata = metadata._clone_and_update(
            dimensions=[SpatialDimension(name="x", extent=[None, None]), *metadata._dimensions[1:]]
        )
        estimated = with_estimated_dimension_sizes(metadata, StacSizeEstimator(COLLECTION_URL), spatial_extent=bbox())
        assert estimated.temporal_dimension.size.value == 1
        assert stac.last_request.json()["bbox"] == [5, 51, 5.1, 51.1]

    def test_exact_size_is_kept(self, stac):
        metadata = _metadata()
        metadata = metadata._clone_and_update(
            dimensions=[metadata._dimensions[0]._clone_and_update(size=100), *metadata._dimensions[1:]]
        )
        estimated = with_estimated_dimension_sizes(metadata, StacSizeEstimator(COLLECTION_URL))
        assert estimated.spatial_dimensions[0].size == 100

    def test_size_dropped_by_dimension_rebuilding_ops(self, stac):
        metadata = with_estimated_dimension_sizes(_metadata(), StacSizeEstimator(COLLECTION_URL))
        assert metadata.rename_dimension("t", "time").temporal_dimension.size is not None
        assert metadata.filter_temporal(["2024-01-01", "2024-01-05"]).temporal_dimension.size is None
        assert metadata.filter_bbox(dict(west=5, east=5.05, south=51, north=51.05)).spatial_dimensions[0].size is None
        assert metadata.resample_spatial(resolution=10).spatial_dimensions[0].size is None

    def test_with_dimension_size(self, stac):
        metadata = with_estimated_dimension_sizes(_metadata(), StacSizeEstimator(COLLECTION_URL))
        x_size = metadata.spatial_dimensions[0].size
        without_t = metadata._with_dimension_size(name="t", size=None)
        assert without_t.temporal_dimension.size is None
        assert without_t.spatial_dimensions[0].size is x_size
        assert metadata._with_dimension_size(name="t", size=5).temporal_dimension.size == 5
        assert metadata._with_dimension_size(name="nope", size=5) is metadata
        assert metadata._with_dimension_size(name="bands", size=5) is metadata
        assert metadata._get_dimension("x") is metadata.spatial_dimensions[0]
        assert metadata._get_dimension("nope") is None


class TestAcceptanceCases:
    """
    Mimic the acceptance criteria use cases (see `plans/827-dimension-size-estimates.md`),
    with responses shaped like those of the CDSE openEO and STAC APIs.
    """

    OPENEO_URL = "https://openeo.test"
    SPATIAL_EXTENT = {"west": 3, "south": 51, "east": 3.1, "north": 51.1}

    @pytest.fixture
    def stac_root(self, requests_mock):
        requests_mock.get(ROOT_URL, json=ROOT)

    def _setup(self, requests_mock, *, cid, stac_collection, features, dimensions, bands):
        requests_mock.get(self.OPENEO_URL, json={"api_version": "1.2.0"})
        requests_mock.get(
            f"{self.OPENEO_URL}/collections/{cid}",
            json={
                "id": cid,
                "links": [{"rel": "derived_from", "href": f"{ROOT_URL}/collections/{stac_collection['id']}"}],
                "cube:dimensions": {**dimensions, "bands": {"type": "bands", "values": bands}},
            },
        )
        requests_mock.get(f"{ROOT_URL}/collections/{stac_collection['id']}", json=stac_collection)
        return requests_mock.post(SEARCH_URL, json={"type": "FeatureCollection", "features": features})

    @pytest.mark.parametrize("loader", ["load_collection", "load_stac"])
    @pytest.mark.parametrize(
        ["collection_extent", "load_extent", "observations", "expected"],
        [
            (["2026-03-01", "2026-04-01"], ["2026-04-01", "2026-05-01"], ["2026-04-01"], 1),
            (["2026-03-01", "2026-04-01"], None, ["2026-04-01"], 1),
            (["2026-03-01", "2026-04-01"], ["2026-03-01", "2026-04-01"], ["2026-04-01"], 0),
            (["2026-03-01", "2026-04-01"], ["2026-03-01", "2026-05-01"], ["2026-04-01"], 1),
        ],
    )
    def test_temporal_load_endpoints(
        self, requests_mock, stac_root, loader, collection_extent, load_extent, observations, expected
    ):
        dimensions = {
            "x": {"type": "spatial", "axis": "x", "extent": [0, 10], "reference_system": 4326},
            "y": {"type": "spatial", "axis": "y", "extent": [50, 60], "reference_system": 4326},
            "t": {"type": "temporal", "extent": collection_extent},
        }
        search = self._setup(
            requests_mock,
            cid="S2",
            stac_collection=COLLECTION,
            features=[item(datetime=f"{d}T00:00:00Z") for d in observations],
            dimensions=dimensions,
            bands=["B02"],
        )
        con = openeo.connect(self.OPENEO_URL)
        if loader == "load_collection":
            cube = con.load_collection("S2", spatial_extent=self.SPATIAL_EXTENT, temporal_extent=load_extent)
        else:
            metadata = _metadata(temporal=collection_extent)
            with mock.patch("openeo.rest.datacube.metadata_from_stac", return_value=metadata):
                cube = con.load_stac(COLLECTION_URL, temporal_extent=load_extent)
        assert cube.metadata.temporal_dimension.size.value == expected
        assert search.call_count == 1

    def test_sentinel2(self, requests_mock, stac_root):
        """Native UTM grid from the items; tiles of the same pass and multiple passes per day count as one."""
        # Items on 12 days (2 passes per day), last one at (exclusive) end of interval
        datetimes = [f"2026-09-{d:02d}T10:{m}:00Z" for d in range(25, 2, -2) for m in ["36", "46"]]
        features = [
            {
                "properties": {"datetime": d, "proj:code": "EPSG:32631"},
                "assets": {"B03_10m": {"proj:transform": [10, 0, 499980, 0, -10, 5700000]}},
            }
            for d in datetimes
        ]
        search = self._setup(
            requests_mock,
            cid="SENTINEL2_L2A",
            stac_collection={
                **COLLECTION,
                "id": "sentinel-2-l2a",
                "item_assets": {
                    "B03_10m": {"gsd": 10, "proj:shape": [10980, 10980], "roles": ["data"]},
                    "B05_20m": {"gsd": 20, "proj:shape": [5490, 5490], "roles": ["data"]},
                },
            },
            features=features,
            # Non-4326 spatial dimensions: no client-side filtering of their extents
            dimensions={
                "x": {"type": "spatial", "axis": "x", "extent": [166021, 833979], "reference_system": 32631},
                "y": {"type": "spatial", "axis": "y", "extent": [0, 9329005], "reference_system": 32631},
                "t": {"type": "temporal", "extent": ["2015-07-04T00:00:00Z", None]},
            },
            bands=["B03", "B04", "B05"],
        )
        con = openeo.connect(self.OPENEO_URL)
        cube = con.load_collection(
            "SENTINEL2_L2A",
            spatial_extent=self.SPATIAL_EXTENT,
            temporal_extent=["2026-09-03", "2026-09-25"],
            bands=["B03", "B04"],
        )
        x, y = cube.metadata.spatial_dimensions
        assert (x.size.value, y.size.value, cube.metadata.temporal_dimension.size.value) == (702, 1114, 11)
        assert search.call_count == 1
        assert search.last_request.json()["fields"]["include"] == [
            "properties.datetime",
            "properties.start_datetime",
            "properties.proj:code",
            "properties.proj:epsg",
            "properties.proj:transform",
            "assets",
        ]

    def test_copernicus_dem(self, requests_mock, stac_root):
        """Native lon/lat grid (non-square pixels) from the items, without grid info in `item_assets`"""
        transform = [1 / 2400, 0, 3 - 1 / 4800, 0, -1 / 3600, 52 + 1 / 7200]
        features = [
            {
                "properties": {"datetime": d, "proj:code": "EPSG:4326"},
                "assets": {"data": {"proj:transform": transform}},
            }
            # Item outside of requested temporal interval should be ignored
            for d in ["2011-03-25T00:00:00Z", "2011-03-25T00:00:00Z", "2011-01-25T00:00:00Z"]
        ]
        search = self._setup(
            requests_mock,
            cid="COPERNICUS_30",
            stac_collection={
                **COLLECTION,
                "id": "cop-dem-glo-30-dged-cog",
                "summaries": {"gsd": [30], "proj:code": ["EPSG:4326"]},
                "item_assets": {"data": {"roles": ["data"]}, "manifest": {"roles": ["metadata"]}},
            },
            features=features,
            dimensions={
                "x": {"type": "spatial", "axis": "x", "extent": [-180, 180], "reference_system": 4326},
                "y": {"type": "spatial", "axis": "y", "extent": [-90, 90], "reference_system": 4326},
                "t": {"type": "temporal", "extent": ["2010-12-01T00:00:00Z", None]},
            },
            bands=["DEM"],
        )
        con = openeo.connect(self.OPENEO_URL)
        cube = con.load_collection(
            "COPERNICUS_30",
            spatial_extent=self.SPATIAL_EXTENT,
            temporal_extent=["2011-03-20", "2011-03-29"],
            bands=["DEM"],
        )
        x, y = cube.metadata.spatial_dimensions
        assert (x.size.value, y.size.value, cube.metadata.temporal_dimension.size.value) == (241, 361, 1)
        assert search.call_count == 1
        assert "assets" in search.last_request.json()["fields"]["include"]

    def test_terrascope_s5p(self, requests_mock, stac_root):
        """Item level `proj:transform` (no grid info in assets), monthly composites (`start_datetime`)"""
        features = [
            {
                "properties": {
                    "datetime": f"{m}-01T00:00:00Z",
                    "start_datetime": f"{m}-01T00:00:00Z",
                    "proj:code": "EPSG:4326",
                    "proj:transform": [0.02, 0.0, -180.0, 0.0, -0.02, 89.6, 0.0, 0.0, 1.0],
                },
                "assets": {"NO2": {}, "NO2_WEIGHT": {}},
            }
            for m in ["2026-03", "2026-02", "2026-01", "2025-12"]
        ]
        search = self._setup(
            requests_mock,
            cid="TERRASCOPE_S5P_L3_NO2_TM",
            stac_collection={
                **COLLECTION,
                "id": "terrascope-s5p-l3-no2-tm-v2",
                "summaries": {"gsd": [2200]},
                "item_assets": {"NO2": {"roles": ["data"]}, "NO2_WEIGHT": {"roles": ["data"]}},
            },
            features=features,
            dimensions={
                "x": {"type": "spatial", "axis": "x", "extent": [-180, 180], "reference_system": 4326},
                "y": {"type": "spatial", "axis": "y", "extent": [-90, 90], "reference_system": 4326},
                "t": {"type": "temporal", "extent": ["2018-05-01T00:00:00Z", None]},
            },
            bands=["NO2", "NO2_WEIGHT"],
        )
        con = openeo.connect(self.OPENEO_URL)
        cube = con.load_collection(
            "TERRASCOPE_S5P_L3_NO2_TM",
            spatial_extent={"west": 2.1, "south": 50.3, "east": 5.7, "north": 51.6},
            temporal_extent=["2025-12-01", "2026-03-29"],
            bands=["NO2", "NO2_WEIGHT"],
        )
        x, y = cube.metadata.spatial_dimensions
        assert (x.size.value, y.size.value, cube.metadata.temporal_dimension.size.value) == (180, 65, 4)
        assert search.last_request.json()["datetime"] == "2025-12-01T00:00:00Z/2026-03-29T00:00:00Z"

    @pytest.mark.parametrize("loader", ["load_collection", "load_stac"])
    def test_max_cloud_cover(self, requests_mock, loader):
        """Property filters (e.g. on cloud cover) are passed on to the probe: only count matching observations."""
        requests_mock.get(ROOT_URL, json=ROOT_WITH_FILTER)
        dimensions = {
            "x": {"type": "spatial", "axis": "x", "extent": [0, 10], "reference_system": 4326},
            "y": {"type": "spatial", "axis": "y", "extent": [50, 60], "reference_system": 4326},
            "t": {"type": "temporal", "extent": ["2026-03-01", None]},
        }
        search = self._setup(
            requests_mock,
            cid="S2",
            stac_collection=COLLECTION,
            features=[item(datetime=f"2026-03-{d:02d}T10:00:00Z") for d in [5, 15]],
            dimensions=dimensions,
            bands=["B02"],
        )
        con = openeo.connect(self.OPENEO_URL)
        temporal_extent = ["2026-03-01", "2026-04-01"]
        if loader == "load_collection":
            cube = con.load_collection(
                "S2", spatial_extent=self.SPATIAL_EXTENT, temporal_extent=temporal_extent, max_cloud_cover=30
            )
        else:
            with mock.patch("openeo.rest.datacube.metadata_from_stac", return_value=_metadata(temporal=temporal_extent)):
                cube = con.load_stac(
                    COLLECTION_URL,
                    temporal_extent=temporal_extent,
                    properties=[collection_property("eo:cloud_cover") <= 30],
                )
        assert cube.metadata.temporal_dimension.size.value == 2
        assert search.call_count == 1
        assert search.last_request.json()["filter"] == CLOUD_FILTER
        assert search.last_request.json()["filter-lang"] == "cql2-json"
