import pytest

from openeo.metadata import (
    Band,
    BandDimension,
    CollectionMetadata,
    CubeMetadata,
    EstimatedSize,
    SpatialDimension,
    TemporalDimension,
)
from openeo.metadata._estimates import StacSizeEstimator, with_estimated_dimension_sizes
from openeo.util import BBoxDict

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
    "item_assets": {
        "B02": {"proj:transform": [10, 0, 0, 0, -10, 0], "proj:code": "EPSG:32631"},
        "B05": {"proj:transform": [20, 0, 0, 0, -20, 0], "proj:code": "EPSG:32631"},
    },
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


@pytest.fixture
def stac(requests_mock):
    requests_mock.get(COLLECTION_URL, json=COLLECTION)
    requests_mock.get(ROOT_URL, json=ROOT)
    return requests_mock


def bbox(west=5, south=51, east=5.1, north=51.1, crs=4326) -> BBoxDict:
    return BBoxDict(west=west, south=south, east=east, north=north, crs=crs)


class TestEstimatedSize:
    def test_value_and_str(self):
        assert EstimatedSize(12345).value == 12345
        assert str(EstimatedSize(12345)) == "~12,345"

    def test_lazy_evaluated_once(self):
        calls = []

        def f():
            calls.append(1)
            return 5

        size = EstimatedSize(f)
        assert calls == []
        assert (size.value, size.value, str(size)) == (5, 5, "~5")
        assert calls == [1]

    @pytest.mark.parametrize("f", [lambda: None, lambda: 1 / 0])
    def test_unknown(self, f):
        size = EstimatedSize(f)
        assert size.value is None
        assert str(size) == "?"


class TestStacSizeEstimator:
    def test_spatial_native_crs(self, stac):
        x, y = StacSizeEstimator(COLLECTION_URL).estimate_spatial_dimension_sizes(bbox=bbox())
        # Finest grid (10m): roughly 0.1 degree ~ 7 km (lon), 11 km (lat)
        assert 650 < x < 750
        assert 1050 < y < 1150

    def test_spatial_native_crs_from_search(self, requests_mock):
        collection = {**COLLECTION, "item_assets": {"B02": {"gsd": 10}}}
        requests_mock.get(COLLECTION_URL, json=collection)
        requests_mock.get(ROOT_URL, json=ROOT)
        requests_mock.post(SEARCH_URL, json={"features": [{"properties": {"proj:code": "EPSG:32631"}, "assets": {}}]})
        x, y = StacSizeEstimator(COLLECTION_URL).estimate_spatial_dimension_sizes(bbox=bbox())
        assert 650 < x < 750

    def test_spatial_non_square_resolution(self, requests_mock):
        asset = {"proj:transform": [10, 0, 0, 0, -20, 0], "proj:code": "EPSG:32631"}
        requests_mock.get(COLLECTION_URL, json={**COLLECTION, "item_assets": {"a": asset}})
        x, y = StacSizeEstimator(COLLECTION_URL).estimate_spatial_dimension_sizes(
            bbox=bbox(500000, 5650000, 501000, 5651000, crs=32631)
        )
        assert (x, y) == (100, 50)

    def test_spatial_native_crs_degrees(self, requests_mock):
        asset = {"proj:transform": [0.25, 0, 0, 0, -0.25, 0], "proj:code": "EPSG:4326"}
        requests_mock.get(COLLECTION_URL, json={**COLLECTION, "item_assets": {"a": asset}})
        x, y = StacSizeEstimator(COLLECTION_URL).estimate_spatial_dimension_sizes(bbox=bbox(5, 51, 6, 53))
        assert (x, y) == (4, 8)

    def test_spatial_antimeridian(self, stac):
        x, y = StacSizeEstimator(COLLECTION_URL).estimate_spatial_dimension_sizes(bbox=bbox(179.95, 0, -179.95, 0.1))
        assert x == pytest.approx(1115, rel=0.05)

    @pytest.mark.parametrize(
        "collection",
        [
            {**COLLECTION, "item_assets": "nope"},
            {**COLLECTION, "item_assets": {"a": {"proj:transform": "bad"}}},
            {**COLLECTION, "summaries": {"gsd": ["x"]}, "item_assets": {}},
            {"type": "Feature"},
            {},
        ],
    )
    def test_malformed_metadata(self, requests_mock, collection):
        requests_mock.get(COLLECTION_URL, json=collection)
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
        assert body["datetime"] == "2024-01-01/2024-02-01"
        assert "fields" in body

    def test_temporal_page_count_and_cache(self, stac):
        stac.post(SEARCH_URL, json={"features": [{}] * 7})
        estimator = StacSizeEstimator(COLLECTION_URL)
        for _ in range(2):
            assert estimator.estimate_temporal_dimension_size(bbox=bbox(), datetime=("2024-01-01", None)) == 7
        assert [r.method for r in stac.request_history].count("POST") == 1
        assert stac.last_request.json()["datetime"] == "2024-01-01/.."

    def test_temporal_no_search_endpoint(self, requests_mock):
        requests_mock.get(COLLECTION_URL, json=COLLECTION)
        requests_mock.get(ROOT_URL, json={**ROOT, "links": []})
        assert StacSizeEstimator(COLLECTION_URL).estimate_temporal_dimension_size(bbox=bbox()) is None

    def test_temporal_search_failure(self, stac):
        stac.post(SEARCH_URL, status_code=500)
        assert StacSizeEstimator(COLLECTION_URL).estimate_temporal_dimension_size(bbox=bbox()) is None


def test_derived_from_stac_url():
    def meta(links):
        return CollectionMetadata({"id": "S2", "links": links})

    assert meta([{"rel": "derived_from", "href": COLLECTION_URL}]).derived_from_stac_url() == COLLECTION_URL
    assert meta([{"rel": "derived_from", "href": "file:///x"}]).derived_from_stac_url() is None
    assert meta([]).derived_from_stac_url() is None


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
        metadata = with_estimated_dimension_sizes(_metadata(), StacSizeEstimator(COLLECTION_URL))
        assert stac.call_count == 0
        x, y = metadata.spatial_dimensions
        assert isinstance(x.size, EstimatedSize) and isinstance(y.size, EstimatedSize)
        assert 650 < x.size.value < 750
        stac.post(SEARCH_URL, json={"numberMatched": 12, "features": []})
        assert str(metadata.temporal_dimension.size) == "~12"

    def test_html(self, stac):
        stac.post(SEARCH_URL, json={"numberMatched": 12, "features": []})
        html = with_estimated_dimension_sizes(_metadata(), StacSizeEstimator(COLLECTION_URL))._repr_html_()
        assert "~12" in html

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

    def test_exact_size_is_kept(self, stac):
        metadata = _metadata()
        metadata = metadata._clone_and_update(
            dimensions=[metadata._dimensions[0]._with_size(100), *metadata._dimensions[1:]]
        )
        estimated = with_estimated_dimension_sizes(metadata, StacSizeEstimator(COLLECTION_URL))
        assert estimated.spatial_dimensions[0].size == 100

    def test_size_dropped_by_dimension_rebuilding_ops(self, stac):
        metadata = with_estimated_dimension_sizes(_metadata(), StacSizeEstimator(COLLECTION_URL))
        assert metadata.rename_dimension("t", "time").temporal_dimension.size is not None
        assert metadata.filter_temporal(["2024-01-01", "2024-01-05"]).temporal_dimension.size is None
        assert metadata.filter_bbox(dict(west=5, east=5.05, south=51, north=51.05)).spatial_dimensions[0].size is None
        assert metadata.resample_spatial(resolution=10).spatial_dimensions[0].size is None
        assert metadata._without_dimension_sizes().temporal_dimension.size is None
