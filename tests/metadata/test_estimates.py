import pytest

from openeo.metadata import (
    Band,
    BandDimension,
    CubeMetadata,
    SpatialDimension,
    TemporalDimension,
)
from openeo.metadata._estimates import (
    SizeEstimate,
    StacSizeEstimator,
    derived_from_stac_collection_url,
)

ROOT_URL = "https://stac.test/v1"
COLLECTION_URL = f"{ROOT_URL}/collections/s2"
SEARCH_URL = f"{ROOT_URL}/search"

COLLECTION = {
    "type": "Collection",
    "id": "s2",
    "links": [{"rel": "root", "href": ROOT_URL}],
    "item_assets": {
        "B02": {"proj:transform": [10, 0, 0, 0, -10, 0], "proj:code": "EPSG:32631"},
        "B05": {"proj:transform": [20, 0, 0, 0, -20, 0], "proj:code": "EPSG:32631"},
    },
}
ROOT = {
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


class TestSizeEstimate:
    def test_str(self):
        assert str(SizeEstimate(12345, "x")) == "~12,345"


class TestStacSizeEstimator:
    def test_spatial_native_crs(self, stac):
        x, y = StacSizeEstimator(COLLECTION_URL).estimate_spatial_dimension_sizes(bbox=(5, 51, 5.1, 51.1))
        # Finest grid (10m) is used: roughly 0.1 degree ~ 7 km (lon), 11 km (lat)
        assert x.source == "item_assets"
        assert 650 < x.value < 750
        assert 1050 < y.value < 1150

    def test_spatial_native_crs_from_search(self, requests_mock):
        collection = {**COLLECTION, "item_assets": {"B02": {"gsd": 10}}}
        requests_mock.get(COLLECTION_URL, json=collection)
        requests_mock.get(ROOT_URL, json=ROOT)
        requests_mock.post(SEARCH_URL, json={"features": [{"properties": {"proj:code": "EPSG:32631"}, "assets": {}}]})
        x, y = StacSizeEstimator(COLLECTION_URL).estimate_spatial_dimension_sizes(bbox=(5, 51, 5.1, 51.1))
        assert x.source == "search"
        assert 650 < x.value < 750

    def test_spatial_antimeridian(self, stac):
        x, y = StacSizeEstimator(COLLECTION_URL).estimate_spatial_dimension_sizes(bbox=(179.95, 0, -179.95, 0.1))
        assert x.value == pytest.approx(1115, rel=0.05)

    def test_spatial_bbox_in_other_crs(self, stac):
        x, y = StacSizeEstimator(COLLECTION_URL).estimate_spatial_dimension_sizes(
            bbox=(500000, 5650000, 501000, 5651000), bbox_crs=32631
        )
        assert (x.value, y.value) == (100, 100)

    @pytest.mark.parametrize(
        "collection",
        [
            {"type": "Collection", "item_assets": "nope"},
            {"type": "Collection", "item_assets": {"a": {"proj:transform": "bad"}}},
            {"type": "Collection", "summaries": {"gsd": ["x"]}},
            {"type": "Feature"},
            {},
        ],
    )
    def test_malformed_metadata(self, requests_mock, collection):
        requests_mock.get(COLLECTION_URL, json=collection)
        assert StacSizeEstimator(COLLECTION_URL).estimate_spatial_dimension_sizes(bbox=(5, 51, 6, 52)) is None

    def test_collection_not_found(self, requests_mock):
        requests_mock.get(COLLECTION_URL, status_code=404)
        estimator = StacSizeEstimator(COLLECTION_URL)
        assert estimator.estimate_spatial_dimension_sizes(bbox=(5, 51, 6, 52)) is None
        assert estimator.estimate_spatial_dimension_sizes(bbox=(5, 51, 6, 52)) is None
        assert requests_mock.call_count == 1

    def test_temporal_number_matched(self, stac):
        stac.post(SEARCH_URL, json={"numberMatched": 123, "features": [{}] * 5})
        size = StacSizeEstimator(COLLECTION_URL).estimate_temporal_dimension_size(
            bbox=(5, 51, 6, 52), datetime=("2024-01-01", "2024-02-01")
        )
        assert size == SizeEstimate(123, "numberMatched")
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
            size = estimator.estimate_temporal_dimension_size(bbox=(5, 51, 6, 52), datetime=("2024-01-01", None))
            assert size == SizeEstimate(7, "search")
        assert [r.method for r in stac.request_history].count("POST") == 1
        assert stac.last_request.json()["datetime"] == "2024-01-01/.."

    def test_temporal_no_search_endpoint(self, requests_mock):
        requests_mock.get(COLLECTION_URL, json=COLLECTION)
        requests_mock.get(ROOT_URL, json={"links": []})
        assert StacSizeEstimator(COLLECTION_URL).estimate_temporal_dimension_size(bbox=(5, 51, 6, 52)) is None

    def test_temporal_search_failure(self, stac):
        stac.post(SEARCH_URL, status_code=500)
        assert StacSizeEstimator(COLLECTION_URL).estimate_temporal_dimension_size(bbox=(5, 51, 6, 52)) is None


def test_derived_from_stac_collection_url():
    assert (
        derived_from_stac_collection_url({"links": [{"rel": "derived_from", "href": COLLECTION_URL}]}) == COLLECTION_URL
    )
    assert derived_from_stac_collection_url({"links": [{"rel": "derived_from", "href": "file:///x"}]}) is None
    assert derived_from_stac_collection_url({}) is None


def _metadata(stac_url=COLLECTION_URL, bbox=(5, 51, 5.1, 51.1), temporal=("2024-01-01", "2024-02-01"), **kwargs):
    metadata = CubeMetadata(
        dimensions=[
            SpatialDimension(name="x", extent=[bbox[0], bbox[2]], **kwargs),
            SpatialDimension(name="y", extent=[bbox[1], bbox[3]], **kwargs),
            TemporalDimension(name="t", extent=list(temporal)),
            BandDimension(name="bands", bands=[Band(name="B02")]),
        ]
    )
    if stac_url:
        metadata._size_estimator = StacSizeEstimator(stac_url)
    return metadata


class TestCubeMetadataEstimates:
    def test_estimates(self, stac):
        stac.post(SEARCH_URL, json={"numberMatched": 12, "features": []})
        metadata = _metadata()
        estimated = metadata._with_estimated_sizes()
        assert estimated.spatial_dimensions[0]._estimated_size.value > 600
        assert estimated.temporal_dimension._estimated_size == SizeEstimate(12, "numberMatched")
        # Original is immutable; estimates do not affect equality
        assert metadata.temporal_dimension._estimated_size is None
        assert estimated._dimensions == metadata._dimensions
        assert "_estimated_size" not in repr(estimated.temporal_dimension)

    def test_html(self, stac):
        stac.post(SEARCH_URL, json={"numberMatched": 12, "features": []})
        assert "~12" in _metadata()._repr_html_()

    def test_no_estimator(self):
        metadata = _metadata(stac_url=None)
        assert metadata._with_estimated_sizes().temporal_dimension._estimated_size is None

    def test_non_concrete_extent(self, stac):
        metadata = _metadata()
        metadata = metadata._clone_and_update(
            dimensions=[SpatialDimension(name="x", extent=[None, None]), *metadata._dimensions[1:]]
        )._keep_size_estimator_from(metadata)
        estimated = metadata._with_estimated_sizes()
        assert all(d._estimated_size is None for d in estimated._dimensions if hasattr(d, "_estimated_size"))
        assert stac.call_count == 0

    def test_step_based(self):
        estimated = _metadata(stac_url=None, bbox=(0, 0, 1, 2), step=0.25)._with_estimated_sizes()
        x, y = estimated.spatial_dimensions
        assert (x._estimated_size.value, y._estimated_size.value) == (4, 8)

    def test_step_based_not_for_other_crs(self):
        metadata = _metadata(stac_url=None, bbox=(500000, 5650000, 501000, 5651000), step=10, crs=32631)
        assert metadata._with_estimated_sizes().spatial_dimensions[0]._estimated_size is None

    def test_filters_keep_estimator(self):
        metadata = _metadata()
        assert metadata.filter_temporal(["2024-01-01", "2024-01-05"])._size_estimator is metadata._size_estimator
        assert metadata.filter_bbox(dict(west=5, east=5.05, south=51, north=51.05))._size_estimator is not None
        assert metadata.filter_bands(["B02"])._size_estimator is not None
        assert metadata.rename_dimension("t", "time")._size_estimator is not None

    def test_other_ops_drop_estimator(self):
        metadata = _metadata()
        assert metadata.rename_labels("bands", target=["X"])._size_estimator is None
        assert metadata._without_size_estimator()._size_estimator is None
        assert metadata.resample_spatial(resolution=10)._size_estimator is None
