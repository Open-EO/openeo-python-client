import pytest
import requests

from openeo.metadata import (
    Band,
    BandDimension,
    CollectionMetadata,
    CubeMetadata,
    SpatialDimension,
    TemporalDimension,
)
from openeo.metadata._estimates import (
    DISABLE_ENV_VAR,
    SizeEstimate,
    StacSizeEstimator,
    derived_from_stac_collection_url,
)

COLLECTION_URL = "https://stac.test/v1/collections/s2"

COLLECTION = {
    "type": "Collection",
    "id": "s2",
    "links": [{"rel": "items", "href": f"{COLLECTION_URL}/items"}],
    "item_assets": {
        "B02_10m": {"gsd": 10, "eo:bands": [{"name": "B02"}]},
        "B05_20m": {"gsd": 20, "eo:bands": [{"name": "B05"}]},
        "B05_60m": {"proj:transform": [60, 0, 0, 0, -60, 0], "eo:bands": [{"name": "B05"}]},
    },
}


@pytest.fixture
def stac(requests_mock):
    requests_mock.get(COLLECTION_URL, json=COLLECTION)
    return requests_mock


class TestStacSizeEstimator:
    def test_resolution(self, stac):
        estimator = StacSizeEstimator(COLLECTION_URL)
        assert estimator.resolution() == SizeEstimate(10, "item_assets")
        assert estimator.resolution(bands=["B05"]).value == 20
        assert estimator.resolution(bands=["unknown"]).value == 10

    def test_resolution_summaries_fallback(self, requests_mock):
        requests_mock.get(COLLECTION_URL, json={"type": "Collection", "summaries": {"gsd": [30, 15]}})
        assert StacSizeEstimator(COLLECTION_URL).resolution() == SizeEstimate(15, "summaries")

    def test_resolution_degrees(self):
        asset = {"proj:transform": [0.001, 0, 0, 0, -0.001, 0], "proj:code": "EPSG:4326"}
        assert StacSizeEstimator._asset_resolution_m(asset) == pytest.approx(111.32)

    def test_estimate_pixels(self, stac):
        estimator = StacSizeEstimator(COLLECTION_URL)
        x, y = estimator.estimate_pixels(west=4, south=50, east=4.1, north=50.1)
        # 0.1 degree lat ~ 11.1 km; 0.1 degree lon at lat 50 ~ 7.2 km
        assert y.value == 1114
        assert x.value == 715

    def test_estimate_pixels_no_resolution(self, requests_mock):
        requests_mock.get(COLLECTION_URL, json={"type": "Collection"})
        assert StacSizeEstimator(COLLECTION_URL).estimate_pixels(west=4, south=50, east=5, north=51) is None

    def test_estimate_observations_number_matched(self, stac):
        search = stac.get(f"{COLLECTION_URL}/items", json={"numberMatched": 123, "features": [{}] * 3})
        estimator = StacSizeEstimator(COLLECTION_URL, limit=3)
        result = estimator.estimate_observations(bbox=(4, 50, 5, 51), datetime=("2025-06-01", None))
        assert result == SizeEstimate(123, "numberMatched")
        assert search.last_request.qs == {
            "limit": ["3"],
            "fields": ["+properties.datetime"],
            "bbox": ["4,50,5,51"],
            "datetime": ["2025-06-01/.."],
        }

    def test_estimate_observations_context_matched(self, stac):
        stac.get(f"{COLLECTION_URL}/items", json={"context": {"matched": 42}, "features": []})
        assert StacSizeEstimator(COLLECTION_URL).estimate_observations().value == 42

    def test_estimate_observations_count_fallback(self, stac):
        stac.get(f"{COLLECTION_URL}/items", json={"features": [{}, {}]})
        assert StacSizeEstimator(COLLECTION_URL).estimate_observations() == SizeEstimate(2, "search")

    def test_estimate_observations_cached(self, stac):
        search = stac.get(f"{COLLECTION_URL}/items", json={"numberMatched": 5})
        estimator = StacSizeEstimator(COLLECTION_URL)
        estimator.estimate_observations()
        estimator.estimate_observations()
        assert search.call_count == 1

    def test_failures_are_swallowed(self, stac):
        stac.get(f"{COLLECTION_URL}/items", status_code=500)
        estimator = StacSizeEstimator(COLLECTION_URL)
        assert estimator.estimate_observations() is None

    def test_timeout_is_swallowed_and_cached(self, requests_mock):
        mock = requests_mock.get(COLLECTION_URL, exc=requests.exceptions.ConnectTimeout)
        estimator = StacSizeEstimator(COLLECTION_URL)
        assert estimator.resolution() is None
        assert estimator.resolution() is None
        assert mock.call_count == 1
        assert mock.last_request.timeout == 2.0

    def test_no_items_link(self, requests_mock):
        requests_mock.get(COLLECTION_URL, json={"type": "Collection"})
        assert StacSizeEstimator(COLLECTION_URL).estimate_observations() is None

    def test_not_a_collection(self, requests_mock):
        requests_mock.get(COLLECTION_URL, json={"type": "Feature"})
        assert StacSizeEstimator(COLLECTION_URL).resolution() is None


def test_derived_from_stac_collection_url():
    assert (
        derived_from_stac_collection_url({"links": [{"rel": "derived_from", "href": COLLECTION_URL}]}) == COLLECTION_URL
    )
    assert derived_from_stac_collection_url({"links": [{"rel": "derived_from", "href": "NDVI300_2025"}]}) is None
    assert derived_from_stac_collection_url({}) is None


class TestCubeMetadataEstimates:
    @pytest.fixture
    def metadata(self):
        metadata = CubeMetadata(
            dimensions=[
                SpatialDimension(name="x", axis="x", extent=[4, 4.1]),
                SpatialDimension(name="y", axis="y", extent=[50, 50.1]),
                TemporalDimension(name="t", extent=["2025-06-01", "2025-06-08"]),
                BandDimension(name="bands", bands=[Band("B02")]),
            ]
        )
        metadata._size_estimator = StacSizeEstimator(COLLECTION_URL)
        return metadata

    def test_estimated_dimension_sizes(self, stac, metadata):
        stac.get(f"{COLLECTION_URL}/items", json={"numberMatched": 7})
        assert metadata.estimated_dimension_sizes() == {
            "x": SizeEstimate(715, "item_assets"),
            "y": SizeEstimate(1114, "item_assets"),
            "t": SizeEstimate(7, "numberMatched"),
        }

    def test_estimates_follow_filters(self, stac, metadata):
        search = stac.get(f"{COLLECTION_URL}/items", json={"numberMatched": 3})
        filtered = metadata.filter_temporal(["2025-06-02", "2025-06-04"]).filter_bbox(
            {"west": 4, "south": 50, "east": 4.05, "north": 50.05}
        )
        sizes = filtered.estimated_dimension_sizes()
        assert sizes["x"].value == 358
        assert sizes["t"].value == 3
        assert search.last_request.qs["bbox"] == ["4,50,4.05,50.05"]
        assert search.last_request.qs["datetime"] == ["2025-06-02t00:00:00z/2025-06-04t00:00:00z"]

    def test_opt_out(self, stac, metadata, monkeypatch):
        monkeypatch.setenv(DISABLE_ENV_VAR, "1")
        assert metadata.estimated_dimension_sizes() == {}
        assert stac.call_count == 0

    def test_no_estimator(self):
        assert (
            CubeMetadata(dimensions=[TemporalDimension(name="t", extent=[None, None])]).estimated_dimension_sizes()
            == {}
        )

    def test_repr_html(self, stac, metadata):
        stac.get(f"{COLLECTION_URL}/items", json={"numberMatched": 7})
        html = metadata._repr_html_()
        assert ">~7</td>" in html
        assert ">~715</td>" in html

    def test_collection_metadata_derived_from(self, stac):
        collection = CollectionMetadata(
            {
                "id": "S2",
                "links": [{"rel": "derived_from", "href": COLLECTION_URL}],
                "cube:dimensions": {"x": {"type": "spatial", "axis": "x", "extent": [4, 4.1]}},
            }
        )
        assert collection._size_estimator.collection_url == COLLECTION_URL
        assert collection._clone_and_update()._size_estimator is collection._size_estimator
