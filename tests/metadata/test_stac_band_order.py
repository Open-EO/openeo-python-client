import pystac
import pytest

from openeo.internal.graph_building import PGNode
from openeo.metadata import Band, BandDimension, CubeMetadata, _StacMetadataParser
from openeo.rest.datacube import DataCube
from openeo.testing.stac import StacDummyBuilder


def _from_assets(names, *, kind="collection", declared_order=None):
    assets = {
        name: {
            "href": f"{name}.tif",
            "type": "image/tiff",
            "roles": ["data"],
            "bands": [{"name": name, "eo:common_name": {"B04": "red", "B08": "nir"}[name]}],
        }
        for name in names
    }
    dims = {"bands": {"type": "bands", "values": declared_order}} if declared_order else None
    if kind == "collection":
        obj = StacDummyBuilder.collection(stac_version="1.1.0", item_assets=assets, cube_dimensions=dims)
    else:
        obj = StacDummyBuilder.item(stac_version="1.1.0", assets=assets, cube_dimensions=dims)
    return DataCube(
        graph=PGNode("local"), metadata=_StacMetadataParser().metadata_from_stac_object(pystac.read_dict(obj))
    )


def _selection(cube, band):
    graph = cube.band(band).flat_graph()
    reducer = next(node for node in graph.values() if node["process_id"] == "reduce_dimension")
    nodes = reducer["arguments"]["reducer"]["process_graph"].values()
    args = next(n for n in nodes if n["process_id"] == "array_element")["arguments"]
    return {k: v for k, v in args.items() if k != "data"}


@pytest.mark.parametrize("kind", ["collection", "item"])
@pytest.mark.parametrize("names", [["B04", "B08"], ["B08", "B04"]])
def test_asset_map_order_is_not_backend_band_order(kind, names):
    cube = _from_assets(names, kind=kind)
    assert _selection(cube, "B08") == _selection(cube, "nir") == {"label": "B08"}
    assert _selection(cube, 0) == {"index": 0}
    dim = cube.metadata.band_dimension
    assert dim.contains_band("nir")
    with pytest.raises(ValueError, match="order"):
        dim.band_index("B08")
    with pytest.raises(ValueError, match="order"):
        dim.band_name(0)
    with pytest.raises(ValueError, match="order"):
        cube.filter_bands([0])
    assert _selection(cube.filter_bands(["B08", "B04"]), "red") == {"index": 1}


@pytest.mark.parametrize("kind", ["collection", "item"])
def test_declared_dimension_order_beats_asset_map(kind):
    cube = _from_assets(["B04", "B08"], kind=kind, declared_order=["B08", "B04"])
    assert _selection(cube, "nir") == {"index": 0}
    assert cube.metadata.band_dimension.band_name(0) == "B08"


def test_derived_unordered_dimension():
    cube = _from_assets(["B04", "B08"])
    dim = cube.metadata.band_dimension
    renamed = dim.rename("channels").rename_labels(target=["R"], source=["B04"]).append_band("new")
    with pytest.raises(ValueError, match="order"):
        renamed.band_index("R")
    assert renamed.contains_band("new")
    known = DataCube(graph=PGNode("other"), metadata=CubeMetadata([BandDimension("bands", [Band("B01")])]))
    assert _selection(known.merge_cubes(cube), "B08") == {"label": "B08"}
    assert _selection(cube.merge_cubes(known), "B01") == {"label": "B01"}
    assert known.metadata.band_dimension.band_index("B01") == 0


@pytest.mark.parametrize("append", [False, True])
@pytest.mark.parametrize("order", [["B04", "B08"], ["B08", "B04"]])
def test_spectral_index_preserves_band_identity_and_original_labels(order, append):
    from openeo.extra.spectral_indices import compute_indices

    cube = _from_assets(order)
    result = compute_indices(cube, ["NDVI"], append=append, variable_map={"R": "B04", "N": "B08"})
    graph = result.flat_graph()
    callback = next(n for n in graph.values() if n["process_id"] == "apply_dimension")["arguments"]["process"][
        "process_graph"
    ]
    subtract = next(n for n in callback.values() if n["process_id"] == "subtract")["arguments"]
    for operand, band in [("x", "B08"), ("y", "B04")]:
        selector = callback[subtract[operand]["from_node"]]["arguments"]
        assert selector == {"data": {"from_parameter": "data"}, "label": band}
    rename = next(n for n in graph.values() if n["process_id"] == "rename_labels")
    if append:
        labels = graph[rename["arguments"]["target"]["from_node"]]
        assert labels["process_id"] == "array_concat" and labels["arguments"]["array2"] == ["NDVI"]
        assert graph[labels["arguments"]["array1"]["from_node"]]["process_id"] == "dimension_labels"
        assert _selection(result, "B08") == {"label": "B08"}
    else:
        assert rename["arguments"]["target"] == ["NDVI"]
        assert _selection(result, "NDVI") == {"index": 0}


def test_ambiguous_common_name_does_not_guess_a_band_or_an_order():
    dim = BandDimension(
        "bands", [Band("B05", common_name="rededge"), Band("B06", common_name="rededge")], order_known=False
    )
    cube = DataCube(graph=PGNode("local"), metadata=CubeMetadata([dim]))
    with pytest.raises(ValueError, match="multiple bands"):
        cube.band("rededge")
    subset = cube.filter_bands("rededge")
    assert set(subset.metadata.band_names) == {"B05", "B06"}
    assert _selection(subset, "B06") == {"label": "B06"}
    assert "bands (order unknown)" in cube.metadata._repr_html_()


def test_partial_dimension_values_do_not_imply_a_complete_order():
    cube = _from_assets(["B04", "B08"], declared_order=["B04"])
    assert _selection(cube, "B08") == {"label": "B08"}
