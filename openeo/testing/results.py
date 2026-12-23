"""
Assert functions for comparing actual (batch job) results against expected reference data.
"""

import io
import json
import logging
import re
import tempfile
import urllib.parse
from pathlib import Path
from typing import TYPE_CHECKING, Callable, Iterable, List, NamedTuple, Optional, Tuple, Union

import numpy
import pyproj
import requests
import shapely
import shapely.errors
import shapely.geometry
import xarray
import xarray.testing
from xarray import DataArray

from openeo.rest.job import DEFAULT_JOB_RESULTS_FILENAME, BatchJob, JobResults
from openeo.util import repr_truncate
from openeo.utils.http import session_with_retries

if TYPE_CHECKING:
    import pyarrow

_log = logging.getLogger(__name__)

_DEFAULT_RTOL = 1e-6
_DEFAULT_ATOL = 1e-6
_DEFAULT_TOL_M = 0.001
_DEFAULT_GEOMTOL = 0.0
_DEFAULT_PIXELTOL = 0.0
_WGS84 = pyproj.CRS.from_epsg(4326)
_IGNORED_POLYGON_PROPERTIES = {"field_id"}
_GEOJSON_GEOMETRY_TYPES = {
    "Point",
    "MultiPoint",
    "LineString",
    "MultiLineString",
    "Polygon",
    "MultiPolygon",
    "GeometryCollection",
}

_PANDAS_UNNAMED_INDEX_COLUMN = re.compile(r"__index_level_\d+__")

# https://paulbourke.net/dataformats/asciiart
DEFAULT_GRAYSCALE_70_CHARACTERS = r"$@B%8&WM#*oahkbdpqwmZO0QLCJUYXzcvunxrjft/\|()1{}[]?-_+~<>i!lI;:,\"^`'. "[::-1]
DEFAULT_GRAYSCALE_10_CHARACTERS = " .:-=+*#%@"


def _load_xarray_netcdf(path: Union[str, Path], **kwargs) -> xarray.Dataset:
    """
    Load a netCDF file as Xarray Dataset
    """
    _log.debug(f"_load_xarray_netcdf: {path!r}")
    return xarray.load_dataset(path, **kwargs)


def _load_rioxarray_geotiff(path: Union[str, Path], **kwargs) -> xarray.DataArray:
    """
    Load a GeoTIFF file as Xarray DataArray (using `rioxarray` extension).
    """
    _log.debug(f"_load_rioxarray_geotiff: {path!r}")
    try:
        import rioxarray
    except ImportError as e:
        raise ImportError("This feature requires 'rioxarray` as optional dependency.") from e
    return rioxarray.open_rasterio(path, **kwargs)


def _load_xarray(path: Union[str, Path], **kwargs) -> Union[xarray.Dataset, xarray.DataArray]:
    """
    Generically load a netCDF/GeoTIFF file as Xarray Dataset/DataArray.
    """
    path = Path(path)
    if path.suffix.lower() in {".nc", ".netcdf"}:
        return _load_xarray_netcdf(path, **kwargs)
    elif path.suffix.lower() in {".tif", ".tiff", ".gtiff", ".geotiff"}:
        return _load_rioxarray_geotiff(path, **kwargs)
    raise ValueError(f"Unsupported file type: {path}")


def _load_json(path: Union[str, Path]) -> object:
    """
    Load a JSON file.
    """
    with Path(path).open("r", encoding="utf-8") as f:
        return json.load(f)


def _as_json(data: Union[dict, list, str, Path]) -> object:
    """
    Get data as JSON object (loading from file if needed).
    """
    if isinstance(data, (str, Path)):
        return _load_json(data)
    return data


def _as_xarray_dataset(data: Union[str, Path, xarray.Dataset]) -> xarray.Dataset:
    """
    Get data as Xarray Dataset (loading from file if needed).
    """
    if isinstance(data, (str, Path)):
        data = _load_xarray(data)
    # TODO auto-convert DataArray to Dataset?
    if not isinstance(data, xarray.Dataset):
        raise ValueError(f"Unsupported type: {type(data)}")
    return data


def _as_xarray_dataarray(data: Union[str, Path, xarray.DataArray]) -> xarray.DataArray:
    """
    Convert a path to a NetCDF/GeoTIFF file to an Xarray DataArray.

    :param data: path to a NetCDF/GeoTIFF file or Xarray DataArray
    :return: Xarray DataArray
    """
    if isinstance(data, (str, Path)):
        data = _load_xarray(data)
    # TODO: auto-convert Dataset to DataArray?
    if not isinstance(data, xarray.DataArray):
        raise ValueError(f"Unsupported type: {type(data)}")
    return data


def _ascii_art(
    diff_data: DataArray,
    *,
    max_width: int = 60,
    y_vs_x_aspect_ratio=2.5,
    grayscale_characters: str = DEFAULT_GRAYSCALE_70_CHARACTERS,
) -> str:
    max_grayscale_idx = len(grayscale_characters) - 1
    x_scale: int = max(1, int(diff_data.sizes["x"] / max_width))
    y_scale: int = max(1, int(diff_data.sizes["y"] / (max_width / y_vs_x_aspect_ratio)))
    data_max = diff_data.max().item()
    if data_max == 0:
        data_max = 1
    coarsened = diff_data.coarsen(dim={"x": x_scale, "y": y_scale}, boundary="pad").mean()
    coarsened = coarsened.transpose("y", "x", ...)
    top = "┌" + "─" * coarsened.sizes["x"] + "┐\n"
    bottom = "\n└" + "─" * coarsened.sizes["x"] + "┘"

    def _pixel_char(v) -> str:
        i = 0 if numpy.isnan(v) else int(v * max_grayscale_idx / data_max)
        if v > 0 and i == 0:
            i = 1  # don't show a blank for a difference above the threshold
        else:
            i = min(max_grayscale_idx, i)
        return grayscale_characters[i]

    return top + "\n".join(["│" + "".join([_pixel_char(v) for v in row]) + "│" for row in coarsened]) + bottom


def _compare_xarray_dataarray_xy(
    actual: Union[xarray.DataArray, str, Path],
    expected: Union[xarray.DataArray, str, Path],
    *,
    rtol: float = _DEFAULT_RTOL,
    atol: float = _DEFAULT_ATOL,
    name: str = None,
) -> List[str]:
    """
    Additional compare for two compatible spatial xarray DataArrays with tolerance (rtol, atol)
    :return: list of issues (empty if no issues)
    """
    issues = []

    actual_as_float = actual.astype(dtype=float)
    expected_as_float = expected.astype(dtype=float)

    threshold = abs(expected_as_float * rtol) + atol
    diff_exact = abs(expected_as_float - actual_as_float)
    diff_mask = diff_exact > threshold
    diff_lenient = diff_exact.where(diff_mask)

    non_x_y_dims = list(set(expected_as_float.dims) - {"x", "y"})
    value_mapping = dict(map(lambda d: (d, expected_as_float[d].data), non_x_y_dims))
    shape = tuple([len(value_mapping[x]) for x in non_x_y_dims])

    for shape_index, v in numpy.ndenumerate(numpy.ndarray(shape)):
        indexers = {}
        for index, value_index in enumerate(shape_index):
            indexers[non_x_y_dims[index]] = value_mapping[non_x_y_dims[index]][value_index]
        diff_data = diff_lenient.sel(indexers=indexers)
        total_pixel_count = expected_as_float.sel(indexers).count().item()
        diff_pixel_count = diff_data.count().item()

        key = name + ": " if name else ""
        key += ",".join([f"{k} {str(v1)}" for k, v1 in indexers.items()])

        # Detect and report pixels that are NaN (nodata) in actual or expected, but not both.
        actual_slice = actual_as_float.sel(indexers=indexers)
        expected_slice = expected_as_float.sel(indexers=indexers)
        nodata_mismatch = actual_slice.isnull() != expected_slice.isnull()
        nodata_mismatch_count = int(nodata_mismatch.sum().item())
        if nodata_mismatch_count > 0:
            total_size = expected_slice.size
            nodata_mismatch_percentage = round(nodata_mismatch_count * 100 / total_size, 1)
            issues.append(
                f"{key}: nodata (NaN) mismatch: {nodata_mismatch_count}/{total_size} pixels ({nodata_mismatch_percentage}%)"
            )

        if diff_pixel_count > 0:
            diff_pixel_percentage = round(diff_pixel_count * 100 / total_pixel_count, 1)
            diff_mean = round(diff_data.mean().item(), 2)
            diff_var = round(diff_data.var().item(), 2)

            issues.append(
                f"{key}: value difference exceeds tolerance (rtol {rtol}, atol {atol}), min:{diff_data.min().data}, max: {diff_data.max().data}, mean: {diff_mean}, var: {diff_var}"
            )

            _log.warning(f"Difference (ascii art) for {key}:\n{_ascii_art(diff_data)}")

            coord_grid = numpy.meshgrid(diff_data.coords["x"], diff_data.coords["y"])
            mask = diff_data.notnull()
            if mask.dims[0] != "y":
                mask = mask.transpose()
            x_coords = coord_grid[0][mask]
            y_coords = coord_grid[1][mask]

            diff_bbox = ((x_coords.min().item(), y_coords.min().item()), (x_coords.max().item(), y_coords.max().item()))
            diff_area = (x_coords.max() - x_coords.min()) * (y_coords.max() - y_coords.min())
            total_area = abs(
                (diff_data.coords["y"][-1].data - diff_data.coords["y"][0].data)
                * (diff_data.coords["x"][-1].data - diff_data.coords["x"][0].data)
            )
            area_percentage = round(diff_area * 100 / total_area, 1)
            issues.append(
                f"{key}: differing pixels: {diff_pixel_count}/{total_pixel_count} ({diff_pixel_percentage}%), bbox {diff_bbox} - {area_percentage}% of the area"
            )
    return issues


def _compare_xarray_dataarray(
    actual: Union[xarray.DataArray, str, Path],
    expected: Union[xarray.DataArray, str, Path],
    *,
    rtol: float = _DEFAULT_RTOL,
    atol: float = _DEFAULT_ATOL,
    pixel_tolerance: float = _DEFAULT_PIXELTOL,
    name: str = None,
) -> List[str]:
    """
    Compare two xarray DataArrays with tolerance and report mismatch issues (as strings)

    Checks that are done (with tolerance):
    - (optional) Check fraction of mismatching pixels (difference exceeding some tolerance).
      If fraction is below a given threshold, ignore these mismatches in subsequent comparisons.
      If fraction is above the threshold, report this issue.
    - Check fraction of pixels that are nodata (NaN) in actual or expected, but not both.
      If fraction is below the ``pixel_tolerance`` threshold, ignore these mismatches in subsequent comparisons.
      If fraction is above the threshold, report this issue.
    - Compare actual and expected data with `xarray.testing.assert_allclose` and specified tolerances.

    :return: list of issues (empty if no issues)
    """
    # TODO: make this a public function?
    # TODO: option for nodata fill value?
    # TODO: option to include data type check?
    # TODO: option to cast to some data type (or even rescale) before comparison?
    # TODO: also compare attributes of the DataArray?
    actual = _as_xarray_dataarray(actual)
    expected = _as_xarray_dataarray(expected)
    issues = []

    # `xarray.testing.assert_allclose` currently does not always
    # provide detailed information about shape/dimension mismatches
    # so we enrich the issue listing with some more details
    if actual.dims != expected.dims:
        issues.append(f"Dimension mismatch: {actual.dims} != {expected.dims}")
    for dim in sorted(set(expected.dims).intersection(actual.dims)):
        acs = actual.coords[dim].values
        ecs = expected.coords[dim].values
        if acs.shape != ecs.shape:
            issues.append(
                f"Coordinate shape mismatch for dimension {dim!r}: {acs.shape=} != {ecs.shape=} ({acs=}, {ecs=})"
            )
        elif not (acs == ecs).all():
            issues.append(
                f"Coordinate value mismatch for dimension {dim!r}: {acs=} ({acs.shape=}) != {ecs=} ({ecs.shape=}) ({acs-ecs=})"
            )
    if actual.shape != expected.shape:
        issues.append(f"Shape mismatch: {actual.shape} != {expected.shape}")
    compatible = len(issues) == 0
    is_numerical_data = numpy.issubdtype(actual.dtype, numpy.number) and numpy.issubdtype(expected.dtype, numpy.number)

    # Detect pixels that are NaN (nodata) in actual or expected, but not both,
    # and report this as a separate issue (before doing the overall value comparison).
    nodata_mismatch = None
    if compatible and is_numerical_data:
        actual_isnull = actual.isnull()
        expected_isnull = expected.isnull()
        nodata_mismatch = actual_isnull != expected_isnull
        nodata_mismatch_count = int(nodata_mismatch.sum().item())
        if nodata_mismatch_count > 0:
            total_pixel_count = nodata_mismatch.size
            nodata_mismatch_percentage = nodata_mismatch_count * 100 / total_pixel_count
            if nodata_mismatch_percentage > pixel_tolerance:
                only_actual = int((actual_isnull & ~expected_isnull).sum().item())
                only_expected = int((expected_isnull & ~actual_isnull).sum().item())
                key = f"{name}: " if name else ""
                issues.append(
                    f"{key}Nodata (NaN) mismatch: {nodata_mismatch_count}/{total_pixel_count} pixels"
                    f" ({nodata_mismatch_percentage:.4g}% > {pixel_tolerance}%):"
                    f" {only_actual} NaN only in actual, {only_expected} NaN only in expected"
                )

    try:
        if pixel_tolerance and compatible and is_numerical_data:
            threshold = abs(expected * rtol) + atol
            value_mismatch = abs(actual * 1.0 - expected * 1.0) > threshold
            # Nodata (NaN) mismatches are not picked up by the `value_mismatch` comparison above
            # (as NaN comparisons are always `False`), so include them explicitly here.
            bad_pixels = value_mismatch | nodata_mismatch
            percentage_bad_pixels = bad_pixels.mean().item() * 100
            assert (
                percentage_bad_pixels <= pixel_tolerance
            ), f"Fraction significantly differing pixels: {percentage_bad_pixels}% > {pixel_tolerance}%"
            xarray.testing.assert_allclose(
                a=actual.where(~bad_pixels), b=expected.where(~bad_pixels), rtol=rtol, atol=atol
            )
        else:
            xarray.testing.assert_allclose(a=actual, b=expected, rtol=rtol, atol=atol)
    except AssertionError as e:
        issues.append(str(e).strip())
        if compatible and {"x", "y"} <= set(expected.dims):
            issues.extend(
                _compare_xarray_dataarray_xy(actual=actual, expected=expected, rtol=rtol, atol=atol, name=name)
            )
    return issues


def assert_xarray_dataarray_allclose(
    actual: Union[xarray.DataArray, str, Path],
    expected: Union[xarray.DataArray, str, Path],
    *,
    rtol: float = _DEFAULT_RTOL,
    atol: float = _DEFAULT_ATOL,
):
    """
    Assert that two Xarray ``DataArray`` instances are equal (with tolerance).

    :param actual: actual data, provided as Xarray DataArray object or path to NetCDF/GeoTIFF file.
    :param expected: expected or reference data, provided as Xarray DataArray object or path to NetCDF/GeoTIFF file.
    :param rtol: relative tolerance
    :param atol: absolute tolerance
    :raises AssertionError: if not equal within the given tolerance

    .. versionadded:: 0.31.0

    .. warning::
        This function is experimental and subject to change.
    """
    issues = _compare_xarray_dataarray(actual=actual, expected=expected, rtol=rtol, atol=atol)
    if issues:
        raise AssertionError("\n".join(issues))


def _compare_xarray_datasets(
    actual: Union[xarray.Dataset, str, Path],
    expected: Union[xarray.Dataset, str, Path],
    *,
    rtol: float = _DEFAULT_RTOL,
    atol: float = _DEFAULT_ATOL,
    pixel_tolerance: float = _DEFAULT_PIXELTOL,
) -> List[str]:
    """
    Compare two xarray ``DataSet``s with tolerance and report mismatch issues (as strings)

    :return: list of issues (empty if no issues)
    """
    # TODO: make this a public function?
    actual = _as_xarray_dataset(actual)
    expected = _as_xarray_dataset(expected)

    all_issues = []
    actual_vars = set(actual.data_vars)
    expected_vars = set(expected.data_vars)
    _log.debug(f"_compare_xarray_datasets: actual_vars={actual_vars!r} expected_vars={expected_vars!r}")
    if actual_vars != expected_vars:
        all_issues.append(f"Xarray DataSet variables mismatch: {actual_vars} != {expected_vars}")
    for var in expected_vars.intersection(actual_vars):
        _log.debug(f"_compare_xarray_datasets: comparing variable {var!r}")
        issues = _compare_xarray_dataarray(
            actual[var], expected[var], rtol=rtol, atol=atol, pixel_tolerance=pixel_tolerance, name=var
        )
        if issues:
            all_issues.append(f"Issues for variable {var!r}:")
            all_issues.extend(issues)
    return all_issues


def assert_xarray_dataset_allclose(
    actual: Union[xarray.Dataset, str, Path],
    expected: Union[xarray.Dataset, str, Path],
    *,
    rtol: float = _DEFAULT_RTOL,
    atol: float = _DEFAULT_ATOL,
    pixel_tolerance: float = _DEFAULT_PIXELTOL,
):
    """
    Assert that two Xarray ``DataSet`` instances are equal (with tolerance).

    :param actual: actual data, provided as Xarray Dataset object or path to NetCDF/GeoTIFF file
    :param expected: expected or reference data, provided as Xarray Dataset object or path to NetCDF/GeoTIFF file.
    :param rtol: relative tolerance
    :param atol: absolute tolerance
    :raises AssertionError: if not equal within the given tolerance

    .. versionadded:: 0.31.0

    .. warning::
        This function is experimental and subject to change.
    """
    issues = _compare_xarray_datasets(
        actual=actual, expected=expected, rtol=rtol, atol=atol, pixel_tolerance=pixel_tolerance
    )
    if issues:
        raise AssertionError("\n".join(issues))


def assert_xarray_allclose(
    actual: Union[xarray.Dataset, xarray.DataArray, str, Path],
    expected: Union[xarray.Dataset, xarray.DataArray, str, Path],
    *,
    rtol: float = _DEFAULT_RTOL,
    atol: float = _DEFAULT_ATOL,
):
    """
    Assert that two Xarray ``DataSet`` or ``DataArray`` instances are equal (with tolerance).

    :param actual: actual data, provided as Xarray object or path to NetCDF/GeoTIFF file.
    :param expected: expected or reference data, provided as Xarray object or path to NetCDF/GeoTIFF file.
    :param rtol: relative tolerance
    :param atol: absolute tolerance
    :raises AssertionError: if not equal within the given tolerance

    .. versionadded:: 0.31.0

    .. warning::
        This function is experimental and subject to change.
    """
    if isinstance(actual, (str, Path)):
        actual = _load_xarray(actual)
    if isinstance(expected, (str, Path)):
        expected = _load_xarray(expected)

    if isinstance(actual, xarray.Dataset) and isinstance(expected, xarray.Dataset):
        assert_xarray_dataset_allclose(actual, expected, rtol=rtol, atol=atol)
    elif isinstance(actual, xarray.DataArray) and isinstance(expected, xarray.DataArray):
        assert_xarray_dataarray_allclose(actual, expected, rtol=rtol, atol=atol)
    else:
        raise ValueError(f"Unsupported types: {type(actual)} and {type(expected)}")


def _geometry_tolerance_in_crs_units(crs, tolerance_m: float = _DEFAULT_TOL_M) -> float:
    """
    Convert a geometry tolerance in metres to the units of the given CRS.
    For an unknown CRS, ``tolerance_m`` can't be applied and the tolerance is set to 0.
    """
    if crs is None:
        return 0.0  # Unknown unit: tolerance_m can't be applied
    if crs.is_geographic:
        return tolerance_m / 111_320  # Assumes degrees
    return tolerance_m / crs.axis_info[0].unit_conversion_factor


def _is_geojson_geometry(value: object) -> bool:
    """Check whether a value is a GeoJSON geometry object."""
    return isinstance(value, dict) and value.get("type") in _GEOJSON_GEOMETRY_TYPES


def _is_feature_collection(value: object) -> bool:
    """Check whether a value is a GeoJSON FeatureCollection with a list of features."""
    return (
        isinstance(value, dict)
        and value.get("type") == "FeatureCollection"
        and isinstance(value.get("features"), list)
    )


def _is_stac_item(value: object) -> bool:
    """Check whether a value is a STAC Item."""
    return isinstance(value, dict) and value.get("type") == "Feature" and "stac_version" in value


def _is_stac_item_collection(value: object) -> bool:
    """Check whether a value is a STAC ItemCollection (a FeatureCollection of STAC Items)."""
    if not isinstance(value, dict) or value.get("type") != "FeatureCollection":
        return False
    features = value.get("features")
    # An empty FeatureCollection is not recognizable as STAC, so it is still compared.
    return isinstance(features, list) and bool(features) and all(_is_stac_item(f) for f in features)


def _is_stac_json_file(path: Union[str, Path]) -> bool:
    """Check whether a JSON file contains a STAC Item or a STAC ItemCollection."""
    doc = _load_json(path)
    return _is_stac_item(doc) or _is_stac_item_collection(doc)


def _geojson_crs(doc: object) -> Optional[pyproj.CRS]:
    """
    CRS of a (Geo)JSON document, based on its top level legacy "crs" member.
    Without such member it is WGS84 (RFC 7946). ``None`` (unknown) if the member can't be interpreted.
    """
    if not isinstance(doc, dict) or doc.get("crs") is None:
        return _WGS84
    try:
        return pyproj.CRS.from_user_input(doc["crs"]["properties"]["name"])
    except (KeyError, TypeError, pyproj.exceptions.CRSError):
        return None


def _compare_geojson_geometry(
    actual: object,
    expected: object,
    *,
    tolerance_m: float,
    path: str,
) -> List[str]:
    """
    Compare two values, at least one of which is a GeoJSON geometry, using Hausdorff distance.
    """
    # Report as an issue (instead of raising) so other differences are still collected.
    if not (_is_geojson_geometry(actual) and _is_geojson_geometry(expected)):
        return [f"{path}: one value has a GeoJSON geometry, but the other has not."]

    # Different geometry types (e.g. Point vs Polygon) can't be compared.
    actual_type, expected_type = actual.get("type"), expected.get("type")

    if actual_type != expected_type:
        return [f"{path}: different geometry types ({actual_type!r} != {expected_type!r})."]

    try:
        # Parse the GeoJSON dicts into Shapely geometries.
        actual_geometry, expected_geometry = shapely.geometry.shape(actual), shapely.geometry.shape(expected)
    except (TypeError, ValueError, KeyError, shapely.errors.ShapelyError) as e:
        # Report malformed GeoJSON as an issue instead of raising.
        return [f"{path}: invalid geometry ({e})."]

    # Two empty geometries are considered equal.
    if actual_geometry.is_empty and expected_geometry.is_empty:
        return []

    # Only one geometry is empty, so they can't match.
    if actual_geometry.is_empty != expected_geometry.is_empty:
        return [f"{path}: one geometry is empty and the other is not."]

    try:
        # Hausdorff distance is the worst-case gap between the two shapes.
        distance = shapely.hausdorff_distance(actual_geometry, expected_geometry)
    except (TypeError, ValueError, shapely.errors.ShapelyError) as e:
        # Report GEOS failures (e.g. on invalid shapes) as an issue instead of raising.
        return [f"{path}: geometry comparison failed ({e})."]

    # NaN or inf can't be meaningfully compared against the tolerance.
    if not numpy.isfinite(distance):
        return [f"{path}: geometry comparison produced a non-finite Hausdorff distance ({distance})."]

    # Geometries differ if the distance exceeds the absolute tolerance.
    if distance > tolerance_m:
        return [
            f"{path}: geometries differ (Hausdorff distance {distance:.6g} > {tolerance_m:.6g} CRS units)."
        ]

    return []


def _compare_geojson_features(
    actual: list,
    expected: list,
    *,
    rtol: float,
    atol: float,
    tolerance_m: float,
    path: str,
) -> List[str]:
    """
    Compare GeoJSON features as an unordered collection.

    If all features have unique IDs, match them by ID.
    Otherwise, find a maximum matching based on recursive comparison.
    """

    # Fast path: match by unique feature IDs when possible.
    def get_unique_ids(features):
        if not all(isinstance(feature, dict) and "id" in feature for feature in features):
            return None

        ids = [feature["id"] for feature in features]

        try:
            if len(set(ids)) != len(ids):
                return None
            return {feature_id: i for i, feature_id in enumerate(ids)}
        except TypeError:
            # IDs are not hashable JSON values.
            return None

    actual_ids, expected_ids =  map(get_unique_ids, (actual, expected))

    if actual_ids is not None and expected_ids is not None:
        actual_id_set = set(actual_ids)
        expected_id_set = set(expected_ids)

        issues = []

        if actual_id_set != expected_id_set:
            actual_only = actual_id_set - expected_id_set
            expected_only = expected_id_set - actual_id_set

            issues.append(
                f"{path}: feature IDs differ ({len(actual_only)} IDs only in actual, {len(expected_only)} only in expected). "
                f"Only in actual: {sorted(actual_only, key=str)!r}; only in expected: {sorted(expected_only, key=str)!r}."
            )

        for feature_id in actual_id_set & expected_id_set:
            issues.extend(
                _compare_json_values(
                    actual[actual_ids[feature_id]], expected[expected_ids[feature_id]], rtol=rtol, atol=atol, tolerance_m=tolerance_m, path=f"{path}[id={feature_id!r}]",
                )
            )

        return issues

    # Fallback: compare every actual feature against every expected feature.
    # A match means that the recursive comparison finds no differences.
    candidates = []

    for actual_index, actual_feature in enumerate(actual):
        matches = []

        for expected_index, expected_feature in enumerate(expected):
            feature_issues = _compare_json_values(
                actual_feature, expected_feature, rtol=rtol, atol=atol, tolerance_m=tolerance_m, path=f"{path}[{actual_index}]",
            )

            if not feature_issues:
                matches.append(expected_index)

        candidates.append(matches)

    # Find a maximum bipartite matching.
    # This avoids greedy matching failures when features are ambiguous.
    expected_to_actual = {}

    def assign(actual_index, visited):
        for expected_index in candidates[actual_index]:
            if expected_index in visited:
                continue

            visited.add(expected_index)

            previous_actual = expected_to_actual.get(expected_index)

            if previous_actual is None or assign(previous_actual, visited):
                expected_to_actual[expected_index] = actual_index
                return True

        return False

    # Try features with fewer possible matches first.
    for actual_index in sorted(
        range(len(actual)),
        key=lambda i: len(candidates[i]),
    ):
        assign(actual_index, set())

    matched_actual = set(expected_to_actual.values())
    matched_expected = set(expected_to_actual.keys())

    unmatched_actual = sorted(set(range(len(actual))) - matched_actual)
    unmatched_expected = sorted(set(range(len(expected))) - matched_expected)

    if unmatched_actual or unmatched_expected:
        return [
            f"{path}: features differ when compared as an unordered collection ({len(unmatched_actual)} unmatched in actual, "
            f"{len(unmatched_expected)} unmatched in expected). Unmatched actual indices: {unmatched_actual}; unmatched expected indices: {unmatched_expected}."
        ]

    return []


def _compare_json_values(
    actual: object,
    expected: object,
    *,
    rtol: float,
    atol: float,
    tolerance_m: float,
    geometry_tolerance: float = _DEFAULT_GEOMTOL,
    path: str,
) -> List[str]:
    """
    Recursively compare JSON values.

    - GeoJSON geometries are compared with :py:func:`_compare_geojson_geometry`.
    - GeoJSON FeatureCollections are compared with :py:func:`_compare_feature_collections`.
    - Other dictionaries are compared by keys and values.
    - Ordinary JSON arrays are compared by position.
    - Numbers and numeric strings are compared using rtol and atol.
    - Other values are compared exactly.
    """
    tolerances = dict(rtol=rtol, atol=atol, tolerance_m=tolerance_m)

    # Compare GeoJSON geometries first.
    if _is_geojson_geometry(actual) or _is_geojson_geometry(expected):
        return _compare_geojson_geometry(actual, expected, tolerance_m=tolerance_m, path=path)

    # Compare GeoJSON FeatureCollections next.
    if _is_feature_collection(actual) and _is_feature_collection(expected):
        return _compare_feature_collections(
            actual, expected, path=path, geometry_tolerance=geometry_tolerance, **tolerances
        )

    issues = []

    # Booleans must be checked before numbers because bool is a subclass
    # of int in Python.
    if isinstance(actual, bool) or isinstance(expected, bool):
        if type(actual) is not type(expected) or actual != expected:
            issues.append(f"{path}: values differ ({actual!r} != {expected!r}).")
        return issues

    # Numeric values.
    if isinstance(actual, (int, float)) and isinstance(expected, (int, float)):
        if not numpy.isclose(actual, expected, rtol=rtol, atol=atol, equal_nan=True):
            issues.append(f"{path}: numeric values differ ({actual!r} != {expected!r}, rtol={rtol}, atol={atol}).")
        return issues

    # Numeric strings can appear in JSON properties.
    if isinstance(actual, str) or isinstance(expected, str):
        try:
            actual_number, expected_number = float(actual), float(expected)
        except (TypeError, ValueError, OverflowError):
            pass
        else:
            if not numpy.isclose(actual_number, expected_number, rtol=rtol, atol=atol, equal_nan=True):
                issues.append(
                    f"{path}: numeric values differ ({actual!r} != {expected!r}, rtol={rtol}, atol={atol})."
                )
            return issues

    # Dictionaries.
    if isinstance(actual, dict) and isinstance(expected, dict):
        actual_keys = set(actual)
        expected_keys = set(expected)

        if actual_keys != expected_keys:
            issues.append(
                f"{path}: different keys (only in actual: {sorted(actual_keys - expected_keys)}, only in expected: {sorted(expected_keys - actual_keys)})."
            )

        for key in actual_keys & expected_keys:
            issues.extend(_compare_json_values(actual[key], expected[key], path=f"{path}[{key!r}]", **tolerances))

        return issues

    # Lists: ordinary JSON arrays remain positional.
    if isinstance(actual, list) and isinstance(expected, list):
        if len(actual) != len(expected):
            issues.append(f"{path}: different array lengths ({len(actual)} != {len(expected)}).")

        for i, (actual_item, expected_item) in enumerate(zip(actual, expected)):
            issues.extend(_compare_json_values(actual_item, expected_item, path=f"{path}[{i}]", **tolerances))

        return issues

    # All other values: exact comparison.
    if type(actual) is not type(expected) or actual != expected:
        issues.append(f"{path}: values differ ({actual!r} != {expected!r}).")

    return issues


def _compare_feature_collections(
    actual: dict,
    expected: dict,
    *,
    rtol: float,
    atol: float,
    tolerance_m: float,
    geometry_tolerance: float,
    path: str,
) -> List[str]:
    """
    Compare two GeoJSON FeatureCollections.

    Non-feature members are compared as ordinary JSON.
    Features are compared as an unordered collection:
    by overlap for top-level (Multi)Polygon collections, otherwise by ID or equality.
    """
    tolerances = dict(rtol=rtol, atol=atol, tolerance_m=tolerance_m)

    # Without "features", these are plain dictionaries, so this does not recurse endlessly.
    issues = _compare_json_values(
        {k: v for k, v in actual.items() if k != "features"},
        {k: v for k, v in expected.items() if k != "features"},
        path=path,
        **tolerances,
    )

    if path == "$" and _are_polygon_collections(actual, expected):
        issues.extend(
            _compare_polygon_features(
                actual["features"], expected["features"], geometry_tolerance=geometry_tolerance, **tolerances
            )
        )
    else:
        issues.extend(
            _compare_geojson_features(
                actual["features"], expected["features"], path=f"{path}['features']", **tolerances
            )
        )

    return issues


def _match_polygons_by_iou(
    actual: numpy.ndarray,
    expected: numpy.ndarray,
    *,
    min_iou: float,
    differs: Callable[[int, int], bool],
) -> List[Tuple[int, int]]:
    """
    Pair actual and expected (multi)polygons one-to-one, independent of the feature order.

    Among sufficiently overlapping candidates, pairs with equal properties go first
    (e.g. the same field on different dates), then the best overlap.

    :param actual: array of actual geometries (``None`` for missing geometry)
    :param expected: array of expected geometries (``None`` for missing geometry)
    :param min_iou: minimum intersection over union (0-1) for two polygons to match
    :param differs: whether the properties of (actual index, expected index) differ
    :return: list of (actual index, expected index) pairs, ordered by expected index
    """
    # Find all pairs of geometries that intersect, using the spatial index.
    actual, expected = shapely.make_valid(actual), shapely.make_valid(expected)
    expected_idx, actual_idx = shapely.STRtree(actual).query(expected, predicate="intersects")
    a, e = actual[actual_idx], expected[expected_idx]
    
    # Calculate the intersection over union (IoU) for each pair.
    intersection = shapely.area(shapely.intersection(a, e))
    with numpy.errstate(invalid="ignore", divide="ignore"):
        iou = intersection / (shapely.area(a) + shapely.area(e) - intersection)

    # Keep only candidates meeting the minimum IoU threshold.
    # Sort priority is determined by:
    # 1. Whether properties differ (False comes first).
    # 2. IoU in descending order (hence the negative value).
    # 3. Actual and expected indices for deterministic tie-breaking.
    candidates = [
        (differs(int(i), int(j)), -float(v), int(i), int(j))
        for i, j, v in zip(actual_idx, expected_idx, iou)
        if v >= min_iou
    ]
    # Add all possible pairs of blank geometries as matching candidates.
    def blank(geometries) -> List[int]:
        return [i for i, g in enumerate(geometries) if g is None or g.is_empty]
    candidates.extend((False, 0.0, i, j) for i in blank(actual) for j in blank(expected))
    # Track matched indices to ensure that each feature is paired at most once.
    pairs, used_actual, used_expected = [], set(), set()
    # Process candidates in priority order, selecting only non-conflicting pairs
    for _, _, i, j in sorted(candidates):
        if i not in used_actual and j not in used_expected:
            pairs.append((i, j))
            used_actual.add(i)
            used_expected.add(j)
    return sorted(pairs, key=lambda pair: pair[1])


def _are_polygon_collections(actual: object, expected: object) -> bool:
    """Check for two non-empty FeatureCollections with only (Multi)Polygon (or missing) geometries."""
    if not all(
        isinstance(d, dict) and d.get("type") == "FeatureCollection" and d.get("features")
        for d in (actual, expected)
    ):
        return False
    geometry_types = {
        f["geometry"].get("type") for f in actual["features"] + expected["features"] if f.get("geometry")
    }
    return bool(geometry_types) and geometry_types <= {"Polygon", "MultiPolygon"}


def _compare_polygon_features(
    actual_features: list,
    expected_features: list,
    *,
    rtol: float,
    atol: float,
    tolerance_m: float,
    geometry_tolerance: float,
) -> List[str]:
    """
    Compare (Multi)Polygon features.

    Features are matched by overlap (intersection over union of at least ``1 - geometry_tolerance / 100``).
    The number of unmatched features may be at most ``geometry_tolerance`` percent of the expected count.
    Properties (except ``_IGNORED_POLYGON_PROPERTIES``) are only compared for matched polygons.
    """
    issues = []

    def properties(feature: dict) -> dict:
        return {
            k: v for k, v in (feature.get("properties") or {}).items() if k not in _IGNORED_POLYGON_PROPERTIES
        }

    def compare_properties(i: int, j: int) -> List[str]:
        path = f"$['features'][actual {i} / expected {j}]['properties']"
        return _compare_json_values(properties(actual_features[i]), properties(expected_features[j]), path=path, rtol=rtol, atol=atol, tolerance_m=tolerance_m)

    try:
        actual_geometries, expected_geometries = (
            numpy.array(
                [shapely.geometry.shape(f["geometry"]) if f.get("geometry") else None for f in features],
                dtype=object,
            )
            for features in (actual_features, expected_features)
        )
    except (TypeError, ValueError, KeyError, shapely.errors.ShapelyError) as e:
        return issues + [f"$['features']: invalid geometry ({e})."]

    min_iou = 1 - geometry_tolerance / 100
    pairs = _match_polygons_by_iou(
        actual_geometries,
        expected_geometries,
        min_iou=min_iou,
        differs=lambda i, j: bool(compare_properties(i, j)),
    )

    # Row values, only for matched polygons (not for features paired for lack of a geometry)
    for i, j in pairs:
        if all(g is not None and not g.is_empty for g in (actual_geometries[i], expected_geometries[j])):
            issues.extend(compare_properties(i, j))

    unmatched_actual = sorted(set(range(len(actual_features))) - {i for i, _ in pairs})
    unmatched_expected = sorted(set(range(len(expected_features))) - {j for _, j in pairs})
    unmatched = max(len(unmatched_actual), len(unmatched_expected))
    if unmatched * 100 > len(expected_features) * geometry_tolerance:
        issues.append(
            f"$['features']: {unmatched} unmatched feature(s) at minimum IoU {min_iou:.4g};"
            f" count: actual {len(actual_features)}, expected {len(expected_features)};"
            f" unmatched actual indices: {repr_truncate(unmatched_actual, width=200)},"
            f" unmatched expected indices: {repr_truncate(unmatched_expected, width=200)}."
        )
    return issues


def _compare_json(
    actual: Union[dict, list, str, Path],
    expected: Union[dict, list, str, Path],
    *,
    rtol: float,
    atol: float,
    tolerance_m: float = _DEFAULT_TOL_M,
    geometry_tolerance: float = _DEFAULT_GEOMTOL,
) -> List[str]:
    """
    Compare two JSON objects (or (Geo)JSON files) with tolerance.

    :return: list of issues (empty if equal within tolerances).
    """
    actual, expected = map(_as_json, (actual, expected))

    # Convert the geometry tolerance from meters to the units of the CRS.
    tolerance_m = _geometry_tolerance_in_crs_units(_geojson_crs(expected), tolerance_m)

    # Compare the JSON objects with the given tolerances
    issues= _compare_json_values(
        actual, expected, path="$", rtol=rtol, atol=atol, tolerance_m=tolerance_m, geometry_tolerance=geometry_tolerance,
    )

    return issues


def assert_json_allclose(
    actual: Union[dict, list, str, Path],
    expected: Union[dict, list, str, Path],
    *,
    rtol: float = _DEFAULT_RTOL,
    atol: float = _DEFAULT_ATOL,
    tolerance_m: float = _DEFAULT_TOL_M,
    geometry_tolerance: float = _DEFAULT_GEOMTOL,
):
    """
    Assert that two json objects are equal (with tolerance).

    :param actual: actual data, provided as json object or path to (Geo)JSON file.
    :param expected: expected or reference data, provided as json object or path to (Geo)JSON file.
    :param rtol: relative tolerance
    :param atol: absolute tolerance for non-geometry values
    :param tolerance_m: maximum (Hausdorff) distance, in meters, between an actual
        geometry and its expected counterpart for them to be considered equal.
        Not used for the feature geometries of (Multi)Polygon FeatureCollections.
    :param geometry_tolerance: maximum fraction of geometry shapes (in percent)
        that is allowed to be significantly different (considering ``tolerance_m``)
    :raises AssertionError: if not equal within the given tolerance

    .. versionadded:: 0.56.0

    .. warning::
        This function is experimental and subject to change.
    """
    issues = _compare_json(
        actual=actual, expected=expected, rtol=rtol, atol=atol, tolerance_m=tolerance_m, geometry_tolerance=geometry_tolerance
    )
    if issues:
        raise AssertionError("\n".join(issues))


def _as_job_results_download(
    job_results: Union[BatchJob, JobResults, str, Path], tmp_path: Optional[Path] = None
) -> Path:
    """
    Produce a directory with downloaded job results assets and metadata.

    :param job_results: a batch job, job results metadata object or a path
    :param tmp_path: root temp path to download results if needed
    :return:
    """
    # TODO: support download/copy from other sources (e.g. S3, ...)
    if isinstance(job_results, BatchJob):
        job_results = job_results.get_results()
    if isinstance(job_results, JobResults):
        download_dir = tempfile.mkdtemp(dir=tmp_path, prefix=job_results.get_job_id() + "-")
        _log.info(f"Downloading results from job {job_results.get_job_id()} to {download_dir}")
        job_results.download_files(target=download_dir)
        job_results = download_dir
    if isinstance(job_results, (str, Path)) and (job_results := Path(job_results)).is_dir():
        return job_results
    else:
        raise ValueError(f"Expected a directory with job result assets, but got {job_results!r}")


def _compare_job_results(
    actual: Union[BatchJob, JobResults, str, Path],
    expected: Union[BatchJob, JobResults, str, Path],
    *,
    rtol: float = _DEFAULT_RTOL,
    atol: float = _DEFAULT_ATOL,
    tolerance_m: float = _DEFAULT_TOL_M,
    geometry_tolerance: float = _DEFAULT_GEOMTOL,
    pixel_tolerance: float = _DEFAULT_PIXELTOL,
    tmp_path: Optional[Path] = None,
) -> List[str]:
    """
    Compare two job results sets (directories with downloaded assets and metadata,
    e.g. as produced by ``JobResults.download_files()``)

    :return: list of issues (empty if no issues)
    """
    actual_dir = _as_job_results_download(actual, tmp_path=tmp_path)
    expected_dir = _as_job_results_download(expected, tmp_path=tmp_path)
    _log.info(f"Comparing job results: {actual_dir!r} vs {expected_dir!r}")

    all_issues = []

    actual_filenames = set(p.name for p in actual_dir.glob("*") if p.is_file())
    expected_filenames = set(p.name for p in expected_dir.glob("*") if p.is_file())
    if len(actual_filenames) == 0 or len(expected_filenames) == 0:
        _log.warning(f"Empty actual/expected listing: {actual_filenames=} {expected_filenames=}")
    if actual_filenames != expected_filenames:
        all_issues.append(f"File set mismatch: {actual_filenames} != {expected_filenames}")

    for filename in expected_filenames.intersection(actual_filenames):
        actual_path = actual_dir / filename
        expected_path = expected_dir / filename
        suffix = expected_path.suffix.lower()
        if filename == DEFAULT_JOB_RESULTS_FILENAME:
            label = "metadata file"
            issues = _compare_job_result_metadata(actual=actual_path, expected=expected_path)
        elif suffix in {".nc", ".netcdf"}:
            label = "file"
            issues = _compare_xarray_datasets(
                actual=actual_path, expected=expected_path, rtol=rtol, atol=atol, pixel_tolerance=pixel_tolerance
            )
        elif suffix in {".tif", ".tiff", ".gtiff", ".geotiff"}:
            label = "file"
            issues = _compare_xarray_dataarray(
                actual=actual_path, expected=expected_path, rtol=rtol, atol=atol, pixel_tolerance=pixel_tolerance
            )
        elif suffix in {".geojson", ".json"}:
            if _is_stac_json_file(actual_path) and _is_stac_json_file(expected_path):
                _log.warning(f"Skipping comparison of STAC Items/ItemCollections {filename!r}")
                continue
            label = "file"
            issues = _compare_json(
                actual=actual_path, expected=expected_path, rtol=rtol, atol=atol, tolerance_m=tolerance_m, geometry_tolerance=geometry_tolerance
            )
        else:
            _log.warning(f"Unhandled job result asset {filename!r}")
            continue

        if issues:
            all_issues.append(f"Issues for {label} {filename!r}:")
            all_issues.extend(issues)

    return all_issues


class _ProductRef(NamedTuple):
    item_id: str
    collection_id: Optional[str] = None


class _DerivedFrom:
    """
    Helper to extract "derived_from" product references.

    Supports:

    - legacy style where "href" is not a URL but a direct product reference:

        "links": [
          {"rel": "derived_from", "href": "NDVI300_20250921_V3"},
          {"rel": "derived_from", "href": "NDVI300_20250927_V3"},
          ...

    - STAC ItemCollection references:

        "links": [
          {
            "rel": "derived_from",
            "href": "https://openeo.example.com/.../stac-item-collection-loadcollection1.json",
            "type": "application/geo+json"
          },
          ...
    """

    _EODATA_SAFE_REGEX = re.compile(r"/eodata/.*/([^/]+).SAFE")

    def __init__(self, retry=None):
        self._request_session: requests.Session = session_with_retries(retry)

    def from_links(self, links: Iterable[dict], base: Union[str, Path, None] = None) -> Iterable[_ProductRef]:
        """
        Extract product references from a list of link objects
        (e.g. as part of result metadata).

        :param links: list of link objects (with at least a "rel" and "href" field)
        :param base: base URL/path to the metadata document to use as anchor to resolve relative references
        """
        for link in links:
            if link["rel"] == "derived_from":
                yield from self._from_href(href=link["href"], base=base)

    def _from_href(self, href: str, base: Union[str, Path, None] = None) -> Iterable[_ProductRef]:
        parsed = urllib.parse.urlparse(href)
        if parsed.scheme in ["http", "https"]:
            # Full URL to external resource
            return self._from_url(url=href)
        elif parsed.scheme in ["file"]:
            # Explicit file:/// reference (assumed to be local)
            return self._from_path(parsed.path)
        elif (
            parsed.scheme == ""
            and base
            and (href.startswith("./") or href.endswith(".json") or href.endswith(".geojson"))
        ):
            # Path relative to (local) metadata file
            # Note that the heuristics for triggering this code path
            # can not be more generic/straightforward currently
            # because the support for legacy "derived_from" style
            if isinstance(base, str) and urllib.parse.urlparse(base).scheme in ["http", "https"]:
                return self._from_url(url=urllib.parse.urljoin(base, href))
            else:
                return self._from_path(Path(base).parent / href)
        else:
            # Legacy style: use href as is
            return [_ProductRef(item_id=self._normalize_legacy_derived_from(href))]

    def _from_url(self, url: str) -> Iterable[_ProductRef]:
        try:
            resp = self._request_session.get(url)
            resp.raise_for_status()
            doc = resp.json()
            return self._from_json_document(doc=doc, doc_ref=url)
        except Exception as e:
            _log.warning(f"Failed to get/parse 'derived_from' document {url=}: {e=}")
            # Handle URL as id
            return [_ProductRef(item_id=url)]

    def _from_path(self, path: Union[str, Path]) -> Iterable[_ProductRef]:
        with open(path) as f:
            doc = json.load(f)
        return self._from_json_document(doc=doc, doc_ref=path)

    def _from_json_document(self, doc: dict, doc_ref: Union[str, Path] = "<unknown>") -> Iterable[_ProductRef]:
        if (
            # Check for being STAC ItemCollection: a FeatureCollection with STAC items
            doc.get("type") == "FeatureCollection"
            and (features := doc.get("features", []))
            and "stac_version" in features[0]
        ):
            return set(_ProductRef(item_id=f["id"], collection_id=f.get("collection")) for f in features)
        else:
            raise ValueError(f"Unsupported document at {doc_ref=}")

    @classmethod
    def _normalize_legacy_derived_from(cls, ref: str) -> str:
        """Normalize legacy `derived_from` (fake) HREFs for better signal-to-noise ratio in comparisons."""
        if match := cls._EODATA_SAFE_REGEX.match(ref):
            return match.group(1)
        return ref


def _compare_job_result_metadata(
    actual: Union[str, Path],
    expected: Union[str, Path],
) -> List[str]:
    issues = []
    actual_metadata = _load_json(actual)
    expected_metadata = _load_json(expected)

    # Check "derived_from" links
    actual_derived_from = set(_DerivedFrom().from_links(actual_metadata["links"], base=actual))
    expected_derived_from = set(_DerivedFrom().from_links(expected_metadata["links"], base=expected))
    if actual_derived_from != expected_derived_from:
        actual_only = actual_derived_from - expected_derived_from
        expected_only = expected_derived_from - actual_derived_from
        common = actual_derived_from.intersection(expected_derived_from)
        issues.append(
            f"Differing 'derived_from' links ({len(common)} common, {len(actual_only)} only in actual, {len(expected_only)} only in expected):\n"
            f"  only in actual: {repr_truncate(actual_only, width=1000)}\n"
            f"  only in expected: {repr_truncate(expected_only, width=1000)}."
        )

    # TODO: more metadata checks (e.g. spatial and temporal extents)?

    return issues


def assert_job_results_allclose(
    actual: Union[BatchJob, JobResults, str, Path],
    expected: Union[BatchJob, JobResults, str, Path],
    *,
    rtol: float = _DEFAULT_RTOL,
    atol: float = _DEFAULT_ATOL,
    tolerance_m: float = _DEFAULT_TOL_M,
    geometry_tolerance: float = _DEFAULT_GEOMTOL,
    pixel_tolerance: float = _DEFAULT_PIXELTOL,
    tmp_path: Optional[Path] = None,
):
    """
    Assert that two job results sets are equal (with tolerance).

    :param actual: actual job results, provided as :py:class:`~openeo.rest.job.BatchJob` object,
        :py:meth:`~openeo.rest.job.JobResults` object or path to directory with downloaded assets.
    :param expected: expected job results, provided as :py:class:`~openeo.rest.job.BatchJob` object,
        :py:meth:`~openeo.rest.job.JobResults` object or path to directory with downloaded assets.
    :param rtol: relative tolerance
    :param atol: absolute tolerance for non-geometry values and raster data
    :param tolerance_m: maximum (Hausdorff) distance, in meters, between an actual
        geometry and its expected counterpart for them to be considered equal.
        Not used for the feature geometries of (Multi)Polygon FeatureCollections.
    :param geometry_tolerance: maximum fraction of geometry shapes (in percent)
        that is allowed to be significantly different (considering ``tolerance_m``)
    :param pixel_tolerance: maximum fraction of pixels (in percent)
        that is allowed to be significantly different (considering ``atol`` and ``rtol``)
    :param tmp_path: root temp path to download results if needed.
        It's recommended to pass pytest's `tmp_path` fixture here
    :raises AssertionError: if not equal within the given tolerance

    .. versionadded:: 0.31.0

    .. versionchanged:: 0.56.0
        Added (geo)JSON support.

    .. warning::
        This function is experimental and subject to change.
    """
    issues = _compare_job_results(
        actual, expected, rtol=rtol, atol=atol, geometry_tolerance=geometry_tolerance, tolerance_m=tolerance_m, pixel_tolerance=pixel_tolerance, tmp_path=tmp_path
    )
    if issues:
        raise AssertionError("\n".join(issues))
