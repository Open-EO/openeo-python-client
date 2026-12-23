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
from typing import TYPE_CHECKING, Iterable, List, NamedTuple, Optional, Union

import geopandas
import numpy
import requests
import shapely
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


def _load_json(path: Union[str, Path]) -> dict:
    """
    Load a JSON file.
    """
    with Path(path).open("r", encoding="utf-8") as f:
        return json.load(f)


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


def _as_pyarrow_table(data: Union[str, Path, "pyarrow.Table"]) -> "pyarrow.Table":
    """
    Get data as pyarrow Table, loading it from a (Geo)Parquet or CSV file if needed
    (dropping unnamed pandas index columns, which are not data).
    """
    try:
        import pyarrow.csv
        import pyarrow.parquet
    except ImportError as e:
        raise ImportError("This feature requires 'pyarrow' as optional dependency.") from e
    if isinstance(data, (str, Path)):
        _log.debug(f"_as_pyarrow_table: loading {data!r}")
        if Path(data).suffix.lower() == ".csv":
            data = pyarrow.csv.read_csv(data)
        else:
            data = pyarrow.parquet.read_table(data)
    if not isinstance(data, pyarrow.Table):
        raise ValueError(f"Unsupported type: {type(data)}")
    # Unnamed leftover pandas index columns from conversions (e.g. "__index_level_0__") are not data: drop them.
    return data.select([c for c in data.column_names if not _PANDAS_UNNAMED_INDEX_COLUMN.fullmatch(c)])


def _pyarrow_geo_columns_metadata(table: "pyarrow.Table") -> dict:
    """Per geometry column, the column metadata declared in the GeoParquet ``geo`` metadata."""
    metadata = table.schema.metadata or {}
    return json.loads(metadata[b"geo"]).get("columns", {}) if b"geo" in metadata else {}


def _pyarrow_crs_equal(actual, expected) -> bool:
    """
    Compare two CRS objects as exposed by geopandas (pyproj ``CRS`` or ``None``),
    ignoring axis order, because GeoParquet always stores x/y.
    """
    if actual is None or expected is None:
        return actual is None and expected is None  # Unknown CRS is only equal to unknown CRS
    return actual.equals(expected, ignore_axis_order=True)


def _pyarrow_decode_geometry(table: "pyarrow.Table", columns: List[str]):
    """
    Decode the given GeoParquet geometry columns (whatever their encoding) to a GeoDataFrame, with geopandas.
    Only these columns are decoded: all other columns stay in Arrow.
    """
    import pyarrow.parquet

    geo = json.loads(table.schema.metadata[b"geo"])
    # Keep only the requested columns, without their "covering" metadata:
    # that points to a bbox column that is not part of this subset.
    geo["columns"] = {c: {k: v for k, v in geo["columns"][c].items() if k != "covering"} for c in columns}
    geo["primary_column"] = columns[0]
    # Keep only the (adjusted) GeoParquet metadata: a "pandas" index description does not apply to this subset
    subset = table.select(columns).replace_schema_metadata({b"geo": json.dumps(geo).encode()})

    # Decode through an in-memory Parquet round trip, so only public geopandas API is used
    # (instead of private helpers like ``geopandas.io.arrow._arrow_to_geopandas``).
    buffer = io.BytesIO()
    pyarrow.parquet.write_table(subset, buffer)
    buffer.seek(0)
    return geopandas.read_parquet(buffer)


def _pyarrow_comparison_kind(actual_type: "pyarrow.DataType", expected_type: "pyarrow.DataType") -> Optional[str]:
    """
    How the values of a column are to be compared, given its type in the actual and in the expected table:

    - ``"integer"``: integer in both tables: exact
    - ``"float"``: float/decimal in both tables, or mixed with integer: with tolerance
    - ``"nested"``: nested in at least one table: exact (and not usable to sort rows on)
    - ``"other"``: anything else (strings, bools, timestamps, ...): exact
    - ``None``: not comparable (numeric vs non-numeric)

    Dictionary types are classified by their value type.
    An all-null (``null`` type) column takes the kind of the other column.
    """
    from pyarrow import types as pat

    def kind(arrow_type: "pyarrow.DataType") -> str:
        if pat.is_dictionary(arrow_type):
            arrow_type = arrow_type.value_type
        if pat.is_null(arrow_type):
            return "null"
        if pat.is_integer(arrow_type):
            return "integer"
        if pat.is_floating(arrow_type) or pat.is_decimal(arrow_type):
            return "float"
        if pat.is_nested(arrow_type):
            return "nested"
        return "other"

    kinds = {kind(actual_type), kind(expected_type)} - {"null"}
    if not kinds:
        return "other"  # All-null in both tables
    numeric = {"integer", "float"}
    if kinds <= numeric:
        return "integer" if kinds == {"integer"} else "float"
    if kinds & numeric:
        return None
    return "nested" if "nested" in kinds else "other"


def _compare_pyarrow_table_structure(actual: "pyarrow.Table", expected: "pyarrow.Table") -> List[str]:
    """
    Compare column sets, row counts, numeric vs non-numeric column types and the set of geometry columns of two tables.
    """
    issues = []

    # Same set of column names (order is ignored)
    actual_cols, expected_cols = set(actual.column_names), set(expected.column_names)
    if actual_cols != expected_cols:
        issues.append(
            f"Column mismatch: only in actual {sorted(actual_cols - expected_cols)},"
            f" only in expected {sorted(expected_cols - actual_cols)}"
        )

    # Same number of rows
    if actual.num_rows != expected.num_rows:
        issues.append(f"Row count mismatch: {actual.num_rows} != {expected.num_rows}")

    # Check for empty rows (null in all columns)
    if actual.num_rows == 0:
        _log.warning("Actual dataframe contains 0 rows")
    elif actual.num_columns:
        empty_rows = int(numpy.all([c.is_null().to_numpy() for c in actual.columns], axis=0).sum())
        if empty_rows:
            _log.warning(f"Actual dataframe contains {empty_rows} empty rows")

    # Per shared column: numeric in both tables or in neither
    # (exact type is not compared, so e.g. int vs float is fine)
    for col in expected.column_names:
        if col not in actual_cols:
            continue
        actual_type, expected_type = actual.column(col).type, expected.column(col).type
        if _pyarrow_comparison_kind(actual_type, expected_type) is None:
            issues.append(f"Column {col!r}: dtype mismatch: {actual_type} != {expected_type}")

    # Same set of geometry columns, as declared in the GeoParquet "geo" metadata
    actual_geo, expected_geo = map(_pyarrow_geo_columns_metadata, (actual, expected))
    if set(actual_geo) != set(expected_geo):
        issues.append(
            f"Geometry column mismatch (GeoParquet 'geo' metadata): only in actual {sorted(set(actual_geo) - set(expected_geo))},"
            f" only in expected {sorted(set(expected_geo) - set(actual_geo))}"
        )
    return issues


def _pyarrow_align_rows(
    actual: "pyarrow.Table",
    expected: "pyarrow.Table",
    *,
    geometry_cols: Optional[Iterable[str]] = None,
) -> "pyarrow.Table":
    """
    Align the rows of ``actual`` to those of ``expected``, using identifier columns only
    (never float values or geometries).

    Requires ``feature_index`` in both tables, otherwise rows are paired by position.
    Rows are sorted on the shortest prefix of ``feature_index``, ``date`` (if shared) and the other
    non-float, non-nested, non-geometry shared columns that identifies rows uniquely in both tables.
    The original row order is kept if it matches the keys at least as well as the sorted order.

    :raises ValueError: if the rows are in a different order but the keys do not identify them uniquely
    """
    if "feature_index" not in actual.column_names or "feature_index" not in expected.column_names:
        return actual

    # Candidate keys: feature_index plus a growing prefix of the other identifier columns ("date" first)
    skip = {"feature_index", *(geometry_cols or ())}
    others = [
        c
        for c in expected.column_names
        if c not in skip
        and c in actual.column_names
        and _pyarrow_comparison_kind(actual.column(c).type, expected.column(c).type) in ("integer", "other")
    ]
    others.sort(key=lambda c: c != "date")  # stable: "date" first
    candidates = [["feature_index", *others[:i]] for i in range(len(others) + 1)]

    def rows(table: "pyarrow.Table", columns: List[str]) -> list:
        return list(zip(*(table.column(c).to_pylist() for c in columns)))

    def unique(columns: List[str]) -> bool:
        return all(len(set(rows(t, columns))) == t.num_rows for t in (actual, expected))

    def order(keys: list) -> List[int]:
        # Stable sort of row indices, nulls last
        return sorted(range(len(keys)), key=lambda i: [(v is None, v) for v in keys[i]])

    # Use the shortest candidate key that is unique in both tables
    key_columns = next((c for c in candidates if unique(c)), candidates[-1])
    a, e = rows(actual, key_columns), rows(expected, key_columns)
    if a == e:
        return actual  # Already aligned (also fine with duplicate keys)
    if not unique(key_columns):
        raise ValueError(
            f"Cannot align rows: {key_columns} do not identify rows uniquely and the row order differs"
        )

    # Pair rows with the same sorted rank: expected row i <-> actual row aligned[i]
    pairing = dict(zip(order(e), order(a)))
    aligned = [pairing[i] for i in range(len(e))]

    # Sorting misaligns rows if an identifier itself differs (e.g. a changed date),
    # so keep the original order unless sorting matches the identifiers strictly better.
    if sum(a[j] != e[i] for i, j in enumerate(aligned)) < sum(x != y for x, y in zip(a, e)):
        return actual.take(aligned)
    return actual


def _compare_pyarrow_values(
    actual: "pyarrow.Table",
    expected: "pyarrow.Table",
    *,
    columns: List[str],
    rtol: float,
    atol: float,
) -> List[str]:
    """
    Compare the values of given (non-geometry) columns of two row-aligned tables.
    Each column is compared separately, so all differing columns are reported.

    - float vs float or int vs float (see :py:func:`_pyarrow_comparison_kind`): with ``rtol`` and ``atol``,
      null and NaN are both "missing" and equal to each other
    - anything else (integers, strings, bools, timestamps, nested values, ...): exact
      (so a NaN inside a nested value, e.g. a list of floats, never matches)
    """
    issues = []
    for col in columns:
        actual_col, expected_col = actual.column(col), expected.column(col)
        if actual_col.equals(expected_col):
            continue  # Skip identical columns without further comparison.

        if _pyarrow_comparison_kind(actual_col.type, expected_col.type) == "float":
            # Convert to float for tolerance-based comparison.
            # Nulls become NaN, and NaN == NaN (both are "missing").
            actual_values = actual_col.cast("float64").to_numpy()
            expected_values = expected_col.cast("float64").to_numpy()
            close = numpy.isclose(actual_values, expected_values, rtol=rtol, atol=atol, equal_nan=True)
            message = f"value difference exceeds tolerance (rtol {rtol}, atol {atol})"
            with numpy.errstate(invalid="ignore"):
                diff = numpy.abs(actual_values - expected_values)[~close]
            diff = diff[~numpy.isnan(diff)]
            stats = f"; max abs diff: {diff.max():.6g}, mean abs diff: {diff.mean():.6g}" if diff.size else ""
        else:
            # Compare as plain Python values: this works for any type, also when the Arrow types differ
            # (e.g. int32 vs int64, or dictionary encoded vs not).
            pairs = zip(actual_col.to_pylist(), expected_col.to_pylist())
            close = numpy.fromiter((a == e for a, e in pairs), dtype=bool, count=len(actual_col))
            message = "value difference"
            stats = ""

        if not close.all():
            # Report all differing rows, highlighting the first mismatch.
            first = int(numpy.flatnonzero(~close)[0])
            issues.append(
                f"Column {col!r}: {message}: {numpy.count_nonzero(~close)} differing row(s){stats};"
                f" first difference: actual={actual_col[first].as_py()!r}, expected={expected_col[first].as_py()!r}"
            )
    return issues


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


def _compare_pyarrow_geometry_column(
    column: str,
    actual_geometry,
    expected_geometry,
    *,
    tolerance_m: float,
    geometry_tolerance: float, 
) -> List[str]:
    """Compare the CRS and row values of one decoded geometry column."""
    issues = []

    # Compare CRS metadata first. Axis order is ignored because GeoParquet uses x/y order.
    if not _pyarrow_crs_equal(actual_geometry.crs, expected_geometry.crs):
        issues.append(
            f"Geometry CRS mismatch for column {column!r}: "
            f"{repr_truncate(str(actual_geometry.crs), width=200)} != "
            f"{repr_truncate(str(expected_geometry.crs), width=200)}"
        )

    # Compare values by row.
    actual_values, expected_values = actual_geometry.to_numpy(), expected_geometry.to_numpy()
    distances = shapely.hausdorff_distance(actual_values, expected_values)

    actual_null, expected_null = actual_geometry.isna().to_numpy(), expected_geometry.isna().to_numpy()
    both_null = actual_null & expected_null

    both_empty = actual_geometry.is_empty.to_numpy() & expected_geometry.is_empty.to_numpy()
    same_type = actual_geometry.geom_type.to_numpy() == expected_geometry.geom_type.to_numpy()

    max_distance = _geometry_tolerance_in_crs_units(expected_geometry.crs, tolerance_m)
    close = both_null | (same_type & (both_empty | (distances <= max_distance)))

    differing = numpy.flatnonzero(~close)
    differing_percentage = len(differing) * 100 / len(close) if len(close) else 0.0

    if differing_percentage > geometry_tolerance:
        first = differing[0]
        issues.append(
            f"Column {column!r}: geometry difference exceeds tolerance "
            f"(tolerance {tolerance_m} m = {max_distance:.6g} CRS units): "
            f"{len(differing)} differing row(s) ({differing_percentage:.4g}% > {geometry_tolerance}%); "
            f"first difference: row index {first}, Hausdorff distance={distances[first]:.6g}, "
            f"actual type={None if actual_null[first] else actual_geometry.geom_type.iloc[first]!r}, "
            f"expected type={None if expected_null[first] else expected_geometry.geom_type.iloc[first]!r}"
        )

    return issues


def _compare_pyarrow_geometries(
    actual: "pyarrow.Table",
    expected: "pyarrow.Table",
    *,
    columns: List[str],
    tolerance_m: float,
    geometry_tolerance: float,
) -> List[str]:
    """
    Compare geometry columns (CRS and values) of two row-aligned tables.
    Geometries are equal if their Hausdorff distance is at most ``tolerance_m`` metres.
    Columns with identical Arrow data and identical declared CRS are skipped without decoding.
    """
    actual_geo, expected_geo = map(_pyarrow_geo_columns_metadata, (actual, expected))
    missing = object()

    # Fast path: skip columns that are identical in Arrow and share the same declared CRS.
    columns_to_decode = [
        col for col in columns
        if not (
            actual.column(col).equals(expected.column(col))
            and actual_geo[col].get("crs", missing) == expected_geo[col].get("crs", missing)
        )
    ]
    if not columns_to_decode:
        return []

    # Compare the remaining geometry columns
    actual_gdf, expected_gdf = (
        _pyarrow_decode_geometry(table, columns_to_decode) for table in (actual, expected)
    )
    issues = []
    for col in columns_to_decode:
        actual_geometry, expected_geometry = actual_gdf[col], expected_gdf[col]
        issues.extend(
            _compare_pyarrow_geometry_column(
                col, actual_geometry, expected_geometry, tolerance_m=tolerance_m, geometry_tolerance=geometry_tolerance,
            )
        )
    return issues


def _compare_pyarrow_table(
    actual: Union["pyarrow.Table", str, Path],
    expected: Union["pyarrow.Table", str, Path],
    *,
    rtol: float = _DEFAULT_RTOL,
    atol: float = _DEFAULT_ATOL,
    tolerance_m: float = _DEFAULT_TOL_M,
    geometry_tolerance: float = _DEFAULT_GEOMTOL,
) -> List[str]:
    """
    Compare PyArrow tables or (Geo)Parquet/CSV files with tolerance.
    Structure, row alignment and value mismatch details are handled by the
    dedicated comparison helpers.

    - `_compare_pyarrow_table_structure`: validate table structure
    - `_pyarrow_align_rows`: align rows
    - `_compare_pyarrow_values`: compare non-geometry values
    - `_compare_pyarrow_geometries`: compare geometry columns

    :return: list of issues (empty if no issues)
    """
    actual, expected = map(_as_pyarrow_table, (actual, expected))

    # Compare pyarrow table structure
    if issues := _compare_pyarrow_table_structure(actual, expected):
        return issues

    # Align rows and decide column kinds for comparison
    geometry_cols = set(_pyarrow_geo_columns_metadata(expected))
    try:
        actual = _pyarrow_align_rows(actual, expected, geometry_cols=geometry_cols)
    except ValueError as e:
        return [str(e)]
    # TODO add bbox covering column comparison
    # "bbox" covering columns are derived from the geometries, so they are not compared exactly
    covering_cols = {
        meta["covering"]["bbox"]["xmin"][0]
        for meta in _pyarrow_geo_columns_metadata(expected).values()
        if "bbox" in meta.get("covering", {})
    }
    value_cols = [col for col in expected.column_names if col not in geometry_cols | covering_cols]
    geometry_columns = [col for col in expected.column_names if col in geometry_cols]
    
    # Compare non-geometry columns
    issues = _compare_pyarrow_values(
        actual, expected, columns=value_cols, rtol=rtol, atol=atol
    )
    # Compare geometry columns
    issues.extend(
        _compare_pyarrow_geometries(actual, expected, columns=geometry_columns, tolerance_m=tolerance_m, geometry_tolerance=geometry_tolerance)
    )
    return issues


def assert_pyarrow_table_allclose(
    actual: Union["pyarrow.Table", str, Path],
    expected: Union["pyarrow.Table", str, Path],
    *,
    rtol: float = _DEFAULT_RTOL,
    atol: float = _DEFAULT_ATOL,
    geometry_tolerance: float = _DEFAULT_GEOMTOL,
    tolerance_m: float = _DEFAULT_TOL_M,
):
    """
    Assert that two PyArrow ``Table`` instances are equal (with tolerance).

    :param actual: actual data, provided as PyArrow Table object or path to (Geo)Parquet or CSV file.
    :param expected: expected or reference data, provided as PyArrow Table object or path to (Geo)Parquet or CSV file.
    :param rtol: relative tolerance
    :param atol: absolute tolerance for non-geometry values
    :param tolerance_m: maximum (Hausdorff) distance, in meters, between an actual
        geometry and its expected counterpart for them to be considered equal
    :param geometry_tolerance: maximum fraction of geometry shapes (in percent)
        that is allowed to be significantly different (considering ``tolerance_m``)
    :raises AssertionError: if not equal within the given tolerance

    .. versionadded:: 0.56.0

    .. warning::
        This function is experimental and subject to change.
    """
    issues = _compare_pyarrow_table(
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
        elif suffix in {".parquet", ".geoparquet", ".pq", ".gpq", ".csv"}:
            label = "file"
            issues = _compare_pyarrow_table(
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
        geometry and its expected counterpart for them to be considered equal
    :param geometry_tolerance: maximum fraction of geometry shapes (in percent)
        that is allowed to be significantly different (considering ``tolerance_m``)
    :param pixel_tolerance: maximum fraction of pixels (in percent)
        that is allowed to be significantly different (considering ``atol`` and ``rtol``)
    :param tmp_path: root temp path to download results if needed.
        It's recommended to pass pytest's `tmp_path` fixture here
    :raises AssertionError: if not equal within the given tolerance

    .. versionadded:: 0.31.0

    .. versionchanged:: 0.56.0
        Added Parquet and CSV support.

    .. warning::
        This function is experimental and subject to change.
    """
    issues = _compare_job_results(
        actual, expected, rtol=rtol, atol=atol, geometry_tolerance=geometry_tolerance, tolerance_m=tolerance_m, pixel_tolerance=pixel_tolerance, tmp_path=tmp_path
    )
    if issues:
        raise AssertionError("\n".join(issues))
