"""
Assert functions for comparing actual (batch job) results against expected reference data.
"""

import json
import logging
import re
import tempfile
import urllib.parse
from pathlib import Path
from typing import Iterable, Iterator, List, NamedTuple, Optional, Set, Union

import numpy
import requests
import xarray
import xarray.testing
from xarray import DataArray

from openeo.rest.job import DEFAULT_JOB_RESULTS_FILENAME, BatchJob, JobResults
from openeo.util import repr_truncate
from openeo.utils.http import session_with_retries

_log = logging.getLogger(__name__)

_DEFAULT_RTOL = 1e-6
_DEFAULT_ATOL = 1e-6
_DEFAULT_PIXELTOL = 0.0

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


def _read_parquet(path: Path):
    """Read a GeoParquet file as a GeoDataFrame, or plain Parquet as a DataFrame."""
    import geopandas
    import pandas

    try:
        return geopandas.read_parquet(path)
    except ValueError as e:
        # GeoPandas rejects regular Parquet files without GeoParquet metadata.
        if "Missing geo metadata" not in str(e):
            raise
        return pandas.read_parquet(path)


def _compare_parquet(
    actual: Union[str, Path],
    expected: Union[str, Path],
    *,
    rtol: float,
    atol: float,
    key: Optional[str] = None,
) -> List[str]:
    """Compare Parquet tables, optionally aligning rows by a unique stable key."""
    import pandas
    from geopandas.array import GeometryDtype

    try:
        actual_frame = _read_parquet(Path(actual))
        expected_frame = _read_parquet(Path(expected))
    except Exception as e:
        return [f"Could not read Parquet assets: {type(e).__name__}: {e}"]

    if not actual_frame.columns.is_unique or not expected_frame.columns.is_unique:
        return ["Parquet assets must have unique column names"]

    actual_columns = set(actual_frame.columns)
    expected_columns = set(expected_frame.columns)
    if actual_columns != expected_columns:
        actual_only = actual_columns - expected_columns
        expected_only = expected_columns - actual_columns
        return [f"Parquet column mismatch: only in actual {actual_only!r}; only in expected {expected_only!r}"]

    if len(actual_frame) != len(expected_frame):
        return [f"Parquet row count mismatch: {len(actual_frame)} != {len(expected_frame)}"]

    if key is not None:
        if not isinstance(key, str) or key not in actual_columns:
            return [f"Parquet key {key!r} is not a column in both assets"]
        if actual_frame[key].isna().any() or expected_frame[key].isna().any():
            return [f"Parquet key {key!r} contains missing values"]
        actual_index = actual_frame.set_index(key, drop=False).index
        expected_index = expected_frame.set_index(key, drop=False).index
        if not actual_index.is_unique or not expected_index.is_unique:
            return [f"Parquet key {key!r} must be unique in both assets"]
        actual_only = actual_index.difference(expected_index)
        expected_only = expected_index.difference(actual_index)
        if len(actual_only) or len(expected_only):
            return [
                f"Parquet key mismatch: only in actual {list(actual_only)!r}; "
                f"only in expected {list(expected_only)!r}"
            ]
        expected_indexed = expected_frame.set_index(key, drop=False)
        actual_frame = actual_frame.set_index(key, drop=False).loc[expected_index]
        expected_frame = expected_indexed.loc[expected_index]
    else:
        # Without an explicit key, preserve the existing row-order semantics.
        actual_frame = actual_frame.reset_index(drop=True)
        expected_frame = expected_frame.reset_index(drop=True)

    actual_frame = actual_frame[expected_frame.columns]
    actual_geometry_columns = {
        column for column in actual_frame.columns if isinstance(actual_frame[column].dtype, GeometryDtype)
    }
    expected_geometry_columns = {
        column for column in expected_frame.columns if isinstance(expected_frame[column].dtype, GeometryDtype)
    }
    if actual_geometry_columns != expected_geometry_columns:
        return [f"Parquet geometry column mismatch: {actual_geometry_columns!r} != {expected_geometry_columns!r}"]

    issues = []
    for column in sorted(actual_geometry_columns):
        actual_geometry = actual_frame[column]
        expected_geometry = expected_frame[column]
        if actual_geometry.crs != expected_geometry.crs:
            issues.append(
                f"CRS mismatch for geometry column {column!r}: "
                f"{actual_geometry.crs!r} != {expected_geometry.crs!r}"
            )
        equal = actual_geometry.geom_equals(expected_geometry).fillna(False)
        equal |= actual_geometry.isna() & expected_geometry.isna()
        mismatches = [index for index, same in enumerate(equal.tolist()) if not same]
        if mismatches:
            rows = []
            for index in mismatches[:10]:
                row_key = actual_frame[key].iloc[index] if key is not None else index
                rows.append(f"{row_key!r}: {actual_geometry.iloc[index]!r} != {expected_geometry.iloc[index]!r}")
            if len(mismatches) > len(rows):
                rows.append(f"... and {len(mismatches) - len(rows)} more")
            issues.append(f"Geometry column {column!r} differs for rows: {', '.join(rows)}")

    actual_values = actual_frame.drop(columns=actual_geometry_columns)
    expected_values = expected_frame.drop(columns=expected_geometry_columns)
    try:
        pandas.testing.assert_frame_equal(
            actual_values,
            expected_values,
            check_dtype=False,
            check_exact=False,
            rtol=rtol,
            atol=atol,
        )
    except AssertionError as e:
        issues.append(f"Parquet data mismatch: {repr_truncate(str(e), width=1000)}")
    return issues


def _compare_job_results(
    actual: Union[BatchJob, JobResults, str, Path],
    expected: Union[BatchJob, JobResults, str, Path],
    *,
    rtol: float = _DEFAULT_RTOL,
    atol: float = _DEFAULT_ATOL,
    pixel_tolerance: float = _DEFAULT_PIXELTOL,
    parquet_key: Optional[str] = None,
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
        if filename == DEFAULT_JOB_RESULTS_FILENAME:
            issues = _compare_job_result_metadata(actual=actual_path, expected=expected_path)
            if issues:
                all_issues.append(f"Issues for metadata file {filename!r}:")
                all_issues.extend(issues)
        elif expected_path.suffix.lower() in {".nc", ".netcdf"}:
            issues = _compare_xarray_datasets(
                actual=actual_path, expected=expected_path, rtol=rtol, atol=atol, pixel_tolerance=pixel_tolerance
            )
            if issues:
                all_issues.append(f"Issues for file {filename!r}:")
                all_issues.extend(issues)
        elif expected_path.suffix.lower() in {".tif", ".tiff", ".gtiff", ".geotiff"}:
            issues = _compare_xarray_dataarray(
                actual=actual_path, expected=expected_path, rtol=rtol, atol=atol, pixel_tolerance=pixel_tolerance
            )
            if issues:
                all_issues.append(f"Issues for file {filename!r}:")
                all_issues.extend(issues)
        elif expected_path.suffix.lower() == ".parquet":
            issues = _compare_parquet(actual=actual_path, expected=expected_path, rtol=rtol, atol=atol, key=parquet_key)
            if issues:
                all_issues.append(f"Issues for file {filename!r}:")
                all_issues.extend(issues)
        else:
            _log.warning(f"Unhandled job result asset {filename!r}")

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
    pixel_tolerance: float = _DEFAULT_PIXELTOL,
    parquet_key: Optional[str] = None,
    tmp_path: Optional[Path] = None,
):
    """
    Assert that two job results sets are equal (with tolerance).

    :param actual: actual job results, provided as :py:class:`~openeo.rest.job.BatchJob` object,
        :py:meth:`~openeo.rest.job.JobResults` object or path to directory with downloaded assets.
    :param expected: expected job results, provided as :py:class:`~openeo.rest.job.BatchJob` object,
        :py:meth:`~openeo.rest.job.JobResults` object or path to directory with downloaded assets.
    :param rtol: relative tolerance
    :param atol: absolute tolerance
    :param pixel_tolerance: maximum fraction of pixels (in percent)
        that is allowed to be significantly different (considering ``atol`` and ``rtol``)
    :param parquet_key: optional unique column used to align rows in Parquet assets; without it, file order is
        used
    :param tmp_path: root temp path to download results if needed.
        It's recommended to pass pytest's `tmp_path` fixture here
    :raises AssertionError: if not equal within the given tolerance

    .. versionadded:: 0.31.0

    .. warning::
        This function is experimental and subject to change.
    """
    issues = _compare_job_results(
        actual,
        expected,
        rtol=rtol,
        atol=atol,
        pixel_tolerance=pixel_tolerance,
        parquet_key=parquet_key,
        tmp_path=tmp_path,
    )
    if issues:
        raise AssertionError("\n".join(issues))
