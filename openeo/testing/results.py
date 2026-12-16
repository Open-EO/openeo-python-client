"""
Assert functions for comparing actual (batch job) results against expected reference data.
"""

import contextlib
import itertools
import json
import logging
import re
import tempfile
import urllib.parse
from pathlib import Path
from typing import (
    Dict,
    Iterable,
    Iterator,
    List,
    NamedTuple,
    Optional,
    Set,
    Tuple,
    Union,
)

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

# Maximum number of elements per block when comparing data arrays block by block, to bound memory usage
# (each float64 temporary of a block takes 8 MiB).
_COMPARE_BLOCK_SIZE = 2**20

# https://paulbourke.net/dataformats/asciiart
DEFAULT_GRAYSCALE_70_CHARACTERS = r"$@B%8&WM#*oahkbdpqwmZO0QLCJUYXzcvunxrjft/\|()1{}[]?-_+~<>i!lI;:,\"^`'. "[::-1]
DEFAULT_GRAYSCALE_10_CHARACTERS = " .:-=+*#%@"


def _load_xarray_netcdf(path: Union[str, Path], **kwargs) -> xarray.Dataset:
    """
    Load a netCDF file as Xarray Dataset.
    Data is read lazily (e.g. to allow block-wise comparison of large files),
    so the dataset should be closed when no longer needed.
    """
    _log.debug(f"_load_xarray_netcdf: {path!r}")
    return xarray.open_dataset(path, **kwargs)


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


@contextlib.contextmanager
def _opened_xarray(
    data: Union[str, Path, xarray.Dataset, xarray.DataArray],
) -> Iterator[Union[xarray.Dataset, xarray.DataArray]]:
    """
    Context manager to (lazily) load a netCDF/GeoTIFF file as Xarray object and close it afterwards.
    Other data (e.g. Xarray objects) is passed through as is.
    """
    if isinstance(data, (str, Path)):
        with _load_xarray(data) as data:
            yield data
    else:
        yield data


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


def _iter_blocks(
    *arrays: xarray.DataArray, max_size: Optional[int] = None
) -> Iterator[Tuple[Dict[str, int], Tuple[xarray.DataArray, ...]]]:
    """
    Split data arrays with the same dimensions and shape in blocks, to bound the memory usage of a comparison.
    Lazily loaded arrays (e.g. netCDF/GeoTIFF files) are only read block by block.

    Splitting is done along the "non-spatial" dimensions (e.g. "t" or "bands") first, then along "y".
    If there is no "y" dimension, the largest dimension takes the role of "y".
    The "x" dimension is not split (if there is a "y" dimension),
    and consecutive blocks along "y" are yielded in order.

    :param max_size: maximum number of elements per block (if possible),
        arrays that are not larger are yielded as is.
    :return: iterator of tuples with the block's start offsets (per split dimension) and the blocks.
    """
    if max_size is None:
        max_size = _COMPARE_BLOCK_SIZE
    first = arrays[0]
    if first.size <= max_size:
        yield {}, arrays
        return
    y_dim = "y" if "y" in first.dims else max(first.dims, key=lambda d: first.sizes[d])
    unsplit = {y_dim, "x"} if y_dim == "y" else {y_dim}
    steps = {}
    block_size = first.size
    for dim in [d for d in first.dims if d not in unsplit] + [y_dim]:
        if block_size <= max_size:
            break
        steps[dim] = max(1, max_size // (block_size // first.sizes[dim]))
        block_size = block_size // first.sizes[dim] * steps[dim]
    split_dims = list(steps.keys())
    for starts in itertools.product(*(range(0, first.sizes[d], steps[d]) for d in split_dims)):
        indexers = {d: slice(start, start + steps[d]) for d, start in zip(split_dims, starts)}
        yield dict(zip(split_dims, starts)), tuple(a.isel(indexers).load() for a in arrays)


def _ascii_art_scales(size_x: int, size_y: int, *, max_width: int = 60, y_vs_x_aspect_ratio=2.5) -> Tuple[int, int]:
    """Coarsening factors (along x and y) to render a (y, x) slice as ascii art."""
    x_scale: int = max(1, int(size_x / max_width))
    y_scale: int = max(1, int(size_y / (max_width / y_vs_x_aspect_ratio)))
    return x_scale, y_scale


def _ascii_art(
    coarsened: numpy.ndarray,
    *,
    data_max: float,
    grayscale_characters: str = DEFAULT_GRAYSCALE_70_CHARACTERS,
) -> str:
    """
    Render (coarsened) differences as ascii art.

    :param coarsened: 2D (y, x) array of (coarsened) differences, NaN where there is no difference.
    :param data_max: maximum difference.
    """
    max_grayscale_idx = len(grayscale_characters) - 1
    if data_max == 0:
        data_max = 1
    top = "┌" + "─" * coarsened.shape[1] + "┐\n"
    bottom = "\n└" + "─" * coarsened.shape[1] + "┘"

    def _pixel_char(v) -> str:
        i = 0 if numpy.isnan(v) else int(v * max_grayscale_idx / data_max)
        if v > 0 and i == 0:
            i = 1  # don't show a blank for a difference above the threshold
        else:
            i = min(max_grayscale_idx, i)
        return grayscale_characters[i]

    return top + "\n".join(["│" + "".join([_pixel_char(v) for v in row]) + "│" for row in coarsened]) + bottom


class _XYDiffStats:
    """
    Statistics of the pixels of a (y, x) slice that differ beyond tolerance,
    accumulated block by block (consecutive along y).
    """

    def __init__(self, *, size_x: int, size_y: int):
        # Pixels that are not nodata (NaN) in expected
        self.total_count = 0
        # Pixels that are nodata (NaN) in actual or expected, but not both
        self.nodata_mismatch_count = 0
        # Pixels that differ beyond tolerance
        self.diff_count = 0
        self.diff_min = None
        self.diff_max = None
        # Running mean and sum of squared deviations from the mean of the differences (Chan et al.)
        self.diff_mean = 0.0
        self.diff_m2 = 0.0
        # Coordinate bounds of the differing pixels
        self.x_min = self.x_max = self.y_min = self.y_max = None
        # Coarsened sum and count of the differences, for the ascii art
        self._x_scale, self._y_scale = _ascii_art_scales(size_x=size_x, size_y=size_y)
        coarse_shape = (-(-size_y // self._y_scale), -(-size_x // self._x_scale))
        self._coarse_sum = numpy.zeros(coarse_shape)
        self._coarse_count = numpy.zeros(coarse_shape, dtype=int)
        self._row = 0

    def update(self, *, actual: DataArray, expected: DataArray, diff: DataArray):
        """
        Add the next block (along y) of the slice.

        :param diff: absolute difference, NaN where it does not exceed the tolerance.
        """
        actual_values = actual.transpose("y", "x").values
        expected_values = expected.transpose("y", "x").values
        diff = diff.transpose("y", "x")
        diff_values = diff.values
        rows = numpy.arange(self._row, self._row + diff_values.shape[0])
        self._row += diff_values.shape[0]

        expected_isnan = numpy.isnan(expected_values)
        self.total_count += int(numpy.count_nonzero(~expected_isnan))
        self.nodata_mismatch_count += int(numpy.count_nonzero(numpy.isnan(actual_values) != expected_isnan))

        mask = ~numpy.isnan(diff_values)
        count = int(numpy.count_nonzero(mask))
        if count == 0:
            return
        values = diff_values[mask]
        self.diff_min = values.min() if self.diff_min is None else min(self.diff_min, values.min())
        self.diff_max = values.max() if self.diff_max is None else max(self.diff_max, values.max())
        mean = values.mean()
        m2 = ((values - mean) ** 2).sum()
        total = self.diff_count + count
        delta = mean - self.diff_mean
        self.diff_mean += delta * count / total
        self.diff_m2 += m2 + delta**2 * self.diff_count * count / total
        self.diff_count = total

        xs = diff["x"].values[mask.any(axis=0)]
        ys = diff["y"].values[mask.any(axis=1)]
        self.x_min = xs.min() if self.x_min is None else min(self.x_min, xs.min())
        self.x_max = xs.max() if self.x_max is None else max(self.x_max, xs.max())
        self.y_min = ys.min() if self.y_min is None else min(self.y_min, ys.min())
        self.y_max = ys.max() if self.y_max is None else max(self.y_max, ys.max())

        col_starts = numpy.arange(0, diff_values.shape[1], self._x_scale)
        coarse_rows = rows // self._y_scale
        numpy.add.at(
            self._coarse_sum, coarse_rows, numpy.add.reduceat(numpy.where(mask, diff_values, 0), col_starts, axis=1)
        )
        numpy.add.at(self._coarse_count, coarse_rows, numpy.add.reduceat(mask.astype(int), col_starts, axis=1))

    @property
    def diff_var(self) -> float:
        return self.diff_m2 / self.diff_count

    def ascii_art(self) -> str:
        with numpy.errstate(invalid="ignore"):
            coarsened = self._coarse_sum / self._coarse_count
        return _ascii_art(coarsened, data_max=self.diff_max.item())


def _compare_xarray_dataarray_xy(
    actual: Union[xarray.DataArray, str, Path],
    expected: Union[xarray.DataArray, str, Path],
    *,
    rtol: float = _DEFAULT_RTOL,
    atol: float = _DEFAULT_ATOL,
    name: str = None,
) -> List[str]:
    """
    Additional compare for two compatible spatial xarray DataArrays with tolerance (rtol, atol).
    Compares block by block to bound memory usage.
    :return: list of issues (empty if no issues)
    """
    issues = []

    non_x_y_dims = list(set(expected.dims) - {"x", "y"})
    value_mapping = dict(map(lambda d: (d, expected[d].data), non_x_y_dims))
    shape = tuple([len(value_mapping[x]) for x in non_x_y_dims])
    # Per (x, y) slice: label based indexers (for reporting) and statistics, keyed by index along `non_x_y_dims`.
    slices = {}
    for shape_index, v in numpy.ndenumerate(numpy.ndarray(shape)):
        indexers = {}
        for index, value_index in enumerate(shape_index):
            indexers[non_x_y_dims[index]] = value_mapping[non_x_y_dims[index]][value_index]
        slices[shape_index] = (indexers, _XYDiffStats(size_x=expected.sizes["x"], size_y=expected.sizes["y"]))

    for offsets, (actual_block, expected_block) in _iter_blocks(actual, expected):
        actual_as_float = actual_block.astype(dtype=float)
        expected_as_float = expected_block.astype(dtype=float)
        threshold = abs(expected_as_float * rtol) + atol
        diff_exact = abs(expected_as_float - actual_as_float)
        diff_lenient = diff_exact.where(diff_exact > threshold)
        # Update the statistics of the (x, y) slices in this block (using position based indexing).
        for block_index in numpy.ndindex(*(expected_block.sizes[d] for d in non_x_y_dims)):
            shape_index = tuple(offsets.get(d, 0) + i for d, i in zip(non_x_y_dims, block_index))
            block_indexers = dict(zip(non_x_y_dims, block_index))
            slices[shape_index][1].update(
                actual=actual_as_float.isel(block_indexers),
                expected=expected_as_float.isel(block_indexers),
                diff=diff_lenient.isel(block_indexers),
            )

    x_coords = expected["x"].values
    y_coords = expected["y"].values
    total_area = abs((y_coords[-1] - y_coords[0]) * (x_coords[-1] - x_coords[0]))
    for indexers, stats in slices.values():
        key = name + ": " if name else ""
        key += ",".join([f"{k} {str(v1)}" for k, v1 in indexers.items()])

        # Report pixels that are NaN (nodata) in actual or expected, but not both.
        if stats.nodata_mismatch_count > 0:
            total_size = expected.sizes["x"] * expected.sizes["y"]
            nodata_mismatch_percentage = round(stats.nodata_mismatch_count * 100 / total_size, 1)
            issues.append(
                f"{key}: nodata (NaN) mismatch: {stats.nodata_mismatch_count}/{total_size} pixels ({nodata_mismatch_percentage}%)"
            )

        if stats.diff_count > 0:
            diff_pixel_percentage = round(stats.diff_count * 100 / stats.total_count, 1)
            diff_mean = round(float(stats.diff_mean), 2)
            diff_var = round(float(stats.diff_var), 2)

            issues.append(
                f"{key}: value difference exceeds tolerance (rtol {rtol}, atol {atol}), min:{stats.diff_min}, max: {stats.diff_max}, mean: {diff_mean}, var: {diff_var}"
            )

            _log.warning(f"Difference (ascii art) for {key}:\n{stats.ascii_art()}")

            diff_bbox = ((stats.x_min.item(), stats.y_min.item()), (stats.x_max.item(), stats.y_max.item()))
            diff_area = (stats.x_max - stats.x_min) * (stats.y_max - stats.y_min)
            area_percentage = round(diff_area * 100 / total_area, 1)
            issues.append(
                f"{key}: differing pixels: {stats.diff_count}/{stats.total_count} ({diff_pixel_percentage}%), bbox {diff_bbox} - {area_percentage}% of the area"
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
    with _opened_xarray(actual) as actual, _opened_xarray(expected) as expected:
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
        is_numerical_data = numpy.issubdtype(actual.dtype, numpy.number) and numpy.issubdtype(
            expected.dtype, numpy.number
        )

        error = None
        if compatible and is_numerical_data:
            # Compare block by block to bound memory usage (e.g. for large netCDF/GeoTIFF files).
            only_actual = only_expected = bad_pixel_count = 0
            for _, (actual_block, expected_block) in _iter_blocks(actual, expected):
                # Detect pixels that are NaN (nodata) in actual or expected, but not both.
                actual_isnull = actual_block.isnull()
                expected_isnull = expected_block.isnull()
                only_actual += int((actual_isnull & ~expected_isnull).sum().item())
                only_expected += int((expected_isnull & ~actual_isnull).sum().item())
                if pixel_tolerance:
                    threshold = abs(expected_block * rtol) + atol
                    value_mismatch = abs(actual_block * 1.0 - expected_block * 1.0) > threshold
                    # Nodata (NaN) mismatches are not picked up by the `value_mismatch` comparison above
                    # (as NaN comparisons are always `False`), so include them explicitly here.
                    bad_pixels = value_mismatch | (actual_isnull != expected_isnull)
                    bad_pixel_count += int(bad_pixels.sum().item())
                    actual_block = actual_block.where(~bad_pixels)
                    expected_block = expected_block.where(~bad_pixels)
                if error is None:
                    try:
                        xarray.testing.assert_allclose(a=actual_block, b=expected_block, rtol=rtol, atol=atol)
                    except AssertionError as e:
                        # With multiple blocks, this only shows the first block with differences.
                        error = str(e)

            # Report nodata (NaN) mismatches as a separate issue (before the overall value comparison).
            total_pixel_count = expected.size
            nodata_mismatch_count = only_actual + only_expected
            if nodata_mismatch_count > 0:
                nodata_mismatch_percentage = nodata_mismatch_count * 100 / total_pixel_count
                if nodata_mismatch_percentage > pixel_tolerance:
                    key = f"{name}: " if name else ""
                    issues.append(
                        f"{key}Nodata (NaN) mismatch: {nodata_mismatch_count}/{total_pixel_count} pixels"
                        f" ({nodata_mismatch_percentage:.4g}% > {pixel_tolerance}%):"
                        f" {only_actual} NaN only in actual, {only_expected} NaN only in expected"
                    )
            if pixel_tolerance:
                percentage_bad_pixels = bad_pixel_count / total_pixel_count * 100 if total_pixel_count else 0.0
                if percentage_bad_pixels > pixel_tolerance:
                    error = f"Fraction significantly differing pixels: {percentage_bad_pixels}% > {pixel_tolerance}%"
        else:
            try:
                xarray.testing.assert_allclose(a=actual, b=expected, rtol=rtol, atol=atol)
            except AssertionError as e:
                error = str(e)

        if error is not None:
            issues.append(error.strip())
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
    with _opened_xarray(actual) as actual_ds, _opened_xarray(expected) as expected_ds:
        actual_vars = set(_as_xarray_dataset(actual_ds).data_vars)
        expected_vars = set(_as_xarray_dataset(expected_ds).data_vars)

    all_issues = []
    _log.debug(f"_compare_xarray_datasets: actual_vars={actual_vars!r} expected_vars={expected_vars!r}")
    if actual_vars != expected_vars:
        all_issues.append(f"Xarray DataSet variables mismatch: {actual_vars} != {expected_vars}")
    for var in expected_vars.intersection(actual_vars):
        _log.debug(f"_compare_xarray_datasets: comparing variable {var!r}")
        # (Re)open files per variable, to release file level caches (e.g. HDF5 chunk cache) after each variable.
        with _opened_xarray(actual) as actual_ds, _opened_xarray(expected) as expected_ds:
            issues = _compare_xarray_dataarray(
                actual_ds[var], expected_ds[var], rtol=rtol, atol=atol, pixel_tolerance=pixel_tolerance, name=var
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
    with _opened_xarray(actual) as actual, _opened_xarray(expected) as expected:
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


def _compare_job_results(
    actual: Union[BatchJob, JobResults, str, Path],
    expected: Union[BatchJob, JobResults, str, Path],
    *,
    rtol: float = _DEFAULT_RTOL,
    atol: float = _DEFAULT_ATOL,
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
    :param tmp_path: root temp path to download results if needed.
        It's recommended to pass pytest's `tmp_path` fixture here
    :raises AssertionError: if not equal within the given tolerance

    .. versionadded:: 0.31.0

    .. warning::
        This function is experimental and subject to change.
    """
    issues = _compare_job_results(
        actual, expected, rtol=rtol, atol=atol, pixel_tolerance=pixel_tolerance, tmp_path=tmp_path
    )
    if issues:
        raise AssertionError("\n".join(issues))
