import contextlib
import json
import re
import tracemalloc
from pathlib import Path
from typing import List, Optional, Union

import dirty_equals
import numpy
import pytest
import xarray
from xarray.backends.file_manager import FILE_CACHE

import openeo.testing.results
from openeo.rest.job import DEFAULT_JOB_RESULTS_FILENAME
from openeo.testing.results import (
    _compare_xarray_dataarray,
    _compare_xarray_datasets,
    _DerivedFrom,
    _iter_blocks,
    _ProductRef,
    assert_job_results_allclose,
    assert_xarray_dataarray_allclose,
    assert_xarray_dataset_allclose,
)
from openeo.testing.stac import StacDummyBuilder
from openeo.utils.version import ComparableVersion


class TestCompareXarray:
    def test_simple_defaults(self):
        expected = xarray.DataArray([1, 2, 3])
        actual = xarray.DataArray([1, 2, 3])
        issues = _compare_xarray_dataarray(actual, expected)
        assert issues == []

    @pytest.mark.parametrize(
        ["actual", "expected_issues"],
        [
            (
                xarray.DataArray([1, 2, 3, 4]),
                [
                    (
                        "Coordinate shape mismatch for dimension 'dim_0':"
                        " acs.shape=(4,) != ecs.shape=(3,)"
                        " (acs=array([0, 1, 2, 3]), ecs=array([0, 1, 2]))"
                    ),
                    "Shape mismatch: (4,) != (3,)",
                    dirty_equals.IsStr(regex="Left and right DataArray objects are not close.*", regex_flags=re.DOTALL),
                ],
            ),
            (
                xarray.DataArray([[1, 2, 3], [4, 5, 6]]),
                [
                    "Dimension mismatch: ('dim_0', 'dim_1') != ('dim_0',)",
                    (
                        "Coordinate shape mismatch for dimension 'dim_0':"
                        " acs.shape=(2,) != ecs.shape=(3,)"
                        " (acs=array([0, 1]), ecs=array([0, 1, 2]))"
                    ),
                    "Shape mismatch: (2, 3) != (3,)",
                    dirty_equals.IsStr(regex="Left and right DataArray objects are not close.*", regex_flags=re.DOTALL),
                ],
            ),
            (
                xarray.DataArray([[1], [2], [3]]),
                [
                    "Dimension mismatch: ('dim_0', 'dim_1') != ('dim_0',)",
                    "Shape mismatch: (3, 1) != (3,)",
                    dirty_equals.IsStr(regex="Left and right DataArray objects are not close.*", regex_flags=re.DOTALL),
                ],
            ),
        ],
    )
    def test_simple_shape_mismatch(self, actual, expected_issues):
        expected = xarray.DataArray([1, 2, 3])
        assert _compare_xarray_dataarray(actual=actual, expected=expected) == expected_issues

    @pytest.mark.parametrize(
        ["actual", "expected_issues"],
        [
            (
                xarray.DataArray([[1, 2, 3], [4, 5, 6]], dims=["x", "y"]),
                [],
            ),
            (
                xarray.DataArray([[1, 2, 3], [4, 5, 6]], dims=["y", "x"]),
                [
                    "Dimension mismatch: ('y', 'x') != ('x', 'y')",
                    (
                        "Coordinate shape mismatch for dimension 'x':"
                        " acs.shape=(3,) != ecs.shape=(2,)"
                        " (acs=array([0, 1, 2]), ecs=array([0, 1]))"
                    ),
                    (
                        "Coordinate shape mismatch for dimension 'y':"
                        " acs.shape=(2,) != ecs.shape=(3,)"
                        " (acs=array([0, 1]), ecs=array([0, 1, 2]))"
                    ),
                    dirty_equals.IsStr(
                        regex=r"Left and right DataArray objects are not close.*Differing dimensions:.*\(y: 2, x: 3\) != \(x: 2, y: 3\)",
                        regex_flags=re.DOTALL,
                    ),
                ],
            ),
            (
                xarray.DataArray([[1, 2, 3], [4, 5, 6]], dims=["x", "z"]),
                [
                    "Dimension mismatch: ('x', 'z') != ('x', 'y')",
                    dirty_equals.IsStr(
                        regex=r"Left and right DataArray objects are not close.*Differing dimensions:.*\(x: 2, z: 3\) != \(x: 2, y: 3\)",
                        regex_flags=re.DOTALL,
                    ),
                ],
            ),
        ],
    )
    def test_simple_dims_mismatch(self, actual, expected_issues):
        expected = xarray.DataArray([[1, 2, 3], [4, 5, 6]], dims=["x", "y"])
        assert _compare_xarray_dataarray(actual=actual, expected=expected) == expected_issues

    @pytest.mark.parametrize(
        ["actual", "expected_issues"],
        [
            (
                xarray.DataArray([[1, 2, 3], [4, 5, 6]], coords=[("x", [11, 22]), ("y", [33, 44, 55])]),
                [],
            ),
            (
                xarray.DataArray([[1, 2, 3], [4, 5, 6]], coords=[("x", [111, 222]), ("y", [33, 44, 55])]),
                [
                    (
                        "Coordinate value mismatch for dimension 'x':"
                        " acs=array([111, 222]) (acs.shape=(2,)) != ecs=array([11, 22]) (ecs.shape=(2,))"
                        " (acs-ecs=array([100, 200]))"
                    ),
                    dirty_equals.IsStr(
                        regex=r"Left and right DataArray objects are not close.*Differing coordinates:.*L \* x\s+\(x\).*?111 222.*R \* x\s+\(x\).*?11 22",
                        regex_flags=re.DOTALL,
                    ),
                ],
            ),
        ],
    )
    def test_simple_coords_mismatch(self, actual, expected_issues):
        expected = xarray.DataArray([[1, 2, 3], [4, 5, 6]], coords=[("x", [11, 22]), ("y", [33, 44, 55])])
        assert _compare_xarray_dataarray(actual=actual, expected=expected) == expected_issues

    @pytest.mark.parametrize(
        ["actual", "rtol", "expected_issues"],
        [
            (xarray.DataArray([1, 2, 3.0000001]), 1e-6, []),
            (
                xarray.DataArray([1, 2, 3.00001]),
                1e-6,
                [dirty_equals.IsStr(regex=r"Left and right DataArray objects are not close.*", regex_flags=re.DOTALL)],
            ),
            (xarray.DataArray([1, 2, 3.001]), 0.1, []),
        ],
    )
    def test_simple_rtol(self, actual, rtol, expected_issues):
        expected = xarray.DataArray([1, 2, 3])
        assert _compare_xarray_dataarray(actual=actual, expected=expected, rtol=rtol) == expected_issues

    @pytest.mark.parametrize(
        ["actual", "atol", "expected_issues"],
        [
            (xarray.DataArray([1, 2, 3.001]), 0.01, []),
            (
                xarray.DataArray([1, 2, 3.1]),
                0.1,
                [dirty_equals.IsStr(regex=r"Left and right DataArray objects are not close.*", regex_flags=re.DOTALL)],
            ),
            (xarray.DataArray([1, 2, 3.1]), 0.2, []),
        ],
    )
    def test_simple_atol(self, actual, atol, expected_issues):
        expected = xarray.DataArray([1, 2, 3])
        assert _compare_xarray_dataarray(actual=actual, expected=expected, rtol=0, atol=atol) == expected_issues

    @pytest.mark.parametrize(
        ["actual", "atol", "pixel_tolerance", "expected_issues"],
        [
            (xarray.DataArray([1, 2, 300, 4, 5]), 1e-4, 21.0, []),
            (xarray.DataArray([1, 2, 3.00001, 4.1, 5]), 1e-4, 21, []),
            (
                xarray.DataArray([1, 2, 3.001, 4.1, 5]),
                1e-4,
                21,
                [
                    dirty_equals.IsStr(
                        regex=r"Fraction significantly differing pixels: 40.0% > 21%",
                    )
                ],
            ),
            (
                xarray.DataArray([1, 2, 3.001, 4, 5]),
                1e-4,
                0,
                [dirty_equals.IsStr(regex=r"Left and right DataArray objects are not close.*", regex_flags=re.DOTALL)],
            ),
        ],
    )
    def test_simple_pixel_tolerance(self, actual, atol, pixel_tolerance, expected_issues):
        expected = xarray.DataArray([1, 2, 3, 4, 5])
        assert (
            _compare_xarray_dataarray(
                actual=actual, expected=expected, atol=atol, rtol=0, pixel_tolerance=pixel_tolerance
            )
            == expected_issues
        )

    def test_nan_handling(self):
        expected = xarray.DataArray([1, 2, numpy.nan, 4, float("nan")])
        actual = xarray.DataArray([1, 2, numpy.nan, 4.001, float("nan")])

        assert _compare_xarray_dataarray(actual, expected, rtol=0, atol=0.01) == []
        assert _compare_xarray_dataarray(actual, expected, rtol=0, atol=0.0001) == [
            dirty_equals.IsStr(regex=r"Left and right DataArray objects are not close.*", regex_flags=re.DOTALL),
        ]

    def test_nan_mismatch_one_sided(self):
        """One-sided NaN (nodata) mismatch should be detected and reported as a separate issue."""
        expected = xarray.DataArray([1, 2, 3, numpy.nan, 5])
        actual = xarray.DataArray([1, 2, 3, 4, numpy.nan])

        issues = _compare_xarray_dataarray(actual, expected, rtol=0, atol=0)
        assert issues == [
            "Nodata (NaN) mismatch: 2/5 pixels (40% > 0.0%): 1 NaN only in actual, 1 NaN only in expected",
            dirty_equals.IsStr(regex=r"Left and right DataArray objects are not close.*", regex_flags=re.DOTALL),
        ]

        # With enough pixel tolerance, the nodata mismatch (and the corresponding value mismatch) is ignored.
        assert _compare_xarray_dataarray(actual, expected, rtol=0, atol=0, pixel_tolerance=50) == []

    @pytest.mark.parametrize("block_size", [1, 7, 50, 1000])
    @pytest.mark.parametrize("pixel_tolerance", [0, 5, 10])
    @pytest.mark.parametrize("dims", [("t", "y", "x"), ("y", "x", "t"), ("t", "a", "b")])
    def test_blockwise_comparison(self, monkeypatch, caplog, block_size, pixel_tolerance, dims):
        """Comparing block by block (to bound memory usage) should give the same results as a single block."""
        rng = numpy.random.default_rng(42)
        expected = xarray.DataArray(
            rng.uniform(0, 10, size=(2, 9, 8)),
            dims=["t", "y", "x"],
            coords={"t": [0, 1], "y": numpy.arange(9) * 10.0, "x": numpy.arange(8) * 10.0},
        )
        actual = expected.copy(deep=True)
        actual[0, 2:5, 3:6] += 1
        actual[1, 6, 1] = numpy.nan
        expected[1, 0, 0] = numpy.nan
        rename = dict(zip(["t", "y", "x"], dims))
        actual = actual.rename(rename).transpose(*dims)
        expected = expected.rename(rename).transpose(*dims)

        def compare() -> tuple:
            caplog.clear()
            issues = _compare_xarray_dataarray(actual=actual, expected=expected, pixel_tolerance=pixel_tolerance)
            # The xarray "not close" message only covers the first block with differences.
            issues = [
                "<not close>" if i.startswith("Left and right DataArray objects are not close") else i for i in issues
            ]
            return issues, caplog.messages

        reference = compare()
        if pixel_tolerance < 10:
            assert reference[0] != []
        monkeypatch.setattr(openeo.testing.results, "_COMPARE_BLOCK_SIZE", block_size)
        assert compare() == reference

    def test_blockwise_comparison_memory_usage(self, monkeypatch):
        expected = xarray.DataArray(
            numpy.zeros((1000, 1000), dtype="uint8"),
            dims=["y", "x"],
            coords={"y": numpy.arange(1000), "x": numpy.arange(1000)},
        )
        actual = xarray.full_like(expected, 1)
        monkeypatch.setattr(openeo.testing.results, "_COMPARE_BLOCK_SIZE", 10_000)
        tracemalloc.start()
        try:
            issues = _compare_xarray_dataarray(actual=actual, expected=expected)
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        assert issues == [
            dirty_equals.IsStr(regex=r"Left and right DataArray objects are not close.*", regex_flags=re.DOTALL),
            ": value difference exceeds tolerance (rtol 1e-06, atol 1e-06), min:1.0, max: 1.0, mean: 1.0, var: 0.0",
            ": differing pixels: 1000000/1000000 (100.0%), bbox ((0, 0), (999, 999)) - 100.0% of the area",
        ]
        # A single full size float64 copy of the data would already take 8MB.
        assert peak < 4_000_000

    def test_blockwise_comparison_geotiff(self, tmp_path, monkeypatch):
        pytest.importorskip("rioxarray")
        for name, value in [("expected", 0), ("actual", 1)]:
            data = xarray.DataArray(
                numpy.full((1, 1000, 1000), value, dtype="uint8"),
                dims=["band", "y", "x"],
                coords={"band": [1], "y": numpy.arange(0, -10000, -10.0), "x": numpy.arange(0, 10000, 10.0)},
            )
            if name == "actual":
                data[0, :200, :] = 0
            data.rio.write_crs("EPSG:32631", inplace=True)
            data.rio.to_raster(tmp_path / f"{name}.tif")

        # Warm up (first use of xarray backends involves imports and other memory allocations)
        openeo.testing.results._load_rioxarray_geotiff(tmp_path / "expected.tif").close()
        monkeypatch.setattr(openeo.testing.results, "_COMPARE_BLOCK_SIZE", 40_000)
        open_files = len(FILE_CACHE)
        tracemalloc.start()
        try:
            issues = _compare_xarray_dataarray(actual=tmp_path / "actual.tif", expected=tmp_path / "expected.tif")
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        assert issues == [
            dirty_equals.IsStr(regex=r"Left and right DataArray objects are not close.*", regex_flags=re.DOTALL),
            "band 1: value difference exceeds tolerance (rtol 1e-06, atol 1e-06), min:1.0, max: 1.0, mean: 1.0, var: 0.0",
            "band 1: differing pixels: 800000/1000000 (80.0%), bbox ((0.0, -9990.0), (9990.0, -2000.0)) - 80.0% of the area",
        ]
        # GeoTIFF data should be read block by block (a single full size float64 copy would take 8MB).
        assert peak < 4_000_000
        # Files should be closed after comparison
        assert len(FILE_CACHE) <= open_files

    def test_blockwise_comparison_netcdf(self, tmp_path, monkeypatch):
        for name, value in [("expected", 0), ("actual", 1)]:
            data = numpy.full((2, 1000, 400), value, dtype="uint8")
            if name == "actual":
                data[1, :200, :] = 0
            xarray.Dataset(
                {"b1": (("t", "y", "x"), data), "b2": (("t", "y", "x"), numpy.zeros_like(data))},
                coords={"t": [0, 1], "y": numpy.arange(0, -10000, -10.0), "x": numpy.arange(0, 4000, 10.0)},
            ).to_netcdf(tmp_path / f"{name}.nc")

        # Warm up (first use of xarray backends involves imports and other memory allocations)
        xarray.open_dataset(tmp_path / "expected.nc").close()
        monkeypatch.setattr(openeo.testing.results, "_COMPARE_BLOCK_SIZE", 40_000)
        open_files = len(FILE_CACHE)
        tracemalloc.start()
        try:
            issues = _compare_xarray_datasets(actual=tmp_path / "actual.nc", expected=tmp_path / "expected.nc")
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        assert issues == [
            "Issues for variable 'b1':",
            dirty_equals.IsStr(regex=r"Left and right DataArray objects are not close.*", regex_flags=re.DOTALL),
            "b1: t 0: value difference exceeds tolerance (rtol 1e-06, atol 1e-06), min:1.0, max: 1.0, mean: 1.0, var: 0.0",
            "b1: t 0: differing pixels: 400000/400000 (100.0%), bbox ((0.0, -9990.0), (3990.0, 0.0)) - 100.0% of the area",
            "b1: t 1: value difference exceeds tolerance (rtol 1e-06, atol 1e-06), min:1.0, max: 1.0, mean: 1.0, var: 0.0",
            "b1: t 1: differing pixels: 320000/400000 (80.0%), bbox ((0.0, -9990.0), (3990.0, -2000.0)) - 80.0% of the area",
        ]
        # NetCDF data should be read block by block (a single full size float64 copy of a variable would take 6.4MB).
        assert peak < 4_000_000
        # Files should be closed after comparison
        assert len(FILE_CACHE) <= open_files

    @pytest.mark.parametrize(
        ["dims", "max_size", "expected"],
        [
            (("t", "y", "x"), 1000, [({}, (3, 10, 8))]),
            (("t", "y", "x"), 160, [({"t": 0}, (2, 10, 8)), ({"t": 2}, (1, 10, 8))]),
            (
                ("t", "y", "x"),
                40,
                [({"t": t, "y": y}, (1, 5, 8)) for t in range(3) for y in [0, 5]],
            ),
            (
                ("y", "t", "x"),
                50,
                [({"t": t, "y": y}, (n, 1, 8)) for t in range(3) for (y, n) in [(0, 6), (6, 4)]],
            ),
            (("a", "b", "c"), 40, [({"a": a, "c": c}, (1, 10, 4)) for a in range(3) for c in [0, 4]]),
        ],
    )
    def test_iter_blocks(self, dims, max_size, expected):
        sizes = {"t": 3, "a": 3, "y": 10, "b": 10, "x": 8, "c": 8}
        shape = tuple(sizes[d] for d in dims)
        data = xarray.DataArray(numpy.arange(numpy.prod(shape)).reshape(shape), dims=dims)
        blocks = list(_iter_blocks(data, data + 1, max_size=max_size))
        assert [(offsets, a.shape) for offsets, (a, b) in blocks] == expected
        # Blocks cover the whole data exactly once
        assert sorted(v for _, (a, b) in blocks for v in a.values.ravel()) == list(range(data.size))
        assert all((b == a + 1).all() for _, (a, b) in blocks)



@contextlib.contextmanager
def raises_assertion_error_or_not(message: Union[None, str, re.Pattern]):
    """
    Helper to set up a context that expects:
    - an AssertionError that matches a given message
    - or no exception at all if no message is given
    """
    if message:
        if isinstance(message, str):
            message = re.compile(message, flags=re.DOTALL)
        with pytest.raises(AssertionError, match=message):
            yield
    else:
        yield


class TestAssertXarray:
    def test_assert_xarray_dataarray_allclose_minimal(self):
        expected = xarray.DataArray([1, 2, 3])
        actual = xarray.DataArray([1, 2, 3])
        assert_xarray_dataarray_allclose(actual=actual, expected=expected)

    def test_assert_xarray_dataarray_allclose_shape_mismatch(self):
        expected = xarray.DataArray([1, 2, 3])
        actual = xarray.DataArray([1, 2, 3, 4])
        with raises_assertion_error_or_not(
            re.escape("Coordinate shape mismatch for dimension 'dim_0': acs.shape=(4,) != ecs.shape=(3,)")
            + ".*"
            + re.escape("Shape mismatch: (4,) != (3,)")
        ):
            assert_xarray_dataarray_allclose(actual=actual, expected=expected)

    def test_assert_xarray_dataarray_allclose_coords_mismatch(self):
        expected = xarray.DataArray([[1, 2, 3], [4, 5, 6]], coords=[("space", [11, 22]), ("time", [33, 44, 55])])
        actual = xarray.DataArray([[1, 2, 3], [4, 5, 6]], coords=[("space", [11, 666]), ("time", [33, 44, 55])])
        with raises_assertion_error_or_not(
            re.escape(
                r"Coordinate value mismatch for dimension 'space':"
                r" acs=array([ 11, 666]) (acs.shape=(2,))"
                r" != ecs=array([11, 22]) (ecs.shape=(2,))"
                r" (acs-ecs=array([  0, 644]))"
            )
        ):
            assert_xarray_dataarray_allclose(actual=actual, expected=expected)

    @pytest.mark.parametrize(
        ["kwargs", "assertion_error"],
        [
            ({}, r"Left and right DataArray objects are not close.*"),
            ({"rtol": 0.01}, r"Left and right DataArray objects are not close.*"),
            ({"rtol": 0.1}, None),
            ({"atol": 0.2}, r"Left and right DataArray objects are not close.*"),
            ({"atol": 0.3}, None),
            ({"rtol": 0.01, "atol": 0.2}, None),
        ],
    )
    def test_assert_xarray_dataarray_allclose_tolerance(self, kwargs, assertion_error):
        expected = xarray.DataArray([1, 2, 3])
        actual = xarray.DataArray([1, 2, 3.21])
        with raises_assertion_error_or_not(message=assertion_error):
            assert_xarray_dataarray_allclose(actual=actual, expected=expected, **kwargs)

    def test_assert_xarray_dataset_allclose_minimal(self):
        expected = xarray.Dataset({"a": xarray.DataArray([1, 2, 3])})
        actual = xarray.Dataset({"a": xarray.DataArray([1, 2, 3])})
        assert_xarray_dataset_allclose(actual=actual, expected=expected)

    def test_assert_xarray_dataset_allclose_basic(self):
        expected = xarray.Dataset(
            {
                "a": (["time"], [1, 2, 3]),
                "b": (["time"], [4, 5, 6]),
            },
            coords={"time": [11, 22, 33]},
        )
        actual = xarray.Dataset(
            {
                "a": (["time"], [1, 2, 3]),
                "b": (["time"], [4, 5, 6]),
            },
            coords={"time": [11, 22, 33]},
        )
        assert_xarray_dataset_allclose(actual=actual, expected=expected)

    def test_assert_xarray_dataset_allclose_shape_mismatch(self):
        expected = xarray.Dataset(
            {
                "a": (["time"], [1, 2, 3]),
                "b": (["time"], [4, 5, 6]),
            },
            coords={"time": [11, 22, 33]},
        )
        actual = xarray.Dataset(
            {
                "a": (["time", "space"], [[1], [2], [3]]),
                "b": (["time"], [4, 5, 6]),
            },
            coords={"time": [11, 22, 33], "space": [777]},
        )
        with raises_assertion_error_or_not(
            r"Issues for variable 'a'.*Dimension mismatch: \('time', 'space'\) != \('time',\).*Shape mismatch: \(3, 1\) != \(3,\)"
        ):
            assert_xarray_dataset_allclose(actual=actual, expected=expected)

    def test_assert_xarray_dataset_allclose_coords_mismatch(self):
        expected = xarray.Dataset(
            {
                "a": (["time"], [1, 2, 3]),
                "b": (["time"], [4, 5, 6]),
            },
            coords={"time": [11, 22, 33]},
        )
        actual = xarray.Dataset(
            {
                "a": (["time"], [1, 2, 3]),
                "b": (["time"], [4, 5, 6]),
            },
            coords={"time": [11, 22, 666]},
        )
        with raises_assertion_error_or_not(
            r"Issues for variable 'a':.*"
            + re.escape(
                "Coordinate value mismatch for dimension 'time':"
                " acs=array([ 11,  22, 666]) (acs.shape=(3,))"
                " != ecs=array([11, 22, 33]) (ecs.shape=(3,))"
                " (acs-ecs=array([  0,   0, 633]))"
            )
        ):
            assert_xarray_dataset_allclose(actual=actual, expected=expected)

    @pytest.mark.parametrize(
        ["kwargs", "assertion_error"],
        [
            ({}, r"Issues for variable 'b':.*Left and right DataArray objects are not close.*"),
            ({"rtol": 0.01}, r"Issues for variable 'b':.*Left and right DataArray objects are not close.*"),
            ({"rtol": 0.1}, None),
            ({"atol": 0.2}, r"Issues for variable 'b':.*Left and right DataArray objects are not close.*"),
            ({"atol": 0.3}, None),
            ({"rtol": 0.01, "atol": 0.2}, None),
        ],
    )
    def test_assert_xarray_dataset_allclose_tolerance(self, kwargs, assertion_error):
        expected = xarray.Dataset(
            {
                "a": (["time"], [1, 2, 3]),
                "b": (["time"], [4, 5, 6]),
            },
            coords={"time": [11, 22, 33]},
        )
        actual = xarray.Dataset(
            {
                "a": (["time"], [1, 2, 3]),
                "b": (["time"], [4, 5, 6.23]),
            },
            coords={"time": [11, 22, 33]},
        )
        with raises_assertion_error_or_not(message=assertion_error):
            assert_xarray_dataset_allclose(actual=actual, expected=expected, **kwargs)

    def test_assert_xarray_dataset_allclose_empty_coords_handling(self):
        expected = xarray.Dataset(
            {
                "b02": xarray.DataArray([1, 2, 3]),
                "crs": xarray.DataArray(b"", attrs={"spatial_ref": "meh"}),
            }
        )
        actual = xarray.Dataset(
            {
                "b02": xarray.DataArray([1, 2, 3]),
                "crs": xarray.DataArray(b"", attrs={"spatial_ref": "meh"}),
            }
        )
        assert_xarray_dataset_allclose(actual=actual, expected=expected)

    def test_assert_xarray_dataset_allclose_crs_variable(self):
        expected = xarray.Dataset(
            {
                "b02": xarray.DataArray([1, 2, 3]),
                "crs": xarray.DataArray(b"", attrs={"spatial_ref": "meh"}),
            }
        )
        actual = xarray.Dataset(
            {
                "b02": xarray.DataArray([1, 2, 3]),
                "crs": xarray.DataArray(b"", attrs={"spatial_ref": "meh"}),
            }
        )
        assert_xarray_dataset_allclose(actual=actual, expected=expected, pixel_tolerance=0.1)


class TestAssertJobResults:
    @pytest.fixture
    def actual_dir(self, tmp_path) -> Path:
        actual_dir = tmp_path / "actual"
        actual_dir.mkdir()
        return actual_dir

    @pytest.fixture
    def expected_dir(self, tmp_path) -> Path:
        expected_dir = tmp_path / "expected"
        expected_dir.mkdir()
        return expected_dir

    def test_allclose_minimal(self, tmp_path, actual_dir, expected_dir):
        (expected_dir / "readme.md").write_text("Hello world")
        (actual_dir / "readme.md").write_text("Wello Horld")
        assert_job_results_allclose(actual=actual_dir, expected=expected_dir, tmp_path=tmp_path)

    def test_allclose_minimal_success(self, tmp_path, actual_dir, expected_dir):
        ds = xarray.Dataset({"a": (["time"], [1, 2, 3])}, coords={"time": [11, 22, 33]})
        ds.to_netcdf(expected_dir / "data.nc")
        ds.to_netcdf(actual_dir / "data.nc")
        assert_job_results_allclose(actual=actual_dir, expected=expected_dir, tmp_path=tmp_path)

    def test_allclose_xy_success(self, tmp_path, actual_dir, expected_dir):
        expected_ds = xarray.Dataset(
            {
                "b1": xarray.Variable(dims=["t", "x", "y"], data=2 * numpy.ones((3, 4, 5))),
                "b2": xarray.Variable(dims=["t", "x", "y"], data=3 * numpy.ones((3, 4, 5))),
            },
            coords={
                "t": range(0, 3),
                "x": range(4, 8),
                "y": range(5, 10),
            },
        )
        expected_ds.to_netcdf(expected_dir / "data.nc")
        actual_ds = xarray.Dataset(
            {
                "b1": xarray.Variable(dims=["t", "x", "y"], data=1 * numpy.ones((3, 4, 5))),
                "b2": xarray.Variable(dims=["t", "x", "y"], data=3 * numpy.ones((3, 4, 5))),
            },
            coords={
                "t": range(0, 3),
                "x": range(4, 8),
                "y": range(5, 10),
            },
        )
        actual_ds.to_netcdf(actual_dir / "data.nc")
        assert_job_results_allclose(actual=actual_dir, expected=expected_dir, tmp_path=tmp_path, rtol=1)

    def test_allclose_xy_different(self, tmp_path, actual_dir, expected_dir):
        expected_ds = xarray.Dataset(
            {
                "b1": xarray.Variable(dims=["t", "x", "y"], data=2 * numpy.ones((3, 4, 5))),
                "b2": xarray.Variable(dims=["t", "x", "y"], data=3 * numpy.ones((3, 4, 5))),
            },
            coords={
                "t": range(0, 3),
                "x": range(4, 8),
                "y": range(5, 10),
            },
        )
        expected_ds.to_netcdf(expected_dir / "data.nc")
        actual_ds = xarray.Dataset(
            {
                "b1": xarray.Variable(dims=["t", "x", "y"], data=1 * numpy.ones((3, 4, 5))),
                "b2": xarray.Variable(dims=["t", "x", "y"], data=3 * numpy.ones((3, 4, 5))),
            },
            coords={
                "t": range(0, 3),
                "x": range(4, 8),
                "y": range(5, 10),
            },
        )
        actual_ds.to_netcdf(actual_dir / "data.nc")
        with raises_assertion_error_or_not(
            r"Issues for file 'data.nc'.*"
            r"Issues for variable 'b1'.*"
            r"Left and right DataArray objects are not close.*Differing values:.*"
            r"t 0: value difference exceeds tolerance \(rtol 1e-06, atol 1e-06\), min:1.0, max: 1.0, mean: 1.0, var: 0.0.*"
            r"t 0: differing pixels: 20/20 \(100.0%\), bbox \(\(4, 5\), \(7, 9\)\) - 100.0% of the area.*"
            r"t 1: value difference exceeds tolerance \(rtol 1e-06, atol 1e-06\), min:1.0, max: 1.0, mean: 1.0, var: 0.0.*"
            r"t 1: differing pixels: 20/20 \(100.0%\), bbox \(\(4, 5\), \(7, 9\)\) - 100.0% of the area.*"
            r"t 2: value difference exceeds tolerance \(rtol 1e-06, atol 1e-06\), min:1.0, max: 1.0, mean: 1.0, var: 0.0.*"
            r"t 2: differing pixels: 20/20 \(100.0%\), bbox \(\(4, 5\), \(7, 9\)\) - 100.0% of the area"
        ):
            assert_job_results_allclose(actual=actual_dir, expected=expected_dir, tmp_path=tmp_path)

    def test_allclose_bytes_minimal_xy_success(self, tmp_path, actual_dir, expected_dir):
        expected_ds = xarray.Dataset(
            {
                "b1": xarray.Variable(dims=["t", "x", "y"], data=(2 * numpy.ones((3, 4, 5)))),
                "b2": xarray.Variable(dims=["t", "x", "y"], data=(3 * numpy.ones((3, 4, 5)))),
            },
            coords={
                "t": range(0, 3),
                "x": range(4, 8),
                "y": range(5, 10),
            },
        )
        expected_ds.astype(dtype=numpy.dtype("B")).to_netcdf(expected_dir / "data.nc")
        actual_ds = xarray.Dataset(
            {
                "b1": xarray.Variable(dims=["t", "x", "y"], data=(1 * numpy.ones((3, 4, 5)))),
                "b2": xarray.Variable(dims=["t", "x", "y"], data=(3 * numpy.ones((3, 4, 5)))),
            },
            coords={
                "t": range(0, 3),
                "x": range(4, 8),
                "y": range(5, 10),
            },
        )
        actual_ds.astype(dtype=numpy.dtype("B")).to_netcdf(actual_dir / "data.nc")
        assert_job_results_allclose(actual=actual_dir, expected=expected_dir, tmp_path=tmp_path, atol=2)

    def test_allclose_bytes_minimal_xy_different(self, tmp_path, actual_dir, expected_dir):
        expected_ds = xarray.Dataset(
            {
                "b1": xarray.Variable(dims=["t", "x", "y"], data=(2 * numpy.ones((3, 4, 5)))),
                "b2": xarray.Variable(dims=["t", "x", "y"], data=(3 * numpy.ones((3, 4, 5)))),
            },
            coords={
                "t": range(0, 3),
                "x": range(4, 8),
                "y": range(5, 10),
            },
        )
        expected_ds.astype(dtype=numpy.dtype("B")).to_netcdf(expected_dir / "data.nc")
        actual_ds = xarray.Dataset(
            {
                "b1": xarray.Variable(dims=["t", "x", "y"], data=(1 * numpy.ones((3, 4, 5)))),
                "b2": xarray.Variable(dims=["t", "x", "y"], data=(3 * numpy.ones((3, 4, 5)))),
            },
            coords={
                "t": range(0, 3),
                "x": range(4, 8),
                "y": range(5, 10),
            },
        )
        actual_ds.astype(dtype=numpy.dtype("B")).to_netcdf(actual_dir / "data.nc")
        with raises_assertion_error_or_not(
            r"Issues for file 'data.nc'.*"
            r"Issues for variable 'b1'.*"
            r"Left and right DataArray objects are not close.*Differing values:.*"
            r"t 0: value difference exceeds tolerance \(rtol 1e-06, atol 0.2\), min:1.0, max: 1.0, mean: 1.0, var: 0.0.*"
            r"t 0: differing pixels: 20/20 \(100.0%\), bbox \(\(4, 5\), \(7, 9\)\) - 100.0% of the area.*"
            r"t 1: value difference exceeds tolerance \(rtol 1e-06, atol 0.2\), min:1.0, max: 1.0, mean: 1.0, var: 0.0.*"
            r"t 1: differing pixels: 20/20 \(100.0%\), bbox \(\(4, 5\), \(7, 9\)\) - 100.0% of the area.*"
            r"t 2: value difference exceeds tolerance \(rtol 1e-06, atol 0.2\), min:1.0, max: 1.0, mean: 1.0, var: 0.0.*"
            r"t 2: differing pixels: 20/20 \(100.0%\), bbox \(\(4, 5\), \(7, 9\)\) - 100.0% of the area"
        ):
            assert_job_results_allclose(actual=actual_dir, expected=expected_dir, tmp_path=tmp_path, atol=0.2)

    def test_allclose_minimal_xy_different_small_area(self, tmp_path, actual_dir, expected_dir):
        expected_ds = xarray.Dataset(
            {
                "b1": xarray.Variable(dims=["t", "x", "y"], data=2 * numpy.ones((3, 4, 5))),
                "b2": xarray.Variable(dims=["t", "x", "y"], data=3 * numpy.ones((3, 4, 5))),
            },
            coords={
                "t": range(0, 3),
                "x": range(4, 8),
                "y": range(5, 10),
            },
        )
        expected_ds.to_netcdf(expected_dir / "data.nc")
        b2_modified_data = 3 * numpy.ones((3, 4, 5))
        b2_modified_data[2][2][2] *= 15
        b2_modified_data[2][2][3] *= 14
        b2_modified_data[2][3][2] *= 13
        b2_modified_data[2][3][3] *= 12
        actual_ds = xarray.Dataset(
            {
                "b1": xarray.Variable(dims=["t", "x", "y"], data=2 * numpy.ones((3, 4, 5))),
                "b2": xarray.Variable(dims=["t", "x", "y"], data=b2_modified_data),
            },
            coords={
                "t": range(0, 3),
                "x": range(4, 8),
                "y": range(5, 10),
            },
        )
        actual_ds.to_netcdf(actual_dir / "data.nc")
        with raises_assertion_error_or_not(
            r"Issues for file 'data.nc'.*"
            r"Issues for variable 'b2'.*"
            r"Left and right DataArray objects are not close.*Differing values:.*"
            r"t 2: value difference exceeds tolerance \(rtol 1e-06, atol 1e-06\), min:33.0, max: 42.0, mean: 37.5, var: 11.2.*"
            r"t 2: differing pixels: 4/20 \(20.0%\), bbox \(\(6, 7\), \(7, 8\)\) - 8.3% of the area"
        ):
            assert_job_results_allclose(actual=actual_dir, expected=expected_dir, tmp_path=tmp_path)

    def test_allclose_basic_fail(self, tmp_path, actual_dir, expected_dir):
        expected_ds = xarray.Dataset({"a": (["time"], [1, 2, 3])}, coords={"time": [11, 22, 33]})
        expected_ds.to_netcdf(expected_dir / "data.nc")
        actual_ds = xarray.Dataset({"a": (["time"], [1, 2, 3.21])}, coords={"time": [11, 22, 33]})
        actual_ds.to_netcdf(actual_dir / "data.nc")
        with raises_assertion_error_or_not(
            r"Issues for file 'data.nc'.*Issues for variable 'a'.*Left and right DataArray objects are not close.*"
        ):
            assert_job_results_allclose(actual=actual_dir, expected=expected_dir, tmp_path=tmp_path)

    def _create_metadata_json_file(self, path: Path, *, links: Optional[List[dict]] = None):
        metadata = {}
        if links:
            metadata["links"] = links
        path.write_text(json.dumps(metadata))

    def _create_derived_from_item_collection(self, item_ids: List[str], collection_id="C123") -> dict:
        return {
            "type": "FeatureCollection",
            "features": [StacDummyBuilder.item(id=item_id, collection=collection_id) for item_id in item_ids],
        }

    def test_assert_job_results_allclose_matching_derived_from_legacy(self, tmp_path, actual_dir, expected_dir):
        self._create_metadata_json_file(
            path=actual_dir / DEFAULT_JOB_RESULTS_FILENAME,
            links=[
                {"rel": "derived_from", "href": "/path/to/S2B_blabla_1.SAFE"},
                {"rel": "derived_from", "href": "/path/to/S2B_blabla_2.SAFE"},
            ],
        )
        self._create_metadata_json_file(
            path=expected_dir / DEFAULT_JOB_RESULTS_FILENAME,
            links=[
                {"rel": "derived_from", "href": "/path/to/S2B_blabla_1.SAFE"},
                {"rel": "derived_from", "href": "/path/to/S2B_blabla_2.SAFE"},
            ],
        )
        assert_job_results_allclose(actual=actual_dir, expected=expected_dir, tmp_path=tmp_path)

    def test_assert_job_results_allclose_matching_derived_from_doc_url(
        self, tmp_path, actual_dir, expected_dir, requests_mock
    ):
        actual_derived_from_href = "http://actual.test/item-collection.json"
        requests_mock.get(
            actual_derived_from_href,
            json=self._create_derived_from_item_collection(["S2B_blabla_1", "S2B_blabla_2"]),
        )
        self._create_metadata_json_file(
            path=actual_dir / DEFAULT_JOB_RESULTS_FILENAME,
            links=[
                {"rel": "derived_from", "href": actual_derived_from_href},
                {"rel": "about", "href": "https://actual.test/about"},
            ],
        )
        expected_derived_from_href = "http://expected.test/item-collection.json"
        requests_mock.get(
            expected_derived_from_href,
            json=self._create_derived_from_item_collection(["S2B_blabla_1", "S2B_blabla_2"]),
        )
        self._create_metadata_json_file(
            path=expected_dir / DEFAULT_JOB_RESULTS_FILENAME,
            links=[
                {"rel": "derived_from", "href": expected_derived_from_href},
                {"rel": "about", "href": "https://expected.test/about"},
            ],
        )

        assert_job_results_allclose(actual=actual_dir, expected=expected_dir, tmp_path=tmp_path)

    def test_assert_job_results_allclose_mismatching_derived_from_legacy(self, tmp_path, actual_dir, expected_dir):
        self._create_metadata_json_file(
            path=actual_dir / DEFAULT_JOB_RESULTS_FILENAME,
            links=[
                {"rel": "derived_from", "href": "/path/to/S2B_blabla_2.SAFE"},
                {"rel": "derived_from", "href": "/path/to/S2B_blabla_666.SAFE"},
            ],
        )
        self._create_metadata_json_file(
            path=expected_dir / DEFAULT_JOB_RESULTS_FILENAME,
            links=[
                {"rel": "derived_from", "href": "/path/to/S2B_blabla_1.SAFE"},
                {"rel": "derived_from", "href": "/path/to/S2B_blabla_2.SAFE"},
                {"rel": "derived_from", "href": "/path/to/S2B_blabla_3.SAFE"},
            ],
        )
        with raises_assertion_error_or_not(
            message="Differing 'derived_from' links.*1 common, 1 only in actual, 2 only in expected.*only in actual.*bla_666.*only in expected.*bla_3"
        ):
            assert_job_results_allclose(actual=actual_dir, expected=expected_dir, tmp_path=tmp_path)

    def test_assert_job_results_allclose_mismatching_derived_from_doc_url(
        self, tmp_path, actual_dir, expected_dir, requests_mock
    ):
        actual_derived_from_doc = self._create_derived_from_item_collection(["S2B_blabla_1", "S2B_blabla_666"])
        actual_derived_from_href = "http://actual.test/item-collection.json"
        requests_mock.get(actual_derived_from_href, json=actual_derived_from_doc)
        self._create_metadata_json_file(
            path=actual_dir / DEFAULT_JOB_RESULTS_FILENAME,
            links=[{"rel": "derived_from", "href": actual_derived_from_href}],
        )

        expected_derived_from_doc = self._create_derived_from_item_collection(
            ["S2B_blabla_1", "S2B_blabla_2", "S2B_blabla_3"]
        )
        expected_derived_from_href = "http://expected.test/item-collection.json"
        requests_mock.get(expected_derived_from_href, json=expected_derived_from_doc)
        self._create_metadata_json_file(
            path=expected_dir / DEFAULT_JOB_RESULTS_FILENAME,
            links=[{"rel": "derived_from", "href": expected_derived_from_href}],
        )

        with raises_assertion_error_or_not(
            message="Differing 'derived_from' links.*1 common, 1 only in actual, 2 only in expected.*only in actual.*bla_666.*only in expected.*bla_3"
        ):
            assert_job_results_allclose(actual=actual_dir, expected=expected_dir, tmp_path=tmp_path)

    def test_assert_job_results_allclose_mismatching_derived_from_doc_local(self, tmp_path, actual_dir, expected_dir):
        local_derived_from_href = "item-collection.json"

        actual_derived_from_doc = self._create_derived_from_item_collection(["S2B_blabla_1", "S2B_blabla_666"])
        with (actual_dir / local_derived_from_href).open("w") as f:
            json.dump(actual_derived_from_doc, fp=f)
        self._create_metadata_json_file(
            path=actual_dir / DEFAULT_JOB_RESULTS_FILENAME,
            links=[{"rel": "derived_from", "href": local_derived_from_href}],
        )

        expected_derived_from_doc = self._create_derived_from_item_collection(
            ["S2B_blabla_1", "S2B_blabla_2", "S2B_blabla_3"]
        )
        with (expected_dir / local_derived_from_href).open("w") as f:
            json.dump(expected_derived_from_doc, fp=f)
        self._create_metadata_json_file(
            path=expected_dir / DEFAULT_JOB_RESULTS_FILENAME,
            links=[{"rel": "derived_from", "href": local_derived_from_href}],
        )

        with raises_assertion_error_or_not(
            message="Differing 'derived_from' links.*1 common, 1 only in actual, 2 only in expected.*only in actual.*bla_666.*only in expected.*bla_3"
        ):
            assert_job_results_allclose(actual=actual_dir, expected=expected_dir, tmp_path=tmp_path)

    def test_assert_job_results_allclose_derived_from_normalization(self, tmp_path, actual_dir, expected_dir):
        self._create_metadata_json_file(
            path=actual_dir / DEFAULT_JOB_RESULTS_FILENAME,
            links=[
                {"rel": "derived_from", "href": "S2B_MSIL2A_20200704T104619_N0500_R051_T31UFS_20230530T162956"},
                {"rel": "derived_from", "href": "S2B_MSIL2A_20200711T103629_N0500_R008_T31UFS_20230612T013509"},
            ],
        )
        self._create_metadata_json_file(
            path=expected_dir / DEFAULT_JOB_RESULTS_FILENAME,
            links=[
                {
                    "rel": "derived_from",
                    "href": "/eodata/Sentinel-2/MSI/L2A_N0500/2020/07/04/S2B_MSIL2A_20200704T104619_N0500_R051_T31UFS_20230530T162956.SAFE",
                },
                {
                    "rel": "derived_from",
                    "href": "/eodata/Sentinel-2/MSI/L2A_N0500/2020/07/11/S2B_MSIL2A_20200711T103629_N0500_R008_T31UFS_20230612T013509.SAFE",
                },
            ],
        )
        assert_job_results_allclose(actual=actual_dir, expected=expected_dir, tmp_path=tmp_path)

    def test_allclose_must_be_folder(self, tmp_path, actual_dir, expected_dir):
        expected = expected_dir / "readme.md"
        expected.write_text("Hello world")
        actual = actual_dir / "readme.md"
        actual.write_text("Wello Horld")
        with pytest.raises(ValueError, match="Expected a directory"):
            assert_job_results_allclose(actual=actual, expected=expected, tmp_path=tmp_path)


class TestDerivedFrom:
    def test_from_links_legacy(self):
        links = [
            {"rel": "derived_from", "href": "NDVI300_20250921_V3"},
            {"rel": "derived_from", "href": "NDVI300_20250927_V3"},
        ]
        derived_from = set(_DerivedFrom().from_links(links))
        assert derived_from == {
            _ProductRef(item_id="NDVI300_20250921_V3"),
            _ProductRef(item_id="NDVI300_20250927_V3"),
        }

    def test_from_links_legacy_unresolvable_url(self, requests_mock, caplog):
        """
        Legacy derived_from link: href is an URL, but not expected to be resolvable
        (e.g. it is internal or requires auth)
        """
        href = "https://internal.test/item"
        requests_mock.get(href, status_code=401)
        links = [
            {"rel": "derived_from", "href": href},
        ]
        derived_from = set(_DerivedFrom().from_links(links))
        assert derived_from == {
            _ProductRef(item_id="https://internal.test/item"),
        }
        assert caplog.messages == [
            dirty_equals.IsStr(regex=".*Failed to.*parse.*HTTPError.*401 Client Error.*"),
        ]

    def test_from_links_legacy_no_json_doc(self, requests_mock, caplog):
        """
        Legacy derived_from link: href is an URL, but not a JSON document
        """
        href = "https://internal.test/item"
        requests_mock.get(href, text="look ma no JSON!")
        links = [
            {"rel": "derived_from", "href": href},
        ]
        derived_from = set(_DerivedFrom().from_links(links))
        assert derived_from == {
            _ProductRef(item_id="https://internal.test/item"),
        }
        assert caplog.messages == [
            dirty_equals.IsStr(regex=".*Failed to.*parse.*JSONDecodeError.*"),
        ]

    @pytest.fixture()
    def item_collection_doc(self):
        return {
            "type": "FeatureCollection",
            "features": [
                StacDummyBuilder.item(id="NDVI300_20250921_V3", collection="NDVI300"),
                StacDummyBuilder.item(id="NDVI300_20250927_V3", collection="NDVI300"),
            ],
        }

    def test_from_links_stac_item_collection(self, requests_mock, item_collection_doc):
        href = "http://stac.test/item-collection.json"
        requests_mock.get(href, json=item_collection_doc)
        links = [{"rel": "derived_from", "href": href, "type": "application/geo+json"}]
        derived_from = set(_DerivedFrom().from_links(links))
        assert derived_from == {
            _ProductRef(item_id="NDVI300_20250921_V3", collection_id="NDVI300"),
            _ProductRef(item_id="NDVI300_20250927_V3", collection_id="NDVI300"),
        }

    @pytest.mark.parametrize(
        ["local_href"],
        [
            ("item-collection.json",),
            ("item-collection.geojson",),
            ("aux/item-collection.json",),
            ("./items.col",),
            # ("items.col",),  # TODO: support this too once support for legacy derived_from can be dropped
        ],
    )
    def test_from_links_local_files(self, tmp_path, item_collection_doc, local_href):
        item_collection_path = tmp_path / local_href
        item_collection_path.parent.mkdir(parents=True, exist_ok=True)
        with item_collection_path.open("w") as f:
            json.dump(item_collection_doc, fp=f)

        job_metadata_doc = {"links": [{"rel": "derived_from", "href": local_href}]}
        job_metadata_path = tmp_path / "job-result-metadata.json"
        with job_metadata_path.open("w") as f:
            json.dump(job_metadata_doc, fp=f)

        links = job_metadata_doc["links"]
        derived_from = set(_DerivedFrom().from_links(links, base=job_metadata_path))
        assert derived_from == {
            _ProductRef(item_id="NDVI300_20250921_V3", collection_id="NDVI300"),
            _ProductRef(item_id="NDVI300_20250927_V3", collection_id="NDVI300"),
        }

    @pytest.mark.parametrize(
        ["item_collection_href", "mock_url"],
        [
            ("item-collection.json", "http://stac.test/item-collection.json"),
            ("item-collection.geojson", "http://stac.test/item-collection.geojson"),
            ("aux/item-collection.json", "http://stac.test/aux/item-collection.json"),
            ("./items.col", "http://stac.test/items.col"),
        ],
    )
    def test_from_links_relative_url(self, requests_mock, item_collection_doc, item_collection_href, mock_url):
        metadata_url = "http://stac.test/job-result-metadata.json"
        requests_mock.get(mock_url, json=item_collection_doc)
        links = [{"rel": "derived_from", "href": item_collection_href}]
        derived_from = set(_DerivedFrom().from_links(links, base=metadata_url))
        assert derived_from == {
            _ProductRef(item_id="NDVI300_20250921_V3", collection_id="NDVI300"),
            _ProductRef(item_id="NDVI300_20250927_V3", collection_id="NDVI300"),
        }
