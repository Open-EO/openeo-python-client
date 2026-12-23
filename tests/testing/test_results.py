import contextlib
import json
import re
from pathlib import Path
from typing import List, Optional, Union

import dirty_equals
import numpy
import pytest
import xarray

from openeo.rest.job import DEFAULT_JOB_RESULTS_FILENAME
from openeo.testing.results import (
    _compare_xarray_dataarray,
    _DerivedFrom,
    _ProductRef,
    assert_job_results_allclose,
    assert_json_allclose,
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


def _write_geojson_features(path, values):
    features = []
    for index, value in enumerate(values):
        x = index * 2
        features.append(
            {
                "type": "Feature",
                "properties": {"value": value},
                "geometry": {
                    "type": "Polygon",
                    "coordinates": [[[x, 0], [x + 1, 0], [x + 1, 1], [x, 1], [x, 0]]],
                },
            }
        )
    path.write_text(json.dumps({"type": "FeatureCollection", "features": features}))


@pytest.mark.parametrize(
    ["actual", "expected", "geometry_tolerance", "matches"],
    [
        ([1, 2, 3], [1, 2, 3, 4], 25, True),
        ([1, 2, 3, 4, 5], [1, 2, 3, 4], 25, True),
        ([1, 2, 3], [1, 2, 3, 4], 24.9, False),
        ([1, 2, 3, 4, 5], [1, 2, 3, 4], 24.9, False),
        ([1, 2, 3], [1, 2, 3, 4], 0, False),
        ([], [], 0, True),
        ([], [1], 100, False),
        ([1], [], 100, False),
    ],
)
def test_json_polygon_feature_count_tolerance(tmp_path, actual, expected, geometry_tolerance, matches):
    actual_path, expected_path = tmp_path / "actual.geojson", tmp_path / "expected.geojson"
    _write_geojson_features(actual_path, actual)
    _write_geojson_features(expected_path, expected)

    if matches:
        assert_json_allclose(actual_path, expected_path, geometry_tolerance=geometry_tolerance)
    else:
        with pytest.raises(AssertionError, match="unmatched feature|features differ"):
            assert_json_allclose(actual_path, expected_path, geometry_tolerance=geometry_tolerance)


@pytest.mark.parametrize(
    ["actual", "expected"],
    [
        ([1, 99], [1, 2, 3, 4]),
        ([1, 99, 3, 4, 5, 6], [1, 2, 3, 4]),
        ([1.0, 99.0], [1.0, 2.0, 3.0, 4.0]),
    ],
)
def test_json_polygon_feature_tolerance_still_compares_matched_properties(tmp_path, actual, expected):
    actual_path, expected_path = tmp_path / "actual.geojson", tmp_path / "expected.geojson"
    _write_geojson_features(actual_path, actual)
    _write_geojson_features(expected_path, expected)

    with pytest.raises(AssertionError, match="numeric values differ"):
        assert_json_allclose(actual_path, expected_path, geometry_tolerance=50)


def test_json_geometry_comparison_respects_tolerance():
    actual = {"type": "Point", "coordinates": [0, 0]}
    expected = {"type": "Point", "coordinates": [1, 0]}

    with pytest.raises(AssertionError, match="geometries differ"):
        assert_json_allclose(actual, expected, tolerance_m=0)


def test_job_results_geojson_polygon_feature_count_tolerance(tmp_path):
    actual_dir, expected_dir = tmp_path / "actual", tmp_path / "expected"
    actual_dir.mkdir()
    expected_dir.mkdir()
    _write_geojson_features(actual_dir / "data.geojson", [1, 2, 3])
    _write_geojson_features(expected_dir / "data.geojson", [1, 2, 3, 4])

    with pytest.raises(AssertionError, match="unmatched feature"):
        assert_job_results_allclose(actual_dir, expected_dir)
    assert_job_results_allclose(actual_dir, expected_dir, geometry_tolerance=25)


@pytest.mark.parametrize(
    ["actual", "expected"],
    [
        ({"value": "1.005"}, {"value": 1.0}),
        ({"value": 1.0}, {"value": "1.005"}),
        ({"value": "1.005"}, {"value": "1.0"}),
        ({"values": ["1.0", "2.0"]}, {"values": [1.0, 2.0]}),
    ],
)
def test_assert_json_allclose_compares_numeric_strings(actual, expected):
    assert_json_allclose(actual, expected, rtol=0.01, atol=0.0)


def test_assert_json_allclose_reports_numeric_string_outside_tolerance():
    with pytest.raises(AssertionError, match="numeric values differ"):
        assert_json_allclose({"value": "1.02"}, {"value": 1.0}, rtol=0.01, atol=0.0)


def test_assert_json_allclose_keeps_non_numeric_strings_exact():
    with pytest.raises(AssertionError, match="values differ"):
        assert_json_allclose({"label": "north"}, {"label": "south"})
