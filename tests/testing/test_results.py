import contextlib
import json
import re
import sys
from pathlib import Path
from typing import List, Optional, Union

import dirty_equals
import numpy
import pandas
import pyarrow
import pyarrow.parquet
import pyproj
import pytest
import shapely.geometry
import xarray

from openeo.rest.job import DEFAULT_JOB_RESULTS_FILENAME
from openeo.testing.results import (
    _compare_pyarrow_table,
    _compare_xarray_dataarray,
    _DerivedFrom,
    _ProductRef,
    assert_job_results_allclose,
    assert_pyarrow_table_allclose,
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


def make_geoparquet_table(
    names: List[str], geometries: list, epsg: int = 4326, crs: Optional[dict] = None
) -> pyarrow.Table:
    """Build a GeoParquet style table: WKB encoded geometry column, described in the "geo" schema metadata."""
    wkb = [g.wkb if g is not None else None for g in geometries]
    table = pyarrow.table({"name": names, "geometry": wkb})
    crs = crs or pyproj.CRS.from_epsg(epsg).to_json_dict()
    geo = {
        "version": "1.0.0",
        "primary_column": "geometry",
        "columns": {"geometry": {"encoding": "WKB", "geometry_types": [], "crs": crs}},
    }
    return table.replace_schema_metadata({"geo": json.dumps(geo)})


def expected_value_issue(column: str, actual, expected, tol: str = "rtol 1e-06, atol 1e-06") -> str:
    try:
        diff = abs(actual - expected)
    except TypeError:
        diff = float("nan")
    stats = "" if diff != diff else f"; max abs diff: {diff:.6g}, mean abs diff: {diff:.6g}"
    return (
        f"Column {column!r}: value difference exceeds tolerance ({tol}):"
        f" 1 differing row(s){stats}; first difference: actual={actual!r}, expected={expected!r}"
    )


def expected_geometry_issue(
    tolerance_m: float = 0.001,
    row_index: int = 1,
    distance: str = "0.001",
    differing_rows: int = 1,
    differing_percentage: float = 50.0,
    actual_type: Optional[str] = "Point",
    expected_type: Optional[str] = "Point",
) -> str:
    tolerance_crs = tolerance_m / 111_320
    return (
        f"Column 'geometry': geometry difference exceeds tolerance "
        f"(tolerance {tolerance_m} m = {tolerance_crs:.6g} CRS units): "
        f"{differing_rows} differing row(s) ({differing_percentage:.4g}% > 0.0%); "
        f"first difference: row index {row_index}, Hausdorff distance={distance}, "
        f"actual type={actual_type!r}, expected type={expected_type!r}"
    )


def make_name_v_table(values, dtype=pyarrow.float64()):
    return pyarrow.table({"name": ["a", "b"], "v": pyarrow.array(values, dtype)})




class TestComparePyarrow:
    @pytest.mark.parametrize(
        ["actual_values", "expected_values", "dtype", "kwargs", "first_diff"],
        [
            pytest.param([1.0, 1.0], [1.0, 1.0], None, {}, None, id="equal"),
            pytest.param([1.0, 2.0], [1.0, None], None, {}, (2.0, None), id="float-vs-null"),
            pytest.param([1.0, float("nan")], [1.0, None], None, {}, None, id="nan-vs-null-equal"),
            pytest.param([1.0, None], [1.0, None], None, {}, None, id="null-equal"),
            pytest.param([1.0, float("nan")], [1.0, float("nan")], None, {}, None, id="nan-equal"),
            pytest.param([1.0, float("nan")], [1.0, 2.0], None, {}, (float("nan"), 2.0), id="nan-actual-only"),
            pytest.param([1.0, 2.0], [1.0, float("nan")], None, {}, (2.0, float("nan")), id="nan-expected-only"),
            pytest.param([1.0 + 1e-9, 2.0], [1.0, 2.0], None, {}, None, id="default-tolerance-inside"),
            pytest.param([1.0, 2.001], [1.0, 2.0], None, {}, (2.001, 2.0), id="default-tolerance-outside"),
            pytest.param([1.0, 100.9], [1.0, 100.0], None, {"rtol": 0.01, "atol": 0}, None, id="rtol-inside"),
            pytest.param([1.0, 101.1], [1.0, 100.0], None, {"rtol": 0.01, "atol": 0}, (101.1, 100.0), id="rtol-outside"),
            pytest.param([1.0, 100.9], [1.0, 100.0], None, {"rtol": 0, "atol": 1}, None, id="atol-inside"),
            pytest.param([1.0, 101.1], [1.0, 100.0], None, {"rtol": 0, "atol": 1}, (101.1, 100.0), id="atol-outside"),
            pytest.param([1, 2], [1, 2], pyarrow.int64(), {}, None, id="int-equal"),
        ],
    )
    def test_values(self, actual_values, expected_values, dtype, kwargs, first_diff):
        # Expected issues are described by the (actual, expected) values of row "b"; `None` means "no issues"
        dtype = dtype or pyarrow.float64()
        actual = make_name_v_table(actual_values, dtype)
        expected = make_name_v_table(expected_values, dtype)
        issues = _compare_pyarrow_table(actual=actual, expected=expected, **kwargs)
        if first_diff is None:
            assert issues == []
        else:
            tol = f"rtol {kwargs.get('rtol', 1e-06)}, atol {kwargs.get('atol', 1e-06)}"
            assert issues == [expected_value_issue("v", *first_diff, tol=tol)]

    def test_int_vs_float(self):
        # Integer and float columns are compared by value, but a value difference is still reported
        expected = make_name_v_table([1, 2], pyarrow.int64())
        assert _compare_pyarrow_table(actual=make_name_v_table([1.0, 2.0]), expected=expected) == []
        issues = _compare_pyarrow_table(actual=make_name_v_table([1.0, 3.0]), expected=expected)
        assert issues == [expected_value_issue("v", 3.0, 2)]

    @pytest.mark.parametrize(
        ["actual_v", "expected_v", "issue"],
        [
            (["1"], [1], "Column 'v': dtype mismatch: string != int64"),
            ([1], ["1"], "Column 'v': dtype mismatch: int64 != string"),
        ],
    )
    def test_int_vs_string_dtype(self, actual_v, expected_v, issue):
        # A column with string dtype is reported as dtype mismatch, in either direction
        expected = pyarrow.table({"name": ["a"], "v": expected_v})
        actual = pyarrow.table({"name": ["a"], "v": actual_v})
        assert _compare_pyarrow_table(actual=actual, expected=expected) == [issue]

    def test_multi_column_reports_only_differing(self):
        # Only the column that differs is reported, not the matching columns
        expected = pyarrow.table({"name": ["a", "b"], "x": [1.0, 2.0], "y": [3.0, 4.0]})
        actual = pyarrow.table({"name": ["a", "b"], "x": [1.0, 2.0], "y": [3.0, 9.0]})
        assert _compare_pyarrow_table(actual=actual, expected=expected) == [
            expected_value_issue("y", 9.0, 4.0)
        ]

    def test_row_order_does_not_matter(self):
        # Rows are aligned before comparing, so row order does not matter
        expected = pyarrow.table({"feature_index": [0, 1], "name": ["a", "b"], "v": [1.0, 2.0]})
        actual = pyarrow.table({"feature_index": [1, 0], "name": ["b", "a"], "v": [2.0, 1.0]})
        assert _compare_pyarrow_table(actual=actual, expected=expected) == []

    def test_align_within_tolerance(self):
        expected = pyarrow.table({"feature_index": [0, 1], "name": ["a", "b"], "v": [1.0, 2.0]})
        actual = pyarrow.table({"feature_index": [1, 0], "name": ["b", "a"], "v": [2.0 + 5e-7, 1.0 - 5e-7]})
        assert _compare_pyarrow_table(actual=actual, expected=expected) == []

    def test_align_without_feature_index_uses_row_position(self):
        expected = pyarrow.table({"x": [1.0, 2.0, 3.0], "y": [10.0, 20.0, 30.0]})
        actual = pyarrow.table({"x": [1.0 + 1e-9, 2.0, 3.0], "y": [10.0, 20.0, 30.0]})
        assert _compare_pyarrow_table(actual=actual, expected=expected) == []
        reordered = actual.take([2, 0, 1])
        assert _compare_pyarrow_table(actual=reordered, expected=expected) != []

    def test_align_timeseries_feature_index_and_date(self):
        # feature_index repeats per date: other identifier columns (like date) are used to align the rows
        expected = pyarrow.table(
            {
                "feature_index": [0, 0, 1, 1],
                "date": ["2021-01-01", "2021-02-01", "2021-01-01", "2021-02-01"],
                "v": [1.0, 2.0, 3.0, 4.0],
            }
        )
        actual = expected.take([3, 0, 2, 1])
        assert _compare_pyarrow_table(actual=actual, expected=expected) == []

    def test_align_timeseries_ignores_other_identifier_columns(self):
        # (feature_index, date) identifies timeseries rows: a differing integer column must not misalign them
        expected = pyarrow.table(
            {
                "feature_index": [0, 0, 1, 1],
                "date": ["2021-01-01", "2021-02-01", "2021-01-01", "2021-02-01"],
                "count": [1, 2, 3, 4],
                "v": [1.0, 2.0, 3.0, 4.0],
            }
        )
        actual = expected.set_column(2, "count", pyarrow.array([40, 30, 20, 10])).take([3, 0, 2, 1])
        issues = _compare_pyarrow_table(actual=actual, expected=expected)
        assert len(issues) == 1
        assert issues[0].startswith("Column 'count': value difference: 4 differing row(s)")

    def test_align_changed_date_is_single_difference(self):
        # A changed identifier must not misalign the other rows
        expected = pyarrow.table(
            {
                "feature_index": [0, 0, 0, 1, 1, 1],
                "date": ["2021-01-01", "2021-02-01", "2021-03-01"] * 2,
                "v": [1.0, 2.0, 3.0, 4.0, 5.0, 6.0],
            }
        )
        actual = expected.set_column(1, "date", pyarrow.array(["2021-01-01", "2021-02-01", "2020-12-01"] * 2))
        issues = _compare_pyarrow_table(actual=actual, expected=expected)
        assert len(issues) == 1
        assert issues[0].startswith("Column 'date': value difference: 2 differing row(s)")

    def test_align_feature_index_with_different_dtypes(self):
        expected = pyarrow.table({"feature_index": pyarrow.array([0, 1], pyarrow.int32()), "v": [1.0, 2.0]})
        actual = pyarrow.table({"feature_index": pyarrow.array([1, 0], pyarrow.int64()), "v": [2.0, 1.0]})
        assert _compare_pyarrow_table(actual=actual, expected=expected) == []

    def test_align_duplicate_keys_same_order(self):
        # Rows that are not uniquely identified are paired by position when the key order already matches
        names = [0, 0, 0]
        expected = pyarrow.table({"feature_index": names, "v": [1.0, 2.0, 4.0]})
        actual = pyarrow.table({"feature_index": names, "v": [1.0, 3.0, 5.0]})
        issues = _compare_pyarrow_table(actual=actual, expected=expected)
        assert len(issues) == 1
        assert issues[0].startswith("Column 'v': value difference exceeds tolerance")
        assert "2 differing row(s)" in issues[0]

    def test_align_duplicate_keys_different_order(self):
        # Rows that are not uniquely identified can not be aligned when the order differs
        expected = pyarrow.table({"feature_index": [0, 0, 1], "v": [1.0, 2.0, 3.0]})
        actual = pyarrow.table({"feature_index": [1, 0, 0], "v": [3.0, 1.0, 2.0]})
        issues = _compare_pyarrow_table(actual=actual, expected=expected)
        assert len(issues) == 1
        assert issues[0].startswith("Cannot align rows")

    def test_empty_rows_warning(self, caplog):
        # Rows that are null in all columns are logged (as warning), but are not an issue by themselves
        table = pyarrow.table({"name": ["a", None, None], "v": [1.0, None, None]})
        assert _compare_pyarrow_table(actual=table, expected=table) == []
        assert "Actual dataframe contains 2 empty rows" in caplog.text

    def test_align_dictionary_encoded_column(self):
        # Dictionary encoded columns (e.g. pandas categoricals) can be used to align rows
        expected = pyarrow.table({"feature_index": pyarrow.array([0, 1]).dictionary_encode(), "v": [1.0, 2.0]})
        actual = pyarrow.table({"feature_index": pyarrow.array([1, 0]).dictionary_encode(), "v": [2.0, 1.0]})
        assert _compare_pyarrow_table(actual=actual, expected=expected) == []

    @pytest.mark.parametrize(
        ["actual_geoms", "tolerance_m", "expected_issue"],
        [
            pytest.param([shapely.geometry.Point(1, 1)] * 2, 1e-6, None, id="equal"),
            pytest.param(
                [shapely.geometry.Point(1, 1), shapely.geometry.Point(1.001, 1)],
                111.32,
                None,
                id="tolerance-inside",
            ),
            pytest.param(
                [shapely.geometry.Point(1, 1), shapely.geometry.Point(1.001, 1)],
                11.132,
                expected_geometry_issue(tolerance_m=11.132),
                id="tolerance-outside",
            ),
            pytest.param(
                [shapely.geometry.Point(1, 1), None],
                1e-6,
                expected_geometry_issue(tolerance_m=1e-6, distance="nan", actual_type=None),
                id="actual-null",
            ),
            pytest.param(
                [shapely.geometry.Point(1, 1), shapely.geometry.Point()],
                1e-6,
                expected_geometry_issue(tolerance_m=1e-6, distance="nan"),
                id="empty-vs-non-empty",
            ),
        ],
    )
    def test_geometry(self, actual_geoms, tolerance_m, expected_issue):
        # Geometries are compared by coordinates within a metre-based tolerance
        expected = make_geoparquet_table(["a", "b"], [shapely.geometry.Point(1, 1)] * 2)
        actual = make_geoparquet_table(["a", "b"], actual_geoms)
        assert _compare_pyarrow_table(actual=actual, expected=expected, tolerance_m=tolerance_m) == (
            [expected_issue] if expected_issue else []
        )

    def test_geometry_tolerance(self):
        expected = make_geoparquet_table(["a", "b"], [shapely.geometry.Point(1, 1)] * 2)
        actual = make_geoparquet_table(
            ["a", "b"], [shapely.geometry.Point(1, 1), shapely.geometry.Point(1.001, 1)]
        )
        assert_pyarrow_table_allclose(
            actual=actual, expected=expected, tolerance_m=11.132, geometry_tolerance=50
        )
        with pytest.raises(AssertionError, match="50% > 49%"):
            assert_pyarrow_table_allclose(
                actual=actual, expected=expected, tolerance_m=11.132, geometry_tolerance=49
            )

    def test_tolerance_m_is_independent_from_value_atol(self):
        expected = make_geoparquet_table(["a"], [shapely.geometry.Point(1, 1)])
        actual = make_geoparquet_table(["a"], [shapely.geometry.Point(2, 1)])
        assert _compare_pyarrow_table(actual=actual, expected=expected, atol=1) == [
            expected_geometry_issue(row_index=0, distance="1", differing_percentage=100.0)
        ]
        with pytest.raises(AssertionError, match="geometry difference exceeds tolerance"):
            assert_pyarrow_table_allclose(actual=actual, expected=expected, atol=1)
        assert_pyarrow_table_allclose(actual=actual, expected=expected, tolerance_m=111_320)

    @pytest.mark.parametrize("distance_m, close", [(0.0005, True), (0.002, False)])
    def test_default_geometry_tolerance(self, distance_m, close):
        expected = make_geoparquet_table(["a"], [shapely.geometry.Point(0, 0)])
        actual = make_geoparquet_table(["a"], [shapely.geometry.Point(distance_m / 111_320, 0)])
        issues = _compare_pyarrow_table(actual=actual, expected=expected)
        assert bool(issues) is not close

    def test_identical_empty_geometries_with_different_wkb_encoding(self):
        empty = shapely.geometry.Point()
        expected = make_geoparquet_table(["a"], [empty])
        actual = make_geoparquet_table(["a"], [empty])
        actual = actual.set_column(
            actual.schema.get_field_index("geometry"),
            "geometry",
            pyarrow.array([shapely.to_wkb(empty, byte_order=0)]),
        )
        assert not actual.column("geometry").equals(expected.column("geometry"))
        assert _compare_pyarrow_table(actual=actual, expected=expected) == []

    def test_different_geometry_types_are_not_equal_at_zero_distance(self):
        expected = make_geoparquet_table(["a"], [shapely.geometry.Point(1, 1)])
        actual = make_geoparquet_table(["a"], [shapely.geometry.MultiPoint([(1, 1)])])
        assert _compare_pyarrow_table(actual=actual, expected=expected) == [
            expected_geometry_issue(row_index=0, distance="0", differing_percentage=100.0, actual_type="MultiPoint")
        ]

    def test_multiple_geometry_differences_report_count_and_first_row(self):
        expected = make_geoparquet_table(
            ["a", "b", "c"], [shapely.geometry.Point(0, 0)] * 3
        )
        actual = make_geoparquet_table(
            ["a", "b", "c"],
            [shapely.geometry.Point(0, 0), shapely.geometry.Point(1, 0), shapely.geometry.Point(2, 0)],
        )
        assert _compare_pyarrow_table(actual=actual, expected=expected) == [
            expected_geometry_issue(row_index=1, distance="1", differing_rows=2, differing_percentage=200 / 3)
        ]

    @pytest.mark.parametrize(
        ["actual_geoms", "expected_issue"],
        [
            pytest.param([shapely.geometry.Point(1.000000001, 1), None], None, id="null-equal"),
            pytest.param(
                [shapely.geometry.Point(1, 1)] * 2,
                expected_geometry_issue(distance="nan", expected_type=None),
                id="actual-value-expected-null",
            ),
        ],
    )
    def test_geometry_expected_null(self, actual_geoms, expected_issue):
        # A null geometry in the expected table must match a null geometry in the actual table
        expected = make_geoparquet_table(["a", "b"], [shapely.geometry.Point(1, 1), None])
        actual = make_geoparquet_table(["a", "b"], actual_geoms)
        assert _compare_pyarrow_table(actual=actual, expected=expected) == ([expected_issue] if expected_issue else [])

    def test_crs_mismatch(self):
        # Identical coordinates with a differing CRS report only a CRS issue.
        point = shapely.geometry.Point(1, 1)
        expected = make_geoparquet_table(["a"], [point], epsg=4326)
        actual = make_geoparquet_table(["a"], [point], epsg=3857)
        issues = _compare_pyarrow_table(actual=actual, expected=expected)
        assert len(issues) == 1
        assert issues[0].startswith("Geometry CRS mismatch for column 'geometry':")
        assert "WGS 84 / Pseudo-Mercator" in issues[0]

    def test_crs_only_id_compared(self):
        # Only the CRS definition is compared, other CRS metadata like "$schema" is ignored
        expected = make_geoparquet_table(["a"], [shapely.geometry.Point(1, 1)])
        geo = json.loads(expected.schema.metadata[b"geo"])
        geo["columns"]["geometry"]["crs"]["$schema"] = "https://proj.org/schemas/v0.7/projjson.schema.json"
        actual = expected.replace_schema_metadata({"geo": json.dumps(geo)})
        assert _compare_pyarrow_table(actual=actual, expected=expected) == []
    def test_crs_without_id(self):
        # Without a CRS id, the full CRS definition is compared and reported on mismatch
        point = shapely.geometry.Point(1, 1)
        without_id = lambda epsg: {k: v for k, v in pyproj.CRS.from_epsg(epsg).to_json_dict().items() if k != "id"}
        expected = make_geoparquet_table(["a"], [point], crs=without_id(4326))
        actual = make_geoparquet_table(["a"], [point], crs=without_id(3857))
        issues = _compare_pyarrow_table(actual=actual, expected=expected)
        assert len(issues) == 1
        assert issues[0].startswith("Geometry CRS mismatch for column 'geometry':")

    def test_pandas_named_index_compared(self, tmp_path):
        # A named pandas index (e.g. the row key) is real data, unlike an unnamed one
        expected, actual = tmp_path / "expected.parquet", tmp_path / "actual.parquet"
        pandas.DataFrame({"name": ["a", "b"], "v": [1.0, 2.0]}).set_index("name").to_parquet(expected)
        pandas.DataFrame({"name": ["a", "c"], "v": [1.0, 2.0]}).set_index("name").to_parquet(actual)
        assert _compare_pyarrow_table(actual=actual, expected=expected) == [
            "Column 'name': value difference: 1 differing row(s);" " first difference: actual='c', expected='b'"
        ]


    def test_csv_timeseries_vs_parquet_shuffled(self, tmp_path):
        # CSV (timestamps parsed from text) vs Parquet reference, rows in different order
        expected_df = pandas.DataFrame(
            {
                "date": pandas.to_datetime(["2023-05-01", "2023-06-01"] * 3, utc=True),
                "feature_index": [0, 0, 1, 1, 2, 2],
                "v": [1.0, 2.0, 3.0, 4.0, 5.0, 6.0],
            }
        )
        expected_df.to_parquet(tmp_path / "expected.parquet")
        expected_df.sample(frac=1, random_state=1).to_csv(tmp_path / "actual.csv", index=False)
        assert _compare_pyarrow_table(actual=tmp_path / "actual.csv", expected=tmp_path / "expected.parquet") == []

    def test_csv_spatial_shuffled_difference(self, tmp_path):
        # Non-timeseries: one row per feature_index, aligned on feature_index
        pandas.DataFrame({"feature_index": [0, 1, 2], "v": [1.0, 2.0, 3.0]}).to_csv(
            tmp_path / "expected.csv", index=False
        )
        pandas.DataFrame({"feature_index": [2, 0, 1], "v": [3.0, 1.0, 2.5]}).to_csv(
            tmp_path / "actual.csv", index=False
        )
        issues = _compare_pyarrow_table(actual=tmp_path / "actual.csv", expected=tmp_path / "expected.csv")
        assert len(issues) == 1
        assert "first difference: actual=2.5, expected=2.0" in issues[0]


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


class TestAssertPyarrowTable:
    @pytest.fixture
    def table(self) -> pyarrow.Table:
        return pyarrow.table({"feature_index": [1, 0], "name": ["b", "a"], "area": [20.0, 10.0]})

    @pytest.mark.parametrize("as_path", [False, True], ids=["table", "parquet-path"])
    @pytest.mark.parametrize(
        ["actual_area", "kwargs", "error"],
        [
            pytest.param([10.0 + 1e-9, 20.0], {}, None, id="default-tolerance-inside"),
            pytest.param(
                [11.0, 20.0],
                {},
                "Column 'area': value difference exceeds tolerance (rtol 1e-06, atol 1e-06):"
                " 1 differing row(s); max abs diff: 1, mean abs diff: 1; first difference: actual=11.0, expected=10.0",
                id="outside",
            ),
            pytest.param([11.0, 20.0], {"atol": 2}, None, id="atol-inside"),
            pytest.param(
                [11.0, 20.0],
                {"atol": 0.5},
                "Column 'area': value difference exceeds tolerance (rtol 1e-06, atol 0.5)",
                id="atol-outside",
            ),
            pytest.param([10.5, 20.0], {"rtol": 0.1}, None, id="rtol-inside"),
            pytest.param(
                [10.5, 20.0],
                {"rtol": 0.01},
                "Column 'area': value difference exceeds tolerance (rtol 0.01, atol 1e-06)",
                id="rtol-outside",
            ),
        ],
    )
    def test_tolerance(self, table, tmp_path, as_path, actual_area, kwargs, error):
        # Actual rows are in a different order (sorted by feature_index) than the expected table
        actual = pyarrow.table({"feature_index": [0, 1], "name": ["a", "b"], "area": actual_area})
        if as_path:
            pyarrow.parquet.write_table(table, tmp_path / "expected.parquet")
            pyarrow.parquet.write_table(actual, tmp_path / "actual.parquet")
            expected, actual = str(tmp_path / "expected.parquet"), tmp_path / "actual.parquet"
        else:
            expected = table
        if error is None:
            assert_pyarrow_table_allclose(actual, expected, **kwargs)
        else:
            with pytest.raises(AssertionError, match=re.escape(error)):
                assert_pyarrow_table_allclose(actual, expected, **kwargs)

    @pytest.mark.parametrize(
        ["actual", "error"],
        [
            pytest.param(
                pyarrow.table({"feature_index": [1, 0], "name": ["b", "a"], "other": [20.0, 10.0]}),
                r"Column mismatch: only in actual \['other'\], only in expected \['area'\]",
                id="column-mismatch",
            ),
            pytest.param(pyarrow.table({"feature_index": [1], "name": ["b"], "area": [20.0]}), r"Row count mismatch: 1 != 2", id="row-count-mismatch"),
        ],
    )
    def test_structure_mismatch(self, table, actual, error):
        # Mismatching columns or row counts are reported before any values are compared
        with pytest.raises(AssertionError, match=error):
            assert_pyarrow_table_allclose(actual, table)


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

    @pytest.fixture
    def parquet_table(self) -> pyarrow.Table:
        return pyarrow.table(
            {"feature_index": [1, 0, 2], "name": ["b", "a", "c"], "area": [20.0, 10.0, 30.0], "count": [2, 1, 3]}
        )

    def test_allclose_parquet_success(self, tmp_path, actual_dir, expected_dir, parquet_table):
        pyarrow.parquet.write_table(parquet_table, expected_dir / "data.parquet")
        # Different row order and column order should not matter
        actual = parquet_table.take([2, 0, 1]).select(["count", "area", "name", "feature_index"])
        pyarrow.parquet.write_table(actual, actual_dir / "data.parquet")
        assert_job_results_allclose(actual=actual_dir, expected=expected_dir, tmp_path=tmp_path)

    def test_allclose_parquet_pandas_index_ignored(self, tmp_path, actual_dir, expected_dir, parquet_table):
        pyarrow.parquet.write_table(parquet_table, expected_dir / "data.parquet")
        # Like a file written from a pandas DataFrame with a non-default, unnamed index
        actual = parquet_table.append_column("__index_level_0__", pyarrow.array([7, 8, 9]))
        pyarrow.parquet.write_table(actual, actual_dir / "data.parquet")
        assert_job_results_allclose(actual=actual_dir, expected=expected_dir, tmp_path=tmp_path)
        assert _compare_pyarrow_table(actual=actual, expected=parquet_table) == []

    @pytest.mark.parametrize("filename", ["data.parquet", "data.geoparquet"])
    def test_allclose_parquet_tolerance(self, tmp_path, actual_dir, expected_dir, parquet_table, filename):
        # Tolerance applies to parquet and geoparquet files alike
        pyarrow.parquet.write_table(parquet_table, expected_dir / filename)
        actual = pyarrow.table(
            {"feature_index": [1, 0, 2], "name": ["b", "a", "c"], "area": [21.0, 10.5, 31.5], "count": [2, 1, 3]}
        )
        pyarrow.parquet.write_table(actual, actual_dir / filename)
        with pytest.raises(
            AssertionError,
            match=re.escape(
                "Column 'area': value difference exceeds tolerance (rtol 0.01, atol 1e-06): 3 differing row(s)"
            ),
        ):
            assert_job_results_allclose(actual=actual_dir, expected=expected_dir, tmp_path=tmp_path, rtol=0.01)
        assert_job_results_allclose(actual=actual_dir, expected=expected_dir, tmp_path=tmp_path, rtol=0.1)

    def test_allclose_parquet_column_mismatch(self, tmp_path, actual_dir, expected_dir, parquet_table):
        # A column mismatch in a parquet file fails the job results comparison
        pyarrow.parquet.write_table(parquet_table, expected_dir / "data.parquet")
        actual = parquet_table.select(["feature_index", "name", "area"]).append_column("extra", pyarrow.array([1, 1, 1]))
        pyarrow.parquet.write_table(actual, actual_dir / "data.parquet")
        with pytest.raises(
            AssertionError,
            match=re.compile(r"Column mismatch: only in actual \['extra'\], only in expected \['count'\]"),
        ):
            assert_job_results_allclose(actual=actual_dir, expected=expected_dir, tmp_path=tmp_path)

    def test_allclose_parquet_row_count_mismatch(self, tmp_path, actual_dir, expected_dir, parquet_table):
        # A row count mismatch in a parquet file fails the job results comparison
        pyarrow.parquet.write_table(parquet_table, expected_dir / "data.parquet")
        pyarrow.parquet.write_table(parquet_table.slice(0, 2), actual_dir / "data.parquet")
        with pytest.raises(AssertionError, match=re.compile(r"Row count mismatch: 2 != 3")):
            assert_job_results_allclose(actual=actual_dir, expected=expected_dir, tmp_path=tmp_path)
    def test_allclose_parquet_geometry(self, tmp_path, actual_dir, expected_dir):
        # Geometries in geoparquet files are compared, a differing geometry fails the comparison
        box = shapely.geometry.box
        expected = make_geoparquet_table(["a", "b"], [box(0, 0, 1, 1), box(2, 2, 3, 3)])
        pyarrow.parquet.write_table(expected, expected_dir / "data.parquet")
        pyarrow.parquet.write_table(expected, actual_dir / "data.parquet")
        assert_job_results_allclose(actual=actual_dir, expected=expected_dir, tmp_path=tmp_path)

        actual = make_geoparquet_table(["a", "b"], [box(0, 0, 1, 1), box(2, 2, 4, 4)])
        pyarrow.parquet.write_table(actual, actual_dir / "data.parquet")
        with pytest.raises(
            AssertionError,
            match=re.compile(r"Column 'geometry': geometry difference exceeds tolerance .*: 1 differing row\(s\)"),
        ):
            assert_job_results_allclose(actual=actual_dir, expected=expected_dir, tmp_path=tmp_path)
        assert_job_results_allclose(
            actual=actual_dir, expected=expected_dir, tmp_path=tmp_path, tolerance_m=222_640
        )

    def test_allclose_parquet_missing_pyarrow(self, tmp_path, actual_dir, expected_dir, parquet_table, monkeypatch):
        pyarrow.parquet.write_table(parquet_table, expected_dir / "data.parquet")
        pyarrow.parquet.write_table(parquet_table, actual_dir / "data.parquet")
        # Simulate that the optional dependency pyarrow is not installed
        monkeypatch.setitem(sys.modules, "pyarrow", None)
        with pytest.raises(ImportError, match="requires 'pyarrow' as optional dependency"):
            assert_job_results_allclose(actual=actual_dir, expected=expected_dir, tmp_path=tmp_path)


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
