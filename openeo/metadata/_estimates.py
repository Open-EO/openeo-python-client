"""
Best-effort, lazily computed estimates of cube dimension sizes
(number of items in the temporal dimension, number of pixels of the spatial dimensions),
based on (small) requests to the STAC (API) collection a cube was loaded from.

This is only applied directly after loading a collection (``load_collection``, ``load_stac``):
the estimates are attached to the resulting dimension metadata as :py:class:`~openeo.metadata._EstimatedSize`,
and are not maintained through subsequent processes.

All network access happens lazily (when an estimate is actually requested, e.g. while rendering metadata in Jupyter),
is time-limited, and failures just result in "no estimate" (never an exception).

.. warning::
    This is an internal, experimental helper, with an API that is subject to change.
"""

from __future__ import annotations

import datetime
import functools
import json
import logging
import math
import time
from typing import Any, Dict, List, NamedTuple, Optional, Tuple

import pystac
import pystac.utils
import requests

from openeo.metadata import (
    CubeMetadata,
    SpatialDimension,
    SpatialDimensionsXY,
    _EstimatedSize,
)
from openeo.metadata._extents import _EmptyExtent
from openeo.util import BBoxDict, normalize_crs_or_passthrough, pyproj
from openeo.utils.caching import BasicCache, SimpleDictCache

_log = logging.getLogger(__name__)

# TODO: future work, deliberately left out of the initial implementation scope
#       (see `plans/827-dimension-size-estimates.md`, https://github.com/Open-EO/openeo-python-client/issues/827):
#   - Per band grid info (matching STAC 1.1 `bands`/legacy `eo:bands` by name, never by parsing asset keys)
#     instead of the finest grid over all assets (which over-estimates the pixel count for cubes with coarser bands).
#   - `spatial_extent` given as (GeoJSON) geometry or parameter: currently only a plain bbox is handled.
#   - Pixel count based on the target grid after `resample_spatial` (dimension `step`), re-estimation after other processes.
#   - Follow up on standardization of the "derived_from" link relation: https://github.com/Open-EO/openeo-api/issues/604
#   - Check `conformsTo` of the STAC API for the fields extension before probing.
#   - Opt-out (e.g. through a `Connection` setting) of the extra network requests.
#   - Maintain/re-estimate sizes after `filter_bbox`/`filter_temporal` (and other processes) on a loaded cube:
#     sizes are currently just dropped when such a process rebuilds the dimension.
#   - User documentation of the (approximate) dimension sizes in the cube metadata (Jupyter) rendering.

DEFAULT_PROBE_LIMIT = 25
DEFAULT_TIMEOUT = 2.0
# Overall time budget (in seconds) of all requests (by the same estimator):
# don't stall the (Jupyter) rendering of metadata on slow or flaky STAC APIs.
DEFAULT_TIME_BUDGET = 5.0

# Length of 1 degree (of latitude, and of longitude at the equator),
# as commonly used to express the resolution of lon/lat grids as STAC `gsd` (meters).
_METERS_PER_DEGREE = 111_320.0

Bounds = Tuple[float, float, float, float]
Interval = Tuple[Optional[str], Optional[str]]


class _SpatialGrid(NamedTuple):
    """Spatial pixel grid (resolution along x and y, CRS and origin) of the data of a STAC collection."""

    x_resolution: float
    y_resolution: float
    # Native CRS (normalized), with resolution expressed in units of that CRS.
    crs: Any
    # Grid origin (in native CRS, e.g. from an actual item's `proj:transform`), if known:
    # allows counting pixels aligned to the actual pixel grid.
    origin: Optional[Tuple[float, float]] = None


class _ProbeResult(NamedTuple):
    """Outcome of a single (capped) item search request"""

    number_matched: Optional[int]
    # Items (with limited set of fields) of the (capped) response page
    features: List[dict]


class _RequestFailure(NamedTuple):
    """Marker (with reason) of a failed request in the request cache."""

    error: str


def _contain_errors(f):
    """Estimation is best-effort: unexpected (remote) metadata must never break callers."""

    @functools.wraps(f)
    def wrapper(*args, **kwargs):
        try:
            return f(*args, **kwargs)
        except Exception as e:
            _log.debug(f"Size estimation: {f.__name__} failed: {e!r}", exc_info=True)
            return None

    return wrapper


def _positive_number(value: Any) -> Optional[float]:
    if isinstance(value, (int, float)) and not isinstance(value, bool) and value > 0:
        return float(value)
    return None


def _crs_from_proj_properties(props: dict) -> Any:
    """Get normalized CRS (EPSG code or WKT2) from "proj:code" or legacy "proj:epsg" properties, if any."""
    for key in ["proj:code", "proj:epsg"]:
        if value := props.get(key):
            return normalize_crs_or_passthrough(value)
    return None


def _grid_from_proj_properties(props: dict, *, crs: Any = None) -> Optional[_SpatialGrid]:
    """
    Pixel grid (with origin) of an item or item asset, based on `proj:transform` and `proj:code`/`proj:epsg`.

    :param crs: fallback CRS (e.g. from item properties) when the asset does not specify one
    """
    transform = props.get("proj:transform")
    if isinstance(transform, list) and len(transform) >= 6:
        x_res, y_res = _positive_number(abs(transform[0]) or None), _positive_number(abs(transform[4]) or None)
        crs = _crs_from_proj_properties(props) or crs
        if x_res and y_res and crs is not None:
            origin = None
            if all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in [transform[2], transform[5]]):
                origin = (float(transform[2]), float(transform[5]))
            return _SpatialGrid(x_res, y_res, crs=crs, origin=origin)
    return None


def _finest(grids: List[_SpatialGrid]) -> Optional[_SpatialGrid]:
    return min(grids, key=lambda g: min(g.x_resolution, g.y_resolution), default=None)


def _parse_datetime(value: Any) -> Optional[datetime.datetime]:
    if not isinstance(value, str) or not value or value == "..":
        return None
    d = pystac.utils.str_to_datetime(value)
    return d if d.tzinfo else d.replace(tzinfo=datetime.timezone.utc)


def _rfc3339(value: Optional[str]) -> str:
    """Datetime (e.g. a date-only string) as RFC 3339 string for a STAC search (some APIs reject plain dates)."""
    d = _parse_datetime(value)
    return d.astimezone(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ") if d else ".."


def _item_datetime(feature: dict) -> Optional[datetime.datetime]:
    props = feature.get("properties")
    if not isinstance(props, dict):
        return None
    return _parse_datetime(props.get("datetime")) or _parse_datetime(props.get("start_datetime"))


def _start_of_next_day(d: datetime.datetime) -> datetime.datetime:
    return datetime.datetime.combine(d.date() + datetime.timedelta(days=1), datetime.time(), tzinfo=d.tzinfo)


def _grid_from_gsd(gsd: float, crs: Any) -> Optional[_SpatialGrid]:
    """
    Pixel grid from a STAC `gsd` (nominal ground sample distance in meters) and the native CRS of the data.

    Note that `gsd` is not the pixel spacing of the actual data grid, so this is only a rough approximation,
    and only used for CRSs where that approximation is reasonable:
    - projected CRS in meters with low scale distortion (e.g. UTM): `gsd` as resolution,
      but not for e.g. Web Mercator, where map units differ significantly from ground meters;
    - lon/lat CRS: assume an equal-angle grid (common convention for `gsd` of lon/lat data):
      `gsd` converted to degrees (at the equator) along both axes.
    """
    native = pyproj.CRS.from_user_input(crs)
    if native.is_geographic:
        return _SpatialGrid(gsd / _METERS_PER_DEGREE, gsd / _METERS_PER_DEGREE, crs=crs)
    if native.is_projected:
        units = {a.unit_name for a in native.axis_info}
        method = (native.coordinate_operation.method_name if native.coordinate_operation else "").lower()
        mercator = "mercator" in method and not ("transverse" in method or "oblique" in method)
        if units == {"metre"} and not mercator:
            return _SpatialGrid(gsd, gsd, crs=crs)
    return None


_CQL2_COMPARISONS = {"eq": "=", "neq": "<>", "lt": "<", "lte": "<=", "gt": ">", "gte": ">="}
# Comparison with swapped operands (literal on the left side)
_CQL2_SWAPPED = {"=": "=", "<>": "<>", "<": ">", "<=": ">=", ">": "<", ">=": "<="}


class _UntranslatableError(ValueError):
    pass


def _property_predicate_to_cql2(name: str, flat_graph: Dict[str, dict]) -> dict:
    """
    Translate the (flat) process graph of an openEO property predicate (with parameter "value")
    to a (Basic) CQL2-JSON expression, or raise `_UntranslatableError`.
    """
    prop = {"property": name}

    def is_value(arg: Any) -> bool:
        return isinstance(arg, dict) and arg.get("from_parameter") == "value" and len(arg) == 1

    def literal(arg: Any) -> Any:
        if isinstance(arg, (str, int, float, bool)):
            return arg
        raise _UntranslatableError(f"Unsupported literal {arg!r}")

    def comparison(op: str, x: Any, y: Any) -> dict:
        if is_value(x):
            return {"op": op, "args": [prop, literal(y)]}
        elif is_value(y):
            return {"op": _CQL2_SWAPPED[op], "args": [prop, literal(x)]}
        raise _UntranslatableError(f"Unsupported operands for {op!r}")

    def translate(arg: Any) -> dict:
        if not (isinstance(arg, dict) and set(arg.keys()) == {"from_node"}):
            raise _UntranslatableError(f"Expected node reference, but got {arg!r}")
        node = flat_graph[arg["from_node"]]
        process_id = node.get("process_id")
        args = node.get("arguments") or {}
        if process_id in _CQL2_COMPARISONS:
            if args.get("delta") is not None or args.get("case_sensitive", True) is not True:
                raise _UntranslatableError(f"Unsupported arguments for {process_id!r}")
            return comparison(_CQL2_COMPARISONS[process_id], args.get("x"), args.get("y"))
        elif process_id == "between" and is_value(args.get("x")):
            upper = "<" if args.get("exclude_max") else "<="
            return {
                "op": "and",
                "args": [comparison(">=", args["x"], args.get("min")), comparison(upper, args["x"], args.get("max"))],
            }
        elif process_id == "array_contains" and is_value(args.get("value")) and isinstance(args.get("data"), list):
            # Note: CQL2 "in" is an advanced comparison operator: use basic "or" of "=" comparisons instead.
            options = [{"op": "=", "args": [prop, literal(v)]} for v in args["data"]]
            if not options:
                raise _UntranslatableError("Empty array_contains")
            return options[0] if len(options) == 1 else {"op": "or", "args": options}
        elif process_id in {"and", "or"}:
            return {"op": process_id, "args": [translate(args.get("x")), translate(args.get("y"))]}
        elif process_id == "not":
            return {"op": "not", "args": [translate(args.get("x"))]}
        raise _UntranslatableError(f"Unsupported process {process_id!r}")

    result_ids = [node_id for node_id, node in flat_graph.items() if node.get("result")]
    if len(result_ids) != 1:
        raise _UntranslatableError("No single result node")
    return translate({"from_node": result_ids[0]})


def _cql2_filter_from_properties(properties: Any) -> Optional[dict]:
    """
    Best-effort translation of the ``properties`` argument of ``load_collection``/``load_stac``
    (mapping of property name to predicate callback) to a (Basic) CQL2-JSON filter for STAC item search.

    Property predicates that can not be translated are skipped:
    because they are combined with AND, the resulting filter still matches a superset of the actual items
    (e.g. only resulting in an over-estimation, like without any filtering).
    """
    if not isinstance(properties, dict):
        return None
    expressions = []
    for name, predicate in properties.items():
        try:
            if isinstance(predicate, dict) and "process_graph" in predicate:
                predicate = predicate["process_graph"]
            if hasattr(predicate, "flat_graph"):
                predicate = predicate.flat_graph()
            if not isinstance(name, str) or not isinstance(predicate, dict):
                raise _UntranslatableError(f"Unsupported predicate {predicate!r}")
            expressions.append(_property_predicate_to_cql2(name, predicate))
        except Exception as e:
            _log.debug(f"Size estimation: skipping property filter on {name!r}: {e!r}")
    if not expressions:
        return None
    return expressions[0] if len(expressions) == 1 else {"op": "and", "args": expressions}


def _bounds_parts(bbox: BBoxDict) -> List[Bounds]:
    """Bounds of the (one or two, when crossing the antimeridian) rectangular parts of the bounding box"""
    # TODO: verify antimeridian support end-to-end (e.g. `filter_bbox` gives non-concrete extents for `west > east`,
    #       STAC API support of `west > east` search bboxes, non-4326 bboxes in `_bbox_to_wgs84`).
    geometry = bbox.as_geometry()
    return [g.bounds for g in getattr(geometry, "geoms", [geometry])]


def _bbox_to_wgs84(bbox: BBoxDict) -> Optional[Bounds]:
    """Bounds (west, south, east, north) in EPSG:4326. Can be ``west > east`` for antimeridian crossing."""
    crs = bbox.get("crs", 4326)
    if normalize_crs_or_passthrough(crs) == 4326:
        return bbox["west"], bbox["south"], bbox["east"], bbox["north"]
    if pyproj is None:
        return None
    transformer = pyproj.Transformer.from_crs(crs, 4326, always_xy=True)
    parts = [transformer.transform_bounds(*p) for p in _bounds_parts(bbox)]
    return min(p[0] for p in parts), min(p[1] for p in parts), max(p[2] for p in parts), max(p[3] for p in parts)


def _spatial_pixel_counts(bbox: BBoxDict, grid: _SpatialGrid) -> Optional[Tuple[int, int]]:
    """Number of pixels along x and y of given bounding box on given grid (in the native CRS of the grid)."""
    if pyproj is None:
        return None
    transformer = pyproj.Transformer.from_crs(bbox.get("crs", 4326), grid.crs, always_xy=True)
    bounds = [transformer.transform_bounds(*p) for p in _bounds_parts(bbox)]
    if grid.origin:
        # Count pixels of the actual pixel grid that intersect with the bounding box
        (x0, y0), rx, ry = grid.origin, grid.x_resolution, grid.y_resolution

        def cells(low: float, high: float, origin: float, res: float) -> int:
            return max(1, math.ceil(round((high - origin) / res, 6)) - math.floor(round((low - origin) / res, 6)))

        nx = sum(cells(b[0], b[2], x0, rx) for b in bounds)
        ny = cells(min(b[1] for b in bounds), max(b[3] for b in bounds), y0, ry)
        return nx, ny
    width = sum(b[2] - b[0] for b in bounds)
    height = max(b[3] for b in bounds) - min(b[1] for b in bounds)
    return max(1, math.ceil(round(width / grid.x_resolution, 6))), max(
        1, math.ceil(round(height / grid.y_resolution, 6))
    )


class StacSizeEstimator:
    """Estimate dimension sizes from a STAC collection (and its API, if available)."""

    # Default, process-wide cache of STAC document requests
    _default_request_cache = SimpleDictCache()

    def __init__(
        self,
        collection_url: str,
        *,
        limit: int = DEFAULT_PROBE_LIMIT,
        timeout: float = DEFAULT_TIMEOUT,
        time_budget: float = DEFAULT_TIME_BUDGET,
        session: Optional[requests.Session] = None,
        cache: Optional[BasicCache] = None,
    ):
        """
        :param session: (optional) requests session to use.
            Note that retries are not desirable, given the limited time budget.
        :param cache: (optional) custom cache for (GET) requests (collection and API root documents),
            Defaults to a process-wide, unbounded cache without expiry.
        """
        self.collection_url = collection_url
        self.limit = limit
        self.timeout = timeout
        self.time_budget = time_budget
        self._session = session or requests.Session()
        self._request_cache: BasicCache = cache if cache is not None else self._default_request_cache
        # Deadline (`time.monotonic` based) of the time budget, which starts at the first request.
        self._deadline: Optional[float] = None
        # Per estimator cache of probe results (also for failures, to avoid repeating slow/failing requests)
        self._probe_cache: Dict[Tuple, Optional[_ProbeResult]] = {}

    def __repr__(self) -> str:
        return f"<{type(self).__name__} {self.collection_url!r}>"

    def _request_json(self, method: str, url: str, **kwargs) -> Optional[dict]:
        # Failures are cached too (as `_RequestFailure`), to avoid losing time on a STAC API that is down or degraded.
        if method == "GET" and (cached := self._request_cache.get(url)) is not None:
            if isinstance(cached, _RequestFailure):
                return None
            return cached
        if self._deadline is None:
            self._deadline = time.monotonic() + self.time_budget
        remaining = self._deadline - time.monotonic()
        if remaining <= 0:
            _log.debug(f"Size estimation: time budget exhausted, skipping request to {url!r}")
            return None
        try:
            response = self._session.request(
                method, url, timeout=min(self.timeout, remaining), headers={"Accept": "application/json"}, **kwargs
            )
            response.raise_for_status()
            data = response.json()
            if not isinstance(data, dict):
                raise ValueError(f"Expected JSON object, but got {type(data).__name__}")
        except Exception as e:
            _log.debug(f"Size estimation: failed to get {url!r}: {e!r}")
            if method == "GET":
                self._request_cache.set(url, value=_RequestFailure(error=repr(e)))
            return None
        if method == "GET":
            self._request_cache.set(url, value=data)
        return data

    def get_collection(self) -> Optional[pystac.Collection]:
        if data := self._request_json("GET", self.collection_url):
            try:
                return pystac.Collection.from_dict(data, href=self.collection_url)
            except Exception as e:
                _log.debug(f"Size estimation: {self.collection_url!r} is not a valid STAC collection: {e!r}")
        return None

    def get_search_url(self) -> Optional[str]:
        """URL of the STAC API item search endpoint supporting POST, if advertised by the API root document."""
        collection = self.get_collection()
        root_link = collection.get_root_link() if collection else None
        root_url = root_link.get_absolute_href() if root_link else None
        root_data = self._request_json("GET", root_url) if root_url else None
        if not root_data:
            return None
        try:
            return self._search_url_from_root(root_data, root_url)
        except Exception as e:
            _log.debug(f"Size estimation: failed to discover search endpoint: {e!r}")
            return None

    @staticmethod
    def _search_url_from_root(root_data: dict, root_url: str) -> Optional[str]:
        conforms_to = root_data.get("conformsTo")
        if conforms_to and not any("item-search" in c for c in conforms_to if isinstance(c, str)):
            return None
        root = pystac.Catalog.from_dict(root_data, href=root_url)
        # Only POST is supported (more robust handling of `fields` and other (complex) parameters).
        # Per STAC API spec, a search link without explicit `method` is GET only.
        post_links = [
            link for link in root.get_links("search") if str(link.extra_fields.get("method", "GET")).upper() == "POST"
        ]
        return next((link.get_absolute_href() for link in post_links), None)

    def supports_cql2_filter(self) -> bool:
        """Whether the STAC API explicitly advertises item search filtering with CQL2-JSON."""
        collection = self.get_collection()
        root_link = collection.get_root_link() if collection else None
        root_url = root_link.get_absolute_href() if root_link else None
        root_data = self._request_json("GET", root_url) if root_url else None
        conforms_to = [c for c in (root_data or {}).get("conformsTo") or [] if isinstance(c, str)]
        return any(c.endswith("item-search#filter") for c in conforms_to) and any(
            c.endswith("/cql2-json") for c in conforms_to
        )

    def _collection_gsd(self) -> Optional[float]:
        """Finest STAC `gsd` (nominal ground sample distance in meters) from the collection's `item_assets` or summaries."""
        collection = self.get_collection()
        if not collection:
            return None
        item_assets = collection.extra_fields.get("item_assets")
        values = [
            a.get("gsd") for a in (item_assets.values() if isinstance(item_assets, dict) else []) if isinstance(a, dict)
        ]
        summary = collection.summaries.to_dict().get("gsd")
        values += summary if isinstance(summary, list) else [summary]
        return min(filter(None, map(_positive_number, values)), default=None)

    @staticmethod
    def _item_grid(probe: _ProbeResult) -> Optional[_SpatialGrid]:
        """Finest pixel grid (with origin) of the first item (of the probe) that has `proj:transform` info."""
        for feature in probe.features:
            props = feature.get("properties")
            props = props if isinstance(props, dict) else {}
            assets = feature.get("assets")
            item_crs = _crs_from_proj_properties(props)
            grids = [
                grid
                for asset in (assets.values() if isinstance(assets, dict) else [])
                if isinstance(asset, dict) and (grid := _grid_from_proj_properties(asset, crs=item_crs))
            ]
            # Fallback: item level `proj:transform` (applying to all assets that don't override it)
            if grid := _finest(grids) or _grid_from_proj_properties(props):
                return grid
        return None

    def _probe(
        self, bounds: Optional[Bounds], datetime: Optional[Interval], filter: Optional[dict] = None
    ) -> Optional[_ProbeResult]:
        """
        Single capped item search request (so no paging through the full result set)
        to get the number of matching items and the native CRS of the data.

        :param filter: (optional) CQL2-JSON filter on item properties (e.g. cloud cover),
            only applied if the STAC API supports it.
        """
        key = (bounds, datetime, json.dumps(filter, sort_keys=True) if filter else None)
        if key not in self._probe_cache:
            self._probe_cache[key] = self._do_probe(bounds=bounds, datetime=datetime, filter=filter)
        return self._probe_cache[key]

    def _do_probe(
        self, *, bounds: Optional[Bounds], datetime: Optional[Interval], filter: Optional[dict] = None
    ) -> Optional[_ProbeResult]:
        collection = self.get_collection()
        search_url = self.get_search_url()
        if not (collection and search_url):
            return None
        if filter and not self.supports_cql2_filter():
            _log.debug("Size estimation: STAC API does not advertise CQL2-JSON item search filtering: ignoring filter")
            filter = None
        fields = [
            "properties.datetime",
            "properties.start_datetime",
            "properties.proj:code",
            "properties.proj:epsg",
            "properties.proj:transform",
            "assets",
        ]
        body: Dict[str, Any] = {"collections": [collection.id], "limit": self.limit, "fields": {"include": fields}}
        if bounds:
            body["bbox"] = list(bounds)
        if datetime:
            body["datetime"] = "/".join(_rfc3339(d) for d in datetime)
        if filter:
            body["filter"] = filter
            body["filter-lang"] = "cql2-json"

        data = self._request_json("POST", search_url, json=body)
        if data is None and filter:
            # E.g. property not queryable: fall back on unfiltered probe (over-estimation is better than nothing).
            _log.debug("Size estimation: filtered probe failed: retrying without filter")
            del body["filter"], body["filter-lang"]
            data = self._request_json("POST", search_url, json=body)
        if data is None or not isinstance(data.get("features"), list):
            return None
        features = [f for f in data["features"] if isinstance(f, dict)]

        matched = data.get("numberMatched")
        if matched is None and isinstance(data.get("context"), dict):
            matched = data["context"].get("matched")
        number_matched = matched if isinstance(matched, int) and not isinstance(matched, bool) else None

        return _ProbeResult(number_matched=number_matched, features=features)

    @staticmethod
    def _probe_crs(probe: _ProbeResult) -> Any:
        """Native CRS from the item properties (or assets) of the probe, if any."""
        for feature in probe.features:
            candidates = [feature.get("properties")] + list((feature.get("assets") or {}).values())
            for props in candidates:
                if isinstance(props, dict) and (crs := _crs_from_proj_properties(props)):
                    return crs
        return None

    @_contain_errors
    def estimate_spatial_dimension_sizes(
        self,
        *,
        bbox: BBoxDict,
        datetime: Optional[Interval] = None,
        fallback_grid: Optional[_SpatialGrid] = None,
        filter: Optional[dict] = None,
    ) -> Optional[Tuple[int, int]]:
        """
        Estimate the number of pixels along x and y of a bounding box (``west > east`` is allowed
        for lon/lat boxes crossing the antimeridian) on the (native) pixel grid of the collection.

        :param fallback_grid: grid to use when the probed items have no pixel grid info
            (e.g. from the openEO collection's dimension `step`).
        :param filter: (optional) CQL2-JSON filter on item properties for the probe request.
        """
        if pyproj is None:
            return None
        bounds = _bbox_to_wgs84(bbox)
        probe = self._probe(bounds, datetime, filter) if bounds else None
        # Preferably use the actual pixel grid of the (first) matching item
        grid = (self._item_grid(probe) if probe else None) or fallback_grid
        if grid is None and probe and (crs := self._probe_crs(probe)) is not None and (gsd := self._collection_gsd()):
            grid = _grid_from_gsd(gsd, crs)
        return _spatial_pixel_counts(bbox, grid) if grid else None

    @_contain_errors
    def estimate_temporal_dimension_size(
        self,
        *,
        bbox: BBoxDict,
        datetime: Optional[Interval] = None,
        exclusive_end: Optional[str] = None,
        filter: Optional[dict] = None,
    ) -> Optional[int]:
        """
        Estimate the number of observations (distinct days) for given bounding box and temporal interval,
        with a single (capped) item search request.

        :param filter: (optional) CQL2-JSON filter on item properties (e.g. ``eo:cloud_cover``)
            to only count matching observations (only applied if the STAC API supports it).
        """
        bounds = _bbox_to_wgs84(bbox)
        probe = self._probe(bounds, datetime, filter) if bounds else None
        if probe is None:
            return None
        page_size = len(probe.features)
        # Observations are counted as distinct days (e.g. multiple tiles of the same pass are one observation),
        # The metadata extent is inclusive; the original load filter can have a separate exclusive end.
        start, end = (_parse_datetime(d) for d in (datetime or (None, None)))
        load_end = _parse_datetime(exclusive_end)
        if not any(map(_item_datetime, probe.features)):
            # No usable datetimes: fall back on number of items
            return probe.number_matched if probe.number_matched is not None else page_size
        in_interval = [
            d
            for d in map(_item_datetime, probe.features)
            if d and (start is None or start <= d) and (end is None or d <= end) and (load_end is None or d < load_end)
        ]
        days = {d.date() for d in in_interval}
        if page_size >= self.limit and len(days) >= 2 and start:
            # Full page (more items to be expected): extrapolate the average gap between observation days
            # within the page to the full interval.
            # Note: `numberMatched` is not used here: it counts items (e.g. tiles), not observation days,
            # and the number of items per day can vary a lot.
            if all(a >= b for a, b in zip(in_interval, in_interval[1:])):
                # Items sorted by descending datetime (common default): the first one is the latest overall,
                # so the interval effectively ends there (also covering an open ended interval).
                latest = _start_of_next_day(in_interval[0])
                end = min(end, latest) if end else latest
            if end:
                span = (max(days) - min(days)).days
                total = (end - start).total_seconds() / (24 * 3600)
                return max(len(days), round((len(days) - 1) / span * total))
        return len(days)


def _bbox_from_dimension_extents(x: SpatialDimension, y: SpatialDimension) -> Optional[BBoxDict]:
    """Bounding box of the spatial dimensions, if their extents are concrete (and in the same CRS)."""
    if normalize_crs_or_passthrough(x.crs) != normalize_crs_or_passthrough(y.crs):
        return None
    extents = [x.extent, y.extent]
    if all(isinstance(e, (list, tuple)) and len(e) == 2 for e in extents) and all(
        isinstance(v, (int, float)) and not isinstance(v, bool) for e in extents for v in e
    ):
        return BBoxDict(west=x.extent[0], east=x.extent[1], south=y.extent[0], north=y.extent[1], crs=x.crs)
    return None


def _grid_from_steps(x: SpatialDimension, y: SpatialDimension) -> Optional[_SpatialGrid]:
    """Grid from the `step` (resolution) of the spatial dimensions (e.g. from openEO collection metadata), if any."""
    crs = normalize_crs_or_passthrough(x.crs)
    x_res, y_res = _positive_number(x.step), _positive_number(y.step)
    if x_res and y_res and crs is not None and crs == normalize_crs_or_passthrough(y.crs):
        return _SpatialGrid(x_res, y_res, crs=crs)
    return None


def _bbox_from_spatial_extent(spatial_extent: Any) -> Optional[BBoxDict]:
    """Bounding box from a `spatial_extent` argument (of `load_collection`/`load_stac`), if it is a plain bbox."""
    if isinstance(spatial_extent, dict) and (bbox := BBoxDict.try_from_dict(spatial_extent)):
        return bbox if "crs" in bbox else BBoxDict(**bbox, crs=4326)
    return None


def with_estimated_dimension_sizes(
    metadata: CubeMetadata,
    estimator: StacSizeEstimator,
    *,
    spatial_extent: Any = None,
    temporal_extent: Any = None,
    properties: Any = None,
) -> CubeMetadata:
    """
    Get cube metadata where the spatial and temporal dimensions (that do not have a size yet)
    are annotated with lazily evaluated size estimates, based on the given STAC size estimator
    and the current extents of the dimensions.

    :param spatial_extent: (optional) spatial extent the cube was loaded with,
        as fallback when the extents of the spatial dimensions are not concrete
        (e.g. when they could not be filtered client-side because of a different CRS).
    :param temporal_extent: (optional) original load filter, with an exclusive end.
    :param properties: (optional) original ``properties`` load filter (property name to predicate mapping),
        to be translated (best-effort) to a CQL2 filter for the probe request,
        e.g. to only count observations with limited ``eo:cloud_cover``.
    """
    try:
        return _with_estimated_dimension_sizes(
            metadata,
            estimator,
            spatial_extent=spatial_extent,
            temporal_extent=temporal_extent,
            properties=properties,
        )
    except Exception as e:
        # Best-effort: never break `load_collection`/`load_stac` itself
        _log.debug(f"Size estimation: failed to set up size estimates: {e!r}", exc_info=True)
        return metadata


def _with_estimated_dimension_sizes(
    metadata: CubeMetadata,
    estimator: StacSizeEstimator,
    *,
    spatial_extent: Any = None,
    temporal_extent: Any = None,
    properties: Any = None,
) -> CubeMetadata:
    if not metadata._dimensions:
        return metadata
    x = y = None
    if isinstance(metadata._spatial_dimensions, SpatialDimensionsXY):
        x, y = metadata._spatial_dimensions
    t = metadata._temporal_dimension

    spatial_empty = any(d is not None and isinstance(d.extent, _EmptyExtent) for d in (x, y))
    bbox = (
        None
        if spatial_empty
        else ((_bbox_from_dimension_extents(x, y) if x and y else None) or _bbox_from_spatial_extent(spatial_extent))
    )
    step_grid = _grid_from_steps(x, y) if x and y else None
    datetime = None
    if t and isinstance(t.extent, (list, tuple)) and len(t.extent) == 2:
        datetime = tuple(t.extent)
    exclusive_end = (
        temporal_extent[1] if isinstance(temporal_extent, (list, tuple)) and len(temporal_extent) == 2 else None
    )
    filter = _cql2_filter_from_properties(properties)

    @functools.lru_cache(maxsize=None)
    def spatial_sizes() -> Tuple[Optional[int], Optional[int]]:
        sizes = estimator.estimate_spatial_dimension_sizes(
            bbox=bbox, datetime=datetime, fallback_grid=step_grid, filter=filter
        )
        return sizes or (None, None)

    sizes: Dict[int, Any] = {id(d): 0 for d in [x, y, t] if d is not None and isinstance(d.extent, _EmptyExtent)}
    if spatial_empty and t is not None:
        sizes[id(t)] = 0
    if bbox:
        if x is not None:
            sizes.setdefault(id(x), _EstimatedSize(lambda: spatial_sizes()[0]))
        if y is not None:
            sizes.setdefault(id(y), _EstimatedSize(lambda: spatial_sizes()[1]))
        if t is not None and datetime is not None:
            sizes.setdefault(
                id(t),
                _EstimatedSize(
                    lambda: estimator.estimate_temporal_dimension_size(
                        bbox=bbox, datetime=datetime, exclusive_end=exclusive_end, filter=filter
                    )
                ),
            )

    dimensions = [
        d._clone_and_update(size=sizes[id(d)]) if id(d) in sizes and getattr(d, "size", None) is None else d
        for d in metadata._dimensions
    ]
    return metadata._clone_and_update(dimensions=dimensions)
