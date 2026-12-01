"""
Best-effort, lazily computed estimates of cube dimension sizes
(number of items in the temporal dimension, number of pixels of the spatial dimensions),
based on (small) requests to the STAC (API) collection a cube was loaded from.

This is only applied directly after loading a collection (``load_collection``, ``load_stac``):
the estimates are attached to the resulting dimension metadata as :py:class:`~openeo.metadata.EstimatedSize`,
and are not maintained through subsequent processes.

All network access happens lazily (when an estimate is actually requested, e.g. while rendering metadata in Jupyter),
is time-limited, and failures just result in "no estimate" (never an exception).

.. warning::
    This is an internal, experimental helper, with an API that is subject to change.
"""

from __future__ import annotations

import datetime
import functools
import logging
import math
from typing import Any, Dict, List, NamedTuple, Optional, Tuple

import pystac
import pystac.utils
import requests
from urllib3.util import Retry

from openeo.metadata import (
    CubeMetadata,
    EstimatedSize,
    SpatialDimension,
    SpatialDimensionsXY,
)
from openeo.metadata._extents import _EmptyExtent
from openeo.util import BBoxDict, normalize_crs_or_passthrough, pyproj
from openeo.utils.http import DEFAULT_RETRY_FORCELIST, session_with_retries

_log = logging.getLogger(__name__)

DEFAULT_PROBE_LIMIT = 25
DEFAULT_TIMEOUT = 2.0

_MAX_PROBE_ASSET_KEYS = 20

# Rough approximation of the length of 1 degree (of latitude, and of longitude at the equator).
_METERS_PER_DEGREE = 111_320.0

Bounds = Tuple[float, float, float, float]
Interval = Tuple[Optional[str], Optional[str]]


class _Grid(NamedTuple):
    """Pixel grid (resolution along x and y) of the data of a STAC collection, as far as known."""

    x_resolution: float
    y_resolution: float
    # Native CRS (normalized), with resolution expressed in units of that CRS.
    # If not known (e.g. only a STAC `gsd` is available), the resolution is in meters.
    crs: Any = None
    # Grid origin (in native CRS, e.g. from an actual item's `proj:transform`), if known:
    # allows counting pixels aligned to the actual pixel grid.
    origin: Optional[Tuple[float, float]] = None


class _ProbeResult(NamedTuple):
    """Outcome of a single (capped) item search request"""

    number_matched: Optional[int]
    # Items (with limited set of fields) of the (capped) response page
    features: List[dict]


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


def _grid_from_properties(props: dict, *, crs: Any = None, with_origin: bool = False) -> Optional[_Grid]:
    """
    Pixel grid of an asset (definition), based on `proj:transform` or else `gsd`.

    :param crs: fallback CRS (e.g. from item properties) when the asset does not specify one
    :param with_origin: whether to include the grid origin from `proj:transform`
        (only meaningful for actual items, not for collection level `item_assets` definitions).
    """
    transform = props.get("proj:transform")
    if isinstance(transform, list) and len(transform) >= 6:
        x_res, y_res = _positive_number(abs(transform[0]) or None), _positive_number(abs(transform[4]) or None)
        if x_res and y_res:
            origin = None
            if with_origin and all(isinstance(v, (int, float)) for v in [transform[2], transform[5]]):
                origin = (float(transform[2]), float(transform[5]))
            return _Grid(x_res, y_res, crs=_crs_from_proj_properties(props) or crs, origin=origin)
    if gsd := _positive_number(props.get("gsd")):
        return _Grid(gsd, gsd, crs=None)
    return None


def _finest(grids: List[Tuple[Optional[str], _Grid]]) -> Optional[Tuple[Optional[str], _Grid]]:
    return min(grids, key=lambda g: min(g[1].x_resolution, g[1].y_resolution), default=None)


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


def _grid_with_native_crs(grid: _Grid, crs: Any) -> _Grid:
    """Express a resolution in meters (unknown native CRS) in units of given native CRS."""
    native = pyproj.CRS.from_user_input(crs)
    if native.is_geographic:
        return _Grid(grid.x_resolution / _METERS_PER_DEGREE, grid.y_resolution / _METERS_PER_DEGREE, crs=crs)
    return grid._replace(crs=crs)


def _bounds_parts(bbox: BBoxDict) -> List[Bounds]:
    """Bounds of the (one or two, when crossing the antimeridian) rectangular parts of the bounding box"""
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


def _spatial_pixel_counts(bbox: BBoxDict, grid: _Grid) -> Optional[Tuple[int, int]]:
    """Number of pixels along x and y of given bounding box on given grid."""
    parts = _bounds_parts(bbox)
    bbox_crs = bbox.get("crs", 4326)

    if grid.crs is not None and pyproj is not None:
        # Preferred: stay in the native CRS of the data
        transformer = pyproj.Transformer.from_crs(bbox_crs, grid.crs, always_xy=True)
        bounds = [transformer.transform_bounds(*p) for p in parts]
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
    elif grid.crs is None and normalize_crs_or_passthrough(bbox_crs) == 4326:
        # Native CRS unknown, resolution in meters: rough conversion of the lon/lat bbox to meters
        lat = (parts[0][1] + parts[0][3]) / 2
        width = sum(p[2] - p[0] for p in parts) * _METERS_PER_DEGREE * math.cos(math.radians(lat))
        height = (parts[0][3] - parts[0][1]) * _METERS_PER_DEGREE
    else:
        return None
    return max(1, math.ceil(width / grid.x_resolution)), max(1, math.ceil(height / grid.y_resolution))


class _QuickRetry(Retry):
    """Retry configuration that caps the `Retry-After` wait: size estimation should stay quick."""

    MAX_RETRY_AFTER = DEFAULT_TIMEOUT

    def get_retry_after(self, response) -> Optional[float]:
        retry_after = super().get_retry_after(response)
        return None if retry_after is None else min(retry_after, self.MAX_RETRY_AFTER)


# Cache of STAC API root URL to its (POST-preferred) item search URL (or None if not supported).
_search_url_cache: Dict[str, Optional[str]] = {}


class StacSizeEstimator:
    """Estimate dimension sizes from a STAC collection (and its API, if available)."""

    def __init__(
        self,
        collection_url: str,
        *,
        limit: int = DEFAULT_PROBE_LIMIT,
        timeout: float = DEFAULT_TIMEOUT,
    ):
        self.collection_url = collection_url
        self.limit = limit
        self.timeout = timeout
        # Caches (also for failures, to avoid repeating slow/failing requests)
        self._collection: Optional[pystac.Collection] = None
        self._collection_fetched = False
        self._search_url: Optional[str] = None
        self._search_url_fetched = False
        self._probe_cache: Dict[Tuple, Optional[_ProbeResult]] = {}

    def __repr__(self) -> str:
        return f"<{type(self).__name__} {self.collection_url!r}>"

    @functools.cached_property
    def _session(self) -> requests.Session:
        # Some STAC APIs (e.g. CDSE) rate-limit bursts of requests: allow a single, quick retry.
        retry = _QuickRetry(
            total=1,
            connect=0,
            read=0,
            backoff_factor=0,
            status_forcelist=DEFAULT_RETRY_FORCELIST,
            allowed_methods=Retry.DEFAULT_ALLOWED_METHODS.union({"POST"}),
            raise_on_status=False,
        )
        return session_with_retries(retry=retry)

    def _request_json(self, method: str, url: str, **kwargs) -> Optional[dict]:
        try:
            response = self._session.request(
                method, url, timeout=self.timeout, headers={"Accept": "application/json"}, **kwargs
            )
            response.raise_for_status()
            data = response.json()
            return data if isinstance(data, dict) else None
        except Exception as e:
            _log.debug(f"Size estimation: failed to get {url!r}: {e!r}")
            return None

    @property
    def collection(self) -> Optional[pystac.Collection]:
        if not self._collection_fetched:
            self._collection_fetched = True
            if data := self._request_json("GET", self.collection_url):
                try:
                    self._collection = pystac.Collection.from_dict(data, href=self.collection_url)
                except Exception as e:
                    _log.debug(f"Size estimation: {self.collection_url!r} is not a valid STAC collection: {e!r}")
        return self._collection

    @property
    def search_url(self) -> Optional[str]:
        """URL of the STAC API item search endpoint (to POST to), if advertised by the API root document."""
        if not self._search_url_fetched:
            self._search_url_fetched = True
            try:
                self._search_url = self._discover_search_url()
            except Exception as e:
                _log.debug(f"Size estimation: failed to discover search endpoint: {e!r}")
        return self._search_url

    def _discover_search_url(self) -> Optional[str]:
        collection = self.collection
        root_link = collection.get_root_link() if collection else None
        root_url = root_link.get_absolute_href() if root_link else None
        if not root_url:
            return None
        # Process-wide cache: collections typically share the same root,
        # and some APIs strictly rate-limit (bursts of) requests.
        if root_url not in _search_url_cache:
            root_data = self._request_json("GET", root_url)
            if not root_data:
                # Don't cache failures (e.g. due to rate limiting), only per estimator.
                return None
            _search_url_cache[root_url] = self._search_url_from_root(root_data, root_url)
        return _search_url_cache[root_url]

    @staticmethod
    def _search_url_from_root(root_data: dict, root_url: str) -> Optional[str]:
        conforms_to = root_data.get("conformsTo")
        if conforms_to and not any("item-search" in c for c in conforms_to if isinstance(c, str)):
            return None
        root = pystac.Catalog.from_dict(root_data, href=root_url)
        search_links = root.get_links("search")
        # Prefer POST: more robust handling of `fields` and other (complex) parameters
        post_links = [link for link in search_links if str(link.extra_fields.get("method", "GET")).upper() == "POST"]
        return next((link.get_absolute_href() for link in post_links + search_links), None)

    def _finest_grid(self) -> Optional[Tuple[Optional[str], _Grid]]:
        """
        Finest grid over all item assets (or else from the summaries) according to the collection metadata,
        together with the key of the corresponding item asset (if any).

        Note: this is not specific to a subset of bands,
        so it can over-estimate the number of pixels for cubes with only coarser bands.
        """
        collection = self.collection
        if not collection:
            return None
        grids: List[Tuple[Optional[str], _Grid]] = []
        for key, asset in self._item_assets().items():
            if isinstance(asset, dict) and (grid := _grid_from_properties(asset)):
                grids.append((key, grid))
        if not grids:
            summaries = collection.summaries.to_dict()
            gsd = summaries.get("gsd")
            if values := [v for v in map(_positive_number, gsd if isinstance(gsd, list) else [gsd]) if v]:
                grids.append((None, _Grid(min(values), min(values), crs=None)))
        return _finest(grids)

    def _item_assets(self) -> dict:
        item_assets = self.collection.extra_fields.get("item_assets") if self.collection else None
        return item_assets if isinstance(item_assets, dict) else {}

    def _probe_asset_keys(self) -> Optional[List[str]]:
        """
        Keys of the assets to get the (`proj`) grid info for in the search probe:
        the finest asset according to the collection's `item_assets` if possible,
        otherwise all (data) assets from `item_assets` (if any, otherwise ``None``).
        """
        finest = self._finest_grid()
        if finest and finest[0]:
            return [finest[0]]
        item_assets = self._item_assets()
        if not item_assets:
            return None
        data_keys = [k for k, a in item_assets.items() if isinstance(a, dict) and "data" in (a.get("roles") or [])]
        return (data_keys or list(item_assets.keys()))[:_MAX_PROBE_ASSET_KEYS]

    def _item_grid(self, probe: _ProbeResult) -> Optional[_Grid]:
        """Finest pixel grid (with origin) of the first item (of the probe) that has `proj:transform` info."""
        keys = self._probe_asset_keys()
        for feature in probe.features:
            props = feature.get("properties")
            item_crs = _crs_from_proj_properties(props) if isinstance(props, dict) else None
            assets = feature.get("assets")
            assets = assets if isinstance(assets, dict) else {}
            grids = [
                (k, grid)
                for k, a in assets.items()
                if (keys is None or k in keys)
                and isinstance(a, dict)
                and "proj:transform" in a
                and (grid := _grid_from_properties(a, crs=item_crs, with_origin=True))
                and grid.crs is not None
            ]
            if finest := _finest(grids):
                return finest[1]
            # Fallback: item level `proj:transform` (applying to all assets that don't override it)
            if (
                isinstance(props, dict)
                and (grid := _grid_from_properties(props, with_origin=True))
                and grid.crs is not None
                and grid.origin is not None
            ):
                return grid
        return None

    def _probe(self, bounds: Optional[Bounds], datetime: Optional[Interval]) -> Optional[_ProbeResult]:
        """
        Single capped item search request (so no paging through the full result set)
        to get the number of matching items and the native CRS of the data.
        """
        key = (bounds, datetime)
        if key not in self._probe_cache:
            self._probe_cache[key] = self._do_probe(bounds=bounds, datetime=datetime)
        return self._probe_cache[key]

    def _do_probe(self, *, bounds: Optional[Bounds], datetime: Optional[Interval]) -> Optional[_ProbeResult]:
        collection = self.collection
        search_url = self.search_url
        if not (collection and search_url):
            return None
        fields = [
            "properties.datetime",
            "properties.start_datetime",
            "properties.proj:code",
            "properties.proj:epsg",
            "properties.proj:transform",
        ]
        asset_keys = self._probe_asset_keys()
        if asset_keys is None:
            fields.append("assets")
        else:
            fields += [f"assets.{k}.{p}" for k in asset_keys for p in ["proj:transform", "proj:code", "proj:epsg"]]
        body: Dict[str, Any] = {"collections": [collection.id], "limit": self.limit, "fields": {"include": fields}}
        if bounds:
            body["bbox"] = list(bounds)
        if datetime:
            body["datetime"] = "/".join(_rfc3339(d) for d in datetime)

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
        self, *, bbox: BBoxDict, datetime: Optional[Interval] = None, fallback_grid: Optional[_Grid] = None
    ) -> Optional[Tuple[int, int]]:
        """
        Estimate the number of pixels along x and y of a bounding box (``west > east`` is allowed
        for lon/lat boxes crossing the antimeridian) on the (native) pixel grid of the collection.

        :param fallback_grid: grid (with CRS) to use when the STAC metadata only provides
            a resolution in meters (`gsd`) or nothing at all (e.g. from the openEO collection's dimension `step`).
        """
        bounds = _bbox_to_wgs84(bbox)
        probe = self._probe(bounds, datetime) if bounds else None
        # Preferably use the actual pixel grid of the (first) matching item
        grid = self._item_grid(probe) if probe and pyproj is not None else None
        if grid is None:
            found = self._finest_grid()
            if fallback_grid is not None and (not found or found[1].crs is None):
                found = (None, fallback_grid)
            if not found:
                return None
            grid = found[1]
            if grid.crs is None and pyproj is not None and probe and (crs := self._probe_crs(probe)) is not None:
                # Resolution in meters (e.g. STAC `gsd`): relate it to the native CRS of the items (e.g. UTM zone).
                grid = _grid_with_native_crs(grid, crs)
        return _spatial_pixel_counts(bbox, grid)

    @_contain_errors
    def estimate_temporal_dimension_size(self, *, bbox: BBoxDict, datetime: Optional[Interval] = None) -> Optional[int]:
        """
        Estimate the number of items (observations) for given bounding box and temporal interval,
        with a single (capped) item search request.
        """
        bounds = _bbox_to_wgs84(bbox)
        probe = self._probe(bounds, datetime) if bounds else None
        if probe is None:
            return None
        page_size = len(probe.features)
        # Observations are counted as distinct days (e.g. multiple tiles of the same pass are one observation),
        # ignoring items with a datetime outside the requested interval (end exclusive, per openEO semantics).
        start, end = (_parse_datetime(d) for d in (datetime or (None, None)))
        item_days = [d.date() for d in map(_item_datetime, probe.features) if d]
        if not item_days:
            # No usable datetimes: fall back on number of items
            return probe.number_matched if probe.number_matched is not None else page_size
        in_interval = [
            d.date()
            for d in map(_item_datetime, probe.features)
            if d and (start is None or start <= d) and (end is None or d < end)
        ]
        days = set(in_interval)
        if probe.number_matched is not None and probe.number_matched > page_size > 0:
            # Only a partial page: extrapolate with the number of items per day,
            # ignoring the last day of the page (which might be cut off by the page boundary).
            complete = [d for d in in_interval if d != item_days[-1]]
            if complete:
                items_per_day = len(complete) / len(set(complete))
                out_of_interval = page_size - len(in_interval)
                return round((probe.number_matched - out_of_interval) / items_per_day)
            return round(len(days) * probe.number_matched / page_size)
        # Possibly just a lower bound when there are more pages (without `numberMatched`)
        return len(days)


def _concrete_bbox(x: SpatialDimension, y: SpatialDimension) -> Optional[BBoxDict]:
    """Bounding box of the spatial dimensions, if their extents are concrete (and in the same CRS)."""
    if normalize_crs_or_passthrough(x.crs) != normalize_crs_or_passthrough(y.crs):
        return None
    extents = [x.extent, y.extent]
    if all(isinstance(e, (list, tuple)) and len(e) == 2 for e in extents) and all(
        isinstance(v, (int, float)) and not isinstance(v, bool) for e in extents for v in e
    ):
        return BBoxDict(west=x.extent[0], east=x.extent[1], south=y.extent[0], north=y.extent[1], crs=x.crs)
    return None


def _grid_from_steps(x: SpatialDimension, y: SpatialDimension) -> Optional[_Grid]:
    """Grid from the `step` (resolution) of the spatial dimensions (e.g. from openEO collection metadata), if any."""
    crs = normalize_crs_or_passthrough(x.crs)
    x_res, y_res = _positive_number(x.step), _positive_number(y.step)
    if x_res and y_res and crs is not None and crs == normalize_crs_or_passthrough(y.crs):
        return _Grid(x_res, y_res, crs=crs)
    return None


def _bbox_from_spatial_extent(spatial_extent: Any) -> Optional[BBoxDict]:
    """Bounding box from a `spatial_extent` argument (of `load_collection`/`load_stac`), if it is a plain bbox."""
    if isinstance(spatial_extent, dict) and (bbox := BBoxDict.try_from_dict(spatial_extent)):
        return bbox if "crs" in bbox else BBoxDict(**bbox, crs=4326)
    return None


def with_estimated_dimension_sizes(
    metadata: CubeMetadata, estimator: StacSizeEstimator, *, spatial_extent: Any = None
) -> CubeMetadata:
    """
    Get cube metadata where the spatial and temporal dimensions (that do not have a size yet)
    are annotated with lazily evaluated size estimates, based on the given STAC size estimator
    and the current extents of the dimensions.

    :param spatial_extent: (optional) spatial extent the cube was loaded with,
        as fallback when the extents of the spatial dimensions are not concrete
        (e.g. when they could not be filtered client-side because of a different CRS).
    """
    if not metadata._dimensions:
        return metadata
    x = y = None
    if isinstance(metadata._spatial_dimensions, SpatialDimensionsXY):
        x, y = metadata._spatial_dimensions
    t = metadata._temporal_dimension

    bbox = (_concrete_bbox(x, y) if x and y else None) or _bbox_from_spatial_extent(spatial_extent)
    step_grid = _grid_from_steps(x, y) if x and y else None
    datetime = None
    if t and isinstance(t.extent, (list, tuple)) and len(t.extent) == 2:
        datetime = tuple(t.extent)

    @functools.lru_cache(maxsize=None)
    def spatial_sizes() -> Tuple[Optional[int], Optional[int]]:
        sizes = estimator.estimate_spatial_dimension_sizes(bbox=bbox, datetime=datetime, fallback_grid=step_grid)
        return sizes or (None, None)

    sizes: Dict[int, Any] = {id(d): 0 for d in [x, y, t] if d is not None and isinstance(d.extent, _EmptyExtent)}
    if bbox:
        if x is not None:
            sizes.setdefault(id(x), EstimatedSize(lambda: spatial_sizes()[0]))
        if y is not None:
            sizes.setdefault(id(y), EstimatedSize(lambda: spatial_sizes()[1]))
        if t is not None and datetime is not None:
            sizes.setdefault(
                id(t), EstimatedSize(lambda: estimator.estimate_temporal_dimension_size(bbox=bbox, datetime=datetime))
            )

    dimensions = [
        d._with_size(sizes[id(d)]) if id(d) in sizes and getattr(d, "size", None) is None else d
        for d in metadata._dimensions
    ]
    return metadata._clone_and_update(dimensions=dimensions)
