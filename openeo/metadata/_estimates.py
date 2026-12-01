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

import functools
import logging
import math
from typing import Any, Dict, List, NamedTuple, Optional, Tuple

import pystac
import requests

from openeo.metadata import (
    CubeMetadata,
    EstimatedSize,
    SpatialDimension,
    SpatialDimensionsXY,
)
from openeo.metadata._extents import _EmptyExtent
from openeo.util import BBoxDict, normalize_crs_or_passthrough, pyproj

_log = logging.getLogger(__name__)

DEFAULT_PROBE_LIMIT = 25
DEFAULT_TIMEOUT = 2.0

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


class _ProbeResult(NamedTuple):
    """Outcome of a single (capped) item search request"""

    number_matched: Optional[int]
    # Number of items in the (capped) response page
    page_size: int
    # Native CRS found in the returned items (for the finest asset), if any
    crs: Any = None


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


def _grid_from_properties(props: dict) -> Optional[_Grid]:
    """Pixel grid of an asset (definition), based on `proj:transform` or else `gsd`."""
    transform = props.get("proj:transform")
    if isinstance(transform, list) and len(transform) >= 5:
        x_res, y_res = _positive_number(abs(transform[0]) or None), _positive_number(abs(transform[4]) or None)
        if x_res and y_res:
            return _Grid(x_res, y_res, crs=_crs_from_proj_properties(props))
    if gsd := _positive_number(props.get("gsd")):
        return _Grid(gsd, gsd, crs=None)
    return None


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

    def _request_json(self, method: str, url: str, **kwargs) -> Optional[dict]:
        try:
            response = requests.request(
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
        root_data = self._request_json("GET", root_url) if root_url else None
        if not root_data:
            return None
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
        for key, asset in (collection.extra_fields.get("item_assets") or {}).items():
            if isinstance(asset, dict) and (grid := _grid_from_properties(asset)):
                grids.append((key, grid))
        if not grids:
            gsd = collection.summaries.to_dict().get("gsd")
            if values := [v for v in map(_positive_number, gsd if isinstance(gsd, list) else [gsd]) if v]:
                grids.append((None, _Grid(min(values), min(values), crs=None)))
        return min(grids, key=lambda g: min(g[1].x_resolution, g[1].y_resolution), default=None)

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
        finest = self._finest_grid()
        asset_key = finest[0] if finest else None
        fields = ["properties.datetime", "properties.proj:code", "properties.proj:epsg"]
        if asset_key:
            fields += [f"assets.{asset_key}.proj:code", f"assets.{asset_key}.proj:epsg"]
        body: Dict[str, Any] = {"collections": [collection.id], "limit": self.limit, "fields": {"include": fields}}
        if bounds:
            body["bbox"] = list(bounds)
        if datetime:
            body["datetime"] = "/".join(d or ".." for d in datetime)

        data = self._request_json("POST", search_url, json=body)
        if data is None or not isinstance(data.get("features"), list):
            return None
        features = [f for f in data["features"] if isinstance(f, dict)]

        matched = data.get("numberMatched")
        if matched is None and isinstance(data.get("context"), dict):
            matched = data["context"].get("matched")
        number_matched = matched if isinstance(matched, int) and not isinstance(matched, bool) else None

        crs = None
        for feature in features:
            asset = (feature.get("assets") or {}).get(asset_key) if asset_key else None
            props = feature.get("properties")
            crs = _crs_from_proj_properties(asset if isinstance(asset, dict) else {}) or _crs_from_proj_properties(
                props if isinstance(props, dict) else {}
            )
            if crs:
                break
        return _ProbeResult(number_matched=number_matched, page_size=len(features), crs=crs)

    @_contain_errors
    def estimate_spatial_dimension_sizes(
        self, *, bbox: BBoxDict, datetime: Optional[Interval] = None
    ) -> Optional[Tuple[int, int]]:
        """
        Estimate the number of pixels along x and y of a bounding box (``west > east`` is allowed
        for lon/lat boxes crossing the antimeridian) on the (native) pixel grid of the collection.
        """
        found = self._finest_grid()
        if not found:
            return None
        grid = found[1]
        if grid.crs is None and pyproj is not None:
            # Resolution in meters (e.g. STAC `gsd`): the native CRS (which typically depends on the item,
            # e.g. UTM zone) is needed to relate that to the bounding box, so look it up in the items.
            bounds = _bbox_to_wgs84(bbox)
            probe = self._probe(bounds, datetime) if bounds else None
            if probe and probe.crs is not None:
                grid = _grid_with_native_crs(grid, probe.crs)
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
        if probe.number_matched is not None:
            return probe.number_matched
        # Possibly just a lower bound when there are more pages
        return probe.page_size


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


def with_estimated_dimension_sizes(metadata: CubeMetadata, estimator: StacSizeEstimator) -> CubeMetadata:
    """
    Get cube metadata where the spatial and temporal dimensions (that do not have a size yet)
    are annotated with lazily evaluated size estimates, based on the given STAC size estimator
    and the current extents of the dimensions.
    """
    if not metadata._dimensions:
        return metadata
    x = y = None
    if isinstance(metadata._spatial_dimensions, SpatialDimensionsXY):
        x, y = metadata._spatial_dimensions
    t = metadata._temporal_dimension

    bbox = _concrete_bbox(x, y) if x and y else None
    datetime = None
    if t and isinstance(t.extent, (list, tuple)) and len(t.extent) == 2:
        datetime = tuple(t.extent)

    @functools.lru_cache(maxsize=None)
    def spatial_sizes() -> Tuple[Optional[int], Optional[int]]:
        return estimator.estimate_spatial_dimension_sizes(bbox=bbox, datetime=datetime) or (None, None)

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
