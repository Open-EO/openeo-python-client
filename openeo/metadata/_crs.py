"""
Helpers for (best-effort) client-side handling of coordinate reference systems (CRS) in metadata,
leveraging the optional ``pyproj`` dependency where necessary.
"""

from __future__ import annotations

import logging
import math
from typing import Any, Optional, Tuple

from openeo.util import normalize_crs_or_passthrough, pyproj, repr_truncate

_log = logging.getLogger(__name__)

# Bounds as (west, south, east, north) tuple
Bounds = Tuple[float, float, float, float]


def is_auto_utm_crs(crs: Any) -> bool:
    """
    Is given CRS the special "auto UTM" CRS ("AUTO:42001"),
    e.g. as string or as PROJJSON object (with id "OGC:Auto42001")?
    """
    return crs == "AUTO:42001" or "Auto42001" in str(crs)


def auto_utm_epsg(*, lon: float, lat: float) -> int:
    """EPSG code of the UTM zone containing given lon/lat coordinates (like openEO backends resolve "AUTO:42001")."""
    zone = math.floor((lon + 180.0) / 6.0) % 60 + 1
    return (32600 if lat >= 0 else 32700) + zone


def reproject_bounds(bounds: Bounds, *, source_crs: Any, target_crs: Any) -> Optional[Bounds]:
    """
    Reproject bounds (west, south, east, north) from source to target CRS,
    as (densified) envelope in the target CRS.

    :return: reprojected bounds, or ``None`` when reprojection is not possible
        (e.g. ``pyproj`` is not available, or unsupported CRS).
    """
    if normalize_crs_or_passthrough(source_crs) == normalize_crs_or_passthrough(target_crs):
        return bounds
    if pyproj is None:
        return None
    try:
        transformer = pyproj.Transformer.from_crs(source_crs, target_crs, always_xy=True)
        reprojected = transformer.transform_bounds(*bounds)
    except pyproj.exceptions.ProjError as e:
        _log.debug(
            f"Failed to reproject {bounds} from {repr_truncate(source_crs)} to {repr_truncate(target_crs)}: {e!r}"
        )
        return None
    if not all(math.isfinite(v) for v in reprojected):
        return None
    return reprojected
