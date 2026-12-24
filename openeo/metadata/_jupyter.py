"""
HTML rendering helpers for metadata models (e.g. ``CubeMetadata``), used for Jupyter's ``_repr_html_``.

Kept in a separate module (instead of directly in ``openeo.metadata``) to keep the core metadata
data model free of rendering/presentation concerns.
"""

from __future__ import annotations

import functools
import html
from typing import List

from openeo.metadata import (
    BandDimension,
    Dimension,
    SpatialDimension,
    TemporalDimension,
    _EstimatedSize,
)


class _Html(str):
    """String that is already valid HTML: should not be escaped (again)."""


def td(text: str, *, text_align: str | None = "left", element: str = "td") -> str:
    css = f"text-align: {text_align};" if text_align else ""
    attrs = f' style="{css}"' if css else ""
    if not isinstance(text, _Html):
        text = html.escape(text)
    return f"<{element}{attrs}>{text}</{element}>"


th = functools.partial(td, element="th")


def _size_html(size: int | _EstimatedSize | None) -> str | _Html:
    """
    HTML for dimension size: exact (int), approximate (with "≈" prefix) or unknown ("?"),
    the latter two with an explanatory tooltip.
    """
    if isinstance(size, int):
        return f"{size:,}"
    elif isinstance(size, _EstimatedSize) and size.value is not None:
        tooltip = "Estimate, based on quick STAC metadata probing (actual size may differ)"
        return _Html(f'<abbr title="{tooltip}">{size}</abbr>')
    else:
        # Unknown/unspecified size
        return _Html('<abbr title="Unknown size">?</abbr>')


def repr_html_dimensions(dimensions: List[Dimension]) -> str:
    """
    Render a compact HTML table with an overview of cube dimensions
    (name, type, size, labels/extent), based on available (client-side) metadata.
    """
    header = ["Dimension", "Type", "Size", "Labels / Extent"]
    rows = []
    for dim in dimensions:
        row = [dim.name, str(dim.type)]
        if isinstance(dim, BandDimension):
            labels = ", ".join(str(name) if name else "?" for name in dim.band_names)
            prefix = "bands: " if dim.order_known else "bands (order unknown): "
            row.extend([str(len(dim.bands)), prefix + labels])
        elif isinstance(dim, SpatialDimension):
            row.extend([_size_html(dim.size), f"extent: {repr(dim.extent)}"])
        elif isinstance(dim, TemporalDimension):
            row.extend([_size_html(dim.size), f"extent: {repr(dim.extent)}"])
        else:
            row.extend([_size_html(None), ""])
        rows.append("<tr>" + "".join(td(c) for c in row) + "</tr>")

    thead = "<tr>" + "".join(th(c) for c in header) + "</tr>"
    tbody = "".join(rows)

    return f"""<table>
            <thead>{thead}</thead>
            <tbody>{tbody}</tbody>
        </table>"""
