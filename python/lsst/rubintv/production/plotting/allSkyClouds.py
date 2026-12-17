# This file is part of rubintv_production.
#
# Developed for the LSST Data Management System.
# This product includes software developed by the LSST Project
# (https://www.lsst.org).
# See the COPYRIGHT file at the top-level directory of this distribution
# for details of code ownership.
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with this program.  If not, see <https://www.gnu.org/licenses/>.

"""Plots for the all-sky cloud monitor.

Sky panels share one frame: an equidistant polar projection of the sky as
seen from below, zenith at the centre, the horizon at the edge, north up and
east left. Every panel is drawn on a dark surface for night-time viewing.
"""

from __future__ import annotations

__all__ = [
    "makePolarSkyGrid",
    "getPolarPixelCoords",
    "resampleToPolar",
    "getCellValuesOnGrid",
    "plotSkyImage",
    "plotExtinctionMap",
    "plotCloudTimeline",
    "makeContactSheet",
]

from datetime import datetime
from typing import Callable

import healpy as hp
import matplotlib.dates as mdates
import numpy as np
from matplotlib.axes import Axes
from matplotlib.colors import LinearSegmentedColormap
from matplotlib.figure import Figure
from matplotlib.lines import Line2D
from matplotlib.patches import Patch

SURFACE = "#191919"
INK = "#efefef"
INK_SECONDARY = "#9c9c9c"
GRID = "#474747"
DETECTED_COLOUR = "#338ced"
MISSED_COLOUR = "#e76624"
LINE_COLOUR = "#338ced"
EXTINCTION_CMAP = LinearSegmentedColormap.from_list(
    "extinction",
    ["#0e3d7e", "#1757ac", "#2370cd", "#338ced", "#6aabf1", "#9dc8f7", "#cce3fd"],
)
EXTINCTION_MAX = 2.0
MIN_INDEX_ALT = 20.0
MAX_TIMELINE_GAP_MINUTES = 10.0

Projector = Callable[[np.ndarray, np.ndarray], tuple[np.ndarray, np.ndarray]]


def makePolarSkyGrid(size: int) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Get the altitude and azimuth of every pixel of a polar sky image.

    Parameters
    ----------
    size : `int`
        Width and height of the square image, in pixels.

    Returns
    -------
    alt : `numpy.ndarray`
        Altitude of each pixel, in degrees: 90 at the centre, 0 at the edge
        of the inscribed circle.
    az : `numpy.ndarray`
        Azimuth of each pixel, in degrees, north 0 (up) and east 90 (left).
    inside : `numpy.ndarray`
        True for the pixels on or above the horizon.
    """
    centre = (size - 1) / 2
    rows, cols = np.mgrid[:size, :size]
    dx = cols - centre
    dy = centre - rows
    radius = np.hypot(dx, dy) / centre
    alt = 90.0 - 90.0 * radius
    az = np.degrees(np.arctan2(-dx, dy)) % 360
    return alt, az, radius <= 1


def getPolarPixelCoords(
    alt: np.ndarray | float, az: np.ndarray | float, size: int
) -> tuple[np.ndarray, np.ndarray]:
    """Get the pixel coordinates of sky positions in a polar sky image.

    The inverse of `makePolarSkyGrid`.

    Parameters
    ----------
    alt : `numpy.ndarray` or `float`
        Altitude, in degrees.
    az : `numpy.ndarray` or `float`
        Azimuth, in degrees, north 0 and east 90.
    size : `int`
        Width and height of the square image, in pixels.

    Returns
    -------
    x : `numpy.ndarray`
        Column coordinate of each position.
    y : `numpy.ndarray`
        Row coordinate of each position, increasing downwards.
    """
    centre = (size - 1) / 2
    radius = (90.0 - np.asarray(alt, dtype=float)) / 90.0 * centre
    azRad = np.radians(np.asarray(az, dtype=float))
    return centre - radius * np.sin(azRad), centre - radius * np.cos(azRad)


def resampleToPolar(
    image: np.ndarray,
    projector: Projector,
    alt: np.ndarray,
    az: np.ndarray,
    inside: np.ndarray,
    binning: int = 2,
) -> np.ndarray:
    """Resample a camera image onto a polar sky grid.

    The image is block-averaged by ``binning`` first, so that stars are not
    lost when the output has fewer pixels than the camera.

    Parameters
    ----------
    image : `numpy.ndarray`
        The camera image.
    projector : `Callable`
        Maps (alt, az) arrays in degrees to (x, y) pixel coordinates in
        ``image``.
    alt : `numpy.ndarray`
        Altitude of each output pixel, from `makePolarSkyGrid`.
    az : `numpy.ndarray`
        Azimuth of each output pixel, from `makePolarSkyGrid`.
    inside : `numpy.ndarray`
        Output pixels to fill, from `makePolarSkyGrid`.
    binning : `int`, optional
        Block-average factor applied to ``image`` before sampling.

    Returns
    -------
    polar : `numpy.ndarray`
        The resampled image, NaN outside the horizon and off the camera.
    """
    import cv2

    ny, nx = (image.shape[0] // binning) * binning, (image.shape[1] // binning) * binning
    binned = (
        image[:ny, :nx]
        .reshape(ny // binning, binning, nx // binning, binning)
        .mean(axis=(1, 3))
        .astype(np.float32)
    )
    x, y = projector(alt[inside], az[inside])
    offset = (binning - 1) / 2
    mapX = np.full(alt.shape, -1.0, np.float32)
    mapY = np.full(alt.shape, -1.0, np.float32)
    mapX[inside] = (np.asarray(x) - offset) / binning
    mapY[inside] = (np.asarray(y) - offset) / binning
    return cv2.remap(binned, mapX, mapY, cv2.INTER_LINEAR, borderMode=cv2.BORDER_CONSTANT, borderValue=np.nan)


def getCellValuesOnGrid(
    cellValues: np.ndarray,
    alt: np.ndarray,
    az: np.ndarray,
    inside: np.ndarray,
    minAlt: float = MIN_INDEX_ALT,
) -> np.ndarray:
    """Paint HEALPix cell values in horizon coordinates onto a sky grid.

    Parameters
    ----------
    cellValues : `numpy.ndarray`
        One value per HEALPix cell, ring order, theta the zenith angle and
        phi the azimuth.
    alt : `numpy.ndarray`
        Altitude of each pixel, from `makePolarSkyGrid`.
    az : `numpy.ndarray`
        Azimuth of each pixel, from `makePolarSkyGrid`.
    inside : `numpy.ndarray`
        Pixels on or above the horizon, from `makePolarSkyGrid`.
    minAlt : `float`, optional
        Pixels below this altitude are left empty.

    Returns
    -------
    grid : `numpy.ndarray`
        The cell value at each pixel, NaN where there is none.
    """
    nside = hp.npix2nside(len(cellValues))
    grid = np.full(alt.shape, np.nan, np.float32)
    use = inside & (alt >= minAlt)
    pixels = hp.ang2pix(nside, np.radians(90.0 - alt[use]), np.radians(az[use]))
    grid[use] = np.asarray(cellValues, dtype=np.float32)[pixels]
    return grid


def _getStateSpans(
    dates: np.ndarray, states: list[str | None], maxGap: float
) -> list[tuple[float, float, str | None]]:
    """Get the time spans of runs of the same state.

    Each frame's state spans halfway to its neighbours, or half a minute
    either side across a gap larger than ``maxGap``, so the strip is solid
    however sparse the frames are, and only real gaps are left empty.
    """
    halfFrame = 0.5 / (24 * 60)
    spans: list[tuple[float, float, str | None]] = []
    for i, (date, state) in enumerate(zip(dates, states)):
        before = dates[i] - dates[i - 1] if i > 0 else np.inf
        after = dates[i + 1] - dates[i] if i < len(dates) - 1 else np.inf
        start = date - (before / 2 if before <= maxGap else halfFrame)
        end = date + (after / 2 if after <= maxGap else halfFrame)
        if spans and spans[-1][2] == state and np.isclose(spans[-1][1], start):
            spans[-1] = (spans[-1][0], end, state)
        else:
            spans.append((start, end, state))
    return spans


def _breakAtGaps(dates: np.ndarray, values: np.ndarray, maxGap: float) -> tuple[np.ndarray, np.ndarray]:
    gaps = np.flatnonzero(np.diff(dates) > maxGap) + 1
    return np.insert(dates, gaps, dates[gaps] - maxGap / 2), np.insert(values, gaps, np.nan)


def _makeSkyFigure(size: int) -> tuple[Figure, Axes]:
    pad = round(0.05 * size)
    width = size + 2 * pad
    fig = Figure(figsize=(width / 100, (width + 60) / 100), dpi=100, facecolor=SURFACE)
    ax = fig.add_axes((0.0, 0.0, 1.0, width / (width + 60)))
    ax.set_facecolor(SURFACE)
    ax.set_xlim(-0.5 - pad, size - 0.5 + pad)
    ax.set_ylim(size - 0.5 + pad, -0.5 - pad)
    ax.set_axis_off()
    return fig, ax


def _drawSkyFurniture(ax: Axes, size: int, moonAlt: float | None = None, moonAz: float | None = None) -> None:
    azGrid = np.linspace(0, 360, 361)
    for alt in (0, 30, 60):
        x, y = getPolarPixelCoords(np.full_like(azGrid, alt), azGrid, size)
        ax.plot(x, y, color=GRID, lw=0.8 if alt else 1.2, ls="-" if alt == 0 else ":")
    for label, az in (("N", 0), ("E", 90), ("S", 180), ("W", 270)):
        x, y = getPolarPixelCoords(-4.0, az, size)
        ax.text(
            float(x),
            float(y),
            label,
            color=INK_SECONDARY,
            fontsize=13,
            ha="center",
            va="center",
            weight="bold",
        )
    if moonAlt is not None and moonAz is not None and moonAlt > 0:
        x, y = getPolarPixelCoords(moonAlt, moonAz, size)
        ax.plot(x, y, "o", ms=14, mfc="none", mec=INK, mew=1.5)
        ax.text(float(x), float(y) + 18, "Moon", color=INK, fontsize=10, ha="center", va="top")


def _addTitle(fig: Figure, title: str, stateLabel: str | None, stateColour: str | None) -> None:
    fig.text(0.02, 0.985, title, color=INK, fontsize=12, ha="left", va="top")
    if stateLabel and stateColour:
        textColour = "#0b0b0b" if stateColour.lower() == "#fbb315" else "#ffffff"
        fig.text(
            0.98,
            0.985,
            stateLabel.upper(),
            color=textColour,
            fontsize=13,
            weight="bold",
            ha="right",
            va="top",
            bbox=dict(boxstyle="round,pad=0.35", fc=stateColour, ec="none"),
        )


def plotSkyImage(
    image: np.ndarray,
    projector: Projector,
    filename: str,
    *,
    title: str,
    stateLabel: str | None = None,
    stateColour: str | None = None,
    starAlt: np.ndarray | None = None,
    starAz: np.ndarray | None = None,
    starDetected: np.ndarray | None = None,
    starLabel: str = "Catalogue stars",
    moonAlt: float | None = None,
    moonAz: float | None = None,
    size: int = 900,
) -> None:
    """Plot the camera image on the polar sky grid and save it.

    Parameters
    ----------
    image : `numpy.ndarray`
        The black-subtracted camera image.
    projector : `Callable`
        Maps (alt, az) arrays in degrees to (x, y) pixel coordinates in
        ``image``.
    filename : `str`
        The file to write.
    title : `str`
        The title, written top left.
    stateLabel : `str`, optional
        The sky state, written top right in a chip of ``stateColour``.
    stateColour : `str`, optional
        The colour of the sky state chip.
    starAlt : `numpy.ndarray`, optional
        Altitude of the catalogue stars to mark, in degrees.
    starAz : `numpy.ndarray`, optional
        Azimuth of the catalogue stars to mark, in degrees.
    starDetected : `numpy.ndarray`, optional
        Whether each catalogue star was detected.
    starLabel : `str`, optional
        The title of the star markers' legend.
    moonAlt : `float`, optional
        Altitude of the moon, in degrees.
    moonAz : `float`, optional
        Azimuth of the moon, in degrees.
    size : `int`, optional
        Width of the sky panel, in pixels.
    """
    alt, az, inside = makePolarSkyGrid(size)
    polar = resampleToPolar(image, projector, alt, az, inside)
    finite = np.isfinite(polar)
    if finite.any():
        low, high = np.percentile(polar[finite], (1.0, 99.7))
        scaled = np.clip((polar - low) / max(high - low, 1e-6), 0, 1)
        polar = np.arcsinh(10 * scaled) / np.arcsinh(10)

    fig, ax = _makeSkyFigure(size)
    ax.imshow(polar, cmap="gray", vmin=0, vmax=1, interpolation="nearest")
    _drawSkyFurniture(ax, size, moonAlt, moonAz)
    if starAlt is not None and starAz is not None and starDetected is not None and len(starAlt):
        x, y = getPolarPixelCoords(starAlt, starAz, size)
        detected = np.asarray(starDetected, dtype=bool)
        ax.plot(x[detected], y[detected], "o", ms=8, mfc="none", mec=DETECTED_COLOUR, mew=1.0)
        ax.plot(x[~detected], y[~detected], "o", ms=8, mfc="none", mec=MISSED_COLOUR, mew=1.4)
        handles = [
            Line2D([], [], ls="none", marker="o", ms=8, mfc="none", mec=DETECTED_COLOUR, label="detected"),
            Line2D([], [], ls="none", marker="o", ms=8, mfc="none", mec=MISSED_COLOUR, label="missed"),
        ]
        legend = ax.legend(
            handles=handles,
            title=starLabel,
            loc="lower left",
            frameon=False,
            fontsize=10,
            title_fontsize=10,
        )
        for text in legend.get_texts() + [legend.get_title()]:
            text.set_color(INK_SECONDARY)
    _addTitle(fig, title, stateLabel, stateColour)
    fig.savefig(filename, facecolor=SURFACE)


def plotExtinctionMap(
    extinctionCells: np.ndarray,
    filename: str,
    *,
    title: str,
    stateLabel: str | None = None,
    stateColour: str | None = None,
    summary: str | None = None,
    moonAlt: float | None = None,
    moonAz: float | None = None,
    size: int = 900,
) -> None:
    """Plot a map of grey extinction per sky cell and save it.

    Parameters
    ----------
    extinctionCells : `numpy.ndarray`
        Extinction in magnitudes per HEALPix cell, horizon coordinates, ring
        order, NaN where it was not measured.
    filename : `str`
        The file to write.
    title : `str`
        The title, written top left.
    stateLabel : `str`, optional
        The sky state, written top right in a chip of ``stateColour``.
    stateColour : `str`, optional
        The colour of the sky state chip.
    summary : `str`, optional
        A line of headline numbers, written bottom left.
    moonAlt : `float`, optional
        Altitude of the moon, in degrees.
    moonAz : `float`, optional
        Azimuth of the moon, in degrees.
    size : `int`, optional
        Width of the sky panel, in pixels.
    """
    alt, az, inside = makePolarSkyGrid(size)
    grid = getCellValuesOnGrid(extinctionCells, alt, az, inside)

    fig, ax = _makeSkyFigure(size)
    mappable = ax.imshow(grid, cmap=EXTINCTION_CMAP, vmin=0, vmax=EXTINCTION_MAX, interpolation="nearest")
    x, y = getPolarPixelCoords(np.full(361, MIN_INDEX_ALT), np.linspace(0, 360, 361), size)
    ax.plot(x, y, color=INK_SECONDARY, lw=0.8)
    _drawSkyFurniture(ax, size, moonAlt, moonAz)

    cax = fig.add_axes((0.80, 0.06, 0.025, 0.25))
    colorbar = fig.colorbar(mappable, cax=cax, extend="max")
    colorbar.set_label("Extinction (mag)", color=INK_SECONDARY, fontsize=10)
    colorbar.ax.tick_params(colors=INK_SECONDARY, labelsize=9)
    colorbar.outline.set_edgecolor(GRID)  # type: ignore[operator]
    ax.legend(
        handles=[Patch(fc=SURFACE, ec=INK_SECONDARY, label="not measured")],
        loc="lower left",
        frameon=False,
        fontsize=10,
        labelcolor=INK_SECONDARY,
    )
    if summary:
        fig.text(0.02, 0.945, summary, color=INK_SECONDARY, fontsize=11, ha="left", va="top")
    _addTitle(fig, title, stateLabel, stateColour)
    fig.savefig(filename, facecolor=SURFACE)


def plotCloudTimeline(
    times: list[datetime],
    extinction: np.ndarray,
    cloudCover: np.ndarray,
    states: list[str | None],
    stateColours: dict[str, str],
    filename: str,
    *,
    title: str,
    extinctionThresholds: dict[str, float] | None = None,
) -> None:
    """Plot the night so far: sky state, extinction and cloud cover.

    Parameters
    ----------
    times : `list` [`datetime.datetime`]
        The UTC time of each frame.
    extinction : `numpy.ndarray`
        Whole-sky extinction of each frame, in magnitudes.
    cloudCover : `numpy.ndarray`
        Cloudy fraction of the sky in each frame, 0 to 1.
    states : `list` [`str` or `None`]
        The sky state of each frame, a key of ``stateColours`` or None.
    stateColours : `dict` [`str`, `str`]
        Colour of each sky state, in legend order.
    filename : `str`
        The file to write.
    title : `str`
        The figure title.
    extinctionThresholds : `dict` [`str`, `float`], optional
        Extinctions to mark with labelled reference lines, by label.
    """
    fig = Figure(figsize=(11, 5.5), dpi=100, facecolor=SURFACE)
    grid = fig.add_gridspec(3, 1, height_ratios=(0.35, 2, 2), hspace=0.12, top=0.86, bottom=0.11)
    stateAx = fig.add_subplot(grid[0])
    extAx = fig.add_subplot(grid[1], sharex=stateAx)
    coverAx = fig.add_subplot(grid[2], sharex=stateAx)

    order = np.argsort(np.array(times, dtype="datetime64[ns]"))
    dates = np.asarray(mdates.date2num([times[i] for i in order]))
    extinction = np.asarray(extinction, dtype=float)[order]
    cloudCover = np.asarray(cloudCover, dtype=float)[order]
    states = [states[i] for i in order]
    maxGap = MAX_TIMELINE_GAP_MINUTES / (24 * 60)
    for start, end, state in _getStateSpans(dates, states, maxGap):
        if state in stateColours:
            stateAx.broken_barh([(start, end - start)], (0, 1), facecolors=stateColours[state], linewidth=0)
    stateAx.set_ylim(0, 1)
    stateAx.set_yticks([])
    stateAx.legend(
        handles=[Patch(fc=colour, label=state) for state, colour in stateColours.items()],
        loc="lower left",
        bbox_to_anchor=(0.0, 1.15),
        ncol=len(stateColours),
        frameon=False,
        fontsize=10,
        labelcolor=INK_SECONDARY,
        handlelength=1.2,
    )

    extAx.plot(*_breakAtGaps(dates, extinction, maxGap), color=LINE_COLOUR, lw=2, marker="o", ms=2)
    extAx.set_ylabel("Extinction (mag)", color=INK_SECONDARY)
    finiteExt = extinction[np.isfinite(extinction)]
    thresholds = extinctionThresholds or {}
    top = max([1.0, *thresholds.values()]) * 1.15
    extAx.set_ylim(0, max(top, float(finiteExt.max()) * 1.1) if len(finiteExt) else top)
    for label, value in thresholds.items():
        extAx.axhline(value, color=INK_SECONDARY, lw=0.8, ls="--", zorder=1)
        extAx.text(
            1.005,
            value,
            label,
            transform=extAx.get_yaxis_transform(),
            color=INK_SECONDARY,
            fontsize=9,
            va="center",
            ha="left",
        )
    coverAx.plot(*_breakAtGaps(dates, 100 * cloudCover, maxGap), color=LINE_COLOUR, lw=2, marker="o", ms=2)
    coverAx.set_ylabel("Cloud cover (%)", color=INK_SECONDARY)
    coverAx.set_ylim(0, 100)
    coverAx.set_xlabel("UTC", color=INK_SECONDARY)
    spanHours = (dates[-1] - dates[0]) * 24 if len(dates) else 0.0
    if spanHours <= 3:
        coverAx.xaxis.set_major_locator(mdates.MinuteLocator(byminute=(0, 30)))
    else:
        coverAx.xaxis.set_major_locator(mdates.HourLocator(interval=1 if spanHours <= 10 else 2))
    coverAx.xaxis.set_major_formatter(mdates.DateFormatter("%H:%M"))

    for ax in (stateAx, extAx, coverAx):
        ax.set_facecolor(SURFACE)
        ax.tick_params(colors=INK_SECONDARY, labelsize=9)
        for spine in ax.spines.values():
            spine.set_color(GRID)
    for ax in (extAx, coverAx):
        ax.grid(True, color="#303030", lw=0.6)
    for ax in (stateAx, extAx):
        ax.tick_params(labelbottom=False)
    fig.text(0.07, 0.975, title, color=INK, fontsize=12, ha="left", va="top")
    fig.savefig(filename, facecolor=SURFACE)


def makeContactSheet(rows: list[list[str]], filename: str, panelWidth: int = 480) -> None:
    """Tile plot images into one image, one row of panels per list.

    Parameters
    ----------
    rows : `list` [`list` [`str`]]
        The image files of each row, left to right.
    filename : `str`
        The file to write.
    panelWidth : `int`, optional
        Width every panel is scaled to, in pixels; rows are as tall as their
        tallest panel.

    Raises
    ------
    ValueError
        Raised if there are no images.
    """
    from PIL import Image

    scaled = []
    for row in rows:
        scaledRow = []
        for imageFile in row:
            with Image.open(imageFile) as image:
                height = round(image.height * panelWidth / image.width)
                scaledRow.append(image.convert("RGB").resize((panelWidth, height), Image.Resampling.LANCZOS))
        if scaledRow:
            scaled.append(scaledRow)
    if not scaled:
        raise ValueError("No images to tile")
    heights = [max(panel.height for panel in panels) for panels in scaled]
    width = panelWidth * max(len(panels) for panels in scaled)
    sheet = Image.new("RGB", (width, sum(heights)), SURFACE)
    top = 0
    for panels, height in zip(scaled, heights):
        for column, panel in enumerate(panels):
            sheet.paste(panel, (column * panelWidth, top))
        top += height
    sheet.save(filename)
