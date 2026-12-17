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

"""Live cloud and transparency monitoring from the all-sky camera.

Follows the all-sky camera's raw frames as they arrive, reduces and scores
each one with the ``allsky_live`` module of lsst-so/rubin_allskycam, and
publishes per frame a sky image, a grey-extinction map and a row of the
night's metadata table. The row's sky state (clear, thin, thick or dark) is
what the frontend shows operators at a glance.

This is independent of the all-sky still and movie service in ``allSky.py``.
"""

from __future__ import annotations

__all__ = [
    "CloudBand",
    "CloudBandThresholds",
    "classifyCloudBand",
    "parseRawFilename",
    "getRawDirectory",
    "findRawFrames",
    "getExposureStartTai",
    "getMontageSlot",
    "makeMetadataRow",
    "importAllskyLive",
    "AllSkyCloudMonitor",
]

import importlib
import json
import logging
import math
import os
import re
import shutil
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum
from time import sleep
from types import ModuleType
from typing import TYPE_CHECKING, Any

import astropy.units as u  # type: ignore[import-untyped]
import numpy as np
from astropy.time import Time

from lsst.resources import ResourcePath
from lsst.summit.utils.dateTime import getCurrentDayObsInt

from .plotting.allSkyClouds import makeContactSheet, plotCloudTimeline, plotExtinctionMap, plotSkyImage
from .predicates import raiseIf
from .shardIo import writeMetadataShard
from .timedServices import TimedMetadataServer
from .uploaders import MultiUploader

if TYPE_CHECKING:
    from .locationConfig import LocationConfig

_LOG = logging.getLogger(__name__)

INSTRUMENT = "allsky_clouds"
METADATA_CHANNEL = "allsky_clouds_metadata"
RAW_FILENAME = re.compile(r"^asc(\d{2})(\d{2})(\d{2})(\d{4})\.(cr2|cr3)$", re.IGNORECASE)
RAW_LAYOUTS = ("lfa", "disk")
RAW_HEADER_BYTES = 1 << 18


class CloudBand(Enum):
    """The sky state shown to operators, from clear to opaque."""

    CLEAR = "clear"
    THIN = "thin"
    THICK = "thick"
    DARK = "dark"

    @property
    def colour(self) -> str:
        """The status colour of the state."""
        return _BAND_COLOURS[self]

    @property
    def cellFlag(self) -> str:
        """The frontend's table-cell flag for the state."""
        return _BAND_CELL_FLAGS[self]


_BAND_COLOURS = {
    CloudBand.CLEAR: "#0aac23",
    CloudBand.THIN: "#fbb315",
    CloudBand.THICK: "#f18a59",
    CloudBand.DARK: "#dc3c3d",
}
_BAND_CELL_FLAGS = {
    CloudBand.CLEAR: "ok",
    CloudBand.THIN: "warning",
    CloudBand.THICK: "bad",
    CloudBand.DARK: "bad",
}


@dataclass(frozen=True)
class CloudBandThresholds:
    """Boundaries between the sky states.

    The states follow the extinction scale of the rubin_allskycam analysis:
    below 0.2 mag the index has no skill (clear); thin cloud is
    non-photometric but observable; above 0.5 mag the extinction tracks
    LSSTCam's about 1:1 (thick); from about 1.5 mag in u and g wavefront
    sensing starts to fail (dark).

    Extinctions are the whole-sky grey extinction of the deep (Hipparcos
    V < 7.5) index, in magnitudes. Cloud indices are the standard
    (V < 5.5) index, the fraction of the expected bright stars not seen.
    They back up the extinction where it saturates (on a soft-focus camera
    it can stop short of the dark threshold under full cloud) or is missing.

    Attributes
    ----------
    thinExtinction : `float`
        Extinction at and above which the sky is thin.
    thickExtinction : `float`
        Extinction at and above which the sky is thick.
    darkExtinction : `float`
        Extinction at and above which the sky is dark.
    thinCloudIndex : `float`
        Cloud index at and above which the sky is thin, used only when there
        is no extinction measurement.
    thickCloudIndex : `float`
        Cloud index at and above which the sky is thick.
    darkCloudIndex : `float`
        Cloud index at and above which the sky is dark.
    """

    thinExtinction: float = 0.2
    thickExtinction: float = 0.5
    darkExtinction: float = 1.5
    thinCloudIndex: float = 0.1
    thickCloudIndex: float = 0.3
    darkCloudIndex: float = 0.8


def _getFinite(value: Any) -> float | None:
    """Get a value as a float, or None if it is missing or not finite."""
    if value is None:
        return None
    try:
        value = float(value)
    except (TypeError, ValueError):
        return None
    return value if math.isfinite(value) else None


def classifyCloudBand(
    extinction: float | None,
    cloudIndex: float | None,
    thresholds: CloudBandThresholds = CloudBandThresholds(),
) -> CloudBand | None:
    """Classify the sky state from a frame's cloud measurements.

    The deep extinction sets the state. The standard cloud index can only
    make it cloudier: it catches full cloud where the extinction saturates
    below the dark threshold. A frame without an extinction measurement
    falls back to the cloud index alone, which cannot see thin cloud.

    Parameters
    ----------
    extinction : `float`, optional
        The whole-sky deep extinction, in magnitudes.
    cloudIndex : `float`, optional
        The standard cloud index, 0 to 1.
    thresholds : `CloudBandThresholds`, optional
        The boundaries between the states.

    Returns
    -------
    band : `CloudBand` or `None`
        The sky state, or None if neither measurement is available.
    """
    ext = _getFinite(extinction)
    idx = _getFinite(cloudIndex)
    if ext is None and idx is None:
        return None
    if (idx is not None and idx >= thresholds.darkCloudIndex) or (
        ext is not None and ext >= thresholds.darkExtinction
    ):
        return CloudBand.DARK
    if (idx is not None and idx >= thresholds.thickCloudIndex) or (
        ext is not None and ext >= thresholds.thickExtinction
    ):
        return CloudBand.THICK
    if ext is not None:
        return CloudBand.THIN if ext >= thresholds.thinExtinction else CloudBand.CLEAR
    assert idx is not None
    return CloudBand.THIN if idx >= thresholds.thinCloudIndex else CloudBand.CLEAR


def parseRawFilename(filename: str) -> tuple[int, int] | None:
    """Get the dayObs and seqNum of an all-sky camera raw frame.

    Raw frames are named ``ascYYMMDDNNNN.cr2`` (or ``.cr3``), where YYMMDD is
    the dayObs and NNNN the seqNum.

    Parameters
    ----------
    filename : `str`
        The file name, with or without its directory.

    Returns
    -------
    dayObsSeqNum : `tuple` [`int`, `int`] or `None`
        The dayObs and seqNum, or None if the name is not a raw frame's.
    """
    match = RAW_FILENAME.match(os.path.basename(filename))
    if match is None:
        return None
    yy, mm, dd, seqNum, _ = match.groups()
    return int(f"20{yy}{mm}{dd}"), int(seqNum)


def getRawDirectory(root: ResourcePath, dayObs: int, layout: str) -> ResourcePath:
    """Get the directory holding a dayObs's raw frames.

    Parameters
    ----------
    root : `lsst.resources.ResourcePath`
        The root of the raw data.
    dayObs : `int`
        The dayObs.
    layout : `str`
        ``lfa`` for the LFA's ``YYYY/MM/DD/`` directories, or ``disk`` for
        the camera's ``utYYMMDD/`` directories.

    Returns
    -------
    directory : `lsst.resources.ResourcePath`
        The dayObs's directory.

    Raises
    ------
    ValueError
        Raised if the layout is unknown.
    """
    dayObsStr = str(dayObs)
    if layout == "lfa":
        relative = f"{dayObsStr[:4]}/{dayObsStr[4:6]}/{dayObsStr[6:]}/"
    elif layout == "disk":
        relative = f"ut{dayObsStr[2:]}/"
    else:
        raise ValueError(f"Unknown raw data layout {layout!r}, expected one of {RAW_LAYOUTS}")
    return root.join(relative, forceDirectory=True)


def findRawFrames(directory: ResourcePath, dayObs: int) -> dict[int, ResourcePath]:
    """Find a dayObs's raw frames in its directory.

    Parameters
    ----------
    directory : `lsst.resources.ResourcePath`
        The dayObs's directory, from `getRawDirectory`.
    dayObs : `int`
        The dayObs.

    Returns
    -------
    frames : `dict` [`int`, `lsst.resources.ResourcePath`]
        The raw frame of each seqNum.
    """
    frames: dict[int, ResourcePath] = {}
    if not directory.exists():
        return frames
    for dirPath, _, fileNames in directory.walk():
        for fileName in fileNames:
            parsed = parseRawFilename(fileName)
            if parsed is not None and parsed[0] == dayObs:
                frames[parsed[1]] = dirPath.join(fileName)
        break
    return frames


def getExposureStartTai(midTimeUtc: str, exposureTime: float) -> str:
    """Get the start of an exposure as a TAI ISOT string.

    Parameters
    ----------
    midTimeUtc : `str`
        The middle of the exposure, UTC, in ISOT format.
    exposureTime : `float`
        The exposure time, in seconds.

    Returns
    -------
    startTai : `str`
        The start of the exposure, TAI, in ISOT format.
    """
    return (Time(midTimeUtc, scale="utc") - exposureTime / 2 * u.s).tai.isot


def getMontageSlot(midTimeUtc: str, intervalMinutes: float) -> int:
    """Get the night montage slot of a frame: the index of the UTC interval
    of ``intervalMinutes`` that its mid-exposure falls in.

    Parameters
    ----------
    midTimeUtc : `str`
        The middle of the exposure, UTC, in ISOT format.
    intervalMinutes : `float`
        The length of a slot, in minutes.

    Returns
    -------
    slot : `int`
        The slot, counted from the Unix epoch.
    """
    seconds = datetime.fromisoformat(midTimeUtc).replace(tzinfo=timezone.utc).timestamp()
    return int(seconds // (intervalMinutes * 60))


def _roundOrNone(value: Any, digits: int) -> float | None:
    finite = _getFinite(value)
    return None if finite is None else round(finite, digits) + 0.0


def makeMetadataRow(
    rec: dict[str, Any], thresholds: CloudBandThresholds = CloudBandThresholds()
) -> dict[str, Any]:
    """Make a frame's row of the night's metadata table.

    Parameters
    ----------
    rec : `dict` [`str`, `Any`]
        The frame's record from ``allsky_live.LiveNight.process``.
    thresholds : `CloudBandThresholds`, optional
        The boundaries between the sky states.

    Returns
    -------
    row : `dict` [`str`, `Any`]
        The table row. ``_Sky state`` is the frontend's cell flag for the
        sky state and is absent when the state is unknown.
    """
    band = classifyCloudBand(rec.get("ext_deep"), rec.get("cloud_idx"), thresholds)
    cloudCover = _getFinite(rec.get("frac_sky_cloudy_deep"))
    row: dict[str, Any] = {
        "Date begin": getExposureStartTai(rec["t_mid"], rec["exptime"]),
        "Sky state": band.value if band else "unknown",
        "Extinction (mag)": _roundOrNone(rec.get("ext_deep"), 2),
        "Cloud cover (%)": None if cloudCover is None else round(100 * cloudCover),
        "Cloud index": _roundOrNone(rec.get("cloud_idx"), 2),
        "Deep cloud index": _roundOrNone(rec.get("cloud_idx_deep"), 2),
        "Zero point": _roundOrNone(rec.get("zp"), 2),
        "Zenith sky (ADU/s)": _roundOrNone(rec.get("sky_zenith_adu_s"), 2),
        "Stars detected": rec.get("n_det"),
        "Astrometry": rec.get("ast_mode"),
        "Astrometry rms (px)": _roundOrNone(rec.get("ast_rms_px"), 2),
        "Sun alt": _roundOrNone(rec.get("sun_alt"), 1),
        "Moon alt": _roundOrNone(rec.get("moon_alt"), 1),
        "Moon illumination": _roundOrNone(rec.get("moon_illum"), 2),
        "Exposure time": rec.get("exptime"),
        "ISO": rec.get("iso"),
        "Camera": rec.get("unit"),
        "Completeness model": rec.get("model_key_deep"),
    }
    if band is not None:
        row["_Sky state"] = band.cellFlag
    return row


def importAllskyLive(calibPath: str) -> ModuleType:
    """Import ``allsky_live`` with its product root set to ``calibPath``.

    The rubin_allskycam modules read their product root, ``ALLSKY_OUT``, from
    the environment when first imported, so it is set here first.

    Parameters
    ----------
    calibPath : `str`
        The directory of the catalogues, astrometric seeds and completeness
        models.

    Returns
    -------
    allskyLive : `types.ModuleType`
        The ``allsky_live`` module.

    Raises
    ------
    RuntimeError
        Raised if the rubin_allskycam modules were already imported with a
        different product root.
    """
    if "allsky_paths" in sys.modules:
        current = os.path.realpath(sys.modules["allsky_paths"].ALLSKY_OUT)
        if current != os.path.realpath(calibPath):
            raise RuntimeError(f"rubin_allskycam already imported with ALLSKY_OUT={current}, not {calibPath}")
    os.environ["ALLSKY_OUT"] = calibPath
    return importlib.import_module("allsky_live")


class AllSkyCloudMonitor:
    """Follow the all-sky camera and publish its cloud measurements.

    Each pass lists the current dayObs's raw frames and processes the newest
    one not yet processed, so the live frame always comes first and, after a
    restart, the rest of the night is filled in backwards while the camera
    is between frames. Frames with the sun above -12 degrees are skipped
    without a table row, after reading only their first 256 kB. At each
    dayObs rollover the finished night's astrometric solution is written, to
    seed the next night.

    Per processed frame this uploads the ``sky_image``, ``extinction_map``
    and ``cloud_timeline`` (the night so far) plots and the frame's metadata
    row, and replaces the night report's copy of the timeline, which keeps
    it for past nights. The ``night_montage`` grows by a row of sky image
    and extinction map for every ``montageIntervalMinutes`` of the night
    (the earliest frame of each interval, kept on disk so a restart picks
    them up), and is uploaded, with a night report copy, whenever it
    changes. Local plot files are kept until the next frame's are made, as
    the remote uploads run in background threads.

    Parameters
    ----------
    locationConfig : `lsst.rubintv.production.locationConfig.LocationConfig`
        The location configuration.
    uploader : `lsst.rubintv.production.uploaders.MultiUploader`, optional
        The uploader, created if not supplied.
    thresholds : `CloudBandThresholds`, optional
        The boundaries between the sky states.
    doRaise : `bool`, optional
        Raise on errors instead of logging them.
    """

    pollPeriod = 10.0
    montageIntervalMinutes = 60.0
    montagePanelWidth = 640

    def __init__(
        self,
        locationConfig: LocationConfig,
        uploader: MultiUploader | None = None,
        thresholds: CloudBandThresholds = CloudBandThresholds(),
        doRaise: bool = False,
    ) -> None:
        self.locationConfig = locationConfig
        self.thresholds = thresholds
        self.doRaise = doRaise
        self.log = _LOG.getChild("allSkyCloudMonitor")
        self.allskyLive = importAllskyLive(locationConfig.allSkyCloudsCalibPath)
        self.rawRoot = ResourcePath(locationConfig.allSkyCloudsRawDataUri, forceDirectory=True)
        self.rawLayout = locationConfig.allSkyCloudsRawDataLayout
        if self.rawLayout not in RAW_LAYOUTS:
            raise ValueError(f"Unknown raw data layout {self.rawLayout!r}, expected one of {RAW_LAYOUTS}")
        self.outputPath = locationConfig.allSkyCloudsOutputPath
        self.shardPath = locationConfig.allSkyCloudsMetadataShardPath
        self.uploader = uploader if uploader is not None else MultiUploader()
        self.metadataServer = TimedMetadataServer(
            locationConfig=locationConfig,
            metadataDirectory=locationConfig.allSkyCloudsMetadataPath,
            shardsDirectory=self.shardPath,
            channelName=METADATA_CHANNEL,
            doRaise=doRaise,
            s3Uploader=self.uploader,
        )
        self.dayObs: int | None = None
        self.night: Any = None
        self.attempted: set[int] = set()
        self.retried: set[int] = set()
        self.rows: dict[int, dict[str, Any]] = {}
        self._previousPlots: list[str] = []

    def run(self) -> None:
        """Run forever."""
        while True:
            try:
                processed = self.runOnce()
            except Exception as e:
                raiseIf(self.doRaise, e, self.log)
                processed = False
            if not processed:
                sleep(self.pollPeriod)

    def runOnce(self, dayObs: int | None = None) -> bool:
        """Process the newest unprocessed frame of the dayObs, if any.

        Parameters
        ----------
        dayObs : `int`, optional
            The dayObs to follow, the current one if not supplied.

        Returns
        -------
        processed : `bool`
            True if a frame was processed, False if there was none to do or
            it failed.
        """
        dayObs = getCurrentDayObsInt() if dayObs is None else dayObs
        if dayObs != self.dayObs:
            self.startNight(dayObs)
        frames = findRawFrames(getRawDirectory(self.rawRoot, dayObs, self.rawLayout), dayObs)
        toDo = sorted(set(frames) - self.attempted)
        if not toDo:
            return False
        seqNum = toDo[-1]
        self.attempted.add(seqNum)
        try:
            self.processFrame(seqNum, frames[seqNum])
        except Exception as e:
            if seqNum not in self.retried:
                self.retried.add(seqNum)
                self.attempted.discard(seqNum)
                self.log.warning(f"Failed to process {dayObs=} {seqNum=}, will retry once: {e!r}")
            else:
                raiseIf(self.doRaise, e, self.log, f"Failed to process {dayObs=} {seqNum=} twice")
            return False
        return True

    def startNight(self, dayObs: int) -> None:
        """Finish the current night, if any, and start following another.

        Parameters
        ----------
        dayObs : `int`
            The dayObs to follow.
        """
        if self.night is not None:
            self.finishNight()
        if self.dayObs is not None:
            shutil.rmtree(self.getPlotDirectory(self.dayObs), ignore_errors=True)
        self.log.info(f"Following the all-sky camera for {dayObs}")
        self.dayObs = dayObs
        self.night = None
        self.rows = self.loadRows(dayObs)
        self.attempted = set(self.rows)
        self.retried = set()
        if self.rows:
            self.log.info(f"Found {len(self.rows)} frames already processed for {dayObs}")

    def finishNight(self) -> None:
        """Write the night's astrometric solution, the next night's seed."""
        try:
            path = self.night.write_night_solution()
        except Exception as e:
            raiseIf(self.doRaise, e, self.log, f"Failed to write the night solution for {self.dayObs}")
            return
        if path is None:
            self.log.info(f"No astrometric solution good enough to keep for {self.dayObs}")
        else:
            self.log.info(f"Wrote the astrometric solution for {self.dayObs} to {path}")

    def loadRows(self, dayObs: int) -> dict[int, dict[str, Any]]:
        """Load the metadata rows already written for a dayObs.

        Parameters
        ----------
        dayObs : `int`
            The dayObs.

        Returns
        -------
        rows : `dict` [`int`, `dict` [`str`, `Any`]]
            The row of each seqNum, empty if there are none.
        """
        filename = self.metadataServer.getSidecarFilename(dayObs)
        if not os.path.isfile(filename) or os.path.getsize(filename) == 0:
            return {}
        with open(filename) as f:
            return {int(seqNum): row for seqNum, row in json.load(f).items()}

    def getPlotDirectory(self, dayObs: int) -> str:
        """Get the local directory for a dayObs's plots.

        Parameters
        ----------
        dayObs : `int`
            The dayObs.

        Returns
        -------
        directory : `str`
            The directory.
        """
        return os.path.join(self.outputPath, str(dayObs))

    @staticmethod
    def fetchRaw(uri: str) -> bytes:
        """Read a raw frame.

        Parameters
        ----------
        uri : `str`
            The frame's URI.

        Returns
        -------
        data : `bytes`
            The file's contents.
        """
        return ResourcePath(uri).read()

    def processFrame(self, seqNum: int, resource: ResourcePath) -> None:
        """Reduce, score and publish one frame.

        Parameters
        ----------
        seqNum : `int`
            The frame's seqNum.
        resource : `lsst.resources.ResourcePath`
            The raw frame.
        """
        assert self.dayObs is not None
        start = time.time()
        uri = resource.geturl()
        header = resource.read(size=RAW_HEADER_BYTES)
        if self.night is None:
            unit = self.allskyLive.frame_unit(header)
            self.log.info(f"Starting the reduction of {self.dayObs} with camera unit {unit}")
            self.night = self.allskyLive.LiveNight(self.dayObs, unit=unit, fetch=self.fetchRaw)
        if not self.night.is_dark(header):
            self.log.debug(f"Skipped {self.dayObs=} {seqNum=}: not a night frame")
            return
        result = self.night.process(uri, seqNum)
        rec = result.rec
        if not rec.get("reduced"):
            self.log.debug(f"Skipped {self.dayObs=} {seqNum=}: {rec.get('skip_reason')}")
            return
        row = makeMetadataRow(rec, self.thresholds)
        self.rows[seqNum] = row
        writeMetadataShard(self.shardPath, self.dayObs, {seqNum: row})
        self.metadataServer.mergeShardsAndUpload()
        self.publishPlots(result, row, seqNum)
        self.log.info(
            f"{self.dayObs} seq {seqNum}: {row['Sky state']}, extinction {row['Extinction (mag)']} mag,"
            f" cloud index {row['Cloud index']}, astrometry {rec['ast_mode']}"
            f" ({time.time() - start:.1f}s)"
        )

    def publishPlots(self, result: Any, row: dict[str, Any], seqNum: int) -> None:
        """Make and upload a frame's plots and the night's timeline.

        Parameters
        ----------
        result : `allsky_live.FrameResult`
            The frame's reduction.
        row : `dict` [`str`, `Any`]
            The frame's metadata row.
        seqNum : `int`
            The frame's seqNum.
        """
        assert self.dayObs is not None
        for filename in self._previousPlots:
            if os.path.exists(filename):
                os.remove(filename)
        rec = result.rec
        plotDir = self.getPlotDirectory(self.dayObs)
        os.makedirs(plotDir, exist_ok=True)
        band = classifyCloudBand(rec.get("ext_deep"), rec.get("cloud_idx"), self.thresholds)
        stateLabel = band.value if band else None
        stateColour = band.colour if band else None
        title = f"{self.dayObs} seq {seqNum}   {rec['t_mid'][11:19]} UTC (mid-exposure)"
        moonAlt, moonAz = rec.get("moon_alt"), rec.get("moon_az")

        bsc = result.bsc
        stars = bsc[(bsc.Vmag < 4.5) & (bsc.alt > 20) & (bsc.moon_sep > 25)]
        skyImageFile = os.path.join(plotDir, f"sky_image_{seqNum:06}.png")
        plotSkyImage(
            result.image,
            lambda alt, az: self.allskyLive.project(result.p, alt, az, result.flip),
            skyImageFile,
            title=title,
            stateLabel=stateLabel,
            stateColour=stateColour,
            starAlt=stars.alt.values,
            starAz=stars.az.values,
            starDetected=stars.detected.values,
            starLabel="Bright stars (V < 4.5)",
            moonAlt=moonAlt,
            moonAz=moonAz,
        )
        self.uploader.uploadPerSeqNumPlot(
            instrument=INSTRUMENT,
            plotName="sky_image",
            dayObs=self.dayObs,
            seqNum=seqNum,
            filename=skyImageFile,
        )

        summary = "   ".join(
            f"{name} {value}"
            for name, value in (
                ("Extinction", self.formatExtinction(row["Extinction (mag)"])),
                ("Cloud cover", None if row["Cloud cover (%)"] is None else f"{row['Cloud cover (%)']}%"),
                ("Cloud index", row["Cloud index"]),
            )
            if value is not None
        )
        extinctionMapFile = os.path.join(plotDir, f"extinction_map_{seqNum:06}.png")
        plotExtinctionMap(
            result.cells["ext_deep_pix8"],
            extinctionMapFile,
            title=title,
            stateLabel=stateLabel,
            stateColour=stateColour,
            summary=summary,
            moonAlt=moonAlt,
            moonAz=moonAz,
        )
        self.uploader.uploadPerSeqNumPlot(
            instrument=INSTRUMENT,
            plotName="extinction_map",
            dayObs=self.dayObs,
            seqNum=seqNum,
            filename=extinctionMapFile,
        )

        madeFiles = [skyImageFile, extinctionMapFile]
        if self.updateMontage(seqNum, rec["t_mid"], skyImageFile, extinctionMapFile):
            montageFile = os.path.join(plotDir, f"night_montage_{seqNum:06}.png")
            self.plotMontage(montageFile)
            self.uploader.uploadPerSeqNumPlot(
                instrument=INSTRUMENT,
                plotName="night_montage",
                dayObs=self.dayObs,
                seqNum=max(self.rows),
                filename=montageFile,
            )
            self.uploader.uploadNightReportData(
                instrument=INSTRUMENT,
                dayObs=self.dayObs,
                filename=montageFile,
                uploadAs="night_montage.png",
                plotGroup="clouds",
            )
            madeFiles.append(montageFile)

        timelineFile = os.path.join(plotDir, f"cloud_timeline_{seqNum:06}.png")
        self.plotTimeline(timelineFile)
        self.uploader.uploadPerSeqNumPlot(
            instrument=INSTRUMENT,
            plotName="cloud_timeline",
            dayObs=self.dayObs,
            seqNum=seqNum,
            filename=timelineFile,
        )
        self.uploader.uploadNightReportData(
            instrument=INSTRUMENT,
            dayObs=self.dayObs,
            filename=timelineFile,
            uploadAs="cloud_timeline.png",
            plotGroup="clouds",
        )
        self._previousPlots = madeFiles + [timelineFile]

    def getMontageFrames(self) -> dict[int, int]:
        """Get the frames in tonight's night montage.

        Returns
        -------
        frames : `dict` [`int`, `int`]
            The seqNum of the frame kept for each montage slot.
        """
        assert self.dayObs is not None
        directory = os.path.join(self.getPlotDirectory(self.dayObs), "montage")
        frames: dict[int, int] = {}
        if os.path.isdir(directory):
            for fileName in os.listdir(directory):
                match = re.match(r"^(\d+)_(\d{6})_sky_image\.png$", fileName)
                if match:
                    frames[int(match.group(1))] = int(match.group(2))
        return frames

    def updateMontage(self, seqNum: int, midTimeUtc: str, skyImageFile: str, extinctionMapFile: str) -> bool:
        """Keep a frame's plots for the night montage if it is the earliest
        of its slot so far.

        Parameters
        ----------
        seqNum : `int`
            The frame's seqNum.
        midTimeUtc : `str`
            The frame's mid-exposure time, UTC, in ISOT format.
        skyImageFile : `str`
            The frame's sky image plot.
        extinctionMapFile : `str`
            The frame's extinction map plot.

        Returns
        -------
        changed : `bool`
            True if the montage gained or replaced a row.
        """
        assert self.dayObs is not None
        directory = os.path.join(self.getPlotDirectory(self.dayObs), "montage")
        os.makedirs(directory, exist_ok=True)
        slot = getMontageSlot(midTimeUtc, self.montageIntervalMinutes)
        kept = self.getMontageFrames().get(slot)
        if kept is not None and kept <= seqNum:
            return False
        for plotName, source in (("sky_image", skyImageFile), ("extinction_map", extinctionMapFile)):
            if kept is not None:
                os.remove(os.path.join(directory, f"{slot}_{kept:06}_{plotName}.png"))
            shutil.copy(source, os.path.join(directory, f"{slot}_{seqNum:06}_{plotName}.png"))
        return True

    def plotMontage(self, filename: str) -> None:
        """Tile tonight's montage frames into one image, one row per slot.

        Parameters
        ----------
        filename : `str`
            The file to write.
        """
        assert self.dayObs is not None
        directory = os.path.join(self.getPlotDirectory(self.dayObs), "montage")
        rows = [
            [
                os.path.join(directory, f"{slot}_{seqNum:06}_{plotName}.png")
                for plotName in ("sky_image", "extinction_map")
            ]
            for slot, seqNum in sorted(self.getMontageFrames().items())
        ]
        makeContactSheet(rows, filename, self.montagePanelWidth)

    def formatExtinction(self, extinction: float | None) -> str | None:
        """Format an extinction for display, as an upper limit below the
        thin threshold, where the index has no skill.

        Parameters
        ----------
        extinction : `float`, optional
            The extinction, in magnitudes.

        Returns
        -------
        text : `str` or `None`
            The extinction with its unit, or None if there is none.
        """
        if extinction is None:
            return None
        if extinction < self.thresholds.thinExtinction:
            return f"< {self.thresholds.thinExtinction:g} mag"
        return f"{extinction:.2f} mag"

    def plotTimeline(self, filename: str) -> None:
        """Plot the night so far from its metadata rows.

        Parameters
        ----------
        filename : `str`
            The file to write.
        """
        rows = [self.rows[seqNum] for seqNum in sorted(self.rows)]
        times = [Time(row["Date begin"], scale="tai").utc.datetime for row in rows]
        extinction = np.array(
            [np.nan if row["Extinction (mag)"] is None else row["Extinction (mag)"] for row in rows]
        )
        cover = np.array(
            [np.nan if row["Cloud cover (%)"] is None else row["Cloud cover (%)"] / 100 for row in rows]
        )
        states = [row["Sky state"] if row["Sky state"] != "unknown" else None for row in rows]
        plotCloudTimeline(
            times,
            extinction,
            cover,
            states,
            {band.value: band.colour for band in CloudBand},
            filename,
            title=f"All-sky camera clouds, dayObs {self.dayObs}",
            extinctionThresholds={
                CloudBand.THIN.value: self.thresholds.thinExtinction,
                CloudBand.THICK.value: self.thresholds.thickExtinction,
                CloudBand.DARK.value: self.thresholds.darkExtinction,
            },
        )
