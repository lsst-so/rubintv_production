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

"""Tests for the all-sky cloud monitor's pure pieces.

These catch: (1) the sky state shown to operators drifting from its
thresholds, or a missing measurement being read as clear sky; (2) raw frames
being missed or misattributed because their file or directory naming is
parsed wrongly; (3) metadata rows the frontend misreads (wrong time scale for
its time-since clock, NaN instead of null, a cell flag on an unknown state);
(4) the sky plots being mirrored or rotated, which would put the extinction
map's clouds on the wrong side of the sky; (5) the plots failing to render
at all, or the night montage losing or repeating rows; and (6) the service
loop falling behind the live frame, redoing or
losing frames across a restart, or uploading under the wrong names. Nothing
here needs the rubin_allskycam package (a stand-in replaces it), real
frames, S3 or Redis.
"""

import os
import sys
import tempfile
import types
import unittest
from datetime import datetime, timedelta
from typing import Any
from unittest.mock import MagicMock, patch

import healpy as hp
import numpy as np
import pandas as pd

from lsst.resources import ResourcePath
from lsst.rubintv.production.allSkyClouds import (
    AllSkyCloudMonitor,
    CloudBand,
    CloudBandThresholds,
    classifyCloudBand,
    findRawFrames,
    getExposureStartTai,
    getMontageSlot,
    getRawDirectory,
    importAllskyLive,
    makeMetadataRow,
    parseRawFilename,
)
from lsst.rubintv.production.plotting.allSkyClouds import (
    _getStateSpans,
    getCellValuesOnGrid,
    getPolarPixelCoords,
    makeContactSheet,
    makePolarSkyGrid,
    plotCloudTimeline,
    plotExtinctionMap,
    plotSkyImage,
    resampleToPolar,
)
from lsst.rubintv.production.uploaders import MultiUploader


class ClassifyCloudBandTestCase(unittest.TestCase):
    """The sky state: dark and thick come from the bright-star cloud index,
    thin versus clear from the deep extinction, and the cloud index alone
    when there is no extinction. No measurement at all is no state, never
    clear.
    """

    def test_eachBandFromBothMeasurements(self) -> None:
        # The four states operators see, from typical frame values, on the
        # extinction scale of the rubin_allskycam analysis: no skill below
        # 0.2 mag, thin to 0.5, thick beyond, dark from 1.5 where AOS
        # wavefront sensing starts to fail in u and g.
        self.assertEqual(classifyCloudBand(0.05, 0.0), CloudBand.CLEAR)
        self.assertEqual(classifyCloudBand(0.35, 0.05), CloudBand.THIN)
        self.assertEqual(classifyCloudBand(0.9, 0.1), CloudBand.THICK)
        self.assertEqual(classifyCloudBand(2.5, 0.95), CloudBand.DARK)

    def test_extinctionAloneReachesDark(self) -> None:
        # Thick uniform cloud can leave most bright stars visible (cloud
        # index well below its dark threshold) while the deep extinction is
        # past the AOS limit: that must read dark.
        self.assertEqual(classifyCloudBand(1.6, 0.2), CloudBand.DARK)

    def test_thresholdsAreInclusive(self) -> None:
        # Each boundary value belongs to the cloudier state, so a frame
        # sitting exactly on a threshold never reads as the clearer one.
        t = CloudBandThresholds()
        self.assertEqual(classifyCloudBand(t.thinExtinction, 0.0), CloudBand.THIN)
        self.assertEqual(classifyCloudBand(t.thickExtinction, 0.0), CloudBand.THICK)
        self.assertEqual(classifyCloudBand(t.darkExtinction, 0.0), CloudBand.DARK)
        self.assertEqual(classifyCloudBand(0.0, t.thickCloudIndex), CloudBand.THICK)
        self.assertEqual(classifyCloudBand(0.0, t.darkCloudIndex), CloudBand.DARK)

    def test_cloudIndexOverridesLowExtinction(self) -> None:
        # The deep extinction saturates (earlier on a soft-focus camera, so
        # possibly below the dark threshold under full cloud). Losing most
        # bright stars must still read thick or dark.
        self.assertEqual(classifyCloudBand(0.1, 0.5), CloudBand.THICK)
        self.assertEqual(classifyCloudBand(1.2, 0.9), CloudBand.DARK)

    def test_fallsBackToCloudIndexWithoutExtinction(self) -> None:
        # Under a bright moon the deep extinction is NaN; the state must then
        # come from the cloud index rather than being dropped.
        self.assertEqual(classifyCloudBand(np.nan, 0.02), CloudBand.CLEAR)
        self.assertEqual(classifyCloudBand(None, 0.15), CloudBand.THIN)
        self.assertEqual(classifyCloudBand(float("nan"), 0.5), CloudBand.THICK)

    def test_noMeasurementIsNoState(self) -> None:
        # Regression guard: NaN compares False with every threshold, so a
        # naive chain of comparisons reads a frame with no measurement as
        # clear, the most dangerous state to show by mistake.
        self.assertIsNone(classifyCloudBand(None, None))
        self.assertIsNone(classifyCloudBand(np.nan, np.nan))

    def test_customThresholds(self) -> None:
        # Thresholds are tunable without code changes elsewhere.
        strict = CloudBandThresholds(thinExtinction=0.1)
        self.assertEqual(classifyCloudBand(0.15, 0.0, strict), CloudBand.THIN)
        self.assertEqual(classifyCloudBand(0.15, 0.0), CloudBand.CLEAR)

    def test_everyBandHasAColourAndAFrontendFlag(self) -> None:
        # The frontend colours table cells only for ok/warning/bad/measured;
        # a band without a flag or colour would raise when publishing.
        for band in CloudBand:
            self.assertTrue(band.colour.startswith("#"))
            self.assertIn(band.cellFlag, ("ok", "warning", "bad", "measured"))


class RawFrameDiscoveryTestCase(unittest.TestCase):
    """Raw frames are ``ascYYMMDDNNNN.cr2|cr3`` under ``YYYY/MM/DD/`` in the
    LFA or ``utYYMMDD/`` on disk; anything else in those directories (the
    camera JPEGs, other nights) must be ignored.
    """

    def test_parseRawFilename(self) -> None:
        self.assertEqual(parseRawFilename("asc2612150412.cr2"), (20261215, 412))
        self.assertEqual(parseRawFilename("/some/dir/asc2612130007.CR3"), (20261213, 7))
        # The camera writes a JPEG beside every raw frame: it must not be
        # picked up as a second frame of the same seqNum.
        self.assertIsNone(parseRawFilename("asc2612150412.jpg"))
        self.assertIsNone(parseRawFilename("asc261215412.cr2"))
        self.assertIsNone(parseRawFilename("xasc2612150412.cr2"))

    def test_getRawDirectory(self) -> None:
        root = ResourcePath("s3://bucket/AllSkyCamera/", forceDirectory=True)
        self.assertEqual(
            getRawDirectory(root, 20261215, "lfa").geturl(), "s3://bucket/AllSkyCamera/2026/12/15/"
        )
        self.assertEqual(
            getRawDirectory(root, 20261215, "disk").geturl(), "s3://bucket/AllSkyCamera/ut261215/"
        )
        # The summit reads the LFA through an lsst.resources profile; the
        # profile must survive the join, or the frames are read with the
        # pod's default credentials, which cannot list the LFA.
        lfa = ResourcePath("s3://lfa@rubinobs-lfa-cp/AllSkyCamera/", forceDirectory=True)
        self.assertEqual(
            getRawDirectory(lfa, 20261215, "lfa").join("asc2612150420.cr2").geturl(),
            "s3://lfa@rubinobs-lfa-cp/AllSkyCamera/2026/12/15/asc2612150420.cr2",
        )
        with self.assertRaises(ValueError):
            getRawDirectory(root, 20261215, "flat")

    def test_findRawFrames(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = ResourcePath(tmp, forceDirectory=True)
            directory = getRawDirectory(root, 20261215, "disk")
            # A missing directory (before the camera's first frame of the
            # day) is no frames, not an error that would stop the service.
            self.assertEqual(findRawFrames(directory, 20261215), {})
            os.makedirs(directory.ospath)
            for name in ("asc2612150001.cr2", "asc2612150001.jpg", "asc2612150002.cr3", "asc2612140999.cr2"):
                with open(os.path.join(directory.ospath, name), "w") as f:
                    f.write("x")
            os.makedirs(os.path.join(directory.ospath, "sub"))
            with open(os.path.join(directory.ospath, "sub", "asc2612150003.cr2"), "w") as f:
                f.write("x")
            frames = findRawFrames(directory, 20261215)
            # Another night's frame and anything in a subdirectory are not
            # tonight's frames.
            self.assertEqual(sorted(frames), [1, 2])
            self.assertTrue(frames[2].geturl().endswith("asc2612150002.cr3"))


class MetadataRowTestCase(unittest.TestCase):
    """The row the frontend shows and the status banner reads."""

    rec = {
        "t_mid": "2026-12-15T03:00:15.000",
        "exptime": 30.0,
        "ext_deep": 0.4321,
        "cloud_idx": 0.051,
        "cloud_idx_deep": 0.2,
        "frac_sky_cloudy_deep": 0.123,
        "zp": np.float64(15.1234),
        "sky_zenith_adu_s": np.nan,
        "n_det": 7000,
        "ast_mode": "refine",
        "ast_rms_px": 0.51,
        "sun_alt": -40.0,
        "moon_alt": -10.0,
        "moon_illum": 0.3,
        "iso": 800,
        "unit": "9127/0545/8",
        "model_key_deep": "8mm",
    }

    def test_exposureStartIsTai(self) -> None:
        # The frontend's time-since clock reads "Date begin" as TAI and
        # subtracts 37 s; writing UTC would make every frame look 37 s
        # younger than it is.
        self.assertEqual(getExposureStartTai("2026-12-15T03:00:15.000", 30.0), "2026-12-15T03:00:37.000")

    def test_row(self) -> None:
        row = makeMetadataRow(self.rec)
        self.assertEqual(row["Sky state"], "thin")
        self.assertEqual(row["_Sky state"], "warning")
        self.assertEqual(row["Date begin"], "2026-12-15T03:00:37.000")
        self.assertEqual(row["Extinction (mag)"], 0.43)
        self.assertEqual(row["Cloud cover (%)"], 12)
        self.assertEqual(row["Zero point"], 15.12)
        # NaN must go out as null: the frontend shows null as blank, while
        # NaN is not valid JSON.
        self.assertIsNone(row["Zenith sky (ADU/s)"])
        # A small negative rounds to -0.0, which the table shows as "-0".
        rec = dict(self.rec, moon_alt=-0.01)
        self.assertEqual(str(makeMetadataRow(rec)["Moon alt"]), "0.0")

    def test_unknownStateHasNoCellFlag(self) -> None:
        # With no measurement the state is "unknown" and must not carry a
        # flag, which would colour the cell as if it were a real state.
        rec = dict(self.rec, ext_deep=np.nan, cloud_idx=np.nan, frac_sky_cloudy_deep=np.nan)
        row = makeMetadataRow(rec)
        self.assertEqual(row["Sky state"], "unknown")
        self.assertNotIn("_Sky state", row)
        self.assertIsNone(row["Cloud cover (%)"])


class ImportAllskyLiveTestCase(unittest.TestCase):
    """rubin_allskycam reads ALLSKY_OUT once, at import."""

    def test_refusesADifferentProductRoot(self) -> None:
        # If the modules were imported with another ALLSKY_OUT, the reducer
        # would read catalogues and models from there whatever the config
        # says: this must fail loudly at startup instead.
        fake = types.ModuleType("allsky_paths")
        fake.ALLSKY_OUT = "/some/other/root"  # type: ignore[attr-defined]
        with patch.dict(sys.modules, {"allsky_paths": fake}):
            with self.assertRaises(RuntimeError):
                importAllskyLive("/the/configured/root")


class PolarSkyGridTestCase(unittest.TestCase):
    """Sky panels are drawn as seen from below: zenith centre, north up,
    east left. A sign slip here mirrors the sky, so the extinction map and
    the image would show clouds on the wrong side.
    """

    size = 101

    def test_orientation(self) -> None:
        alt, az, inside = makePolarSkyGrid(self.size)
        centre = self.size // 2
        self.assertAlmostEqual(alt[centre, centre], 90.0)
        self.assertAlmostEqual(az[0, centre], 0.0)  # top edge is north
        self.assertAlmostEqual(az[centre, 0], 90.0)  # left edge is east
        self.assertAlmostEqual(az[-1, centre], 180.0)  # bottom edge is south
        self.assertAlmostEqual(az[centre, -1], 270.0)  # right edge is west
        self.assertAlmostEqual(alt[0, centre], 0.0)
        self.assertFalse(inside[0, 0])  # the corners are below the horizon

    def test_pixelCoordsInvertTheGrid(self) -> None:
        # Star markers are placed with getPolarPixelCoords on images built
        # with makePolarSkyGrid; they must land on the same pixels.
        alt, az, inside = makePolarSkyGrid(self.size)
        rows, cols = np.nonzero(inside & (alt < 89.5))
        x, y = getPolarPixelCoords(alt[rows, cols], az[rows, cols], self.size)
        np.testing.assert_allclose(x, cols, atol=1e-6)
        np.testing.assert_allclose(y, rows, atol=1e-6)

    def test_cellValuesFollowTheSky(self) -> None:
        # Mark the cell containing (alt 45, az 90) and check it is painted
        # east of the zenith, i.e. to the left, and that cells below the
        # index's 20 degree limit are not painted.
        nside = 8
        cells = np.zeros(hp.nside2npix(nside))
        cells[hp.ang2pix(nside, np.radians(45.0), np.radians(90.0))] = 1.0
        alt, az, inside = makePolarSkyGrid(self.size)
        grid = getCellValuesOnGrid(cells, alt, az, inside)
        rows, cols = np.nonzero(grid == 1.0)
        self.assertTrue(len(cols))
        self.assertLess(cols.mean(), self.size / 2)
        self.assertTrue(np.all(np.isnan(grid[inside & (alt < 20)])))

    def test_resampleUsesTheProjector(self) -> None:
        # A camera image whose left half is bright, seen through a projector
        # that puts east on the camera's left, must come out bright in the
        # east (left) of the polar image.
        image = np.zeros((200, 200), np.float32)
        image[:, :100] = 1.0

        def projector(alt: np.ndarray, az: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
            r = (90 - alt) / 90 * 90
            return 100 - r * np.sin(np.radians(az)), 100 - r * np.cos(np.radians(az))

        alt, az, inside = makePolarSkyGrid(self.size)
        polar = resampleToPolar(image, projector, alt, az, inside)
        centre = self.size // 2
        self.assertGreater(polar[centre, 10], 0.9)
        self.assertLess(polar[centre, -10], 0.1)
        self.assertTrue(np.isnan(polar[0, 0]))


class TimelineStateSpansTestCase(unittest.TestCase):
    """The timeline's state strip: solid between frames, empty only across
    real gaps in the data.
    """

    def test_sparseFramesFillTheStrip(self) -> None:
        # Frames five minutes apart (a restart's backfill, or a sampled
        # night) must still draw a continuous strip, not a picket fence of
        # one-minute bars.
        minute = 1 / (24 * 60)
        dates = np.array([0, 5, 10, 15]) * minute
        spans = _getStateSpans(dates, ["clear", "clear", "thin", "thin"], 10 * minute)
        self.assertEqual([s[2] for s in spans], ["clear", "thin"])
        self.assertAlmostEqual(spans[0][1], spans[1][0])
        self.assertAlmostEqual(spans[0][1], 7.5 * minute)

    def test_gapLeavesTheStripEmpty(self) -> None:
        # An hour with no frames (camera or service down) must show as a
        # gap, not as the last state held across it.
        minute = 1 / (24 * 60)
        dates = np.array([0, 1, 61, 62]) * minute
        spans = _getStateSpans(dates, ["dark"] * 4, 10 * minute)
        self.assertEqual(len(spans), 2)
        self.assertAlmostEqual(spans[0][1], 1.5 * minute)
        self.assertAlmostEqual(spans[1][0], 60.5 * minute)


class NightMontageTestCase(unittest.TestCase):
    """The night montage: one row per interval of the night, tiled from the
    per-frame plots.
    """

    def test_slotsAreUtcIntervals(self) -> None:
        # Frames in the same hour share a row; the next hour starts a new
        # one, whatever minute the frames fall on.
        a = getMontageSlot("2026-12-16T04:00:15.000", 60)
        self.assertEqual(getMontageSlot("2026-12-16T04:59:45.000", 60), a)
        self.assertEqual(getMontageSlot("2026-12-16T05:00:15.000", 60), a + 1)
        self.assertEqual(getMontageSlot("2026-12-16T04:30:15.000", 30), 2 * a + 1)

    def test_contactSheetLayout(self) -> None:
        # Panels are scaled to one width and rows stack in order, each as
        # tall as its tallest panel, so no panel is cropped.
        from PIL import Image

        with tempfile.TemporaryDirectory() as tmp:
            files = []
            for name, size in (("a", (200, 100)), ("b", (400, 400)), ("c", (100, 100))):
                path = os.path.join(tmp, f"{name}.png")
                Image.new("RGB", size, "white").save(path)
                files.append(path)
            out = os.path.join(tmp, "sheet.png")
            makeContactSheet([[files[0], files[1]], [files[2]]], out, panelWidth=100)
            with Image.open(out) as sheet:
                self.assertEqual(sheet.size, (200, 100 + 100))
            with self.assertRaises(ValueError):
                makeContactSheet([], out)


class PlotSmokeTestCase(unittest.TestCase):
    """Each plot renders to a file from synthetic inputs, including the
    awkward ones: no stars, no measured cells, NaN in the timeline.
    """

    def test_plotsRender(self) -> None:
        rng = np.random.default_rng(1)
        image = rng.normal(20, 5, (400, 600)).astype(np.float32)

        def projector(alt: np.ndarray, az: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
            r = (90 - alt) / 90 * 190
            return 300 - r * np.sin(np.radians(az)), 200 - r * np.cos(np.radians(az))

        extinction = np.full(hp.nside2npix(8), np.nan)
        extinction[:300] = np.linspace(0, 3, 300)
        start = datetime(2026, 12, 15, 1, 0)
        times = [start + timedelta(minutes=i) for i in range(30)]
        states = [["clear", "thin", "thick", "dark", None][i % 5] for i in range(30)]
        colours = {band.value: band.colour for band in CloudBand}
        with tempfile.TemporaryDirectory() as tmp:
            files = [
                os.path.join(tmp, f"{name}.png") for name in ("sky", "skyEmpty", "ext", "extEmpty", "time")
            ]
            plotSkyImage(
                image,
                projector,
                files[0],
                title="test",
                stateLabel="thin",
                stateColour=CloudBand.THIN.colour,
                starAlt=np.array([30.0, 60.0]),
                starAz=np.array([10.0, 200.0]),
                starDetected=np.array([True, False]),
                moonAlt=40.0,
                moonAz=100.0,
                size=300,
            )
            plotSkyImage(image, projector, files[1], title="no stars", size=300)
            plotExtinctionMap(extinction, files[2], title="test", summary="Extinction 0.4 mag", size=300)
            plotExtinctionMap(np.full(hp.nside2npix(8), np.nan), files[3], title="nothing measured", size=300)
            extinctionSeries = np.linspace(0, 2, 30)
            extinctionSeries[5] = np.nan
            plotCloudTimeline(
                times, extinctionSeries, np.linspace(0, 1, 30), states, colours, files[4], title="test"
            )
            for filename in files:
                self.assertGreater(os.path.getsize(filename), 1000, filename)


class _FakeLiveNight:
    """Stand-in for ``allsky_live.LiveNight``: a frame's file holds its
    zero-padded seqNum, seqNum 1 is a daytime frame, the rest are reduced,
    and seqNums in ``failOnce`` raise the first time.
    """

    failOnce: set[int] = set()
    processed: list[int] = []

    def __init__(self, dayObs: int, unit: str | None = None, fetch: Any = None) -> None:
        self.dayObs = dayObs
        self.unit = unit
        self.wroteSolution = False

    def is_dark(self, header: bytes) -> bool:
        return header != b"0001"

    def process(self, uri: str, seqNum: int) -> Any:
        if seqNum in self.failOnce:
            self.failOnce.discard(seqNum)
            raise OSError("truncated file")
        self.processed.append(seqNum)
        rec = {
            "seq": seqNum,
            "reduced": True,
            "t_mid": f"2026-12-15T03:{seqNum:02}:15.000",
            "exptime": 30.0,
            "ext_deep": 0.1 * seqNum,
            "cloud_idx": 0.02,
            "frac_sky_cloudy_deep": 0.1,
            "moon_alt": 30.0,
            "moon_az": 45.0,
            "ast_mode": "refine",
        }
        bsc = pd.DataFrame(
            dict(
                Vmag=[1.0, 2.0],
                alt=[45.0, 60.0],
                az=[10.0, 200.0],
                moon_sep=[90.0, 90.0],
                detected=[True, False],
            )
        )
        cells = {"ext_deep_pix8": np.linspace(0, 2, hp.nside2npix(8))}
        image = np.full((200, 300), 20.0, np.float32)
        return types.SimpleNamespace(rec=rec, image=image, p=None, flip=1, bsc=bsc, cells=cells)

    def write_night_solution(self) -> None:
        self.wroteSolution = True


def _fakeProject(p: Any, alt: np.ndarray, az: np.ndarray, flip: int) -> tuple[np.ndarray, np.ndarray]:
    r = (90 - alt) / 90 * 95
    return 150 - r * np.sin(np.radians(az)), 100 - r * np.cos(np.radians(az))


class MonitorLoopTestCase(unittest.TestCase):
    """The service loop: newest frame first, then backfill; a restart picks
    up the rows already published instead of redoing them; a frame that
    fails is retried once; and every frame's products go to the camera's
    channels, metadata table and night report.
    """

    dayObs = 20261215

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        root = self._tmp.name
        rawDir = os.path.join(root, "raw", "ut261215")
        os.makedirs(rawDir)
        for seqNum in (1, 2, 3):
            with open(os.path.join(rawDir, f"asc261215{seqNum:04}.cr2"), "wb") as f:
                f.write(f"{seqNum:04}".encode())
        paths = {name: os.path.join(root, name) for name in ("calib", "output", "metadata", "shards")}
        for path in paths.values():
            os.makedirs(path)
        self.locationConfig = types.SimpleNamespace(
            allSkyCloudsRawDataUri=os.path.join(root, "raw"),
            allSkyCloudsRawDataLayout="disk",
            allSkyCloudsCalibPath=paths["calib"],
            allSkyCloudsOutputPath=paths["output"],
            allSkyCloudsMetadataPath=paths["metadata"],
            allSkyCloudsMetadataShardPath=paths["shards"],
        )
        self.fakeModule = types.SimpleNamespace(
            frame_unit=lambda data: "9127/0545/8", LiveNight=_FakeLiveNight, project=_fakeProject
        )
        _FakeLiveNight.failOnce = set()
        _FakeLiveNight.processed = []

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _makeMonitor(self) -> tuple[AllSkyCloudMonitor, MagicMock]:
        uploader = MagicMock(spec=MultiUploader)
        with patch("lsst.rubintv.production.allSkyClouds.importAllskyLive", return_value=self.fakeModule):
            monitor = AllSkyCloudMonitor(self.locationConfig, uploader=uploader)  # type: ignore[arg-type]
        return monitor, uploader

    def test_newestFirstThenBackfill(self) -> None:
        # The live frame must never wait behind a backlog: after a restart
        # in the night the newest frame is done first, older ones after.
        monitor, uploader = self._makeMonitor()
        results = [monitor.runOnce(self.dayObs) for _ in range(4)]
        self.assertEqual(results, [True, True, True, False])
        # The daytime frame is turned away from its header alone: only night
        # frames are read whole (each is ~25 MB from the LFA).
        self.assertEqual(_FakeLiveNight.processed, [3, 2])
        self.assertEqual(monitor.night.unit, "9127/0545/8")
        # Only the two reduced frames publish; the daytime frame has no row.
        self.assertEqual(sorted(monitor.rows), [2, 3])
        plotCalls = [
            (c.kwargs["plotName"], c.kwargs["seqNum"]) for c in uploader.uploadPerSeqNumPlot.call_args_list
        ]
        self.assertEqual(
            sorted(plotCalls),
            [
                ("cloud_timeline", 2),
                ("cloud_timeline", 3),
                ("extinction_map", 2),
                ("extinction_map", 3),
                ("night_montage", 3),
                ("night_montage", 3),
                ("sky_image", 2),
                ("sky_image", 3),
            ],
        )
        for call in uploader.uploadPerSeqNumPlot.call_args_list:
            self.assertEqual(call.kwargs["instrument"], "allsky_clouds")
        self.assertEqual(uploader.uploadMetdata.call_args.args[:2], ("allsky_clouds_metadata", self.dayObs))
        # The night report keeps the timeline (every frame) and the
        # montage (every change) for past nights.
        self.assertEqual(uploader.uploadNightReportData.call_count, 4)

    def test_montageKeepsTheEarliestFrameOfEachSlot(self) -> None:
        # Frames 2 and 3 fall in the same hour. Done newest first, 3 starts
        # the row and 2 replaces it, so the montage shows the start of each
        # hour whatever order frames arrive in, and is uploaded under the
        # newest seqNum so the live tile always shows the latest version.
        monitor, uploader = self._makeMonitor()
        while monitor.runOnce(self.dayObs):
            pass
        self.assertEqual(list(monitor.getMontageFrames().values()), [2])
        montageDir = os.path.join(monitor.getPlotDirectory(self.dayObs), "montage")
        self.assertEqual(len(os.listdir(montageDir)), 2)
        montageCalls = [
            c.kwargs["seqNum"]
            for c in uploader.uploadPerSeqNumPlot.call_args_list
            if c.kwargs["plotName"] == "night_montage"
        ]
        self.assertEqual(montageCalls, [3, 3])
        # A restart picks the kept rows up from disk.
        restarted, _ = self._makeMonitor()
        restarted.startNight(self.dayObs)
        self.assertEqual(list(restarted.getMontageFrames().values()), [2])
        self.assertEqual(uploader.uploadNightReportData.call_args.kwargs["uploadAs"], "cloud_timeline.png")

    def test_restartDoesNotRedoPublishedFrames(self) -> None:
        # Rows already in the night's metadata table are not reprocessed
        # after a restart, and the timeline still covers the whole night.
        monitor, _ = self._makeMonitor()
        monitor.runOnce(self.dayObs)
        monitor.runOnce(self.dayObs)
        _FakeLiveNight.processed = []
        restarted, _ = self._makeMonitor()
        while restarted.runOnce(self.dayObs):
            pass
        self.assertEqual(_FakeLiveNight.processed, [])
        self.assertEqual(sorted(restarted.rows), [2, 3])

    def test_failedFrameIsRetriedOnce(self) -> None:
        # A frame listed while still being copied fails to decode: it must
        # get a second chance rather than being lost for the night.
        _FakeLiveNight.failOnce = {3}
        monitor, _ = self._makeMonitor()
        self.assertFalse(monitor.runOnce(self.dayObs))
        self.assertTrue(monitor.runOnce(self.dayObs))
        self.assertEqual(_FakeLiveNight.processed, [3])

    def test_extinctionBelowTheThinThresholdIsAnUpperLimit(self) -> None:
        # Below 0.2 mag the index has no skill, so the plots must not show a
        # value there that invites interpretation.
        monitor, _ = self._makeMonitor()
        self.assertEqual(monitor.formatExtinction(0.07), "< 0.2 mag")
        self.assertEqual(monitor.formatExtinction(0.456), "0.46 mag")
        self.assertIsNone(monitor.formatExtinction(None))

    def test_rolloverWritesTheNightSolution(self) -> None:
        # The finished night's astrometry seeds the next night; without it
        # the next night starts from an older solution of a creeping zoom.
        monitor, _ = self._makeMonitor()
        monitor.runOnce(self.dayObs)
        night = monitor.night
        monitor.runOnce(self.dayObs + 1)
        self.assertTrue(night.wroteSolution)
        self.assertIsNone(monitor.night)
        self.assertEqual(monitor.rows, {})


if __name__ == "__main__":
    unittest.main()
