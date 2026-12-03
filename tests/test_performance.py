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

"""Tests for the AOS timing plot in performance.py.

These tests catch:

1. The legend advertising ingest markers that were never drawn. The Butler
   ingest and S3 upload times come from the raws, which are removed from the
   embargo repo after a few days, so plots of older exposures have no such
   markers and their legend entries must go too.
2. The blitz bar's stages drifting from what DonutBlitzCornerTask actually
   logs. The stages are found by matching its log messages, so a marker
   edited out of step with ts_wep would silently merge two stages.
3. The blitz bar's labels overlapping each other, or falling outside the
   axes, when its stages are too short to hold their own labels.
"""

import logging
import os
import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, cast
from unittest import mock

from matplotlib.figure import Figure
from matplotlib.text import Text

import lsst.utils.tests
from lsst.daf.butler.logging import ButlerLogRecord, ButlerLogRecords
from lsst.rubintv.production.performance import createLegendBoxes, getBlitzSegments, plotAosTaskTimings

INGEST_LABELS = ("OODS ingest", "Butler ingest", "S3 upload")

SHUTTER_CLOSE = datetime(2025, 11, 16, 3, 59, 30, tzinfo=timezone.utc)
CWFS_IDS = [191, 192, 195, 196, 199, 200, 203, 204]
CORNER_TASK = "donutBlitzCornerTask"

# What DonutBlitzCornerTask (ts_wep v18.1.0) logged at each stage boundary on
# a real run of 2025111500229, as (seconds into the quantum, message). These
# are copied from that run rather than derived from BLITZ_STAGE_MARKERS, as
# they are what catches a marker that no longer matches ts_wep.
CORNER_LOG = (
    (0.0, "Preparing execution of quantum for label=donutBlitzCornerTask dataId={visit: 2025111500229}."),
    (0.5, "Constructing task and executing quantum for label=donutBlitzCornerTask"),
    (1.0, "DonutBlitzCornerTask.runQuantum() on exposure 2025111500229"),
    (13.9, "butlerQC.get timing: raws=2.901s ptc=2.614s flat=3.780s total=12.935s"),
    (14.0, "DonutBlitzCornerTask.run() with 8 cores, butler elapsed=12.935s"),
    (14.4, "Running cutout workers on 8 corner detectors with 8 core(s)"),
    (20.1, "Cutout pipeline: 8 worker(s), 8/8 detector(s) returned, map: 5.709s"),
    (20.2, "WF dispatch (paired): 32 work unit(s)"),
    (28.9, "WF results (paired): 32/32 succeeded  wall=8.7s  fit_total=55.2s  fit_mean=1.7s"),
    (29.0, "Timing summary: butler=12.9s  refcat=0.4s  cutout=5.7s  danish=8.7s  total=15.2s"),
    (35.5, "Diagnostic plot: 6.542s"),
    (35.7, "run() execution: 21.742s"),
    (40.0, "Wrote donutBlitzCornerDonutPlot"),
    (53.2, "Execution of task 'donutBlitzCornerTask' on quantum {visit: 2025111500229} took 53.225 seconds"),
)

# The stages CORNER_LOG splits into when the quantum starts 10s after shutter
# close, as (label, start, end) in seconds since shutter close.
CORNER_STAGES = [
    ("prep", 10.0, 11.0),
    ("read inputs", 11.0, 23.9),
    ("refcats", 23.9, 24.4),
    ("ISR + cutouts", 24.4, 30.2),
    ("WF fit", 30.2, 38.9),
    ("catalog + plots", 38.9, 45.7),
    ("write", 45.7, 63.2),
]


def makeLogs(
    entries: list[tuple[float, str]] | tuple[tuple[float, str], ...], start: float
) -> ButlerLogRecords:
    """Make a quantum's log.

    Parameters
    ----------
    entries : `list` or `tuple` of `tuple` [`float`, `str`]
        The ``(seconds into the quantum, message)`` of each record.
    start : `float`
        When the quantum started, in seconds after ``SHUTTER_CLOSE``.

    Returns
    -------
    logs : `lsst.daf.butler.logging.ButlerLogRecords`
        The log records.
    """
    records = [
        ButlerLogRecord.from_record(
            logging.makeLogRecord(
                {
                    "msg": message,
                    "created": (SHUTTER_CLOSE + timedelta(seconds=start + seconds)).timestamp(),
                    "name": "lsst.test",
                    "levelno": logging.INFO,
                    "levelname": "INFO",
                }
            )
        )
        for seconds, message in entries
    ]
    return ButlerLogRecords.from_records(records)


def getStageTimes(logs: ButlerLogRecords) -> list[tuple[str, float, float]]:
    """Split a corner task log into its stages, rounded to the millisecond.

    Parameters
    ----------
    logs : `lsst.daf.butler.logging.ButlerLogRecords`
        The log to split.

    Returns
    -------
    stages : `list` of `tuple` [`str`, `float`, `float`]
        The ``(label, start, end)`` of each stage.
    """
    return [
        (segment.label, round(segment.start, 3), round(segment.end, 3))
        for segment in getBlitzSegments({CORNER_TASK: logs}, SHUTTER_CLOSE)
    ]


def legendLabels(fig: Figure) -> list[str]:
    ax = fig.axes[0]
    legend = ax.get_legend()
    assert legend is not None
    return [text.get_text() for text in legend.get_texts()]


class CreateLegendBoxesTestCase(lsst.utils.tests.TestCase):
    """Each ingest marker appears in the legend only when asked for, and
    the task colour entries are unaffected either way.
    """

    def test_allMarkersByDefault(self) -> None:
        # Live exposures still have their raws, so the default must keep
        # all three markers in the legend.
        fig = Figure()
        ax = fig.add_subplot()
        createLegendBoxes(ax, {"isr": "red"})
        self.assertEqual(legendLabels(fig), [*INGEST_LABELS, "isr"])

    def test_rawDerivedMarkersDropped(self) -> None:
        # The case for exposures whose raws have gone: OODS times come
        # from the EFD and survive, the Butler and S3 ones do not.
        fig = Figure()
        ax = fig.add_subplot()
        createLegendBoxes(ax, {"isr": "red"}, showButler=False, showS3=False)
        self.assertEqual(legendLabels(fig), ["OODS ingest", "isr"])

    def test_noMarkers(self) -> None:
        fig = Figure()
        ax = fig.add_subplot()
        createLegendBoxes(ax, {"isr": "red"}, showOods=False, showButler=False, showS3=False)
        self.assertEqual(legendLabels(fig), ["isr"])


class BlitzStagesTestCase(lsst.utils.tests.TestCase):
    """A blitz task's log splits into consecutive stages at its marker
    messages: a missing marker merges its stage into the one before rather
    than failing, colour codes don't hide a marker, and tasks with no
    markers are a single stage.
    """

    def test_cornerTaskLogSplitsIntoItsStages(self) -> None:
        # The stage boundaries are ts_wep's log messages, so this is what
        # fails if ts_wep rewords one of them, or a marker is mistyped.
        self.assertEqual(getStageTimes(makeLogs(CORNER_LOG, start=10.0)), CORNER_STAGES)

    def test_missingMarkerMergesIntoPreviousStage(self) -> None:
        # A reworded message must cost only the split at that boundary, not
        # the bar: the cutout stage absorbs the fit it can no longer tell
        # apart from it.
        entries = [entry for entry in CORNER_LOG if not entry[1].startswith("WF dispatch")]
        stages = getStageTimes(makeLogs(entries, start=10.0))
        self.assertNotIn("WF fit", [label for label, _, _ in stages])
        self.assertIn(("ISR + cutouts", 24.4, 38.9), stages)

    def test_colouredMessagesStillMatch(self) -> None:
        # ts_wep colours some of its log lines with ANSI escapes, so a marker
        # must match inside the message, not just at its start.
        entries = [
            (seconds, f"\x1b[1m\x1b[36m{message}\x1b[0m" if message.startswith("butlerQC") else message)
            for seconds, message in CORNER_LOG
        ]
        self.assertEqual(getStageTimes(makeLogs(entries, start=10.0)), CORNER_STAGES)

    def test_markerOnFirstRecordLeavesNoEmptyStage(self) -> None:
        # If the log starts at a stage's own marker there is no preparation
        # to show, and the stage must still be found rather than skipped
        # for having matched the record the empty first marker took.
        stages = getStageTimes(makeLogs(CORNER_LOG[2:], start=10.0))
        self.assertEqual(stages[0], ("read inputs", 11.0, 23.9))

    def test_otherTasksAreOneStageInTimeOrder(self) -> None:
        # formatBlitzTask has no markers, so it is one stage named after it,
        # and the stages of all the tasks come back in time order whatever
        # order the tasks are given in.
        formatLog = makeLogs([(0.0, "Preparing execution"), (1.0, "Execution took 1.0s")], start=65.0)
        cornerLog = makeLogs(CORNER_LOG, start=10.0)
        segments = getBlitzSegments({"formatBlitzTask": formatLog, CORNER_TASK: cornerLog}, SHUTTER_CLOSE)
        stages = [(segment.label, round(segment.start, 3), round(segment.end, 3)) for segment in segments]
        self.assertEqual(stages, CORNER_STAGES + [("formatBlitz", 65.0, 66.0)])


class BlitzBarTestCase(lsst.utils.tests.TestCase):
    """The AOS timing plot draws blitz as one labelled row above the
    detectors, only when it ran, with labels that neither overlap nor fall
    outside the axes, and says when it failed.
    """

    def setUp(self) -> None:
        # In CI mode the plot's time origin comes from the task results,
        # which these stubs don't provide.
        patcher = mock.patch.dict(os.environ, {"RAPID_ANALYSIS_CI": "false"})
        patcher.start()
        self.addCleanup(patcher.stop)

    def makePlot(self, cornerLog: ButlerLogRecords | None, failed: bool = False) -> Figure:
        expRecord = SimpleNamespace(
            timespan=SimpleNamespace(
                end=SimpleNamespace(utc=SimpleNamespace(to_datetime=lambda: SHUTTER_CLOSE))
            ),
            day_obs=20251115,
            seq_num=229,
        )
        results = {
            CORNER_TASK: SimpleNamespace(
                logs={} if cornerLog is None else {None: cornerLog},
                failures={None: "boom"} if failed else {},
            )
        }
        return plotAosTaskTimings(
            detectorList=CWFS_IDS,
            taskMap={},
            results=cast(Any, results),
            expRecord=cast(Any, expRecord),
            timings={},
            blitzTasks=[CORNER_TASK, "formatBlitzTask"],
        )

    def test_crowdedStagesAreAllLabelledWithoutOverlap(self) -> None:
        # Several sub-second stages side by side can't hold their own labels,
        # so these are lifted above the bar, and must be stacked clear of
        # each other and kept inside the axes.
        crowded = [(index * 0.3, message) for index, (_, message) in enumerate(CORNER_LOG)]
        fig = self.makePlot(makeLogs(crowded, start=10.0))
        axBottom = fig.axes[1]
        self.assertIn("blitz", [label.get_text() for label in axBottom.get_yticklabels()])

        labels = {text.get_text(): text for text in axBottom.texts}
        self.assertEqual(
            set(labels), {stage for stage, _, _ in CORNER_STAGES} | {"10.0s", f"{10.0 + 0.3 * 13:.1f}s"}
        )

        fig.canvas.draw()
        renderer = fig.canvas.get_renderer()  # type: ignore[attr-defined]
        axesBox = axBottom.get_window_extent(renderer)
        # The text alone, not an annotation's leader line, which passes
        # behind any label below it.
        boxes = {name: Text.get_window_extent(text, renderer) for name, text in labels.items()}
        for name, box in boxes.items():
            self.assertTrue(
                axesBox.x0 <= box.x0
                and box.x1 <= axesBox.x1
                and axesBox.y0 <= box.y0
                and box.y1 <= axesBox.y1,
                f"{name!r} label {box} is outside the axes {axesBox}",
            )
        names = sorted(boxes)
        for i, first in enumerate(names):
            for second in names[i + 1 :]:
                self.assertFalse(boxes[first].overlaps(boxes[second]), f"{first!r} overlaps {second!r}")

    def test_noBlitzRowWhenBlitzDidNotRun(self) -> None:
        # Most images have no blitz run, and must get no empty blitz row.
        fig = self.makePlot(None)
        axBottom = fig.axes[1]
        self.assertNotIn("blitz", [label.get_text() for label in axBottom.get_yticklabels()])
        self.assertEqual(len(axBottom.texts), 0)

    def test_failedRunSaysSo(self) -> None:
        # A failed run's bar stops early, and must not read as a fast one.
        fig = self.makePlot(makeLogs(CORNER_LOG, start=10.0), failed=True)
        self.assertIn("63.2s (failed)", [text.get_text() for text in fig.axes[1].texts])


class TestMemory(lsst.utils.tests.MemoryTestCase):
    pass


def setup_module(module: object) -> None:
    lsst.utils.tests.init()


if __name__ == "__main__":
    lsst.utils.tests.init()
    unittest.main()
