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
from __future__ import annotations

__all__ = [
    "PerformanceBrowser",
    "PerformanceMonitor",
]

import logging
import os
import re
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any, Iterable

import matplotlib.dates as mdates
import numpy as np
import pandas as pd
from astropy.time import Time
from matplotlib.axes import Axes
from matplotlib.figure import Figure
from matplotlib.lines import Line2D
from matplotlib.markers import CARETLEFTBASE, MarkerStyle
from matplotlib.patches import Patch

from lsst.daf.butler import MissingDatasetTypeError
from lsst.rubintv.production.formatters import getFilterColorName
from lsst.summit.utils.dateTime import dayObsIntToString
from lsst.summit.utils.efdUtils import getEfdData, makeEfdClient
from lsst.summit.utils.utils import getCameraFromInstrumentName
from lsst.utils.plotting import get_multiband_plot_colors
from lsst.utils.plotting.figures import make_figure

from .baseChannels import BaseButlerChannel
from .butlerQueries import getCurrentOutputRun
from .formatters import makePlotFile
from .locationConfig import LocationConfig
from .predicates import runningCI
from .processingControl import CameraControlConfig, PipelineComponents, buildPipelines
from .shardIo import writeMetadataShard
from .uploaders import MultiUploader

if TYPE_CHECKING:
    from lsst_efd_client import EfdClient

    from lsst.daf.butler import Butler, ButlerLogRecords, DatasetRef, DimensionRecord
    from lsst.daf.butler.logging import ButlerLogRecord
    from lsst.pipe.base.pipeline_graph import TaskNode

    from .payloads import Payload
    from .podDefinition import PodDetails

_LOG = logging.getLogger(__name__)

CWFS_SENSOR_NAMES = ("SW0", "SW1")  # these exclude the raft prefix so can't easily come from the camera
IMAGING_SENSOR_NAMES = ("S00", "S01", "S02", "S10", "S11", "S12", "S20", "S21", "S22")

AOS_TASK_COLORS = [
    "#1f77b4",
    "#ff7f0e",
    "#2ca02c",
    "#d62728",
    "#9467bd",
    "#8c564b",
    "#e377c2",
    "#7f7f7f",
    "#bcbd22",
    "#17becf",
]

OODS_DOT_COLOR = "tab:purple"
BUTLER_DOT_COLOR = "tab:orange"
S3_DOT_COLOR = "cyan"

MAX_LIVE_PROCESSING_DELAY = timedelta(minutes=10)

BLITZ_STAGE_COLORS = [
    "#8dd3c7",
    "#bebada",
    "#fdb462",
    "#80b1d3",
    "#b3de69",
    "#fccde5",
    "#ffed6f",
    "#d9d9d9",
]

BLITZ_STAGE_MARKERS: dict[str, tuple[tuple[str, str], ...]] = {
    "donutBlitzCornerTask": (
        ("", "prep"),
        ("DonutBlitzCornerTask.runQuantum()", "read inputs"),
        ("butlerQC.get timing", "refcats"),
        ("Running cutout workers", "ISR + cutouts"),
        ("WF dispatch", "WF fit"),
        ("WF results", "catalog + plots"),
        ("run() execution", "write"),
    ),
}

COLORMAP = get_multiband_plot_colors()
COLORMAP["unknown"] = "#FDFDFD"  # very slightly off-white
COLORMAP["white"] = "#FDFDFD"  # very slightly off-white


def isVisitType(task: TaskNode) -> bool:
    """
    Check if the task is a visit type.

    Parameters
    ----------
    task : `TaskNode`
        The task node.

    Returns
    -------
    isVisit : `bool`
        True if the task is a visit type, False otherwise.
    """
    return "visit" in task.dimensions


def isExposureType(task: TaskNode) -> bool:
    """
    Check if the task is an exposure type.

    Parameters
    ----------
    task : `TaskNode`
        The task node.

    Returns
    -------
    isExposure : `bool`
        True if the task is an exposure type, False otherwise.
    """
    return "exposure" in task.dimensions


def isDetectorLevel(task: TaskNode) -> bool:
    """
    Check if the task is detector level.

    Parameters
    ----------
    task : `TaskNode`
        The task node.

    Returns
    -------
    isDetector : `bool`
        True if the task is detector level, False otherwise.
    """
    return "detector" in task.dimensions


def isFocalPlaneLevel(task: TaskNode) -> bool:
    """
    Check if the task is focal plane level.

    Parameters
    ----------
    task : `TaskNode`
        The task node.

    Returns
    -------
    isFocalPlane : `bool`
        True if the task is focal plane level, False otherwise.
    """
    return not isDetectorLevel(task)


def getFail(log: ButlerLogRecords) -> str | None:
    """
    Get the failure message from the log records.

    Parameters
    ----------
    log : `ButlerLogRecords`
        The log records.

    Returns
    -------
    message : `str` or `None`
        The failure message if found, None otherwise.
    """
    for line in log:
        if line.levelname == "ERROR":
            return line.message
    return None


def getExpRecord(butler: Butler, dayObs: int, seqNum: int) -> DimensionRecord | None:
    """
    Get the exposure record for a given day and sequence number.

    Parameters
    ----------
    butler : `Butler`
        The butler instance.
    dayObs : `int`
        The day of observation.
    seqNum : `int`
        The sequence number.

    Returns
    -------
    expRecord : `DimensionRecord` or `None`
        The exposure record if found, None otherwise.
    """
    try:
        (expRecord,) = butler.registry.queryDimensionRecords(
            "exposure", where=f"exposure.day_obs={dayObs} and exposure.seq_num={seqNum}"
        )
        return expRecord
    except ValueError:
        # ``(x,) = it`` raises ValueError when ``it`` is empty or has
        # more than one element — i.e. the day_obs/seq_num combination
        # is unknown to the butler. Any other exception (bad query,
        # missing collection, etc.) is a real bug and should propagate.
        return None


def getVisitRecord(butler: Butler, expRecord: DimensionRecord) -> DimensionRecord | None:
    """
    Get the visit record for a given exposure record.

    Parameters
    ----------
    butler : `Butler`
        The butler instance.
    expRecord : `DimensionRecord`
        The exposure record.

    Returns
    -------
    visitRecord : `DimensionRecord` or `None`
        The visit record if found, None otherwise.
    """
    try:
        (visitRecord,) = butler.registry.queryDimensionRecords("visit", where=f"visit={expRecord.id}")
        return visitRecord
    except ValueError:
        # ``(x,) = it`` raises ValueError when the visit hasn't been
        # defined yet — i.e. ``define-visits`` hasn't run for this
        # exposure. Any other exception is a real bug.
        return None


def makeWhere(task: TaskNode, record: DimensionRecord) -> str:
    """
    Make a where clause for querying datasets.

    Parameters
    ----------
    task : `TaskNode`
        The task node.
    record : `DimensionRecord`
        The dimension record.

    Returns
    -------
    where : `str`
        The where clause.
    """
    if isVisitType(task):
        return f"visit={record.id}"
    else:
        return f"exposure={record.id}"


def getTaskTime(logs: ButlerLogRecords, method: str = "first-last") -> float:
    """
    Calculate the time taken by a task from its logs.

    Parameters
    ----------
    logs : `ButlerLogRecords`
        The log records.
    method : `str`, optional
        The method to use for calculating time. Options are "first-last"
        (default) or "parse".

    Returns
    -------
    time : `float`
        The time taken by the task in seconds.
    """
    if method == "first-last":
        return (logs[-1].asctime - logs[0].asctime).total_seconds()
    elif method == "parse":
        message = logs[-1].message
        match = re.search(r"\btook\s+(\d+\.\d+)", message)
        if match:
            return float(match.group(1))
        else:
            raise ValueError(f"Failed to parse log line: {message}")
    else:
        raise ValueError(f"Unknown getTaskTime option {method=}")


def makeTitle(record: DimensionRecord) -> str:
    """
    Make a title for a plot based on the exp/visit record and detector.

    Parameters
    ----------
    record : `DimensionRecord`
        The exposure or visit record.

    Returns
    -------
    title : `str`
        The title for the plot.
    """
    r = record
    title = f"dayObs={r.day_obs} - seqNum={r.seq_num}\n"
    title += (
        f"{r.exposure_time:.1f}s {r.observation_type} ({r.physical_filter}) image, {r.observation_reason}"
    )
    return title


@dataclass(frozen=True)
class TimeOrigin:
    """
    The time a run's task timings are plotted from.

    Parameters
    ----------
    time : `datetime.datetime`
        The origin, timezone-aware.
    processingDelay : `datetime.timedelta` or `None`
        How long after shutter close the processing started, if that was too
        long after for it to have been live, otherwise `None`.
    """

    time: datetime
    processingDelay: timedelta | None


def getTimeOrigin(expRecord: DimensionRecord, taskResults: Iterable[TaskResult]) -> TimeOrigin:
    """
    Get the time to plot a run's task timings from.

    That is shutter close for an exposure processed live. One processed more
    than ``MAX_LIVE_PROCESSING_DELAY`` after it was taken, whether reprocessed,
    caught up after an outage, or replayed by the CI suite, has task timings
    unrelated to its readout and ingest, so they are plotted from the start of
    its processing instead.

    Parameters
    ----------
    expRecord : `DimensionRecord`
        The exposure or visit record.
    taskResults : `Iterable` [`TaskResult`]
        The results of the tasks which processed it.

    Returns
    -------
    origin : `TimeOrigin`
        The time to plot from, and the processing delay if not live.
    """
    shutterClose = expRecord.timespan.end.utc.to_datetime(timezone=timezone.utc)
    starts = [tr.startTimeOverall for tr in taskResults if tr.startTimeOverall is not None]
    if not starts or min(starts) - shutterClose <= MAX_LIVE_PROCESSING_DELAY:
        return TimeOrigin(shutterClose, None)
    return TimeOrigin(min(starts), min(starts) - shutterClose)


def formatDelay(delay: timedelta) -> str:
    """
    Format a processing delay for a plot.

    Parameters
    ----------
    delay : `datetime.timedelta`
        The delay.

    Returns
    -------
    text : `str`
        The delay in the largest of minutes, hours or days that reads as at
        least two of them.
    """
    hours = delay.total_seconds() / 3600
    if hours >= 48:
        return f"{hours / 24:.1f} days"
    if hours >= 2:
        return f"{hours:.1f} hours"
    return f"{hours * 60:.0f} minutes"


def plotGantt(
    expRecord: DimensionRecord,
    taskResults: list[TaskResult],
    ignoreTasks: list[str] | None = None,
    timings: list[str] | None = None,
    figsize: tuple[float, float] = (10, 6),
    barHeight: float = 0.6,
) -> Figure:
    """
    Plot a Gantt chart of task results.

    For each task, puts a vertical mark at the absolute start and end time,
    and a horizontal bar in the middle of that region, with a width of the
    standard deviation of the time taken by that task. Seconds are counted
    from the origin `getTimeOrigin` gives, and shutter close is marked only
    if that is it.

    Parameters
    ----------
    expRecord : `DimensionRecord`
        The exposure or visit record.
    taskResults : `list` of `TaskResult`
        The list of task results to plot.
    ignoreTasks : `list` of `str`, optional
        A list of task names to exclude from the plot.
    timings : `list` of `str`, optional
        A list of strings to display in a text box on the plot.
    figsize : `tuple`, optional
        The size of the figure.
    barHeight : `float`, optional
        The height of the bars in the Gantt chart.

    Returns
    -------
    fig : `matplotlib.figure.Figure`
        The figure object.
    """
    fig = make_figure(figsize=figsize)
    ax = fig.gca()

    if ignoreTasks is None:
        ignoreTasks = []

    if timings is None:
        timings = []

    valid = [
        tr
        for tr in taskResults
        if isinstance(tr.startTimeOverall, datetime)
        and isinstance(tr.endTimeOverall, datetime)
        and tr.taskName not in ignoreTasks
    ]
    origin = getTimeOrigin(expRecord, valid)
    isLive = origin.processingDelay is None
    originNum = mdates.date2num(origin.time)
    if origin.processingDelay is not None:
        timings = [*timings, f"Processed {formatDelay(origin.processingDelay)} after shutter close"]

    for i, tr in enumerate(valid):
        startNum = mdates.date2num(tr.startTimeOverall)
        endNum = mdates.date2num(tr.endTimeOverall)

        # Plot vertical marks at start and end times
        ax.plot(startNum, i, marker="|", c="k")
        ax.plot(endNum, i, marker="|", c="k")
        ax.plot([startNum, endNum], [i, i], c="k", lw=0.5)

        duration = endNum - startNum
        ax.barh(i, width=duration, left=startNum, height=barHeight)

    ax.set_yticks(range(len(valid)))
    # Align labels with the start of each bar
    ax.set_yticklabels([tr.taskName for tr in valid], ha="right")
    fig.subplots_adjust(left=0.2)

    # Configure the primary axis for date display at the top
    ax.xaxis_date()
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%Y-%m-%d %H:%M:%S"))
    ax.xaxis.set_ticks_position("top")
    ax.xaxis.set_label_position("top")
    # align and rotate top ticks correctly
    ax.tick_params(
        axis="x", which="major", pad=2, rotation=30, labeltop=True, labelbottom=False, labelrotation=30
    )
    # left‑align each label to its tick, keeping the rotated anchor
    for lbl in ax.xaxis.get_ticklabels():
        lbl.set_horizontalalignment("left")
        lbl.set_rotation_mode("anchor")

    if isLive:
        ax.axvline(x=originNum, color="r", linestyle="--", alpha=0.7, label="Shutter Close")

    textBoxText = "\n".join(timings)
    if textBoxText:
        ax.text(
            0.98,
            0.85,
            textBoxText,
            transform=ax.transAxes,
            ha="right",
            va="top",
            bbox=dict(facecolor="w", alpha=0.8),
        )

    # Semi-transparent grid every 30 s after the origin
    if valid:
        lastEndNum = max(mdates.date2num(tr.endTimeOverall) for tr in valid)
        stepDays = 30 / (24 * 60 * 60)  # 30 s in Matplotlib date units
        t = originNum + stepDays
        while t <= lastEndNum:
            ax.axvline(x=t, color="gray", linestyle=":", alpha=0.4, lw=0.5)
            t += stepDays

        def date2sec(x: float) -> float:
            return (x - originNum) * 24 * 60 * 60

        def sec2date(x: float) -> float:
            return originNum + x / (24 * 60 * 60)

        secax = ax.secondary_xaxis("bottom", functions=(date2sec, sec2date))  # type: ignore[arg-type]
        secax.set_xlabel(f"Time (seconds from {'shutter close' if isLive else 'processing start'})")

    fig.tight_layout()
    # Legend for shutter close and grid lines
    legendElements = [Line2D([0], [0], color="gray", linestyle=":", alpha=0.7, lw=0.5, label="30s intervals")]
    if isLive:
        legendElements.insert(
            0, Line2D([0], [0], color="r", linestyle="--", alpha=0.9, label="Shutter Close")
        )
    ax.legend(handles=legendElements, loc="upper right", fontsize="small")

    # Create a separate title outside the plot area
    title = makeTitle(expRecord)
    # Position title in the top-left corner outside the main axes
    # Using figure coordinates (0,0 is bottom-left of figure)
    fig.text(0.02, 0.98, title, ha="left", va="top", fontsize="medium")

    return fig


def calcTimeSinceShutterClose(
    expRecord: DimensionRecord,
    taskResult: TaskResult,
    startOrEnd: str = "start",
) -> float:
    """
    Calculate the time since shutter close for a task result.

    Parameters
    ----------
    expRecord : `DimensionRecord`
        The exposure record.
    taskResult : `TaskResult`
        The task result.
    startOrEnd : `str`, optional
        Whether to use the "start" or "end" time of the task. Default is
        "start".

    Returns
    -------
    timeSinceShutterClose : `float`
        The time since shutter close in seconds. Returns NaN if time is
        missing.
    """
    if startOrEnd not in ["start", "end"]:
        raise ValueError(f"Invalid option {startOrEnd=}")

    if taskResult.startTimeOverall is None:  # if it has a start it has an end, and vice versa
        log = logging.getLogger("lsst.rubintv.production.performance.calcTimeSinceShutterClose")
        log.warning(f"Task {taskResult.taskName} has no {startOrEnd} time")
        return float("nan")

    shutterClose: datetime = expRecord.timespan.end.utc.to_datetime()
    if startOrEnd == "start":
        taskTime = taskResult.startTimeOverall.astimezone(timezone.utc).replace(tzinfo=None)
    else:  # naked else for mypy, start/end checked on function entry
        assert taskResult.endTimeOverall is not None, "endTimeOverall should not be None if start is not None"
        taskTime = taskResult.endTimeOverall.astimezone(timezone.utc).replace(tzinfo=None)

    return (taskTime - shutterClose).total_seconds()


@dataclass
class TaskResult:
    """
    Details about task performance.

    Parameters
    ----------
    record : `DimensionRecord`
        The dimension record.
    task : `TaskNode`
        The task node.
    taskName : `str`
        The name of the task.
    detectors : `list` of `int` or `None`
        The list of detectors for which the task ran.
    detectorTimings : `dict`
        The timings for each detector on the task.
    failures : `dict`
        The failures for each detector, if present.
    logs : `dict`
        The logs for each detector.
    """

    record: DimensionRecord
    task: TaskNode
    taskName: str
    detectors: list[int | None]
    detectorTimings: dict[int | None, float]
    failures: dict[int | None, str]
    logs: dict[int | None, ButlerLogRecords]

    def __init__(
        self,
        butler: Butler,
        record: DimensionRecord,
        task: TaskNode,
        locationConfig: LocationConfig,
        debug: bool = False,
    ) -> None:
        self.record = record
        self.task = task
        self.taskName = task.label

        self.detectors: list[int | None] = []
        self.logs: dict[int | None, ButlerLogRecords] = {}
        self.detectorTimings: dict[int | None, float] = {}
        self.failures: dict[int | None, str] = {}

        where = makeWhere(task, record)
        dRefs: list[DatasetRef] = []
        if runningCI():  # must just use the tip of the chain for CI runs
            collection = getCurrentOutputRun(butler, locationConfig, "LSSTCam")
        else:  # processing old data in production envs means we need to look down the chain
            collection = locationConfig.getOutputChain("LSSTCam")
        assert collection is not None, "Collection should not be None, this isn't tested by scons"
        try:
            dRefs = butler.query_datasets(
                f"{self.taskName}_log",
                collections=[collection],
                find_first=True,
                where=where,
                explain=False,
            )
        except MissingDatasetTypeError:
            # this should only happen in CI or if a task has *never* been run
            # in the repo (otherwise it's just an empty query result)
            return

        if debug:
            print(f"Loading logs for {self.taskName=} with {where=} from {len(dRefs)=} dRefs")

        for i, dRef in enumerate(dRefs):
            _d = dRef.dataId.get("detector")  # `None` for focalPlane level
            detector = int(_d) if _d is not None else None
            self.logs[detector] = butler.get(dRef)
            self.detectors.append(detector)

        if debug:
            print(f"{self.detectors=}")

        if not self.logs:
            return

        if isDetectorLevel(task):
            for detector in self.detectors:
                failMessage = getFail(self.logs[detector])
                time = getTaskTime(self.logs[detector])
                self.detectorTimings[detector] = time
                if failMessage:
                    self.failures[detector] = failMessage
        else:
            detector = None
            self.detectors = [None]
            failMessage = getFail(self.logs[detector])
            time = getTaskTime(self.logs[detector])
            self.detectorTimings[detector] = time
            if failMessage:
                self.failures[detector] = failMessage

    @property
    def isVisitType(self) -> bool:
        return isVisitType(self.task)

    @property
    def isExposureType(self) -> bool:
        return isExposureType(self.task)

    @property
    def isDetectorLevel(self) -> bool:
        return isDetectorLevel(self.task)

    @property
    def isFocalPlaneLevel(self) -> bool:
        return isFocalPlaneLevel(self.task)

    @property
    def dayObs(self) -> int:
        return self.record.day_obs

    @property
    def recordType(self) -> str:
        if self.isExposureType:
            return "exposure"
        elif self.isVisitType:
            return "visit"
        else:
            raise RuntimeError(f"Unknown record type for {self.taskName=}")

    @property
    def seqNum(self) -> int:
        if self.isExposureType:
            return self.record.seq_num
        else:
            # TODO: improve this?
            return self.record.id % 10000

    @property
    def maxTime(self) -> float:
        """Maximum time taken by any detector."""
        return max(self.detectorTimings.values()) if self.detectorTimings else float("nan")

    @property
    def minTime(self) -> float:
        """Minimum time taken by any detector."""
        return min(self.detectorTimings.values()) if self.detectorTimings else float("nan")

    @property
    def meanTime(self) -> float:
        """Average time taken by all detectors."""
        if not self.detectorTimings:
            return float("nan")
        return float(np.mean(list(self.detectorTimings.values())))

    @property
    def stdDevTime(self) -> float:
        """Standard deviation of time taken by all detectors."""
        if not self.detectorTimings:
            return 0.0
        return float(np.std(list(self.detectorTimings.values())))

    @property
    def numDetectors(self) -> int:
        """Number of detectors."""
        return len(self.detectors)

    @property
    def numFailures(self) -> int:
        """Number of failures."""
        return len(self.failures)

    @property
    def startTimeOverall(self) -> datetime | None:
        """Overall start time of the first quantum in the set of logs"""
        if not self.logs:
            return None
        return min(log[0].asctime for log in self.logs.values())

    @property
    def endTimeOverall(self) -> datetime | None:
        """Overall end time of the last quantum in the set of logs"""
        if not self.logs:
            return None
        return max(log[-1].asctime for log in self.logs.values())

    @property
    def endTimeAfterShutterClose(self) -> float | None:
        """Elapsed time of the end of the last quantum in the set of logs since
        shutter close
        """
        return calcTimeSinceShutterClose(self.record, self, startOrEnd="end")

    @property
    def startTimeAfterShutterClose(self) -> float | None:
        """Elapsed time of the start of the first quantum in the set of logs
        since shutter close
        """
        return calcTimeSinceShutterClose(self.record, self, startOrEnd="start")

    def printLog(self, detector: int | None, differentialMode: bool = True) -> None:
        """
        Print the per-line log times for a task.

        Prints the log for a given detector (if it's a detector level) task,
        with the associated time for each line. This is useful for debugging
        and understanding the time taken by each step.

        Parameters
        ----------
        detector : `int` or `None`
            The detector ID, or None for focal-plane tasks.
        differentialMode : `bool`, optional
            If True, print time since previous log message. If False, print
            ISO timestamp. Default is True.
        """
        if not self.logs:
            return

        if isDetectorLevel(self.task):
            if detector is None:
                raise ValueError("detector must be specified for detector level tasks")
            if detector not in self.logs:
                raise ValueError(f"Detector {detector} not found in logs")
            logs = self.logs[detector]
        else:
            if detector is not None:
                raise ValueError("detector must be None for non-detector level tasks")
            logs = self.logs[None]

        detStr = f"for detector {detector} " if detector is not None else ""  # contains trailing space
        if differentialMode:
            print(f"Differential mode logs for {self.taskName} {detStr}on {self.record.id}:")
            print("<time **since previous** log message> - log message")
        else:
            print(f"ISO-format logs for {self.taskName} {detStr}on {self.record.id}:")
            print("<time of log> - log message")

        firstLine = logs[0]
        timestamp = firstLine.asctime.isoformat() if not differentialMode else "0.0"
        print(timestamp, logs[0].message)
        for i, line in enumerate(logs[1:], start=1):  # start=1 to match the actual index in logs
            if differentialMode:
                timestamp = f"{(line.asctime - logs[i - 1].asctime).total_seconds():.2f}s"
            else:
                timestamp = line.asctime.isoformat()
            print(f"{timestamp} {line.message}")


@dataclass
class AosMetrics:
    """
    Metrics calculated for the AOS performance plot.

    Parameters
    ----------
    staircaseTimings : `dict`
        Timings for the staircase plot events.
    legendItems : `dict`
        Items to display in the legend box.
    """

    staircaseTimings: dict[str, float]
    legendItems: dict[str, float]
    oodsIngestTimes: dict[int, float]
    butlerIngestTimes: dict[int, float]
    s3UploadTimes: dict[int, float]


@dataclass(frozen=True)
class TimingSegment:
    """
    A labelled span of a task's runtime.

    Parameters
    ----------
    label : `str`
        What the task was doing.
    start : `float`
        When the span started, in seconds since the reference time.
    end : `float`
        When the span ended, in seconds since the reference time.
    """

    label: str
    start: float
    end: float


def splitLogIntoStages(
    logs: Iterable[ButlerLogRecord], markers: Iterable[tuple[str, str]], t0: datetime
) -> list[TimingSegment]:
    """
    Split a quantum's log into consecutive labelled stages.

    Each stage starts at the first record, from the previous stage's start
    on, whose message contains the stage's marker, and runs until the next
    stage found starts, or to the final record for the last one. An empty
    marker matches the first record. A stage whose marker is never found is
    merged into the one before it, so a change to the task's log messages
    coarsens the split rather than breaking it. Markers are matched anywhere
    in the message, as the task may colour its log lines.

    Parameters
    ----------
    logs : `Iterable` [`lsst.daf.butler.logging.ButlerLogRecord`]
        The quantum's log records, in the order they were emitted.
    markers : `Iterable` [`tuple` [`str`, `str`]]
        The ``(marker, label)`` pair for each stage, in the order they run.
    t0 : `datetime.datetime`
        The time to measure the stages from.

    Returns
    -------
    stages : `list` [`TimingSegment`]
        The stages found, in order, omitting any of zero duration.
    """
    records = list(logs)
    if not records:
        return []

    starts: list[tuple[datetime, str]] = []
    searchFrom = 0
    for marker, label in markers:
        for index in range(searchFrom, len(records)):
            if marker in records[index].message:
                starts.append((records[index].asctime, label))
                searchFrom = index
                break

    ends = [start for start, _ in starts[1:]] + [records[-1].asctime]
    return [
        TimingSegment(label, (start - t0).total_seconds(), (end - t0).total_seconds())
        for (start, label), end in zip(starts, ends)
        if end > start
    ]


def getBlitzSegments(blitzLogs: dict[str, ButlerLogRecords], t0: datetime) -> list[TimingSegment]:
    """
    Get the stages of the blitz tasks which ran, in time order.

    Tasks in ``BLITZ_STAGE_MARKERS`` are split into their stages, and any
    other task is a single stage named after it.

    Parameters
    ----------
    blitzLogs : `dict` [`str`, `lsst.daf.butler.logging.ButlerLogRecords`]
        The log of each blitz task which ran, keyed by task label.
    t0 : `datetime.datetime`
        The time to measure the stages from.

    Returns
    -------
    segments : `list` [`TimingSegment`]
        The stages of all the tasks, sorted by start time.
    """
    segments: list[TimingSegment] = []
    for taskName, logs in blitzLogs.items():
        markers = BLITZ_STAGE_MARKERS.get(taskName, (("", taskName.removesuffix("Task")),))
        segments.extend(splitLogIntoStages(logs, markers, t0))
    return sorted(segments, key=lambda segment: segment.start)


class PerformanceBrowser:
    """
    Class for browsing performance data.

    Parameters
    ----------
    butler : `Butler`
        The butler instance.
    instrument : `str`
        The instrument name.
    locationConfig : `LocationConfig`
        The location configuration.
    debug : `bool`, optional
        Whether to enable debug mode. Default is False.
    """

    def __init__(
        self,
        butler: Butler,
        instrument: str,
        locationConfig: LocationConfig,
        debug: bool = False,
    ) -> None:
        self.butler = butler
        self.instrument = instrument
        self.locationConfig = locationConfig
        self.debug = debug
        self.camera = getCameraFromInstrumentName(instrument)
        self.detNums = [d.getId() for d in self.camera]

        _, pipelines = buildPipelines(
            instrument=instrument,
            locationConfig=locationConfig,
            butler=butler,
        )
        self.pipelines: dict[str, PipelineComponents] = pipelines
        self.whos = list(self.pipelines.keys())
        self.data: dict[DimensionRecord, dict[str, TaskResult]] = {}

        self.taskDict: dict[str, TaskNode] = {}
        people = self.pipelines.keys()
        for who in people:
            self.taskDict.update(self.pipelines[who].getTasks())

    def loadData(self, expRecord: DimensionRecord, reload: bool = False) -> None:
        """
        Load data for the given exposure record.

        Parameters
        ----------
        expRecord : `DimensionRecord`
            The exposure record.
        reload : `bool`, optional
            Whether to force reload data. Default is False.
        """
        # have data and not reloading
        if expRecord in self.data and not reload:
            return

        # don't have data, so try loading regardless
        if expRecord not in self.data:
            reload = True

        data: dict[str, TaskResult] = {}
        visitRecord = getVisitRecord(self.butler, expRecord)

        for taskName, task in self.taskDict.items():
            isVisit = isVisitType(task)

            if isVisit and visitRecord is None:
                if self.debug:
                    print(f"Skipping {taskName} - no visit record")
                continue

            record = visitRecord if isVisit else expRecord
            assert record is not None

            taskResult = TaskResult(
                butler=self.butler,
                record=record,
                task=task,
                locationConfig=self.locationConfig,
            )
            data[taskName] = taskResult
        self.data[expRecord] = data

    def getResults(self, expRecord: DimensionRecord, taskName: str, reload: bool = False) -> TaskResult:
        """
        Get the results for a specific task.

        Parameters
        ----------
        expRecord : `DimensionRecord`
            The exposure record.
        taskName : `str`
            The name of the task.
        reload : `bool`, optional
            Whether to force reload data. Default is False.

        Returns
        -------
        result : `TaskResult`
            The results for the specified task.
        """
        self.loadData(expRecord, reload=reload)
        try:
            return self.data[expRecord][taskName]
        except KeyError:
            raise ValueError(f"No data found for {taskName} found for {expRecord.id=}")

    def plot(
        self, expRecord: DimensionRecord, reload: bool = False, ignoreTasks: list[str] | None = None
    ) -> Figure:
        """
        Plot the results for all tasks.

        Parameters
        ----------
        expRecord : `DimensionRecord`
            The exposure record.
        reload : `bool`, optional
            Whether to force reload data. Default is False.
        ignoreTasks : `list` of `str`, optional
            List of task names to ignore.

        Returns
        -------
        fig : `matplotlib.figure.Figure`
            The Gantt chart figure for the exposure.
        """
        self.loadData(expRecord, reload=reload)
        data = self.data[expRecord]
        if not data:
            raise ValueError(f"No data found for {expRecord.id=}")

        taskResults = list(data.values())

        resultsDict = {tr.taskName: tr for tr in taskResults}
        textItems = []

        isrDt = calcTimeSinceShutterClose(expRecord, resultsDict["isr"], startOrEnd="start")
        textItems.append(f"Shutter close to isr start: {isrDt:.1f} s")

        calcZernikesTaskName = getZernikeCalculatingTaskName(resultsDict)

        if calcZernikesTaskName in resultsDict:
            zernikeDt = calcTimeSinceShutterClose(
                expRecord, resultsDict[calcZernikesTaskName], startOrEnd="end"
            )
            textItems.append(f"Shutter close to zernike end: {zernikeDt:.1f} s")

        fig = plotGantt(expRecord, taskResults, ignoreTasks=ignoreTasks, timings=textItems)
        return fig

    def printLogs(self, expRecord: DimensionRecord, full: bool = False, reload: bool = False) -> None:
        """
        Print logs for the given exposure record.

        Parameters
        ----------
        expRecord : `DimensionRecord`
            The exposure record.
        full : `bool`, optional
            Whether to print full logs. Default is False.
        reload : `bool`, optional
            Whether to force reload data. Default is False.
        """
        self.loadData(expRecord, reload)
        data = self.data[expRecord]

        for taskName, taskResult in data.items():
            nItems = len(taskResult.detectors)
            if nItems == 0:
                continue
            print(f"{taskResult.taskName}: {nItems} datasets")
            timings = (
                f"  min={taskResult.minTime:.2f}s - "
                f"mean={taskResult.meanTime:.2f}s - "
                f"max={taskResult.maxTime:.2f}s"
            )
            print(timings)
            if full:
                for detector, timing in sorted(taskResult.detectorTimings.items()):
                    success = "✅" if detector not in taskResult.failures else "❌"
                    print(f"  {success} {detector if detector is not None else 'None':>3}: {timing:.1f}s")

            if taskResult.numFailures > 0:
                print(f"  {taskResult.numFailures} failures")
                for detector, failMessage in taskResult.failures.items():
                    print(f"    {detector}: {failMessage}")

    def createAosPlot(
        self,
        record: DimensionRecord,
        taskResults: dict[str, TaskResult],
        efdClient: EfdClient,
        cwfsDetNums: Iterable[int],
        metrics: AosMetrics | None = None,
    ) -> Figure | None:
        """
        Create the AOS task timing plot.

        Parameters
        ----------
        record : `DimensionRecord`
            The exposure record.
        taskResults : `dict`
            The task results.
        efdClient : `EfdClient`
            The EFD client.
        cwfsDetNums : `Iterable` of `int`
            The list of CWFS detector numbers.
        metrics : `AosMetrics`, optional
            The calculated metrics. If None, they will be calculated.

        Returns
        -------
        fig : `matplotlib.figure.Figure` or `None`
            The figure object, or None if required tasks are missing.
        """
        # Check we have the necessary tasks
        calcZernikesTaskName = getZernikeCalculatingTaskName(taskResults)
        if calcZernikesTaskName is None or "isr" not in taskResults:
            log = logging.getLogger(__name__)
            log.warning(f"Skipping AOS plot for {record.id}: missing isr and/or zernike-calculating task")
            return None

        if metrics is None:
            metrics = calculateAosMetrics(self.butler, efdClient, record, taskResults, cwfsDetNums)

        legendExtraLines = [f"{k}: {v:.2f}s" for k, v in metrics.legendItems.items()]

        aosTasks = set()
        blitzTasks = set()
        pipelines = self.pipelines
        aosPipelines = [p for p in pipelines.keys() if "aos" in p.lower()]
        for who in aosPipelines:
            step1aTasks = set(pipelines[who].getTasks(["step1a"]).keys())
            if pipelines[who].isBlitz:
                blitzTasks |= step1aTasks
            else:
                aosTasks |= step1aTasks

        taskMap = {
            taskName: AOS_TASK_COLORS[i % len(AOS_TASK_COLORS)] for i, taskName in enumerate(sorted(aosTasks))
        }

        fig = plotAosTaskTimings(
            detectorList=list(cwfsDetNums),
            taskMap=taskMap,
            results=taskResults,
            expRecord=record,
            timings=metrics.staircaseTimings,
            legendExtraLines=legendExtraLines,
            oodsIngestTimes=metrics.oodsIngestTimes,
            butlerIngestTimes=metrics.butlerIngestTimes,
            s3UploadTimes=metrics.s3UploadTimes,
            blitzTasks=blitzTasks,
        )
        return fig


class PerformanceMonitor(BaseButlerChannel):
    """
    Monitor for performance metrics.

    Parameters
    ----------
    locationConfig : `LocationConfig`
        The location configuration.
    butler : `Butler`
        The butler instance.
    instrument : `str`
        The instrument name.
    podDetails : `PodDetails`
        The pod details.
    doRaise : `bool`, optional
        Whether to raise exceptions. Default is False.
    """

    def __init__(
        self,
        locationConfig: LocationConfig,
        butler: Butler,
        instrument: str,
        podDetails: PodDetails,
        *,
        doRaise: bool = False,
    ) -> None:
        super().__init__(
            locationConfig=locationConfig,
            butler=butler,
            podDetails=podDetails,
            doRaise=doRaise,
        )
        self.s3Uploader: MultiUploader = MultiUploader()
        self.log.info(f"Performance monitor running, consuming from {self.podDetails.queueName}")
        self.perf = PerformanceBrowser(butler, instrument, locationConfig)
        self.shardsDirectory = locationConfig.raPerformanceShardsDirectory
        self.instrument = instrument  # why isn't this being set in the base class?!
        self.efdClient = makeEfdClient()
        self.cameraControl = CameraControlConfig()

    def callback(self, payload: Payload) -> None:
        """
        Callback function to be called when a new exposure is available.

        Parameters
        ----------
        payload : `Payload`
            The payload containing the exposure information.
        """
        dataId = payload.dataId
        record = None
        if "exposure" in dataId.dimensions:
            record = dataId.records["exposure"]
        elif "visit" in dataId.dimensions:
            record = dataId.records["visit"]

        if record is None:
            raise RuntimeError(f"Failed to find exposure or visit record in {dataId=}")

        self.log.info(f"Analyzing timing info for {record.id}...")
        t0 = time.time()
        self.perf.loadData(record)
        loadTime = time.time() - t0
        self.log.info(f"Loaded data for {record.id} in {loadTime:.2f}s")

        data = self.perf.data[record]
        if not data:
            raise ValueError(f"No data found for {record.id=}")

        taskResults = list(data.values())
        resultsDict = {tr.taskName: tr for tr in taskResults}

        textItems = []
        rubinTVtableItems: dict[str, str | dict[str, str]] = {}

        isrTaskNames = [k for k in resultsDict.keys() if "isr" in k.lower()]
        # isr runs on the AOS chips, cpVerifyIsr runs on the imaging chips for
        # calib type images, so deal with the keys and pick the quickest one to
        # start
        if len(isrTaskNames) != 0:
            minTime = 9999999.0
            for isrTaskName in isrTaskNames:
                isrDt = calcTimeSinceShutterClose(record, resultsDict[isrTaskName], startOrEnd="start")
                if isrDt < minTime:
                    minTime = isrDt
            textItems.append(f"Shutter close to isr start: {minTime:.1f} s")
            rubinTVtableItems["ISR start time (shutter)"] = f"{minTime:.2f}"

        calcZernikesTaskName = getZernikeCalculatingTaskName(resultsDict)

        if calcZernikesTaskName in resultsDict:
            zernikeDt = calcTimeSinceShutterClose(record, resultsDict[calcZernikesTaskName], startOrEnd="end")
            textItems.append(f"Shutter close to zernike end: {zernikeDt:.1f} s")
            rubinTVtableItems["Zernike delivery time (shutter)"] = f"{zernikeDt:.2f}"

        rubinTVtableItems["Exposure time"] = record.exposure_time
        rubinTVtableItems["Image type"] = record.observation_type
        rubinTVtableItems["Target"] = record.target_name

        fig = plotGantt(record, taskResults, timings=textItems)

        plotName = "timing_diagram"
        plotFile = makePlotFile(
            self.locationConfig, self.instrument, record.day_obs, record.seq_num, plotName, "jpg"
        )
        fig.tight_layout()
        fig.savefig(plotFile)
        self.s3Uploader.uploadPerSeqNumPlot(
            instrument="ra_performance",
            plotName=plotName,
            dayObs=record.day_obs,
            seqNum=record.seq_num,
            filename=plotFile,
        )

        for taskName, taskResult in data.items():
            nItems = len(taskResult.detectors)
            if nItems == 0:
                continue
            rubinTVtableItems[taskName] = f"{nItems} datasets"
            rubinTVtableItems[f"{taskName} min runtime"] = f"{taskResult.minTime:.2f}"
            rubinTVtableItems[f"{taskName} mean runtime"] = f"{taskResult.meanTime:.2f}"
            rubinTVtableItems[f"{taskName} max runtime"] = f"{taskResult.maxTime:.2f}"
            rubinTVtableItems[f"{taskName} std dev"] = f"{taskResult.stdDevTime:.2f}"
            rubinTVtableItems[f"{taskName} fail count"] = f"{taskResult.numFailures}"

            timingDict = {}
            timingDict["DISPLAY_VALUE"] = "⏱"
            for detector, timing in sorted(taskResult.detectorTimings.items()):
                success = "✅" if detector not in taskResult.failures else "❌"
                timingDict[f"{detector}"] = f"{success} in {timing:.1f}"
            rubinTVtableItems[f"{taskName} timings"] = timingDict

            if taskResult.numFailures > 0:
                failDict = {}
                failDict["DISPLAY_VALUE"] = "📖"
                for detector, failMessage in taskResult.failures.items():
                    failDict[f"{detector}"] = failMessage
                rubinTVtableItems[f"{taskName} failures"] = failDict

        md = {record.seq_num: rubinTVtableItems}
        writeMetadataShard(self.shardsDirectory, record.day_obs, md)

        self.uploadAosPlot(record, data)

        # callback() is only called for the long-running RA process, so clear
        # the cache so we don't have ever increasing memory usage
        self.perf.data = {}

    def uploadAosPlot(self, record: DimensionRecord, taskResults: dict[str, TaskResult]) -> None:
        """
        Create and upload the AOS task timing plot.

        Parameters
        ----------
        record : `DimensionRecord`
            The exposure record.
        taskResults : `dict[str, TaskResult]`
            The task results.
        """
        # Check we have the necessary tasks
        calcZernikesTaskName = getZernikeCalculatingTaskName(taskResults)
        if calcZernikesTaskName is None or "isr" not in taskResults:
            self.log.warning(
                f"Skipping AOS plot for {record.id}: missing isr and/or zernike-calculating task"
            )
            return

        cwfsDetNums = self.cameraControl.CWFS_IDS
        metrics = calculateAosMetrics(self.butler, self.efdClient, record, taskResults, cwfsDetNums)

        md: dict[int, dict[str, Any]] = {record.seq_num: metrics.legendItems}
        md[record.seq_num].update(metrics.staircaseTimings.items())
        writeMetadataShard(self.shardsDirectory, record.day_obs, md)

        fig = self.perf.createAosPlot(record, taskResults, self.efdClient, cwfsDetNums, metrics=metrics)
        if fig is None:
            return

        plotName = "aos_timing"
        plotFile = makePlotFile(
            self.locationConfig, self.instrument, record.day_obs, record.seq_num, plotName, "jpg"
        )
        fig.savefig(plotFile)
        self.s3Uploader.uploadPerSeqNumPlot(
            instrument="ra_performance",
            plotName=plotName,
            dayObs=record.day_obs,
            seqNum=record.seq_num,
            filename=plotFile,
        )


def getEffectiveReadoutDuration(client: EfdClient, expRecord: DimensionRecord) -> float:
    """
    Get the time taken to read out the exposure, as seconds since end of
    exposure.

    Parameters
    ----------
    client : `EfdClient`
        The EFD client.
    expRecord : `DimensionRecord`
        The exposure record.

    Returns
    -------
    timestamp : `float`
        The end readout timestamp (seconds since end of exposure).
    """
    data = getEfdData(client, "lsst.sal.MTCamera.logevent_endReadout", expRecord=expRecord, postPadding=30)
    timestamp = data[data["imageName"] == expRecord.obs_id]["timestampEndOfReadout"].iloc[0]
    return timestamp - expRecord.timespan.end.unix_tai


def getS3UploadTimes(butler: Butler, record: DimensionRecord) -> dict[int, float]:
    """
    Get the S3 upload times for the raw data.

    Parameters
    ----------
    butler : `Butler`
        The butler instance.
    record : `DimensionRecord`
        The exposure record.

    Returns
    -------
    uploadTimes : `dict[int, float]`
        Dictionary of detector number to S3 upload time after shutter close.
        Empty if the raws are no longer in the repo.
    """
    where = "detector in (192, 196, 200, 204, 191, 195, 199, 203)"
    dRefs = butler.query_datasets("raw", data_id=record.dataId, where=where, explain=False)

    ret = {}
    for dRef in dRefs:
        uri = butler.getURI(dRef)
        if uri.isLocal:  # probably meaningless values, but needs to run on main for CI purposes
            modifiedTime = os.stat(uri.ospath).st_mtime
            t = Time(modifiedTime, format="unix")
            ret[int(dRef.dataId["detector"])] = (t - record.timespan.end).sec
        else:
            # Manually extract time from S3 via LastModified for now
            # TODO: DM-52947 - this will make this a native API and code above
            # can be combined with this.
            bucket = uri._bucket  # type: ignore[attr-defined]
            client = uri.client  # type: ignore[attr-defined]
            response = client.head_object(Bucket=bucket, Key=uri.relativeToPathRoot)

            ret[int(dRef.dataId["detector"])] = (
                (Time(response["LastModified"], format="datetime", scale="utc").tai) - record.timespan.end
            ).sec
    return ret


def getButlerIngestTimes(butler: Butler, record: DimensionRecord) -> dict[int, float]:
    """Get the ingest times, measured from shutter close for CWFS detectors.

    Parameters
    ----------
    butler : `Butler`
        The butler instance.
    record : `DimensionRecord`
        The exposure record.

    Returns
    -------
    ingestTimes : dict[int, Time]
        Dictionary of detector number to ingest time after shutter close.
        Empty if the raws are no longer in the repo.
    """
    with butler.query() as q:
        q = q.join_dataset_search("raw", "LSSTCam/raw/all")
        q = q.where(exposure=record.id)
        q = q.where("detector in (192, 196, 200, 204, 191, 195, 199, 203)")
        rows = list(q.general(["exposure"], "raw.ingest_date", "detector", find_first=False))
        return {int(r["detector"]): (r["raw.ingest_date"] - record.timespan.end).sec for r in rows}


def getIngestTimingOods(
    client: EfdClient,
    expRecord: DimensionRecord,
    key: str = "private_kafkaStamp",
) -> tuple[dict[int, float], dict[int, float]]:
    """
    Get ingestion times for wavefront and science sensors, as seconds since the
    end of the exposure.

    Parameters
    ----------
    client : `EfdClient`
        The EFD client.
    expRecord : `DimensionRecord`
        The exposure record.
    key : `str`, optional
        The key to use for timestamp. Default is "private_kafkaStamp".

    Returns
    -------
    wfTimes : `dict`
        Dictionary of wavefront sensor ingestion times since shutter close.
    sciTimes : `dict`
        Dictionary of science sensor ingestion times since shutter close.
    """
    camera = getCameraFromInstrumentName("LSSTCam")

    mtOodsData = getEfdData(
        client, "lsst.sal.MTOODS.logevent_imageInOODS", expRecord=expRecord, postPadding=60
    )

    # CCOODS is temporarily being used for wavefront ingest. Once it is moved
    # to WFOODS, this can be removed.
    ccOodsData = getEfdData(
        client, "lsst.sal.CCOODS.logevent_imageInOODS", expRecord=expRecord, postPadding=60
    )

    try:
        # The WFOODS topic doesn't exist yet, so this will throw an error until
        # it does. Once it is deployed, this catch can be removed, and the CC
        # OODS line above can be removed.
        wfOodsData = getEfdData(
            client, "lsst.sal.WFOODS.logevent_imageInOODS", expRecord=expRecord, postPadding=60
        )
        _LOG.warning("WFOODS has been deployed - time to remove this try and the CCOODS line above!")
    except ValueError:
        wfOodsData = None

    oodsData = pd.concat(
        [mtOodsData, ccOodsData, wfOodsData] if wfOodsData is not None else [mtOodsData, ccOodsData]
    )

    endExposure = expRecord.timespan.end.unix_tai
    thisImageData = oodsData[oodsData["obsid"] == expRecord.obs_id]

    wavefronts = thisImageData[thisImageData["sensor"].isin(CWFS_SENSOR_NAMES)]
    sciences = thisImageData[thisImageData["sensor"].isin(IMAGING_SENSOR_NAMES)]

    wfTimes = {
        int(camera[f"{row['raft']}_{row['sensor']}"].getId()): row[key] - endExposure
        for _, row in wavefronts.iterrows()
    }
    sciTimes = {
        int(camera[f"{row['raft']}_{row['sensor']}"].getId()): row[key] - endExposure
        for _, row in sciences.iterrows()
    }

    return wfTimes, sciTimes


def getZernikeCalculatingTaskName(data: dict[str, TaskResult]) -> str | None:
    """
    Get the name of the Zernike calculating task data.

    Parameters
    ----------
    data : `dict[str, TaskResult]`
        The dictionary of task results.

    Returns
    -------
    taskName : `str` or `None`
        The name of the Zernike calculating task, or None if not found.
    """
    lengths = {taskName: len(taskResult.logs) for taskName, taskResult in data.items()}
    zernikeLengths = {k: v for k, v in lengths.items() if "calczernikes" in k.lower() and v > 0}
    if len(zernikeLengths) == 0:
        return None
    if len(zernikeLengths) > 1:
        raise ValueError(f"Multiple Zernike calculating tasks were run: task log lengths={zernikeLengths}")
    return next(iter(zernikeLengths.keys()))


def calculateAosMetrics(
    butler: Butler,
    efdClient: EfdClient,
    expRecord: DimensionRecord,
    taskResults: dict[str, TaskResult],
    cwfsDetNums: Iterable[int],
) -> AosMetrics:
    """
    Calculate metrics for the AOS performance plot.

    Parameters
    ----------
    efdClient : `EfdClient`
        The EFD client.
    expRecord : `DimensionRecord`
        The exposure record.
    taskResults : `dict[str, TaskResult]`
        The task results.
    cwfsDetNums : `Iterable` of `int`
        The list of CWFS detector numbers.

    Returns
    -------
    metrics : `AosMetrics`
        The calculated metrics.
    """
    wfTimes, sciTimes = getIngestTimingOods(efdClient, expRecord)

    calcZernikesTaskName = getZernikeCalculatingTaskName(taskResults)
    if calcZernikesTaskName is None:
        raise ValueError("No Zernike calculating task found in task results")

    readoutDelay = getEffectiveReadoutDuration(efdClient, expRecord)
    zernikeDelivery = taskResults[calcZernikesTaskName].endTimeAfterShutterClose
    isrStart = taskResults["isr"].startTimeAfterShutterClose
    wfIngestStart = min(wfTimes.values())
    wfIngestEnd = max(wfTimes.values())
    calcZernMean = np.nanmedian(list(taskResults[calcZernikesTaskName].detectorTimings.values()))
    isrTimes = taskResults["isr"].detectorTimings  # this includes the imaging chips
    cwfsIsrTimes = [isrTimes[detNum] for detNum in cwfsDetNums if detNum in isrTimes]
    isrMean = np.nanmedian(cwfsIsrTimes) if cwfsIsrTimes else float("nan")

    timings = {  # for the staircase plot
        "Readout start": 0.0,
        "Readout (effective)": readoutDelay,
        "WFS ingest start": min(wfTimes.values()),
        "WFS ingest finished": max(wfTimes.values()),
        "Imaging ingest finished": max(sciTimes.values()),
    }

    assert isrStart is not None, "isrStart should not be None"
    assert zernikeDelivery is not None, "zernikeDelivery should not be None"

    legendItems = {  # for the legend box
        "Readout (effective)": readoutDelay,
        "WF ingestion duration": (wfIngestEnd - wfIngestStart),
        "First WF available to isr start": (isrStart - wfIngestStart),
        "Mean isr runtime": float(isrMean),
        f"Mean {calcZernikesTaskName} runtime": float(calcZernMean),
        "Readout end to isr start": (isrStart - readoutDelay),
        "Shutter close to zernikes": zernikeDelivery,
    }

    return AosMetrics(
        staircaseTimings=timings,
        legendItems=legendItems,
        oodsIngestTimes=wfTimes,
        butlerIngestTimes=getButlerIngestTimes(butler, expRecord),
        s3UploadTimes=getS3UploadTimes(butler, expRecord),
    )


def addEventStaircase(
    axTop: Axes, axBottom: Axes, timings: dict[str, float], *, yMax: float = 1.0, yMin: float = 0.08
) -> None:
    """
    Add an event staircase to the plot.

    Top panel: dashed verticals that step down; full-height lines drawn in
    bottom panel. Labels on arrows show the *later* event name and +Δt.

    Parameters
    ----------
    axTop : `matplotlib.axes.Axes`
        The top axes.
    axBottom : `matplotlib.axes.Axes`
        The bottom axes.
    timings : `dict`
        The timings for the events.
    yMax : `float`, optional
        The maximum y value. Default is 1.0.
    yMin : `float`, optional
        The minimum y value. Default is 0.08.
    """
    if not timings:
        axTop.set_axis_off()
        return

    items: list[tuple[str, float]] = sorted(timings.items(), key=lambda kv: kv[1])
    names: list[str] = [k for k, _ in items]
    times: list[float] = [v for _, v in items]
    n = len(times)

    heights = np.linspace(yMax, yMin, n, dtype=float)

    # top: staircase heights; bottom: full-height guides
    for i, t in enumerate(times):
        axTop.vlines(t, 0.0, float(heights[i]), linestyles="--", linewidth=1.2)
        axBottom.axvline(t, color="black", linestyle="--", linewidth=1.2, ymin=0, ymax=1)

    axTop.text(
        times[0],
        1,
        f"{names[0]} (+{times[0]:.2f}s)",
        rotation=45,
        rotation_mode="anchor",
        ha="left",
        va="bottom",
    )

    # arrows + labels between consecutive events
    labelDy = 0.03 * (yMax - yMin)
    for i in range(n - 1):
        t0, t1 = times[i], times[i + 1]
        yRight = float(heights[i + 1])
        dt = t1 - t0

        # Horizontal arrow pointing to the top of the right event line
        axTop.annotate(
            "",
            xy=(t1, yRight),
            xytext=(t0, yRight),
            arrowprops=dict(arrowstyle="<->", linewidth=1.2),
        )

        # Place the label above the right event point (not at the midpoint)
        axTop.text(
            t1,
            yRight + labelDy,
            f"{names[i + 1]} (+{dt:.2f}s)",
            rotation=45,
            rotation_mode="anchor",
            ha="left",
            va="bottom",
        )

    axTop.set_ylim(0.0, yMax + 2 * labelDy)
    axTop.set_yticks([])
    axTop.set_ylabel("Events", labelpad=6)
    axTop.grid(False)

    # Remove top x-axis and side axis lines
    for spine in ("top", "left", "right"):
        axTop.spines[spine].set_visible(False)
    axTop.tick_params(axis="x", top=False)


def createLegendBoxes(
    axTop: Axes,
    colors: dict[str, str],
    extraLines: list[str] | None = None,
    *,
    showOods: bool = True,
    showButler: bool = True,
    showS3: bool = True,
) -> None:
    """
    Create legend boxes for the plot.

    Two axis-anchored legends at the bottom-right of *axTop*.
    Left block = colored task entries; right block = free-text lines.
    Both are placed relative to axTop's axes coordinates (0..1).

    Parameters
    ----------
    axTop : `matplotlib.axes.Axes`
        The top axes.
    colors : `dict`
        The dictionary of task colors.
    extraLines : `list` of `str`, optional
        Extra lines to add to the legend.
    showOods : `bool`, optional
        Whether to include the OODS ingest marker in the legend.
    showButler : `bool`, optional
        Whether to include the Butler ingest marker in the legend.
    showS3 : `bool`, optional
        Whether to include the S3 upload marker in the legend.
    """
    # Left: colored task entries (placed just to the *left* of the text legend)
    ingestHandles: list[Line2D] = []
    if showOods:
        ingestHandles.append(
            Line2D(
                [0],
                [0],
                marker="o",
                linestyle="None",
                markersize=7,
                color=OODS_DOT_COLOR,
                label="OODS ingest",
            )
        )
    if showButler:
        ingestHandles.append(
            Line2D(
                [0],
                [0],
                marker="o",
                linestyle="None",
                markersize=7,
                color=BUTLER_DOT_COLOR,
                label="Butler ingest",
            )
        )
    if showS3:
        ingestHandles.append(
            Line2D(
                [0],
                [0],
                marker=MarkerStyle(CARETLEFTBASE),
                linestyle="None",
                markersize=10,
                color=S3_DOT_COLOR,
                label="S3 upload",
            )
        )

    colorHandles = [Patch(facecolor=v, label=k) for k, v in colors.items()]
    allHandles = ingestHandles + colorHandles

    tasksLegend = axTop.legend(
        handles=allHandles,
        loc="lower right",
        bbox_to_anchor=(1.0, 0.0),  # bottom-right corner of axTop
        bbox_transform=axTop.transAxes,
        frameon=False,
        ncol=1,
        borderaxespad=0.0,
        fontsize="medium",
    )

    if extraLines:
        # Force a draw so we can compute the first legend's bbox.
        fig = axTop.figure
        fig.canvas.draw()
        # type ignore because get_renderer() only exists with Agg backend
        renderer = fig.canvas.get_renderer()  # type: ignore[attr-defined]
        bboxDisplay = tasksLegend.get_window_extent(renderer=renderer)
        bboxAxes = bboxDisplay.transformed(axTop.transAxes.inverted())

        # Anchor the right edge of the text legend to the left edge of the
        # tasks legend.
        gapAxes = 0.02  # small horizontal gap in axes coords to avoid touching
        anchorX = max(bboxAxes.x0 - gapAxes, 0.0)

        textHandles = [Patch(facecolor="none", edgecolor="none", label=line) for line in extraLines]
        axTop.legend(
            handles=textHandles,
            loc="lower right",
            bbox_to_anchor=(anchorX, 0.0),
            bbox_transform=axTop.transAxes,
            frameon=False,
            ncol=1,
            borderaxespad=0.0,
            handlelength=0.0,
            handletextpad=0.0,
            fontsize="medium",
        )
        # Re-add the first legend so both legends are visible.
        axTop.add_artist(tasksLegend)


def labelTimingBar(
    ax: Axes, segments: list[TimingSegment], y: float, halfHeight: float, *, failed: bool = False
) -> None:
    """
    Label a segmented bar's stages, and the times it starts and ends.

    Each stage is labelled inside its segment if the label fits, and above
    the bar otherwise, on the lowest row where it overlaps no other label.
    The axes limits are extended to fit the labels. Labels are placed by
    measuring them, so this must be called once the figure's layout is final.

    Parameters
    ----------
    ax : `matplotlib.axes.Axes`
        The axes holding the bar.
    segments : `list` [`TimingSegment`]
        The bar's segments, in time order.
    y : `float`
        The y position of the bar's centre.
    halfHeight : `float`
        Half the height of the bar.
    failed : `bool`, optional
        Whether the run failed, which is noted after its end time.
    """
    fig = ax.figure
    renderer = fig.canvas.get_renderer()  # type: ignore[attr-defined]
    pxPerPoint = fig.dpi / 72
    padPoints = 3.0
    padPx = padPoints * pxPerPoint
    fontSize = "small"
    backing = dict(boxstyle="square,pad=0.1", facecolor="white", edgecolor="none", alpha=0.8)

    start, end = segments[0].start, segments[-1].end
    ax.annotate(
        f"{start:.1f}s",
        xy=(start, y),
        xytext=(-padPoints, 0),
        textcoords="offset points",
        ha="right",
        va="center",
        fontsize=fontSize,
        bbox=backing,
    )
    endText = ax.annotate(
        f"{end:.1f}s" + (" (failed)" if failed else ""),
        xy=(end, y),
        xytext=(padPoints, 0),
        textcoords="offset points",
        ha="left",
        va="center",
        fontsize=fontSize,
        bbox=backing,
    )

    axBox = ax.get_window_extent(renderer)
    xMin, xMax = ax.get_xlim()
    endRoomPx = endText.get_window_extent(renderer).width + 2 * padPx
    if (end - xMin) / (xMax - xMin) * axBox.width + endRoomPx > axBox.width:
        ax.set_xlim(xMin, xMin + (end - xMin) * axBox.width / (axBox.width - endRoomPx))

    outside: list[tuple[TimingSegment, float, float]] = []
    textHeightPx = 0.0
    for segment in segments:
        label = ax.text(
            (segment.start + segment.end) / 2, y, segment.label, ha="center", va="center", fontsize=fontSize
        )
        labelBox = label.get_window_extent(renderer)
        textHeightPx = max(textHeightPx, labelBox.height)
        (segmentLeftPx, _), (segmentRightPx, _) = ax.transData.transform(
            [(segment.start, y), (segment.end, y)]
        )
        if labelBox.width + 2 * padPx <= segmentRightPx - segmentLeftPx:
            continue
        label.remove()
        outside.append((segment, (segmentLeftPx + segmentRightPx) / 2, labelBox.width))

    rowRights: list[float] = []
    rows: list[int] = []
    for _, centrePx, widthPx in outside:
        row = next(
            (i for i, right in enumerate(rowRights) if right + padPx < centrePx - widthPx / 2), len(rowRights)
        )
        if row == len(rowRights):
            rowRights.append(0.0)
        rowRights[row] = centrePx + widthPx / 2
        rows.append(row)

    rowStepPoints = textHeightPx / pxPerPoint + padPoints
    barTop = y + halfHeight
    yMin, yMax = ax.get_ylim()
    headroomFraction = ((len(rowRights) * rowStepPoints + 2 * padPoints) * pxPerPoint) / axBox.height
    ax.set_ylim(yMin, max(yMax, (barTop - headroomFraction * yMin) / (1 - headroomFraction)))

    for (segment, _, _), row in zip(outside, rows):
        ax.annotate(
            segment.label,
            xy=((segment.start + segment.end) / 2, barTop),
            xytext=(0, padPoints + row * rowStepPoints),
            textcoords="offset points",
            ha="center",
            va="bottom",
            fontsize=fontSize,
            arrowprops=dict(arrowstyle="-", linewidth=0.6, color="0.3", shrinkA=0, shrinkB=0),
            bbox=backing,
        )


def plotAosTaskTimings(
    detectorList: list[int] | tuple[int, ...],
    taskMap: dict[str, str],
    results: dict[str, TaskResult],
    expRecord: DimensionRecord,
    timings: dict[str, float],
    *,
    barHalf: float = 0.3,
    touchHalf: float = 0.5,
    figsize: tuple[float, float] = (12, 8),
    heightRatios: tuple[float, float] = (1, 2.5),
    legendExtraLines: list[str] | None = None,
    oodsIngestTimes: dict[int, float] | None = None,
    butlerIngestTimes: dict[int, float] | None = None,
    s3UploadTimes: dict[int, float] | None = None,
    blitzTasks: Iterable[str] = (),
) -> Figure:
    """
    Render the AOS task timing plot with an event staircase panel.

    Any blitz tasks which ran are drawn as a single bar above the detectors,
    as they process all of them together, split into their labelled stages.

    Times are measured from the origin `getTimeOrigin` gives. If that is not
    shutter close, the exposure's readout and ingest happened on a different
    timeline to its processing, so its ``timings`` events and the ingest
    markers are left out.

    Parameters
    ----------
    detectorList : `list` or `tuple` of `int`
        The list of detectors.
    taskMap : `dict`
        The map of task names to colors.
    results : `dict`
        The task results.
    expRecord : `DimensionRecord`
        The exposure record.
    timings : `dict`
        The timings for the events.
    barHalf : `float`, optional
        Half the height of the bars. Default is 0.3.
    touchHalf : `float`, optional
        Half the height of the touching bars. Default is 0.5.
    figsize : `tuple`, optional
        The size of the figure. Default is (12, 8).
    heightRatios : `tuple`, optional
        The height ratios for the subplots. Default is (1, 2.5).
    legendExtraLines : `list` of `str`, optional
        Extra lines to add to the legend.
    blitzTasks : `Iterable` [`str`], optional
        The labels of the blitz tasks, which are visit-level so have no
        per-detector timings.

    Returns
    -------
    fig : `matplotlib.figure.Figure`
        The figure object.
    """
    fig = make_figure(figsize=figsize)
    axTop, axBottom = fig.subplots(
        2,
        1,
        sharex=True,
        gridspec_kw={"height_ratios": list(heightRatios), "hspace": 0.0},
    )

    origin = getTimeOrigin(expRecord, results.values())
    isLive = origin.processingDelay is None
    t0 = origin.time
    events = dict(timings) if isLive else {}
    if not isLive:
        oodsIngestTimes = butlerIngestTimes = s3UploadTimes = None

    detMap = {det: i for i, det in enumerate(detectorList)}
    bottoms: list[float] = [i - barHalf for i in range(len(detectorList))]
    tops: list[float] = [i + barHalf for i in range(len(detectorList))]

    # make consecutive detectors touch
    for i in range(len(detectorList) - 1):
        if detectorList[i + 1] == detectorList[i] + 1:
            tops[i] = i + touchHalf  # raise earlier one
            bottoms[i + 1] = i + touchHalf  # lower later one

    taskMins: dict[str, float] = {}
    taskMaxs: dict[str, float] = {}

    tasksPlotted: dict[str, str] = {}  # only put these in the legend
    for task, color in taskMap.items():
        taskResults = results[task]
        taskMins[task] = 999.0
        taskMaxs[task] = -1.0

        for detNum in detectorList:
            if detNum not in taskResults.logs:
                continue
            tasksPlotted[task] = color
            start = (taskResults.logs[detNum][0].asctime - t0).total_seconds()
            end = (taskResults.logs[detNum][-1].asctime - t0).total_seconds()

            taskMins[task] = min(taskMins[task], start)
            taskMaxs[task] = max(taskMaxs[task], end)

            idx: int | None = detMap.get(detNum)
            if idx is None:
                continue
            axBottom.fill_between([start, end], bottoms[idx], tops[idx], color=color)

    blitzLogs = {
        task: results[task].logs[None]
        for task in blitzTasks
        if task in results and None in results[task].logs
    }
    blitzFailed = any(None in results[task].failures for task in blitzLogs)
    blitzSegments = getBlitzSegments(blitzLogs, t0)
    blitzHalf = 0.4
    blitzY = len(detectorList) + blitzHalf
    for i, segment in enumerate(blitzSegments):
        axBottom.fill_between(
            [segment.start, segment.end],
            blitzY - blitzHalf,
            blitzY + blitzHalf,
            facecolor=BLITZ_STAGE_COLORS[i % len(BLITZ_STAGE_COLORS)],
            edgecolor="white",
            linewidth=0.8,
        )

    if taskMins.get("isr", None) is not None:
        events["ISR Start"] = taskMins["isr"]

    # legends anchored to bottom-right of the TOP axis
    createLegendBoxes(
        axTop,
        tasksPlotted,
        extraLines=legendExtraLines,
        showOods=bool(oodsIngestTimes),
        showButler=bool(butlerIngestTimes),
        showS3=bool(s3UploadTimes),
    )

    dotSize = 36  # scatter "s" is area in points^2
    if oodsIngestTimes:
        for detNum, ingestTime in oodsIngestTimes.items():
            idx = detMap.get(detNum)
            if idx is None:
                continue
            axBottom.scatter([ingestTime], [idx], s=dotSize, marker="o", color=OODS_DOT_COLOR, zorder=5_000)

    if butlerIngestTimes:
        for detNum, ingestTime in butlerIngestTimes.items():
            idx = detMap.get(detNum)
            if idx is None:
                continue
            axBottom.scatter([ingestTime], [idx], s=dotSize, marker="o", color=BUTLER_DOT_COLOR, zorder=5_000)

    if s3UploadTimes:
        for detNum, uploadTime in s3UploadTimes.items():
            idx = detMap.get(detNum)
            if idx is None:
                continue
            axBottom.scatter(
                [uploadTime],
                [idx],
                s=dotSize,
                marker=MarkerStyle(CARETLEFTBASE),
                color=S3_DOT_COLOR,
                zorder=10_000,
            )

    if isLive:
        axBottom.set_xlim(0, None)
    yTicks: list[float] = list(detMap.values())
    yTickLabels = [str(det) for det in detMap]
    if blitzSegments:
        yTicks.append(blitzY)
        yTickLabels.append("blitz")
    axBottom.set_yticks(yTicks)
    axBottom.set_yticklabels(yTickLabels)
    axBottom.set_xlabel(f"Time since {'end integration' if isLive else 'processing started'} (s)")
    axBottom.set_ylabel("Detector number #")

    # move title to very bottom, centered under the x-axis of the bottom plot
    dayObsStr = dayObsIntToString(expRecord.day_obs)
    bottomTitle = f"AOS pipeline timings for {dayObsStr} - seq {expRecord.seq_num}"
    if origin.processingDelay is not None:
        bottomTitle += f", processed {formatDelay(origin.processingDelay)} after shutter close"

    # Clear any axes titles and draw a figure-level bottom title
    axBottom.set_title("")
    axTop.set_title("")
    fig.text(0.5, 0.02, bottomTitle, ha="center", va="bottom")

    addEventStaircase(axTop, axBottom, events)

    # Layout: no extra bottom legend space needed; keep room for bottom title
    fig.tight_layout(rect=(0, 0.05, 1, 0.95))
    fig.subplots_adjust(bottom=0.14)
    if blitzSegments:
        labelTimingBar(axBottom, blitzSegments, blitzY, blitzHalf, failed=blitzFailed)
    return fig


def getData(dayObs: int) -> pd.DataFrame:
    """Get merged performance data for a given dayObs.

    Parameters
    ----------
    dayObs : `int`
        The day of observation.

    Returns
    -------
    merged : `pd.DataFrame`
        The merged performance data, empty if either of the required files
        aren't found.
    """
    try:
        mainTable = pd.read_json(
            f"/project/rubintv/LSSTCam/sidecar_metadata/dayObs_{dayObs}.json"
        ).T.sort_index()
        perfTable = pd.read_json(
            f"/project/rubintv/raPerformance/sidecar_metadata/dayObs_{dayObs}.json"
        ).T.sort_index()
    except FileNotFoundError:
        _LOG.warning(f"Missing RubinTV main table or RA performance data for dayObs {dayObs}")
        return pd.DataFrame()

    overlap = mainTable.columns.intersection(perfTable.columns)
    commonIndex = mainTable.index.intersection(perfTable.index)
    for col in overlap:
        a = mainTable.loc[commonIndex, col]
        b = perfTable.loc[commonIndex, col]
        both = a.notna() & b.notna()
        if not a[both].equals(b[both]):
            raise ValueError(f"Column {col} differs between dataframes")

    merged = mainTable.join(perfTable.drop(columns=overlap), how="left")
    return merged


def unpackTimes(table: pd.DataFrame, key: str) -> list[float]:
    values: list[float] = []

    column = table[key].values
    for rowValue in column:
        if not isinstance(rowValue, dict):
            continue
        for k, v in rowValue.items():
            if k == "DISPLAY_VALUE":
                continue
            time = float(v.split(" in ")[1])
            values.append(time)

    return values


def makeNightSummaryPlot(
    table: pd.DataFrame,
    dayObs: int,
    filename: str,
    ingestTimes: dict[int, tuple[float, float]] | None = None,
    s3UploadTimes: dict[int, float] | None = None,
) -> bool:
    """Make and save a night summary plot of AOS performance.

    Parameters
    ----------
    table : `pd.DataFrame`
        The performance data table, as returned by `getData()`, which reads
        from the RubinTV table metadata file.
    dayObs : `int`
        The day of observation.
    filename : `str`
        The filename to save the plot to.
    ingestTimes : `dict[int, tuple(`float`, `float`)]`, optional
        Dictionary mapping seqNum to (minIngestTime, maxIngestTime) since
        shutter close for the CWFS detectors.
    s3UploadTimes : `dict[`int`, `float`]`, optional
        Dictionary mapping seqNum to S3 upload time since shutter close.
    """
    s = slice(None)
    YMAX = 100

    onSkyMask = ~table["Image type"].isin(["bias", "dark", "flat"])
    table = table[onSkyMask]
    if table.empty or "calcZernikesTask max runtime" not in table.columns:
        return False

    # table.dropna(subset=["calcZernikesTask max runtime"], inplace=True)
    table = table.dropna(subset=["calcZernikesTask max runtime"])
    XMAX = max(table.index)
    XMIN = min(table.index)

    fig = make_figure(figsize=(12, 8))

    # --- main + side-hist layout (shared Y, no whitespace) ---
    gs = fig.add_gridspec(nrows=1, ncols=2, width_ratios=(4, 1), wspace=0.0)
    ax = fig.add_subplot(gs[0, 0])
    axHist = fig.add_subplot(gs[0, 1], sharey=ax)

    # --- explicit colors (so lines & hist match) ---
    calcColor = "C0"
    deliveryColor = "C1"
    isrColor = "k"
    gapColor = "red"

    # --- main lines ---
    ax.plot(
        table.index[s],
        table["calcZernikesTask max runtime"][s],
        "-",
        color=calcColor,
        label="calcZernikes max runtime",
    )
    ax.plot(
        table.index[s],
        table["Zernike delivery time (shutter)"][s],
        "-",
        color=deliveryColor,
        label="Zernike delivery",
    )
    ax.plot(
        table.index[s],
        table["ISR start time (shutter)"][s],
        "-",
        color=isrColor,
        label="ISR start delay",
    )

    if ingestTimes:
        minTimesT = [t[0] for t in ingestTimes.values()]
        minTimesX = list(ingestTimes.keys())
        maxTimesT = [t[1] for t in ingestTimes.values()]
        maxTimesX = list(ingestTimes.keys())
        ax.plot(
            minTimesX,
            minTimesT,
            "o",
            ms=2,
            color="gold",
            label="Min ingest time (shutter)",
        )
        ax.plot(
            maxTimesX,
            maxTimesT,
            "o",
            ms=2,
            color="orchid",
            label="Max ingest time (shutter)",
        )

    if s3UploadTimes:
        uploadXs = list(s3UploadTimes.keys())
        uploadTs = list(s3UploadTimes.values())
        ax.plot(
            uploadXs,
            uploadTs,
            "v",
            ms=3.5,
            color=S3_DOT_COLOR,
            label="S3 upload finished",
        )

    # --- vertical dotted lines for long gaps ---
    mask = table["Time since previous exposure"][s] > 100
    for index, bigGap in mask.items():
        if bigGap:
            ax.vlines(
                index,
                ymin=0,
                ymax=YMAX,
                linestyles=":",
                alpha=0.2,
                color=gapColor,
                linewidth=1.5,
            )

    gapLegendHandle = Line2D(
        [0],
        [0],
        linestyle=":",
        linewidth=1.5,
        alpha=0.5,
        color=gapColor,
        label="More than 100s since previous exposure",
    )

    # --- filter band shading ---
    bandY0 = YMAX * 0.8
    bandY1 = YMAX
    bandAlpha = 0.15

    x = table.index[s].to_numpy()
    filters = table["Filter"][s].to_numpy()

    # boundaries between seqnums (assumes monotonically increasing)
    edges = np.empty(x.size + 1, dtype=float)
    edges[1:-1] = (x[:-1] + x[1:]) / 2
    edges[0] = x[0] - (x[1] - x[0]) / 2
    edges[-1] = x[-1] + (x[-1] - x[-2]) / 2

    # draw one shaded region per contiguous filter run
    start = 0
    for i in range(1, x.size + 1):
        if i == x.size or filters[i] != filters[start]:
            filterName = filters[start]
            band = "unknown"
            if filterName.lower() == "unknown" or filterName is None:
                filterName = "unknown"
            else:
                colorName = getFilterColorName(filterName)
                if colorName:
                    band = colorName.split("_")[0]
            ax.fill_between(
                [edges[start], edges[i]],
                bandY0,
                bandY1,
                color=COLORMAP[band],
                alpha=bandAlpha,
                linewidth=0,
                zorder=0,  # behind your lines
            )
            start = i

    ax.axhline(
        3.2,
        linestyle="--",
        linewidth=1.2,
        color="green",
        label="Readout finished @ 3.2s",
        alpha=0.7,
    )

    # side histogram projection (explicit matching colors; shared Y; no legend)
    bins = list(np.linspace(0.0, YMAX, 60))

    zernF = np.asarray(table["calcZernikesTask max runtime"][s].to_numpy(), dtype=float)
    delivF = np.asarray(table["Zernike delivery time (shutter)"][s].to_numpy(), dtype=float)
    isrF = np.asarray(table["ISR start time (shutter)"][s].to_numpy(), dtype=float)

    zernF = zernF[np.isfinite(zernF)]
    delivF = delivF[np.isfinite(delivF)]
    isrF = isrF[np.isfinite(isrF)]

    nZern, binEdges, _ = axHist.hist(
        zernF,
        bins=bins,
        orientation="horizontal",
        histtype="step",
        linewidth=1.5,
        color=calcColor,
    )
    assert isinstance(nZern, np.ndarray)
    binEdgesList = binEdges.tolist()
    nDeliv, _, _ = axHist.hist(
        delivF,
        bins=binEdgesList,
        orientation="horizontal",
        histtype="step",
        linewidth=1.5,
        color=deliveryColor,
    )
    assert isinstance(nDeliv, np.ndarray)
    nIsr, _, _ = axHist.hist(
        isrF,
        bins=binEdgesList,
        orientation="horizontal",
        histtype="step",
        linewidth=1.5,
        color=isrColor,
    )
    assert isinstance(nIsr, np.ndarray)

    # make it look "attached"
    axHist.tick_params(axis="y", left=False, labelleft=False)
    axHist.set_xlabel("Count")
    axHist.set_xlim(left=0)
    axHist.grid(False)

    # --- modal-bin markers + labels (sorted by value; top = largest) ---
    def modeFromHist(counts: np.ndarray, binEdges: np.ndarray) -> float:
        maxIdx = int(np.argmax(counts))
        return float((binEdges[maxIdx] + binEdges[maxIdx + 1]) / 2)

    modeValues = [
        ("calcZernikes", calcColor, modeFromHist(nZern, binEdges)),
        ("Zernike delivery", deliveryColor, modeFromHist(nDeliv, binEdges)),
        ("ISR start", isrColor, modeFromHist(nIsr, binEdges)),
    ]

    # draw dashed lines at each mode
    for label, color, modeCentre in modeValues:
        axHist.axhline(
            modeCentre,
            linestyle="--",
            linewidth=1.2,
            color=color,
            alpha=0.8,
        )

    # place text labels around y~100, ordered by mode (largest at top)
    modeValues.sort(key=lambda x: x[2], reverse=True)

    baseY = YMAX * 0.7
    dy = 6.0
    yPositions = [baseY + dy, baseY, baseY - dy]

    xRight = axHist.get_xlim()[1]
    for (label, color, modeCentre), y in zip(modeValues, yPositions):
        axHist.text(
            xRight * 0.98,
            y,
            f"{label} mode ≈ {modeCentre:.1f}s",
            color=color,
            ha="right",
            va="center",
            fontsize="small",
            alpha=0.9,
        )

    axHist.text(
        5,
        3.2,
        "Readout finished",
        color="green",
        ha="left",
        va="center",
        fontsize="small",
        alpha=0.9,
    )

    # --- legend inside the RIGHT axis, allowed to spill left ---
    handles, labels = ax.get_legend_handles_labels()
    handles.append(gapLegendHandle)
    labels.append(gapLegendHandle.get_label())
    axHist.legend(
        handles,
        labels,
        loc="upper right",
        bbox_to_anchor=(1.0, 1.0),
        borderaxespad=0.2,
        frameon=True,
    )

    # --- labels / limits ---
    ax.set_xlabel(f"Seq. num for dayObs {dayObsIntToString(dayObs)}")
    ax.set_ylabel("Time (s)")
    ax.set_ylim(0, YMAX)
    ax.set_xlim(XMIN, XMAX)

    fig.tight_layout()
    fig.savefig(filename)
    return True
