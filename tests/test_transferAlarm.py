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

"""Tests for the LSSTCam transfer alarm.

These catch (1) exposures being matched to butler datasets by a truncated
seqNum, which both hides and invents missing datasets once a night passes
seqNum 9999, (2) readouts from the previous dayObs, still inside the EFD
lookback window after rollover, being checked against the new night's
datasets, (3) the alarm repeating a warning on every poll rather than once
per exposure, or never warning about an exposure first seen inside its
threshold, (4) non-raw datasets being expected for exposure types the
pipelines never process, and (5) readouts from image controllers other than
OCS, which getEfdData cannot filter out, being checked as OCS exposures.
"""

from __future__ import annotations

import unittest
from collections.abc import Iterable
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pandas as pd
from astropy.time import Time

import lsst.utils.tests
from lsst.daf.butler import Butler, DataCoordinate, DimensionUniverse
from lsst.rubintv.production.transferAlarm import TransferAlarm, getExpIdFromDataId
from lsst.summit.utils.utils import computeExposureId

DAY_OBS = 20251217
UNIVERSE = DimensionUniverse()
LOGGER = "lsst.rubintv.production.transferAlarm"


def makeExpId(seqNum: int, dayObs: int = DAY_OBS) -> int:
    return computeExposureId("LSSTCam", "O", dayObs, seqNum)


def makeReadouts(rows: Iterable[tuple[int, int, float]], controller: str = "O") -> pd.DataFrame:
    """Make endReadout events from (dayObs, seqNum, secondsAgo), oldest
    first as getEfdData returns them."""
    now = Time.now().unix_tai
    rows = list(rows)
    return pd.DataFrame(
        {
            "imageController": [controller] * len(rows),
            "imageDate": [str(dayObs) for dayObs, _, _ in rows],
            "imageNumber": [seqNum for _, seqNum, _ in rows],
            "timestampEndOfReadout": [now - secondsAgo for _, _, secondsAgo in rows],
        }
    )


def makeFakeButler(presentExpIds: Iterable[int] = (), unprocessedExpIds: Iterable[int] = ()) -> MagicMock:
    """Make a butler holding a detector 94 dataset for each of
    ``presentExpIds``, and whose exposure-record query returns
    ``unprocessedExpIds``."""
    butler = MagicMock(spec=Butler)
    butler.query_datasets.return_value = [
        SimpleNamespace(
            dataId=DataCoordinate.standardize(
                instrument="LSSTCam", detector=94, exposure=expId, universe=UNIVERSE
            )
        )
        for expId in presentExpIds
    ]
    butler.query_dimension_records.return_value = [SimpleNamespace(id=expId) for expId in unprocessedExpIds]
    return butler


def runCheck(alarm: TransferAlarm, readouts: pd.DataFrame) -> MagicMock:
    """Run one poll with getEfdData returning ``readouts``, and return the
    getEfdData mock."""
    with patch("lsst.rubintv.production.transferAlarm.getEfdData", return_value=readouts) as getEfdData:
        alarm.checkRecentExposures()
    return getEfdData


class GetExpIdFromDataIdTestCase(lsst.utils.tests.TestCase):
    """Exposure- and visit-level data IDs both give the full exposure ID,
    with nothing truncated."""

    def test_exposureDataId(self) -> None:
        dataId = DataCoordinate.standardize(
            instrument="LSSTCam", detector=94, exposure=makeExpId(10001), universe=UNIVERSE
        )
        self.assertEqual(getExpIdFromDataId(dataId), makeExpId(10001))

    def test_visitDataId(self) -> None:
        dataId = DataCoordinate.standardize(
            instrument="LSSTCam", detector=94, visit=makeExpId(10001), universe=UNIVERSE
        )
        self.assertEqual(getExpIdFromDataId(dataId), makeExpId(10001))


class CheckRecentExposuresTestCase(lsst.utils.tests.TestCase):
    """A missing dataset is warned about once it is older than its
    threshold, once per exposure, only for OCS readouts from the latest
    dayObs, and for non-raw dataset types only for exposures that get
    processed."""

    def test_overdueRawWarnsOnce(self) -> None:
        # The alarm runs every couple of minutes all night, so repeating a
        # warning on each poll would bury every other one.
        butler = makeFakeButler(presentExpIds=[makeExpId(1)])
        alarm = TransferAlarm(butler, MagicMock(), thresholds={"raw": 120})
        readouts = makeReadouts([(DAY_OBS, 1, 400), (DAY_OBS, 2, 300)])

        with self.assertLogs(LOGGER, level="WARNING") as logs:
            runCheck(alarm, readouts)
        self.assertEqual(len(logs.output), 1)
        self.assertIn(f"visit {makeExpId(2)} missing raw dataset", logs.output[0])

        with self.assertNoLogs(LOGGER, level="WARNING"):
            runCheck(alarm, readouts)

    def test_rawWithinThresholdWarnsLater(self) -> None:
        # An exposure seen before its threshold must not be recorded as
        # warned about, or it would never be.
        alarm = TransferAlarm(makeFakeButler(), MagicMock(), thresholds={"raw": 120})

        with self.assertNoLogs(LOGGER, level="WARNING"):
            runCheck(alarm, makeReadouts([(DAY_OBS, 1, 30)]))

        with self.assertLogs(LOGGER, level="WARNING") as logs:
            runCheck(alarm, makeReadouts([(DAY_OBS, 1, 150)]))
        self.assertIn(f"visit {makeExpId(1)}", logs.output[0])

    def test_seqNumsPast9999(self) -> None:
        # Matching on expId % 10000 read the raw for seqNum 10001 as
        # seqNum 1: seqNum 1 looked present and 10001 looked missing.
        butler = makeFakeButler(presentExpIds=[makeExpId(10001)])
        alarm = TransferAlarm(butler, MagicMock(), thresholds={"raw": 120})

        with self.assertLogs(LOGGER, level="WARNING") as logs:
            runCheck(alarm, makeReadouts([(DAY_OBS, 1, 300), (DAY_OBS, 10001, 300)]))
        self.assertEqual(len(logs.output), 1)
        self.assertIn(f"visit {makeExpId(1)} missing raw", logs.output[0])

    def test_previousDayObsReadoutsIgnored(self) -> None:
        # Just after rollover the 15 minute EFD window still holds the
        # previous night's last readouts. They are not in the new night's
        # butler query, so checking them would warn about every one.
        butler = makeFakeButler(presentExpIds=[makeExpId(1)])
        alarm = TransferAlarm(butler, MagicMock(), thresholds={"raw": 120})
        readouts = makeReadouts([(DAY_OBS - 1, 1499, 400), (DAY_OBS - 1, 1500, 300), (DAY_OBS, 1, 200)])

        with self.assertNoLogs(LOGGER, level="WARNING"):
            runCheck(alarm, readouts)
        bind = butler.query_datasets.call_args.kwargs["bind"]
        self.assertEqual(bind, {"dayObs": DAY_OBS, "firstSeqNum": 1})

    def test_otherControllersIgnored(self) -> None:
        # getEfdData cannot filter on imageController, so CCS readouts come
        # back too. Treating their seqNums as OCS ones would warn about
        # exposures that do not exist.
        butler = makeFakeButler(presentExpIds=[makeExpId(1)])
        alarm = TransferAlarm(butler, MagicMock(), thresholds={"raw": 120})
        readouts = pd.concat(
            [makeReadouts([(DAY_OBS, 1, 300)]), makeReadouts([(DAY_OBS, 7, 200)], controller="C")]
        )

        with self.assertNoLogs(LOGGER, level="WARNING"):
            runCheck(alarm, readouts)

    def test_unprocessedTypesExemptForNonRaw(self) -> None:
        # post_isr_image is only made for acq and science exposures, so a
        # missing one for anything else (here seqNum 1) is expected.
        butler = makeFakeButler(unprocessedExpIds=[makeExpId(1)])
        alarm = TransferAlarm(butler, MagicMock(), thresholds={"post_isr_image": 120})

        with self.assertLogs(LOGGER, level="WARNING") as logs:
            runCheck(alarm, makeReadouts([(DAY_OBS, 1, 300), (DAY_OBS, 2, 300)]))
        self.assertEqual(len(logs.output), 1)
        self.assertIn(f"visit {makeExpId(2)} missing post_isr_image", logs.output[0])

    def test_rawExpectedForAllTypes(self) -> None:
        # Every exposure has a raw, whatever its observation type, so raw
        # must not consult the exposure records at all.
        butler = makeFakeButler(unprocessedExpIds=[makeExpId(1)])
        alarm = TransferAlarm(butler, MagicMock(), thresholds={"raw": 120})

        with self.assertLogs(LOGGER, level="WARNING"):
            runCheck(alarm, makeReadouts([(DAY_OBS, 1, 300)]))
        butler.query_dimension_records.assert_not_called()

    def test_noReadouts(self) -> None:
        # The camera is idle for much of the day. An empty window must not
        # query the butler with an undefined dayObs, nor let getEfdData log
        # its own no-data warning on every poll.
        butler = makeFakeButler()
        alarm = TransferAlarm(butler, MagicMock(), thresholds={"raw": 120})

        with self.assertNoLogs(LOGGER, level="WARNING"):
            getEfdData = runCheck(alarm, pd.DataFrame())
        butler.query_datasets.assert_not_called()
        self.assertIs(getEfdData.call_args.kwargs["warn"], False)


class TestMemory(lsst.utils.tests.MemoryTestCase):
    pass


def setup_module(module: object) -> None:
    lsst.utils.tests.init()


if __name__ == "__main__":
    lsst.utils.tests.init()
    unittest.main()
