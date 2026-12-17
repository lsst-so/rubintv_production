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

"""Alarm for LSSTCam exposures whose datasets are slow to reach the butler."""

from __future__ import annotations

import logging
import time
from collections.abc import Mapping
from typing import TYPE_CHECKING, cast

from astropy.time import Time, TimeDelta

from lsst.summit.utils.efdUtils import getEfdData
from lsst.summit.utils.utils import computeExposureId

if TYPE_CHECKING:
    from lsst_efd_client import EfdClient

    from lsst.daf.butler import Butler, DataCoordinate

__all__ = ["TransferAlarm", "getExpIdFromDataId"]

_LOG = logging.getLogger(__name__)

INSTRUMENT = "LSSTCam"
CONTROLLER = "O"
END_READOUT_TOPIC = "lsst.sal.MTCamera.logevent_endReadout"
END_READOUT_COLUMNS = ["imageController", "imageDate", "imageNumber", "timestampEndOfReadout"]
LOOKBACK = TimeDelta(15 * 60, format="sec")
# R22_S11, at the centre of the focal plane.
DETECTOR = 94
PROCESSED_OBSERVATION_TYPES = ("acq", "science")


def getExpIdFromDataId(dataId: DataCoordinate) -> int:
    """Get the exposure ID from an exposure- or visit-level data ID.

    Parameters
    ----------
    dataId : `lsst.daf.butler.DataCoordinate`
        Data ID with an ``exposure`` or a ``visit`` dimension.

    Returns
    -------
    expId : `int`
        The exposure ID, or for a visit the ID of its first exposure.
    """
    key = "exposure" if "exposure" in dataId.dimensions.names else "visit"
    return cast(int, dataId[key])


class TransferAlarm:
    """Warn about LSSTCam exposures whose datasets are slow to reach the
    butler.

    Each poll takes the exposures that the EFD says were read out in the last
    15 minutes and warns about each one whose dataset, for detector 94, is
    still missing after that dataset type's threshold. Each exposure is warned
    about at most once per dataset type. Dataset types other than ``raw`` are
    only expected for ``acq`` and ``science`` exposures.

    Parameters
    ----------
    butler : `lsst.daf.butler.Butler`
        Butler to search for the datasets.
    efdClient : `lsst_efd_client.EfdClient`
        Client for the EFD that holds the camera's endReadout events.
    thresholds : `dict` [`str`, `float`]
        Seconds after the end of readout that a dataset may be missing before
        it is warned about, keyed by dataset type name.
    pollInterval : `float`, optional
        Seconds between polls.
    """

    def __init__(
        self,
        butler: Butler,
        efdClient: EfdClient,
        thresholds: Mapping[str, float],
        pollInterval: float = 120,
    ) -> None:
        self.butler = butler
        self.efdClient = efdClient
        self.thresholds = dict(thresholds)
        self.pollInterval = pollInterval
        self.dayObs: int | None = None
        self.warnedExpIds: dict[str, set[int]] = {datasetType: set() for datasetType in self.thresholds}

    def run(self) -> None:
        """Poll for missing datasets forever."""
        for datasetType, threshold in self.thresholds.items():
            _LOG.info(f"Dataset {datasetType} configured with timeout {threshold} seconds")

        while True:
            self.checkRecentExposures()
            time.sleep(self.pollInterval)

    def checkRecentExposures(self) -> None:
        """Warn about recently read out exposures with overdue datasets."""
        now = Time.now()
        readouts = getEfdData(
            self.efdClient,
            END_READOUT_TOPIC,
            columns=END_READOUT_COLUMNS,
            begin=now - LOOKBACK,
            end=now,
            warn=False,
        )
        if not readouts.empty:
            readouts = readouts[readouts["imageController"] == CONTROLLER]
        if readouts.empty:
            return

        # Rows are oldest first: keep only the latest dayObs.
        latestImageDate = readouts["imageDate"].iloc[-1]
        readouts = readouts[readouts["imageDate"] == latestImageDate]
        readouts = readouts.drop_duplicates("imageNumber", keep="last")
        dayObs = int(latestImageDate)
        if dayObs != self.dayObs:
            _LOG.info(f"Rolling over to day_obs {dayObs}")
            self.dayObs = dayObs
            for warned in self.warnedExpIds.values():
                warned.clear()

        readoutEnds = Time(readouts["timestampEndOfReadout"].to_numpy(), format="unix_tai")
        ages = (now - readoutEnds).to_value("s")
        secondsSinceReadout = {
            computeExposureId(INSTRUMENT, CONTROLLER, dayObs, int(seqNum)): float(age)
            for seqNum, age in zip(readouts["imageNumber"], ages)
        }
        firstSeqNum = int(readouts["imageNumber"].min())

        for datasetType, threshold in self.thresholds.items():
            missing = self.findMissingExpIds(datasetType, dayObs, firstSeqNum, set(secondsSinceReadout))
            for expId in sorted(missing - self.warnedExpIds[datasetType]):
                age = secondsSinceReadout[expId]
                if age > threshold:
                    _LOG.warning(f"visit {expId} missing {datasetType} dataset for {age:.0f} seconds")
                    self.warnedExpIds[datasetType].add(expId)

    def findMissingExpIds(
        self, datasetType: str, dayObs: int, firstSeqNum: int, expIds: set[int]
    ) -> set[int]:
        """Find the exposures that should have a dataset but do not.

        Parameters
        ----------
        datasetType : `str`
            Name of the dataset type to look for.
        dayObs : `int`
            The dayObs of the exposures.
        firstSeqNum : `int`
            The lowest seqNum of the exposures.
        expIds : `set` [`int`]
            IDs of the exposures to check.

        Returns
        -------
        missing : `set` [`int`]
            IDs of the exposures that lack the dataset and are expected to
            have it.
        """
        refs = self.butler.query_datasets(
            datasetType,
            where="day_obs = dayObs AND seq_num >= firstSeqNum",
            bind={"dayObs": dayObs, "firstSeqNum": firstSeqNum},
            instrument=INSTRUMENT,
            detector=DETECTOR,
            explain=False,
        )
        missing = expIds - {getExpIdFromDataId(ref.dataId) for ref in refs}
        if datasetType == "raw" or not missing:
            return missing

        unprocessed = self.butler.query_dimension_records(
            "exposure",
            where="exposure IN (expIds) AND NOT exposure.observation_type IN (processedTypes)",
            bind={"expIds": sorted(missing), "processedTypes": PROCESSED_OBSERVATION_TYPES},
            instrument=INSTRUMENT,
            explain=False,
        )
        exempt = {record.id for record in unprocessed}
        if exempt:
            _LOG.debug(f"Ok to miss {datasetType} for {sorted(exempt)}")
        return missing - exempt
