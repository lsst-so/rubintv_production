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

"""Tests for the summit to USDF AOS sync.

These catch:

1. Ledger regressions that would make a restarted service redo finished
   days or skip unfinished ones.
2. Day-selection regressions, e.g. sending the in-progress dayObs.
3. Drift between the exporter's and importer's S3 key layouts.
4. S3 retention pruning by dayObs instead of upload time. That deletes a
   backfilled old day in the same pass that uploads it, before the importer
   can fetch it, and the exporter never re-sends it.
5. The destination chain searching runs in an order other than the
   summit's newest-first.
6. Breakage in the Butler zip round trip, using throwaway local repos:
   the isolation-prefix rewrite of the zip index, dimension records
   travelling inside the zip, re-ingest being a safe no-op, and the guard
   that stops a records query from silently dropping datasets.

The S3 and summit/USDF Butler plumbing in the exporter and importer
classes is validated end-to-end, not here.
"""

from __future__ import annotations

import os
import tempfile
import unittest
from datetime import UTC, datetime, timedelta

import lsst.utils.tests
from lsst.daf.butler import Butler, DatasetRef, DatasetType
from lsst.rubintv.production.summitSync import (
    COMPLETE_MARKER,
    IMPORTED,
    SENT,
    SyncLedger,
    findDaysNeedingWork,
    findExpiredBundleKeys,
    getBundleDir,
    getDestinationChainName,
    getS3KeyPrefix,
    orderChainRuns,
    parseDayObsFromKey,
    queryDayRefs,
    writePrefixedZip,
)


class SyncLedgerTestCase(lsst.utils.tests.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.path = os.path.join(self._tmp.name, "ledger.json")
        self.ledger = SyncLedger(self.path)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_missingFileLoadsEmpty(self) -> None:
        # A ledger that has never been written must read as empty rather
        # than raising, so a fresh deployment starts cleanly.
        self.assertEqual(self.ledger.load(), {})
        self.assertEqual(self.ledger.getDaysWith(SENT), set())

    def test_markAndRoundTrip(self) -> None:
        self.ledger.mark(20240101, SENT)
        self.ledger.mark(20240102, IMPORTED)
        # A separate instance reading the same file must see the writes,
        # since the ledger is the only cross-restart state.
        reloaded = SyncLedger(self.path)
        self.assertEqual(reloaded.load(), {20240101: SENT, 20240102: IMPORTED})

    def test_markOverwritesStatus(self) -> None:
        # Re-marking a day replaces its status rather than adding an entry.
        self.ledger.mark(20240101, SENT)
        self.ledger.mark(20240101, IMPORTED)
        self.assertEqual(self.ledger.load(), {20240101: IMPORTED})

    def test_getDaysWithFiltersByStatus(self) -> None:
        self.ledger.mark(20240101, SENT)
        self.ledger.mark(20240102, SENT)
        self.ledger.mark(20240103, IMPORTED)
        self.assertEqual(self.ledger.getDaysWith(SENT), {20240101, 20240102})
        self.assertEqual(self.ledger.getDaysWith(IMPORTED), {20240103})

    def test_keysAreIntsNotStrings(self) -> None:
        # dayObs are persisted as JSON string keys but must come back as
        # ints, or every day would look unfinished when compared against the
        # int dayObs from discovery.
        self.ledger.mark(20240101, SENT)
        loaded = SyncLedger(self.path).load()
        self.assertIn(20240101, loaded)
        self.assertNotIn("20240101", loaded)


class FindDaysNeedingWorkTestCase(lsst.utils.tests.TestCase):
    def test_excludesDoneDays(self) -> None:
        result = findDaysNeedingWork({20240101, 20240102, 20240103}, {20240102})
        self.assertEqual(result, [20240101, 20240103])

    def test_sortedOldestFirst(self) -> None:
        # Backfill order matters: oldest first so progress is monotonic.
        result = findDaysNeedingWork({20240103, 20240101, 20240102}, set())
        self.assertEqual(result, [20240101, 20240102, 20240103])

    def test_beforeExcludesCurrentDay(self) -> None:
        # The exporter passes the current dayObs as ``before`` so the
        # in-progress day, which may still be accumulating data, is held back.
        result = findDaysNeedingWork({20240101, 20240102, 20240103}, set(), before=20240103)
        self.assertEqual(result, [20240101, 20240102])

    def test_emptyWhenAllDone(self) -> None:
        self.assertEqual(findDaysNeedingWork({20240101}, {20240101}), [])


class KeyLayoutTestCase(lsst.utils.tests.TestCase):
    """The exporter writes and the importer reads the same S3 layout,
    ``summit_sync/<instrument>/<dayObs>/<object>``, so both sides go through
    these helpers. Drift here strands every bundle.
    """

    prefix = "summit_sync/LSSTCam/"

    def test_bundleDirLayout(self) -> None:
        self.assertEqual(
            getBundleDir("/staging", "LSSTCam", 20240101),
            os.path.join("/staging", "LSSTCam", "20240101"),
        )

    def test_keyPrefixIsUnderTheInstrumentPrefix(self) -> None:
        # Discovery and cleanup list ``prefix`` and parse the day back out of
        # each key, so the per-day prefix must sit directly under it.
        keyPrefix = getS3KeyPrefix("LSSTCam", 20240101)
        self.assertEqual(keyPrefix, "summit_sync/LSSTCam/20240101")
        key = f"{keyPrefix}/{COMPLETE_MARKER}"
        self.assertEqual(parseDayObsFromKey(key, self.prefix), 20240101)

    def test_parseRejectsKeysOutsideADayDirectory(self) -> None:
        # Stray objects must be ignored, not crash discovery or be swept up
        # by cleanup as some bogus day.
        self.assertIsNone(parseDayObsFromKey("summit_sync/LSSTCam/README", self.prefix))
        self.assertIsNone(parseDayObsFromKey("summit_sync/LATISS/20240101/a.zip", self.prefix))
        self.assertIsNone(parseDayObsFromKey("other/LSSTCam/20240101/a.zip", self.prefix))


class FindExpiredBundleKeysTestCase(lsst.utils.tests.TestCase):
    """Retention is judged by upload time and applied to whole days."""

    prefix = "summit_sync/LSSTCam/"

    def setUp(self) -> None:
        self.now = datetime(2025, 6, 1, tzinfo=UTC)
        self.cutoff = self.now - timedelta(days=30)

    def _key(self, dayObs: int, name: str) -> str:
        return f"{self.prefix}{dayObs}/{name}"

    def test_oldDayUploadedRecentlyIsKept(self) -> None:
        # The backfill regression: a dayObs from long ago that was only just
        # uploaded must survive until the importer has had time to fetch it.
        objects = {self._key(20240101, "zernikes.zip"): self.now - timedelta(hours=1)}
        self.assertEqual(findExpiredBundleKeys(objects, self.prefix, self.cutoff), [])

    def test_expiredDayIsRemovedWhole(self) -> None:
        old = self.now - timedelta(days=31)
        objects = {
            self._key(20250401, "zernikes.zip"): old,
            self._key(20250401, COMPLETE_MARKER): old,
            self._key(20250520, "zernikes.zip"): self.now,
        }
        self.assertEqual(
            findExpiredBundleKeys(objects, self.prefix, self.cutoff),
            [self._key(20250401, COMPLETE_MARKER), self._key(20250401, "zernikes.zip")],
        )

    def test_partlyFreshDayIsKeptWhole(self) -> None:
        # A day whose zips were uploaded over several passes must not be
        # split: deleting only the older zips would leave a marker listing
        # zips that no longer exist.
        objects = {
            self._key(20250401, "zernikes.zip"): self.now - timedelta(days=40),
            self._key(20250401, COMPLETE_MARKER): self.now - timedelta(days=1),
        }
        self.assertEqual(findExpiredBundleKeys(objects, self.prefix, self.cutoff), [])

    def test_ignoresKeysOutsideDayDirectories(self) -> None:
        objects = {f"{self.prefix}README": self.now - timedelta(days=400)}
        self.assertEqual(findExpiredBundleKeys(objects, self.prefix, self.cutoff), [])


class DestinationChainTestCase(lsst.utils.tests.TestCase):
    def test_defaultChainName(self) -> None:
        self.assertEqual(getDestinationChainName("LSSTCam"), "LSSTCam/runs/quickLook")

    def test_isolationPrefixApplied(self) -> None:
        # The prefix must match the prefixed RUN names the ingest created, so
        # the chain actually spans them; a trailing slash must not double up.
        for prefix in ("summit_sync", "summit_sync/"):
            with self.subTest(prefix=prefix):
                self.assertEqual(
                    getDestinationChainName("LSSTCam", prefix), "summit_sync/LSSTCam/runs/quickLook"
                )

    def test_runsOrderedNewestFirstNumerically(self) -> None:
        # The summit chain searches the newest run first. A plain string sort
        # would put /10 before /9 and /2 after both, so a dataId present in
        # two runs would resolve differently at USDF than at the summit.
        chain = "LSSTCam/runs/quickLook"
        runs = [f"{chain}/2", f"{chain}/10", f"{chain}/9"]
        self.assertEqual(orderChainRuns(runs, chain), [f"{chain}/10", f"{chain}/9", f"{chain}/2"])

    def test_unnumberedRunsFollowNumberedOnes(self) -> None:
        chain = "LSSTCam/runs/quickLook"
        runs = [f"{chain}/odd", f"{chain}/1", f"{chain}/3/nested"]
        self.assertEqual(orderChainRuns(runs, chain), [f"{chain}/1", f"{chain}/3/nested", f"{chain}/odd"])


class ZipRoundTripTestCase(lsst.utils.tests.TestCase):
    """Throwaway local repos standing in for the summit and USDF Butlers.

    The source has two visits on one dayObs, each with a per-detector
    ``zernikes`` and a per-visit ``aggregateAOSVisitTableRaw``. Visit 2 has
    no ``visit_detector_region`` record, so its ``zernikes`` cannot be
    expanded with dimension records.
    """

    instrument = "LSSTCam"
    runName = "LSSTCam/runs/quickLook/9"
    source: Butler
    _tmp: tempfile.TemporaryDirectory[str]
    dayObs = 20250101

    @classmethod
    def setUpClass(cls) -> None:
        cls._tmp = tempfile.TemporaryDirectory()
        root = os.path.join(cls._tmp.name, "src")
        Butler.makeRepo(root)
        cls.source = Butler.from_config(root, writeable=True)
        registry = cls.source.registry
        registry.insertDimensionData("instrument", {"name": cls.instrument, "detector_max": 200})
        registry.insertDimensionData(
            "physical_filter", {"instrument": cls.instrument, "name": "r_57", "band": "r"}
        )
        registry.insertDimensionData("day_obs", {"instrument": cls.instrument, "id": cls.dayObs})
        registry.insertDimensionData(
            "detector", {"instrument": cls.instrument, "id": 191, "full_name": "R00_SW0"}
        )
        for visit in (1, 2):
            registry.insertDimensionData(
                "visit",
                {
                    "instrument": cls.instrument,
                    "id": visit,
                    "name": f"v{visit}",
                    "physical_filter": "r_57",
                    "day_obs": cls.dayObs,
                },
            )
        registry.insertDimensionData(
            "visit_detector_region", {"instrument": cls.instrument, "visit": 1, "detector": 191}
        )
        universe = cls.source.dimensions
        perDetector = DatasetType(
            "zernikes", ("instrument", "visit", "detector"), "StructuredDataDict", universe=universe
        )
        perVisit = DatasetType(
            "aggregateAOSVisitTableRaw", ("instrument", "visit"), "StructuredDataDict", universe=universe
        )
        for datasetType in (perDetector, perVisit):
            registry.registerDatasetType(datasetType)
        registry.registerRun(cls.runName)
        for visit in (1, 2):
            cls.source.put(
                {"visit": visit}, perVisit, instrument=cls.instrument, visit=visit, run=cls.runName
            )
            cls.source.put(
                {"visit": visit},
                perDetector,
                instrument=cls.instrument,
                visit=visit,
                detector=191,
                run=cls.runName,
            )

    @classmethod
    def tearDownClass(cls) -> None:
        cls.source.close()
        cls._tmp.cleanup()

    def _queryDayRefs(self, datasetType: str) -> list[DatasetRef]:
        return queryDayRefs(self.source, datasetType, self.runName, self.instrument, self.dayObs)

    def test_missingDimensionRecordsRaiseRatherThanDrop(self) -> None:
        # A query with dimension records silently omits datasets whose
        # records are incomplete; without the guard, visit 2's zernikes would
        # be left out of the zip and the day marked sent anyway.
        with self.assertRaisesRegex(RuntimeError, "1 of 2 zernikes"):
            self._queryDayRefs("zernikes")

    def test_unregisteredDatasetTypeIsEmpty(self) -> None:
        # Blitz types are listed before blitz is deployed everywhere, so a
        # type the source has never seen must be skipped, not raise.
        self.assertEqual(self._queryDayRefs("donutBlitzCornerResults"), [])

    def test_prefixedZipIngestsWithRecordsAndReingestIsANoOp(self) -> None:
        # The importer path end to end: a zip with its index rewritten lands
        # in the prefixed run, carrying the dimension records the destination
        # lacked. Ingesting it again, as the importer does on retrying a day
        # whose ledger entry was never written, must not raise.
        refs = self._queryDayRefs("aggregateAOSVisitTableRaw")
        self.assertEqual(len(refs), 2)
        with tempfile.TemporaryDirectory() as tmp:
            zipPath = self.source.retrieve_artifacts_zip(refs, tmp).ospath
            prefixedPath = os.path.join(tmp, "prefixed.zip")
            writePrefixedZip(zipPath, prefixedPath, "summit_sync/")

            destRoot = os.path.join(tmp, "dest")
            Butler.makeRepo(destRoot)
            dest = Butler.from_config(destRoot, writeable=True)
            try:
                for _ in range(2):
                    dest.ingest_zip(
                        prefixedPath, transfer="copy", transfer_dimensions=True, skip_existing=True
                    )

                prefixedRun = f"summit_sync/{self.runName}"
                self.assertEqual(list(dest.collections.query("*")), [prefixedRun])
                visits = dest.query_dimension_records("visit", instrument=self.instrument)
                self.assertEqual({record.id for record in visits}, {1, 2})
                aggregate = dest.get(
                    "aggregateAOSVisitTableRaw", instrument=self.instrument, visit=2, collections=prefixedRun
                )
                self.assertEqual(aggregate, {"visit": 2})
            finally:
                dest.close()


class TestMemory(lsst.utils.tests.MemoryTestCase):
    pass


def setup_module(module: object) -> None:
    lsst.utils.tests.init()


if __name__ == "__main__":
    lsst.utils.tests.init()
    unittest.main()
