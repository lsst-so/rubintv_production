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

"""Tests for the parts of pipelineRunning that need no Butler.

The step1a completion report tests catch it going to the wrong place:
per-detector payloads must land in the exposure's tracking hash for the
head node's gather, while the detector-less payloads of the blitz pipelines
must be counted as a visit-level step1a. Before blitz, every step1a payload
was assumed to carry a detector, so a detector-less one raised KeyError in
both the success and the failure path.

The blitz MTAOS announcement tests catch blitz announcing a Zernike count
of zero when it is configured not to write ``zernikes``. The count shares
its Redis field with the regular AOS pipeline's for the same visit, so with
the two pipelines running side by side it would clobber a real count.

The cache sizing tests catch the blitz worker's calibs being sized wrongly.
Its one quantum reads every corner sensor's calibs, so a calib held only once
is evicted by the next detector's and re-read for every exposure, while
sizing a per-exposure input such as ``raw`` would hold raws that are never
read again.
"""

import logging
import unittest
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import MagicMock, patch

import fakeredis
from astropy.units import adu
from fixtureExposures import LSSTCAM_BIAS, LSSTCAM_BLITZ, LSSTCAM_IN_FOCUS
from utils import getSampleExpRecord

import lsst.utils.tests
from lsst.analysis.tools.interfaces import MetricMeasurementBundle
from lsst.analysis.tools.interfaces.datastore import SasquatchDatastore, SasquatchDispatcher
from lsst.daf.butler import Butler, DataCoordinate, DatasetRef, DatasetType, DimensionUniverse, LimitedButler
from lsst.daf.butler.datastore import Datastore
from lsst.daf.butler.datastores.chainedDatastore import ChainedDatastore
from lsst.obs.lsst import LsstCam
from lsst.pipe.base import PipelineGraph
from lsst.pipe.base.pipeline_graph import TaskNode
from lsst.pipe.base.tests.mocks import (
    DynamicConnectionConfig,
    DynamicTestPipelineTask,
    DynamicTestPipelineTaskConfig,
)
from lsst.rubintv.production import redisUtils as redisUtilsModule
from lsst.rubintv.production.locationConfig import LocationConfig
from lsst.rubintv.production.payloads import Payload
from lsst.rubintv.production.pipelineRunning import (
    METRIC_BUNDLE_STORAGE_CLASS,
    MetricTolerantCachingLimitedButler,
    SingleCorePipelineRunner,
    addSasquatchFields,
    getPerDetectorCacheSizes,
    getSasquatchDatastores,
    getSasquatchFields,
    shouldSkipQuantum,
)
from lsst.rubintv.production.redisKeys import getVisitFailedCounterKey
from lsst.rubintv.production.redisUtils import RedisHelper
from lsst.verify import Measurement


class MetricTolerantCachingLimitedButlerTestCase(lsst.utils.tests.TestCase):
    """Tests for `MetricTolerantCachingLimitedButler`.

    The wrapped butler is a mock whose ``put`` raises, standing in for a
    Sasquatch datastore failure escaping the butler put, so that we can check
    the failure is swallowed for metric bundles and only for metric bundles.
    """

    def setUp(self) -> None:
        universe = DimensionUniverse()
        instrumentOnly = universe.conform(["instrument"])
        dataId = DataCoordinate.standardize(instrument="LSSTCam", universe=universe)
        metricsType = DatasetType("cpBiasCore_metrics", instrumentOnly, METRIC_BUNDLE_STORAGE_CLASS)
        resultsType = DatasetType("verifyBiasResults", instrumentOnly, "ArrowAstropy")
        self.metricRef = DatasetRef(metricsType, dataId, run="run")
        self.otherRef = DatasetRef(resultsType, dataId, run="run")

        # not spec'd on LimitedButler because CachingLimitedButler reads
        # instance attributes (storageClasses) off the wrapped butler at init
        self.wrapped = MagicMock()
        self.wrapped.put.side_effect = RuntimeError("Sasquatch exploded")
        self.butler = MetricTolerantCachingLimitedButler(
            cast(LimitedButler, self.wrapped), set(), set(), set()
        )

    def test_metricBundlePutFailureIsSwallowed(self) -> None:
        with self.assertLogs("lsst.rubintv.production.pipelineRunning", level="ERROR") as cm:
            returned = self.butler.put(object(), self.metricRef)
        self.assertEqual(returned, self.metricRef)  # the caller gets its ref back as if all was well
        self.assertTrue(any("best-effort" in line for line in cm.output))
        self.wrapped.put.assert_called_once()

    def test_otherPutFailuresStillRaise(self) -> None:
        with self.assertRaises(RuntimeError):
            self.butler.put(object(), self.otherRef)

    def test_successfulPutPassesThrough(self) -> None:
        self.wrapped.put.side_effect = None
        self.wrapped.put.return_value = self.metricRef
        self.assertEqual(self.butler.put(object(), self.metricRef), self.metricRef)


class GetPerDetectorCacheSizesTestCase(lsst.utils.tests.TestCase):
    """Tests for `getPerDetectorCacheSizes`.

    Inputs whose dimensions are only the detector, plus the filter for those
    that vary by filter, are held for every detector (and filter); every other
    input is left at the default of one. The graphs are built and resolved for
    real, as the rule depends on the dimensions each input implies, e.g. a
    raw's ``exposure`` implying its ``physical_filter``.
    """

    @staticmethod
    def _makeBlitzLikeGraph() -> PipelineGraph:
        config = DynamicTestPipelineTaskConfig()
        config.dimensions = ["visit"]
        config.inputs["raws"] = DynamicConnectionConfig(
            dataset_type_name="raw", dimensions=["exposure", "detector"], multiple=True
        )
        for name in ("ptc", "linearizer", "crosstalk"):
            config.prerequisite_inputs[name] = DynamicConnectionConfig(
                dataset_type_name=name, dimensions=["detector"], is_calibration=True, multiple=True
            )
        for name in ("flat", "intrinsicZernikes"):
            config.prerequisite_inputs[name] = DynamicConnectionConfig(
                dataset_type_name=name, dimensions=["detector", "physical_filter"], multiple=True
            )
        config.prerequisite_inputs["refCat"] = DynamicConnectionConfig(
            dataset_type_name="the_monster", dimensions=["htm7"], multiple=True
        )
        config.outputs["results"] = DynamicConnectionConfig(
            dataset_type_name="donutBlitzCornerResults", dimensions=["visit"]
        )
        graph = PipelineGraph()
        graph.add_task("donutBlitzCornerTask", DynamicTestPipelineTask, config)
        return graph

    def test_perDetectorInputsAreHeldForEveryDetectorAndFilter(self) -> None:
        # Exact equality pins the exclusions as well: raw varies per exposure
        # and the refcat per sky region, so neither is ever read twice and
        # caching more of them would only cost memory.
        graph = self._makeBlitzLikeGraph()
        graph.resolve(dimensions=DimensionUniverse())
        self.assertEqual(
            getPerDetectorCacheSizes([graph], nDetectors=8, nFilters=6),
            {"ptc": 8, "linearizer": 8, "crosstalk": 8, "flat": 48, "intrinsicZernikes": 48},
        )

    def test_unresolvedGraphRaises(self) -> None:
        # An unresolved graph has no dimensions to size by. Skipping its
        # inputs would quietly leave the calibs uncached, which only shows up
        # as every exposure being slower.
        with self.assertRaises(ValueError):
            getPerDetectorCacheSizes([self._makeBlitzLikeGraph()], nDetectors=8, nFilters=6)


class ShouldSkipQuantumTestCase(lsst.utils.tests.TestCase):
    """Tests for `shouldSkipQuantum`.

    cp_verify's per-detector quanta are skipped on the guiders and wavefront
    sensors, and nothing else is: not ISR on those detectors, not cp_verify
    on science detectors, and not the exposure-level cp_verify merges.
    """

    def setUp(self) -> None:
        self.camera = LsstCam.getCamera()
        self.universe = DimensionUniverse()
        # the decision only reads the class name off the task node
        self.cpVerifyDetTask = self._makeFakeTask("lsst.cp.verify.verifyBias.CpVerifyBiasTask")
        self.cpVerifyMergeTask = self._makeFakeTask("lsst.cp.verify.mergeResults.CpVerifyExpMergeTask")
        self.isrTask = self._makeFakeTask("lsst.ip.isr.isrTaskLSST.IsrTaskLSST")

    @staticmethod
    def _makeFakeTask(taskClassName: str) -> TaskNode:
        return cast(TaskNode, SimpleNamespace(task_class_name=taskClassName))

    def _makeDataId(self, detector: int | None = None) -> DataCoordinate:
        dataId: dict[str, int | str] = {"instrument": "LSSTCam", "exposure": 2026070200203}
        if detector is not None:
            dataId["detector"] = detector
        return DataCoordinate.standardize(dataId, universe=self.universe)

    def test_cpVerifySkippedOnGuidersAndWavefrontSensors(self) -> None:
        for detector in (189, 190, 191, 192, 204):
            self.assertTrue(
                shouldSkipQuantum(self.camera, self.cpVerifyDetTask, self._makeDataId(detector)), detector
            )

    def test_cpVerifyRunsOnScienceDetectors(self) -> None:
        for detector in (0, 94, 188):
            self.assertFalse(
                shouldSkipQuantum(self.camera, self.cpVerifyDetTask, self._makeDataId(detector)), detector
            )

    def test_isrNeverSkipped(self) -> None:
        for detector in (94, 189, 191):
            self.assertFalse(
                shouldSkipQuantum(self.camera, self.isrTask, self._makeDataId(detector)), detector
            )

    def test_exposureLevelCpVerifyNeverSkipped(self) -> None:
        # the step1b merges have no detector, so there is nothing to judge by
        self.assertFalse(shouldSkipQuantum(self.camera, self.cpVerifyMergeTask, self._makeDataId()))


class SasquatchFieldsTestCase(lsst.utils.tests.TestCase):
    """Tests for adding the payload's exposure and day_obs to the Sasquatch
    records of the metric bundles written while processing it.

    The calibration metric bundles are instrument-level, so without these
    fields nothing in their records tells one exposure's metrics from the
    next except the dispatch time. These catch the fields going missing,
    being sent with a different type or under new names (either of which
    changes the topic's schema, so Sasquatch rejects the records), and one
    payload's fields leaking into the next payload's records.
    """

    def setUp(self) -> None:
        self.universe = DimensionUniverse()
        # full, as payloads' data ids are expanded on arrival
        self.exposureDataId = DataCoordinate.standardize(
            instrument="LSSTCam",
            exposure=LSSTCAM_BIAS.id,
            day_obs=LSSTCAM_BIAS.dayObs,
            group="group",
            physical_filter="empty",
            band="white",
            universe=self.universe,
        )
        self.fields = {"exposure": str(LSSTCAM_BIAS.id), "day_obs": str(LSSTCAM_BIAS.dayObs)}

    def test_getSasquatchFields(self) -> None:
        self.assertEqual(getSasquatchFields(self.exposureDataId), self.fields)

    def test_getSasquatchFieldsOnlyUsesWhatTheDataIdHas(self) -> None:
        # a visit-level payload (e.g. SFM step1b) has a day_obs but no exposure
        visitDataId = DataCoordinate.standardize(
            instrument="LSSTCam",
            visit=LSSTCAM_IN_FOCUS.id,
            day_obs=LSSTCAM_IN_FOCUS.dayObs,
            physical_filter="r_57",
            band="r",
            universe=self.universe,
        )
        self.assertEqual(getSasquatchFields(visitDataId), {"day_obs": str(LSSTCAM_IN_FOCUS.dayObs)})

    def test_getSasquatchDatastoresSearchesChains(self) -> None:
        # the +sasquatch repos chain the Sasquatch datastore after the file
        # datastore, and a chain can itself be a child of a chain
        sasquatch = MagicMock(spec=SasquatchDatastore)
        fileDatastore = MagicMock(spec=Datastore)
        innerChain = MagicMock(spec=ChainedDatastore)
        innerChain.datastores = [sasquatch]
        outerChain = MagicMock(spec=ChainedDatastore)
        outerChain.datastores = [fileDatastore, innerChain]
        self.assertEqual(getSasquatchDatastores(outerChain), [sasquatch])
        self.assertEqual(getSasquatchDatastores(fileDatastore), [])

    def test_addSasquatchFieldsAddsThenRestores(self) -> None:
        # the dataset_tag (from SASQUATCH_EXTRAS or the datastore config) must
        # survive, and once the quantum is done the payload's fields must go,
        # or they would end up on the next payload's records
        tagged = SimpleNamespace(extra_fields={"dataset_tag": "rapid_analysis_ci"})
        untagged = SimpleNamespace(extra_fields=None)
        datastores = cast(list[SasquatchDatastore], [tagged, untagged])
        with addSasquatchFields(datastores, self.fields):
            self.assertEqual(tagged.extra_fields, {"dataset_tag": "rapid_analysis_ci", **self.fields})
            self.assertEqual(untagged.extra_fields, self.fields)
        self.assertEqual(tagged.extra_fields, {"dataset_tag": "rapid_analysis_ci"})
        self.assertIsNone(untagged.extra_fields)

    def test_addSasquatchFieldsRestoresWhenTheQuantumFails(self) -> None:
        datastore = SimpleNamespace(extra_fields=None)
        with self.assertRaises(RuntimeError):
            with addSasquatchFields(cast(list[SasquatchDatastore], [datastore]), self.fields):
                raise RuntimeError("task failed")
        self.assertIsNone(datastore.extra_fields)

    def test_fieldsFillTheRecordsExistingColumns(self) -> None:
        # analysis_tools already sends exposure and day_obs in every record,
        # as strings and empty for an instrument-level bundle. The added
        # fields must fill those, adding no columns and changing no types.
        dispatcher = SasquatchDispatcher("https://sasquatch.invalid", "token", "lsst.cp")
        bundle = MetricMeasurementBundle({"biasMeanPerAmp": [Measurement("calib.biasMean", 1.0 * adu)]})

        def prepareRecord(extraFields: dict[str, str] | None) -> dict:
            records, _ = dispatcher._prepareBundle(
                bundle,
                run="run",
                datasetType="cpBiasCore_metrics",
                identifierFields={"instrument": "LSSTCam"},
                extraFields=extraFields,
            )
            (record,) = records["biasMeanPerAmp"]
            return record["value"]

        plain = prepareRecord(None)
        withFields = prepareRecord(self.fields)
        self.assertEqual(plain["exposure"], "")
        self.assertEqual(plain["day_obs"], "")
        self.assertEqual(withFields["exposure"], self.fields["exposure"])
        self.assertEqual(withFields["day_obs"], self.fields["day_obs"])
        self.assertEqual(withFields.keys(), plain.keys())


def _makeFakeRedis(*args: object, **kwargs: object) -> fakeredis.FakeStrictRedis:
    """Drop-in for `redis.Redis(...)` returning a fresh in-process client."""
    return fakeredis.FakeStrictRedis()


class ReportStep1aFinishedTestCase(lsst.utils.tests.TestCase):
    """`SingleCorePipelineRunner.reportStep1aFinished`, invoked unbound
    against a duck-typed ``self`` backed by a real `RedisHelper` over
    fakeredis, as constructing a runner needs a Butler.
    """

    def setUp(self) -> None:
        self._patcher = patch.object(redisUtilsModule.redis, "Redis", side_effect=_makeFakeRedis)
        self._patcher.start()
        self.helper = RedisHelper(butler=cast(Butler, None), locationConfig=cast(LocationConfig, None))
        self.record = getSampleExpRecord()
        self.runner = SimpleNamespace(
            instrument="LSSTCam",
            redisHelper=self.helper,
            log=logging.getLogger("test.reportStep1aFinished"),
        )

    def tearDown(self) -> None:
        self._patcher.stop()

    def _report(self, dataId: DataCoordinate, failed: bool = False) -> None:
        payload = Payload(dataId=dataId, pipelineGraphBytes=b"", run="test-run", who="AOS")
        SingleCorePipelineRunner.reportStep1aFinished(
            cast(SingleCorePipelineRunner, self.runner), payload, failed=failed
        )

    def test_perDetectorPayloadReportsDetector(self) -> None:
        # the existing behaviour, which the head node's AOS gather counts
        # against the expected detectors
        self._report(DataCoordinate.standardize(self.record.dataId, detector=191))

        info = self.helper.getExposureProcessingInfo("LSSTCam", self.record.id)
        assert info is not None
        self.assertEqual(info.getFinishedDetectors("AOS"), {191})
        self.assertEqual(info.getFailedDetectors("AOS"), set())
        self.assertEqual(self.helper.getNumVisitLevelFinished("LSSTCam", "step1a", "AOS"), 0)

    def test_exposureLevelPayloadReportsVisitLevel(self) -> None:
        # a blitz payload has no detector, so it must neither raise nor write
        # a per-detector field, which the head node would never be expecting
        self._report(self.record.dataId)

        self.assertEqual(self.helper.getNumVisitLevelFinished("LSSTCam", "step1a", "AOS"), 1)
        self.assertIsNone(self.helper.getExposureProcessingInfo("LSSTCam", self.record.id))
        self.assertIsNone(self.helper.redis.get(getVisitFailedCounterKey("LSSTCam", "step1a", "AOS")))

    def test_failedExposureLevelPayloadCountsFailure(self) -> None:
        # the failure path is the one that used to KeyError, masking the
        # original exception; a failure must count as both finished and
        # failed, matching the per-detector and step1b conventions
        self._report(self.record.dataId, failed=True)

        self.assertEqual(self.helper.getNumVisitLevelFinished("LSSTCam", "step1a", "AOS"), 1)
        failedCount = self.helper.redis.get(getVisitFailedCounterKey("LSSTCam", "step1a", "AOS"))
        self.assertEqual(int(failedCount or 0), 1)


class PostProcessDonutBlitzCornerTestCase(lsst.utils.tests.TestCase):
    """`SingleCorePipelineRunner.postProcessDonutBlitzCorner` announces the
    number of ``zernikes`` tables actually written, and announces nothing at
    all when the quantum has no ``zernikes`` outputs. Invoked unbound against
    a duck-typed ``self``, as in `ReportStep1aFinishedTestCase`.
    """

    def setUp(self) -> None:
        self._patcher = patch.object(redisUtilsModule.redis, "Redis", side_effect=_makeFakeRedis)
        self._patcher.start()
        self.helper = RedisHelper(butler=cast(Butler, None), locationConfig=cast(LocationConfig, None))
        self.visitId = LSSTCAM_BLITZ.id
        self.cachingButler = MagicMock()
        self.runner = SimpleNamespace(
            instrument="LSSTCam",
            redisHelper=self.helper,
            cachingButler=self.cachingButler,
            log=logging.getLogger("test.postProcessDonutBlitzCorner"),
        )

    def tearDown(self) -> None:
        self._patcher.stop()

    def _postProcess(self, outputs: dict[str, list[str]]) -> None:
        quantum = SimpleNamespace(outputs=outputs, dataId={"visit": self.visitId})
        SingleCorePipelineRunner.postProcessDonutBlitzCorner(
            cast(SingleCorePipelineRunner, self.runner), cast(Any, quantum)
        )

    def test_announcesTheNumberWritten(self) -> None:
        # a corner with no fits writes no table, so the count is what landed,
        # not what the graph predicted
        refs = ["z191", "z195", "z199", "z203"]
        self.cachingButler.stored_many.return_value = {ref: ref != "z203" for ref in refs}
        self._postProcess({"zernikes": refs})

        self.assertEqual(self.helper.getMTAOSZernikeCount("LSSTCam", self.visitId), 3)

    def test_noZernikesOutputAnnouncesNothing(self) -> None:
        # doZernikesOutput off deletes the connection, so the quantum has no
        # zernikes outputs; announcing 0 would overwrite the regular AOS
        # pipeline's count for the same visit when both process it
        self._postProcess({})

        self.assertIsNone(self.helper.getMTAOSZernikeCount("LSSTCam", self.visitId))
        self.cachingButler.stored_many.assert_not_called()


class TestMemory(lsst.utils.tests.MemoryTestCase):
    pass


def setup_module(module: object) -> None:
    lsst.utils.tests.init()


if __name__ == "__main__":
    lsst.utils.tests.init()
    unittest.main()
