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

import datetime
import logging
import os
import time
from collections.abc import Iterable, Iterator, Mapping
from contextlib import contextmanager
from functools import cached_property
from typing import TYPE_CHECKING, Any

import numpy as np
from astropy.time import Time

from lsst.analysis.tools.interfaces.datastore import SasquatchDatastore
from lsst.daf.butler import (
    Butler,
    DataCoordinate,
    DatasetIdGenEnum,
    DatasetRef,
    DimensionGroup,
    DimensionRecord,
    LimitedButler,
    Quantum,
)
from lsst.daf.butler.datastores.chainedDatastore import ChainedDatastore
from lsst.pipe.base import ExecutionResources, PipelineGraph, TaskFactory
from lsst.pipe.base.all_dimensions_quantum_graph_builder import AllDimensionsQuantumGraphBuilder
from lsst.pipe.base.blocking_limited_butler import BlockingLimitedButler
from lsst.pipe.base.caching_limited_butler import CachingLimitedButler
from lsst.pipe.base.quantum_graph import PredictedQuantumGraph
from lsst.pipe.base.single_quantum_executor import SingleQuantumExecutor
from lsst.pipe.base.trivial_quantum_graph_builder import TrivialQuantumGraphBuilder
from lsst.summit.utils import ConsDbClient, computeCcdExposureId
from lsst.summit.utils.efdUtils import getEfdData, makeEfdClient
from lsst.summit.utils.utils import getCameraFromInstrumentName
from lsst.ts.ofc import OFCData

from .aosRecipes import computeAosResidualFwhm, computeRotatedZernikesForConsDB
from .baseChannels import BaseButlerChannel
from .butlerQueries import (
    getCurrentOutputRun,
    getEquivalentDataId,
    getExpRecordFromId,
)
from .consdbUtils import ConsDBPopulator
from .payloads import Payload, pipelineGraphFromBytes
from .plotting.mosaicing import writeBinnedImage
from .podDefinition import PodFlavor
from .predicates import isCpVerifyTask, isScienceDetector, needsOutputClobbering, raiseIf
from .processingControl import buildPipelines
from .redisUtils import RedisHelper
from .shardIo import getShardPath, writeMetadataShard
from .timing import logDuration
from .utils import getExpIdOrVisitId

if TYPE_CHECKING:
    from lsst_efd_client import EfdClient

    from lsst.afw.cameraGeom import Camera
    from lsst.afw.image import ExposureSummaryStats
    from lsst.daf.butler import DatasetProvenance
    from lsst.daf.butler.datastore import Datastore
    from lsst.pipe.base.pipeline_graph import TaskNode
    from lsst.pipe.base.quantum_graph_builder import QuantumGraphBuilder

    from .locationConfig import LocationConfig
    from .podDefinition import PodDetails


__all__ = [
    "SingleCorePipelineRunner",
]

# TODO: post OR3 maybe get this from the pipeline graph?
# TODO: post OR3 add something to allow us to trigger steps based on time or
# something that allows us to still run when a task fails. Could even maybe
# just be a finally block in the quantum execution code to allow us to count
# fails. Only downside there is that it won't be robust to OOM kills.

# record when these tasks finish per-quantum so we can trigger off the counts
TASK_ENDPOINTS_TO_TRACK = (
    "lsst.ip.isr.isrTask.IsrTask",  # for focal plane mosaics
    "lsst.pipe.tasks.calibrate.CalibrateTask",  # end of step1a for quickLook pipeline
    "lsst.pipe.tasks.postprocess.TransformSourceTableTask",  # end of step1a for nightly pipeline
    "lsst.pipe.tasks.postprocess.ConsolidateVisitSummaryTask",  # end of step1b for quickLook pipeline
    "lsst.analysis.tools.tasks.refCatSourceAnalysis.RefCatSourceAnalysisTask",  # end of step1b for nightly
)

NO_COPY_ON_CACHE: set = {"bias", "dark", "flat", "defects", "camera", "astrometry_camera"}
PSF_GRADIENT_WARNING = 0.65
PSF_GRADIENT_BAD = 0.85

INTRA_IDS = (192, 196, 200, 204)
EXTRA_IDS = (191, 195, 199, 203)
N_LSSTCAM_FILTERS = 6

# The storage class of analysis_tools metric bundles, which the butler's
# Sasquatch datastore forwards to Chronograf on put.
METRIC_BUNDLE_STORAGE_CLASS = "MetricMeasurementBundle"

# Payload data id keys added to the Sasquatch records of its metric bundles.
# analysis_tools already sends these (empty unless in the bundle's data id),
# so the topics' schemas are unchanged.
SASQUATCH_PAYLOAD_FIELDS = ("exposure", "day_obs")


class MetricTolerantCachingLimitedButler(CachingLimitedButler):
    """A `CachingLimitedButler` for which a failed put of a metric bundle is
    not fatal.

    The butler's Sasquatch datastore publishes metric bundles as they are
    put. Publishing is best-effort, so any exception from such a put is
    logged and swallowed, and the task carries on writing its remaining
    outputs. All other puts raise as normal.
    """

    def put(self, obj: Any, ref: DatasetRef, /, *, provenance: DatasetProvenance | None = None) -> DatasetRef:
        try:
            return super().put(obj, ref, provenance=provenance)
        except Exception:
            if ref.datasetType.storageClass_name != METRIC_BUNDLE_STORAGE_CLASS:
                raise
            log = logging.getLogger(__name__)
            log.exception(
                f"Failed to put metric bundle {ref}, so it will not be published to Sasquatch."
                " Continuing regardless, as publishing metrics is best-effort."
            )
            return ref


def getPerDetectorCacheSizes(
    pipelineGraphs: Iterable[PipelineGraph], nDetectors: int, nFilters: int
) -> dict[str, int]:
    """Get the cache sizes that hold a per-detector input, e.g. a calib, for
    every detector, and for every filter too if it varies by filter.

    These inputs are the same for every exposure, so holding them all means
    each is only read once.

    Parameters
    ----------
    pipelineGraphs : `~collections.abc.Iterable` \
            [`lsst.pipe.base.PipelineGraph`]
        The resolved pipeline graphs whose inputs to size.
    nDetectors : `int`
        The number of detectors the pipelines process.
    nFilters : `int`
        The number of filters to hold the per-filter inputs for.

    Returns
    -------
    cacheSizes : `dict` [`str`, `int`]
        The number of datasets to cache, keyed by dataset type name.

    Raises
    ------
    ValueError
        Raised if a pipeline graph is not resolved.
    """
    perDetectorDimensions = {"instrument", "detector", "physical_filter", "band"}
    cacheSizes = {}
    for pipelineGraph in pipelineGraphs:
        for name, node in pipelineGraph.iter_overall_inputs():
            if node is None:
                raise ValueError(f"Cannot size the cache for {name} as its pipeline graph is not resolved")
            dimensions = set(node.dimensions.names)
            if "detector" not in dimensions or not dimensions <= perDetectorDimensions:
                continue
            perFilter = not dimensions.isdisjoint({"physical_filter", "band"})
            cacheSizes[name] = nDetectors * (nFilters if perFilter else 1)
    return cacheSizes


def makeCachingLimitedButler(
    butler: Butler, pipelineGraphs: list[PipelineGraph], cacheSizes: Mapping[str, int] | None = None
) -> CachingLimitedButler:
    """Make the caching butler that the pipelines are run with.

    Parameters
    ----------
    butler : `lsst.daf.butler.Butler`
        The butler to wrap.
    pipelineGraphs : `list` [`lsst.pipe.base.PipelineGraph`]
        The pipeline graphs whose inputs and intermediates to cache.
    cacheSizes : `~collections.abc.Mapping` [`str`, `int`], optional
        The number of datasets to cache for each dataset type that caches
        more than one.

    Returns
    -------
    cachingButler : \
            `lsst.pipe.base.caching_limited_butler.CachingLimitedButler`
        The caching butler.
    """
    cachedOnGet = set()
    cachedOnPut = set()
    for pipelineGraph in pipelineGraphs:
        for name in pipelineGraph.dataset_types.keys():
            if pipelineGraph.consumers_of(name):
                if pipelineGraph.producer_of(name) is not None:
                    cachedOnPut.add(name)
                else:
                    cachedOnGet.add(name)

    noCopyOnCache = NO_COPY_ON_CACHE
    log = logging.getLogger("lsst.rubintv.production.pipelineRunning.makeCachingLimitedButler")
    log.info(
        f"Creating CachingLimitedButler with {cachedOnPut=}, {cachedOnGet=}, {noCopyOnCache=}, {cacheSizes=}"
    )
    return MetricTolerantCachingLimitedButler(
        butler, cachedOnPut, cachedOnGet, noCopyOnCache, cache_sizes=cacheSizes
    )


def getSasquatchDatastores(datastore: Datastore) -> list[SasquatchDatastore]:
    """Get the Sasquatch datastores in a possibly chained datastore.

    Parameters
    ----------
    datastore : `lsst.daf.butler.datastore.Datastore`
        The datastore, e.g. a butler's.

    Returns
    -------
    sasquatchDatastores : `list` [`SasquatchDatastore`]
        The datastores that publish metric bundles to Sasquatch, empty if
        there are none.
    """
    if isinstance(datastore, SasquatchDatastore):
        return [datastore]
    if isinstance(datastore, ChainedDatastore):
        return [found for child in datastore.datastores for found in getSasquatchDatastores(child)]
    return []


def getSasquatchFields(dataId: DataCoordinate) -> dict[str, str]:
    """Get the fields of a payload's data id to add to the Sasquatch records
    of the metric bundles written while processing it.

    Parameters
    ----------
    dataId : `lsst.daf.butler.DataCoordinate`
        The payload's data id.

    Returns
    -------
    fields : `dict` [`str`, `str`]
        The ``SASQUATCH_PAYLOAD_FIELDS`` that the data id has. The values are
        strings, like the values analysis_tools gives these fields.
    """
    mapping = dataId.mapping
    return {key: str(mapping[key]) for key in SASQUATCH_PAYLOAD_FIELDS if key in mapping}


@contextmanager
def addSasquatchFields(datastores: Iterable[SasquatchDatastore], fields: Mapping[str, str]) -> Iterator[None]:
    """Add fields to every record the datastores publish within the context.

    Parameters
    ----------
    datastores : `~collections.abc.Iterable` [`SasquatchDatastore`]
        The datastores.
    fields : `~collections.abc.Mapping` [`str`, `str`]
        The fields to add. These override any of the same name, whether from
        the datastores' own extra fields or from the bundle's data id.
    """
    originals = [(datastore, datastore.extra_fields) for datastore in datastores]
    for datastore, extraFields in originals:
        datastore.extra_fields = {**(extraFields or {}), **fields}
    try:
        yield
    finally:
        for datastore, extraFields in originals:
            datastore.extra_fields = extraFields


def shouldSkipQuantum(camera: Camera, taskNode: TaskNode, dataCoord: DataCoordinate) -> bool:
    """Decide whether a worker should skip a quantum rather than run it.

    cp_verify's per-detector quanta are skipped on guiders and wavefront
    sensors, whose statistics are not comparable with the science
    detectors'. ISR still runs on them, for the post-ISR mosaics.

    Parameters
    ----------
    camera : `lsst.afw.cameraGeom.Camera`
        The camera, to classify the detector.
    taskNode : `lsst.pipe.base.pipeline_graph.TaskNode`
        The task the quantum belongs to.
    dataCoord : `lsst.daf.butler.DataCoordinate`
        The quantum's data ID.

    Returns
    -------
    skip : `bool`
        ``True`` if the quantum should be skipped.
    """
    if not isCpVerifyTask(taskNode) or "detector" not in dataCoord.dimensions.names:
        return False
    return not isScienceDetector(camera, int(dataCoord["detector"]))


class SingleCorePipelineRunner(BaseButlerChannel):
    """Class for detector-parallel or single-core pipelines, e.g. SFM.

    Runs a pipeline using a CachingLimitedButler.

    Parameters
    ----------
    locationConfig : `lsst.rubintv.production.locationConfig.LocationConfig`
        The locationConfig containing the path configs.
    butler : `lsst.daf.butler.Butler`
        The butler to use.
    instrument : `str`
        The instrument name.
    step : `str`
        The step of the pipeline to run with this worker.
    awaitsDataProduct : `str`
        The data product that this runner needs in order to run. Should be set
        to `"raw"` for step1a runners and `None` for all other ones, as their
        triggering is dealt with by the head node. TODO: See if this can be
        removed entirely, because this inconsistency is a bit weird.
    queueName : `str`
        The queue that the worker should consume from.
    doRaise : `bool`, optional
        If True, raise exceptions instead of logging them as warnings.
    """

    def __init__(
        self,
        locationConfig: LocationConfig,
        butler: Butler,
        instrument: str,
        step: str,
        awaitsDataProduct: str | None,
        podDetails: PodDetails,
        *,
        doRaise: bool = False,
    ) -> None:
        # pipeline running pods don't upload directly, so deliberately do
        # not create an s3Uploader on this class.
        super().__init__(
            locationConfig=locationConfig,
            butler=butler,
            podDetails=podDetails,
            doRaise=doRaise,
        )
        self.dataProduct = awaitsDataProduct
        self.instrument = instrument
        self.butler = butler
        self.step = step
        self.camera = getCameraFromInstrumentName(instrument)  # for shouldSkipQuantum

        allGraphs, pipelines = buildPipelines(
            instrument=instrument,
            locationConfig=locationConfig,
            butler=butler,
        )
        self.allGraphs = allGraphs
        self.pipelines = pipelines

        self.podDetails = podDetails

        self.runCollection: str = "uninitialized!"
        cacheSizes = None
        if podDetails.podFlavor == PodFlavor.AOS_BLITZ_WORKER:
            blitzGraphs = [
                graph
                for pipeline in pipelines.values()
                if pipeline.isBlitz
                for graph in pipeline.graphs.values()
            ]
            cacheSizes = getPerDetectorCacheSizes(
                blitzGraphs, nDetectors=len(EXTRA_IDS + INTRA_IDS), nFilters=N_LSSTCAM_FILTERS
            )
        self.cachingButler = makeCachingLimitedButler(butler, self.allGraphs, cacheSizes)
        self.sasquatchDatastores = getSasquatchDatastores(butler._datastore)
        self.log.info(f"Pipeline running configured to consume from {self.podDetails.queueName}")

        self.consdbClient = ConsDbClient("http://consdb-pq.consdb:8080/consdb")
        self.redisHelper = RedisHelper(butler, self.locationConfig)

        self.consDBPopulator = ConsDBPopulator(
            self.consdbClient, self.redisHelper, self.locationConfig, asyncWrites=True
        )
        self.ofcData = OFCData("lsst")

    @cached_property
    def efdClient(self) -> EfdClient:
        """Create an EFD client as needed, but don't add automatically to all
        runners.

        Returns
        -------
        efdClient : `lsst.efd_client.EfdClient`
            The EFD client to use for this runner.
        """
        return makeEfdClient()

    def getRawWaitTimeout(self) -> float:
        """Get how long to wait for raws to land before giving up on them.

        Returns
        -------
        timeout : `float`
            The timeout, in seconds.
        """
        if self.locationConfig.location == "bts":
            # TODO : remove this when BTS gets a hardware upgrade
            return 60  # ideally this would be in config not code
        return 20  # ideally this wouldn't reassert the upsteam default

    def doProcessImage(self, dataId: DataCoordinate) -> bool:
        """Determine if we should skip this image.

        Should take responsibility for logging the reason for skipping.

        Parameters
        ----------
        dataId : `lsst.daf.butler.DataCoordinate`
            The data coordinate.

        Returns
        -------
        doProcess : `bool`
            True if the image should be processed, False if we should skip it.
        """
        # add any necessary data-driven logic here to choose if we process
        return True

    def finishAosQgBuilder(
        self,
        payload: Payload,
        pipelineGraph: PipelineGraph,
        expRecord: DimensionRecord,
        dataIds: dict[DimensionGroup, DataCoordinate],
    ) -> tuple[QuantumGraphBuilder, str, dict[str, Any], LimitedButler]:
        """Get any subset inputs needed for the TrivialQuantumGraphBuilder.

        Parameters
        ----------
        payload : `lsst.rubintv.production.payloads.Payload`
            The payload to process.
        pipelineGraph : `lsst.pipe.base.PipelineGraph`
            The pipeline graph.

        Returns
        -------
        inputRefs : `dict` [`str`, `list` [`lsst.daf.butler.DatasetRef`]]
            The input dataset references needed for the builder.
        """
        assert self.step == "step1a"
        inputRefs: dict[str, dict[str, list[DatasetRef]]] = {}
        idGenerationModes: dict[str, DatasetIdGenEnum] = {}
        timeouts: dict[str, float | None] = {}

        DATAID_TYPE_RUN = DatasetIdGenEnum.DATAID_TYPE_RUN

        if subset := pipelineGraph.task_subsets.get("detector-pair-merge-task"):  # means non-FAM but AOS
            otherDetector = int(payload.dataId["detector"]) + 1
            if expRecord.observation_type.lower() == "cwfs":
                raise ValueError("You should not try to run non-FAM pipelines on FAM images")
            if payload.dataId["detector"] not in EXTRA_IDS and payload.dataId["detector"] not in INTRA_IDS:
                # guard against madness
                raise ValueError(
                    "detector-pair-merge-task should only be defined for AOS step1a non-FAM pipelines"
                )

            for taskLabel in subset:
                taskNode = pipelineGraph.tasks[taskLabel]
                for readEdge in taskNode.iter_all_inputs():
                    datasetTypeNode = pipelineGraph.dataset_types[readEdge.parent_dataset_type_name]
                    if "detector" not in datasetTypeNode.dimensions:
                        continue
                    idGenerationModes[readEdge.parent_dataset_type_name] = DATAID_TYPE_RUN
                    if payload.dataId["detector"] in EXTRA_IDS:
                        extraFocalDataId = dataIds[datasetTypeNode.dimensions]
                        intraFocalDataId = self.butler.registry.expandDataId(
                            extraFocalDataId, detector=otherDetector
                        )
                        inputRefs.setdefault(taskLabel, {})[readEdge.connection_name] = [
                            DatasetRef(
                                datasetTypeNode.dataset_type,
                                intraFocalDataId,
                                run=self.runCollection,
                                id_generation_mode=DATAID_TYPE_RUN,
                            )
                        ]
                        timeouts[readEdge.parent_dataset_type_name] = 60.0  # this can come from the other pod

        elif subset := pipelineGraph.task_subsets.get("visit-pair-merge-task"):  # means FAM pipeline
            otherVisit = getExpIdOrVisitId(payload.dataId) - 1
            if expRecord.observation_type.lower() != "cwfs":
                raise ValueError("visit-pair-merge-task should only be defined for AOS step1a FAM pipelines")
            if payload.dataId["detector"] in EXTRA_IDS or payload.dataId["detector"] in INTRA_IDS:
                # guard against madness
                raise ValueError("FAM does not run on corner chips")

            for taskLabel in subset:
                taskNode = pipelineGraph.tasks[taskLabel]
                for readEdge in taskNode.iter_all_inputs():
                    datasetTypeNode = pipelineGraph.dataset_types[readEdge.parent_dataset_type_name]
                    if not datasetTypeNode.dimensions.names & {"visit", "exposure", "group"}:
                        continue
                    idGenerationModes[readEdge.parent_dataset_type_name] = DATAID_TYPE_RUN
                    if "extra" in expRecord.observation_reason.lower():
                        intraFocalExposureDataId = self.butler.registry.expandDataId(
                            payload.dataId, exposure=otherVisit
                        )
                        intraFocalDataId = getEquivalentDataId(
                            self.butler,
                            intraFocalExposureDataId,
                            datasetTypeNode.dimensions,
                        )

                        inputRefs.setdefault(taskLabel, {})[readEdge.connection_name] = [
                            DatasetRef(
                                datasetTypeNode.dataset_type,
                                intraFocalDataId,
                                run=self.runCollection,
                                id_generation_mode=DATAID_TYPE_RUN,
                            )
                        ]
                        timeouts[readEdge.parent_dataset_type_name] = 300.0  # much longer timeout for FAM

        # TODO: need to think about whether we need to know about FAM
        # mode and increase timeout there (can use None for infinite)
        butlerToReturn = BlockingLimitedButler(
            self.cachingButler,
            timeouts=timeouts,
        )
        collections = self.getCollections()
        builder = TrivialQuantumGraphBuilder(
            pipeline_graph=pipelineGraph,
            butler=self.butler,
            data_ids=dataIds,
            input_refs=inputRefs,
            dataset_id_modes=idGenerationModes,
            clobber=True,  # TBD by Jim as to whether this should be removed
            input_collections=collections,
            output_run=self.runCollection,
        )
        return builder, "", {}, butlerToReturn

    def makeLatissAosQgBuilder(
        self, payload: Payload, pipelineGraph: PipelineGraph, expRecord: DimensionRecord
    ) -> tuple[QuantumGraphBuilder, str, dict[str, Any], LimitedButler]:
        """Get the quantum graph builder for LATISS AOS processing.

        The WEP monolith consumes both raws of a CWFS pair in one quantum,
        which the trivial per-dataId builder can't express, so this builds an
        all-dimensions graph constrained to the pair.

        Parameters
        ----------
        payload : `lsst.rubintv.production.payloads.Payload`
            The payload to process. Carries the extra-focal image's dataId.
        pipelineGraph : `lsst.pipe.base.PipelineGraph`
            The pipeline graph.
        expRecord : `lsst.daf.butler.DimensionRecord`
            The exposure record for the payload's dataId.

        Returns
        -------
        builder : `lsst.pipe.base.quantum_graph_builder.QuantumGraphBuilder`
            The quantum graph builder to use.
        where : `str`
            The where clause used for building the quantum graph.
        bind : `dict` [`str`, `Any`]
            The bind parameters used for building the quantum graph.
        butlerToUse : `lsst.daf.butler.LimitedButler`
            The butler to use for executing the quantum graph.

        Raises
        ------
        ValueError
            Raised if the payload is not the extra-focal image of a CWFS pair.
        """
        assert self.step == "step1a"
        if expRecord.observation_type.lower() != "cwfs":
            raise ValueError(f"LATISS AOS payloads must be CWFS images, got {expRecord.observation_type}")
        if "extra" not in (expRecord.observation_reason or "").lower():
            raise ValueError("LATISS AOS payloads are dispatched on the extra-focal image of the pair")

        extraExpId = getExpIdOrVisitId(payload.dataId)
        intraExpId = extraExpId - 1  # pairs land as consecutive exposures, intra-focal first
        detector = int(payload.dataId["detector"])
        where = (
            f"instrument='{self.instrument}' AND exposure IN ({intraExpId}, {extraExpId})"
            f" AND detector={detector}"
        )
        collections = self.getCollections()
        builder = AllDimensionsQuantumGraphBuilder(
            pipelineGraph,
            self.butler,
            where=where,
            clobber=True,
            input_collections=collections,
            output_run=self.runCollection,
        )
        return builder, where, {}, self.cachingButler

    def makeAosBlitzQgBuilder(
        self, payload: Payload, pipelineGraph: PipelineGraph, expRecord: DimensionRecord
    ) -> tuple[QuantumGraphBuilder, str, dict[str, Any], LimitedButler]:
        """Get the quantum graph builder for the AOS blitz pipelines.

        The blitz quantum is visit-level and consumes the raws of all the
        corner chips, which the trivial per-dataId builder can't express, so
        this builds an all-dimensions graph constrained to the exposure's
        corner chips. The visit is constrained too, to the one keyed on the
        exposure ID as everywhere else in rapid analysis: an exposure in a
        multi-exposure sequence also belongs to the sequence's visit, named
        after its first exposure, which would otherwise get a second quantum
        writing this exposure's results under that visit. The payload is
        dispatched as soon as the exposure lands, so the corner raws are
        waited for first. Blitz processes whichever corner chips are present,
        so a timeout just means fewer of them.

        Parameters
        ----------
        payload : `lsst.rubintv.production.payloads.Payload`
            The payload to process. Carries an exposure-level dataId.
        pipelineGraph : `lsst.pipe.base.PipelineGraph`
            The pipeline graph.
        expRecord : `lsst.daf.butler.DimensionRecord`
            The exposure record for the payload's dataId.

        Returns
        -------
        builder : `lsst.pipe.base.quantum_graph_builder.QuantumGraphBuilder`
            The quantum graph builder to use.
        where : `str`
            The where clause used for building the quantum graph.
        bind : `dict` [`str`, `Any`]
            The bind parameters used for building the quantum graph.
        butlerToUse : `lsst.daf.butler.LimitedButler`
            The butler to use for executing the quantum graph.

        Raises
        ------
        ValueError
            Raised if the payload is for a CWFS (full array mode) image.
        """
        assert self.step == "step1a"
        if expRecord.observation_type.lower() == "cwfs":
            raise ValueError("The blitz pipelines are for the corner chips and should not be sent FAM images")

        expId = getExpIdOrVisitId(payload.dataId)
        cornerIds = sorted(EXTRA_IDS + INTRA_IDS)
        rawWhere = (
            f"instrument='{self.instrument}' AND exposure={expId}"
            f" AND detector IN ({', '.join(str(d) for d in cornerIds)})"
        )
        self.waitForRaws(rawWhere, len(cornerIds))
        where = f"{rawWhere} AND visit={expId}"

        collections = self.getCollections()
        builder = AllDimensionsQuantumGraphBuilder(
            pipelineGraph,
            self.butler,
            where=where,
            clobber=True,
            input_collections=collections,
            output_run=self.runCollection,
        )
        return builder, where, {}, self.cachingButler

    def waitForRaws(self, where: str, nExpected: int) -> int:
        """Wait for the raws matching a query to land in the repo.

        Parameters
        ----------
        where : `str`
            The query constraint selecting the raws to wait for.
        nExpected : `int`
            The number of raws to wait for.

        Returns
        -------
        nFound : `int`
            The number of raws found, which is less than ``nExpected`` if the
            wait timed out.
        """
        timeout = self.getRawWaitTimeout()
        start = time.time()
        while True:
            nFound = len(self.butler.query_datasets("raw", where=where, explain=False))
            if nFound >= nExpected or time.time() - start > timeout:
                break
            time.sleep(0.25)

        if nFound < nExpected:
            self.log.warning(f"Waited {timeout}s for {nExpected} raws but only found {nFound} for {where}")
        return nFound

    def getCollections(self) -> list[str]:
        """Get the collections to use for this payload.

        Returns the current output collection (the tip of the output chain)
        followed by the defaults.

        Returns
        -------
        collections : `list` [`str`]
            The collections to use for this payload.
        """
        tip = getCurrentOutputRun(self.butler, self.locationConfig, self.instrument)
        newDefaults = list(
            d
            for d in self.butler.collections.defaults
            if d != self.locationConfig.getOutputChain(self.instrument)
        )
        collections = newDefaults if not tip else [tip, *newDefaults]
        return collections

    def getQuantumGraphBuilder(
        self, payload: Payload, pipelineGraph: PipelineGraph
    ) -> tuple[QuantumGraphBuilder, str, dict[str, Any], LimitedButler]:
        """
        Get the quantum graph builder to use for this payload.

        Parameters
        ----------
        payload : `lsst.rubintv.production.payloads.Payload`
            The payload to process.
        pipelineGraph : `lsst.pipe.base.PipelineGraph`
            The pipeline graph.

        Returns
        -------
        builder : `lsst.pipe.base.quantum_graph_builder.QuantumGraphBuilder`
            The quantum graph builder to use.
        where : `str`
            The where clause used for building the quantum graph.
        bind : `dict` [`str`, `Any`]
            The bind parameters used for building the quantum graph.
        butlerToUse : `lsst.daf.butler.LimitedButler`
            The butler to use for executing the quantum graph.
        """
        expId = getExpIdOrVisitId(payload.dataId)
        expRecord = getExpRecordFromId(expId, self.instrument, self.butler)
        # isFamImage = expRecord.observation_type.lower() == "cwfs"
        dataId = payload.dataId

        builder: QuantumGraphBuilder
        if self.step == "step1b":
            self.log.info(f"Making AllDimensionQGBuilder for {self.step} for expId {expId} for {payload.who}")

            where = ""
            bind = {}

            idString = "dataId0_"
            where += " AND ".join(f"{k}={idString}{k}" for k in dataId.required)
            bind.update({f"{idString}{k}": v for k, v in dataId.required.items()})

            collections = self.getCollections()
            builder = AllDimensionsQuantumGraphBuilder(
                pipelineGraph,
                self.butler,
                where=where,
                bind=bind,
                clobber=True,
                input_collections=collections,
                output_run=self.runCollection,
            )
            return builder, where, bind, self.cachingButler

        else:  # all step1as
            if payload.who == "AOS" and self.instrument == "LATISS":
                # the WEP monolith spans the whole CWFS pair
                return self.makeLatissAosQgBuilder(payload, pipelineGraph, expRecord)
            if payload.who == "AOS" and "detector" not in dataId.dimensions:
                # blitz processes all the corner chips in one quantum
                return self.makeAosBlitzQgBuilder(payload, pipelineGraph, expRecord)

            dataIds: dict[DimensionGroup, DataCoordinate] = {dataId.dimensions: dataId}
            self.log.info(f"Making TrivialQG builder for {self.step} for expId {expId} for {payload.who}")

            # this is not for the extra quanta, this is making sure the visit
            # record stuff makes it into the QGG
            allDimensions = pipelineGraph.get_all_dimensions()

            if "visit" in allDimensions:
                visitDataCoord = getEquivalentDataId(self.butler, payload.dataId, ["visit", "detector"])
                dataIds[visitDataCoord.dimensions] = visitDataCoord
            if "group" in allDimensions:
                groupDataCoord = getEquivalentDataId(self.butler, payload.dataId, ["group", "detector"])
                dataIds[groupDataCoord.dimensions] = groupDataCoord

            if payload.who == "AOS":
                return self.finishAosQgBuilder(payload, pipelineGraph, expRecord, dataIds)

            else:
                collections = self.getCollections()
                builder = TrivialQuantumGraphBuilder(
                    pipeline_graph=pipelineGraph,
                    butler=self.butler,
                    data_ids=dataIds,
                    clobber=True,  # TBD by Jim as to whether this should be removed
                    input_collections=collections,
                    output_run=self.runCollection,
                )
                return builder, "", {}, self.cachingButler

    def _dispatchToPlotter(self, dataCoord: DataCoordinate, podFlavor: PodFlavor) -> None:
        """Send a dataCoord to a single worker of the given plotter flavor.

        Wraps the dataCoord in a minimal `Payload` and enqueues it on the
        chosen pod's queue. If no plotter pods of this flavor exist (free or
        busy), the dispatch is dropped with an error log so that the rest of
        post-processing continues.

        Parameters
        ----------
        dataCoord : `lsst.daf.butler.DataCoordinate`
            The dataCoord to send to the plotter (typically a visit-level id).
        podFlavor : `lsst.rubintv.production.podDefinition.PodFlavor`
            The plotter flavor to dispatch to.
        """
        worker = self.redisHelper.getSingleWorker(self.instrument, podFlavor)
        if worker is None:
            self.log.error(f"No workers available for {podFlavor=}, dropping plotter dispatch")
            return
        payload = Payload(dataId=dataCoord, pipelineGraphBytes=b"", run="", who="SFM")
        self.redisHelper.enqueuePayload(payload, worker)

    def callback(self, payload: Payload) -> None:
        """Method called on each payload from the queue.

        Executes the pipeline on the payload's dataId, outputting to the run
        specified in the payload.

        Parameters
        ----------
        payload : `lsst.rubintv.production.payloads.Payload`
            The payload to process.
        """
        dataId = payload.dataId
        expId = getExpIdOrVisitId(payload.dataId)  # for keying all the redis stuff by
        pipelineGraphBytes = payload.pipelineGraphBytes
        self.runCollection = payload.run  # TODO: remove this from being on the class at all
        who = payload.who  # who are we running this for?

        try:
            # NOTE: if someone sends a pipelineGraphBytes that's so different
            # from the pipelines built by buildPipelines that it consumes
            # different data products, things won't be cached, but assuming
            # that's not the case this should be OK. Otherwise, remake the
            # CachingLimitedButler with the new pipelineGraph here.
            pipelineGraph = pipelineGraphFromBytes(pipelineGraphBytes)

            self.log.info(f"Running pipeline for {dataId}")

            # _waitForDataProduct waits for the item to land in the repo and
            # caches it on the butler, so we don't use the return, other than
            # to test that it arrived, so a) we can log and b) send the fail
            # to RubinTV. If it doesn't arrive the qg will be empty
            t0 = time.time()

            self.log.info(f"Waiting for {self.dataProduct} for {dataId}")
            dataProduct = self._waitForDataProduct(
                dataId, gettingButler=self.cachingButler, timeout=self.getRawWaitTimeout()
            )

            # self.dataProduct is the data product we are waiting for, so
            # if that's none the rest doesn't apply here, i.e. that's
            # success
            if self.dataProduct is not None and dataProduct is None:
                # _waitForDataProduct logs a warning so no need to warn
                record = None
                if "exposure" in dataId.dimensions:
                    record = dataId.records["exposure"]
                elif "visit" in dataId.dimensions:
                    # XXX is this ever true? Do we need this? How do visit
                    # records ever get in here? Maybe for step1b?
                    record = dataId.records["visit"]

                if record is None:  # not an else block because mypy
                    self.log.error(f"{dataId} has no visit/expRecord so can't log missing data product")
                    return
                failRecord = {
                    # it would look nicer to have this dict the other way
                    # around but we're merging dicts, so that would
                    # overwrite if there were _e.g. multiple raws missing
                    f"{dataId}-timeout": f"{self.dataProduct}",  # dict-items these merge cleanly now
                    "DISPLAY_VALUE": "💩",  # just keep overwriting this, doesn't matter
                }
                columnName = "Retrieval fails"
                shardPath = getShardPath(self.locationConfig, record)
                writeMetadataShard(shardPath, record.day_obs, {record.seq_num: {columnName: failRecord}})
            self.log.info(
                f"Spent {(time.time() - t0):.2f} seconds waiting for the {self.dataProduct}"
                " (should be ~1s per id)"
            )

            builder, where, bind, butlerToUse = self.getQuantumGraphBuilder(payload, pipelineGraph)

            with logDuration(self.log, f"Building quantum graph for {dataId} for {who}"):
                qg: PredictedQuantumGraph = builder.finish(
                    metadata={
                        "data_query": where,
                        "bind": bind,
                        "time": f"{datetime.datetime.now()}",
                    }
                ).assemble()

            if not qg:  # fine to still iterate this though, easier this way
                # TODO: remove this warning if intra-focal and step1b and
                # paired so that we don't warn when it's expected
                self.log.warning(f"No work found for {dataId} in quantum graph")

            nCpus = int(os.getenv("LIMITS_CPU", 1))
            self.log.info(f"Using {nCpus} CPUs for {self.instrument} {self.step} {who}")

            # Instrument-level tasks rewrite the same datasets for every
            # exposure, so let the executor find and prune the previous
            # outputs. Elsewhere outputs are unique per exposure, so skip the
            # existence check, which makes clobber_outputs mostly inoperative.
            assumeNoExistingOutputs = not needsOutputClobbering(pipelineGraph)
            executor = SingleQuantumExecutor(
                butler=butlerToUse,
                task_factory=TaskFactory(),
                clobber_outputs=True,
                assume_no_existing_outputs=assumeNoExistingOutputs,
                raise_on_partial_outputs=False,
                resources=ExecutionResources(num_cores=nCpus),
            )

            sasquatchFields = getSasquatchFields(dataId)
            quanta = qg.build_execution_quanta()
            for taskLabel, quantaForTask in qg.quanta_by_task.items():
                postQuantum = None  # reset inside the loop so it can't be stale inside except block
                for quantumId in quantaForTask.values():
                    preQuantum = quanta[quantumId]
                    # just to make sure taskName is defined, so if this shows
                    # up anywhere something is very wrong
                    dataCoord = (
                        preQuantum.dataId
                    )  # pull this out before the try so you can use in except block
                    assert dataCoord is not None, "dataCoord is None, this shouldn't be possible in RA"
                    taskNode = qg.pipeline_graph.tasks[taskLabel]
                    if shouldSkipQuantum(self.camera, taskNode, dataCoord):
                        self.log.info(
                            f"Skipping {taskLabel} for {dataCoord}:"
                            " cp_verify tasks only run on science detectors"
                        )
                        continue
                    self.log.debug(f"Executing {taskLabel} for {dataCoord}")
                    self.log.info(f"Starting to process {taskLabel}")

                    try:
                        with addSasquatchFields(self.sasquatchDatastores, sasquatchFields):
                            postQuantum, _ = executor.execute(taskNode, preQuantum)
                        self.postProcessQuantum(postQuantum)
                        self.redisHelper.reportTaskFinished(self.instrument, taskLabel, dataCoord)

                    except Exception as e:
                        # Track when the tasks finish, regardless of whether
                        # they succeeded.
                        self.log.exception(f"Task {taskLabel} failed: {e}")
                        self.redisHelper.reportTaskFinished(
                            self.instrument, taskLabel, dataCoord, failed=True
                        )
                        if postQuantum is not None:
                            self.postProcessQuantum(postQuantum)
                        raise e  # still raise the error once we've logged the quantum as finishing

            self.log.debug(f"Finished iterating over nodes in QG for {expId} for {who}")

            # finished looping over nodes
            if self.step == "step1a":
                self.reportStep1aFinished(payload)
            if self.step == "step1b":
                self.log.debug(f"Announcing completion of step1b for {expId} for {who}")
                self.redisHelper.reportVisitLevelFinished(self.instrument, "step1b", who=who)
                self.redisHelper.markStep1bFinished(self.instrument, expId, who=who)
                if who == "SFM":
                    # required the visitSummary so needs to be post-step1b
                    (visitRecord,) = self.butler.registry.queryDimensionRecords("visit", visit=expId)
                    visitDataCoord = DataCoordinate.standardize(
                        instrument=self.instrument, visit=visitRecord.id, universe=self.butler.dimensions
                    )
                    self._dispatchToPlotter(visitDataCoord, PodFlavor.PSF_PLOTTER)
                    self.log.info(f"Sending {visitRecord.id} for fwhm plotting")
                    self._dispatchToPlotter(visitDataCoord, PodFlavor.FWHM_PLOTTER)
                    self._dispatchToPlotter(visitDataCoord, PodFlavor.ZERNIKE_PREDICTED_FWHM_PLOTTER)
            if self.step == "nightlyRollup":
                self.redisHelper.reportNightLevelFinished(self.instrument, who=who)

        except Exception as e:
            if self.step == "step1a":
                self.reportStep1aFinished(payload, failed=True)
            if self.step == "step1b":
                self.redisHelper.reportVisitLevelFinished(self.instrument, "step1b", who=who, failed=True)
            if self.step == "nightlyRollup":
                self.redisHelper.reportNightLevelFinished(self.instrument, who=who, failed=True)
            raiseIf(self.doRaise, e, self.log)

    def reportStep1aFinished(self, payload: Payload, failed: bool = False) -> None:
        """Report that the step1a processing of a payload has finished.

        Per-detector payloads are reported against their detector in the
        exposure's tracking hash, for the head node's gather. Visit-level
        payloads, i.e. those for the blitz pipelines, have no detector and
        nothing to gather, so they are counted as a visit-level step1a.

        Parameters
        ----------
        payload : `lsst.rubintv.production.payloads.Payload`
            The payload which finished processing.
        failed : `bool`, optional
            Whether the processing failed.
        """
        expId = getExpIdOrVisitId(payload.dataId)
        if "detector" in payload.dataId.dimensions:
            detector = int(payload.dataId["detector"])
            self.log.debug(f"Announcing completion of step1a for {expId} det {detector} for {payload.who}")
            self.redisHelper.reportDetectorFinished(
                self.instrument, expId, who=payload.who, detector=detector, failed=failed
            )
        else:
            self.log.debug(f"Announcing completion of visit-level step1a for {expId} for {payload.who}")
            self.redisHelper.reportVisitLevelFinished(
                self.instrument, "step1a", who=payload.who, failed=failed
            )

    def postProcessQuantum(self, quantum: Quantum) -> None:
        """Write shards here, make sure to keep these bits quick!

        compoundId is a maybe-compound id, either a single exposure or a
        compound of multiple exposures, depending on the pipeline, joined with
        a "+".

        Also, anything you self.cachingButler.get() make sure to add to
        cache_on_put.

        # TODO: After OR3, move all this out to postprocessQuanta.py, and do
        the dispatch and function definitions in there to keep the runner
        clean.
        """
        taskName = quantum.taskName
        assert taskName is not None, "taskName is None, this shouldn't be possible in RA"  # mainly for mypy

        # need to catch the old and new isr tasks alike, and also not worry
        # about intermittent namespace stuttering
        if "isr" in taskName.lower():
            self.postProcessIsr(quantum)
        elif "calibratetask" in taskName.lower() or "calibrateimagetask" in taskName.lower():
            # TODO: think about if we could make dicts of some of the
            # per-CCD quantities like PSF size and 50 sigma source counts
            # etc. Would probably mean changes to mergeShardsAndUpload in
            # order to merge dict-like items into their corresponding
            # dicts.
            self.postProcessCalibrate(quantum)
        elif "postprocess.ConsolidateVisitSummaryTask".lower() in taskName.lower():
            # ConsolidateVisitSummaryTask regardless of quickLook or NV
            # pipeline, because this is the quantum that holds the
            # visitSummary
            self.postProcessVisitSummary(quantum)
        elif "AggregateZernikeTablesTask".lower() in taskName.lower():
            self.postProcessAggregateZernikeTables(quantum)
        elif "DonutBlitzCornerTask".lower() in taskName.lower():
            self.postProcessDonutBlitzCorner(quantum)
        elif "CalcZernikes".lower() in taskName.lower():
            # matches CalcZernikesTask and its variants (e.g.
            # CalcZernikesNeuralTask, CalcZernikesUnpairedTask), all of which
            # produce a format-identical `zernikes` table
            self.postProcessCalcZernikes(quantum)
        else:
            return

    def postProcessIsr(self, quantum: Quantum) -> None:
        output_dataset_name = "post_isr_image"
        dRef = None
        try:
            dRef = quantum.outputs[output_dataset_name][0]
            exp = self.cachingButler.get(dRef)
        except Exception as e:
            self.log.warning(
                f"Failed to post-process *failed* quantum {quantum}. This is not unexpected"
                " but still merits a warning due to the failing quantum."
            )
            if dRef is not None:
                # it shouldn't ever be None here, but technically could be, so
                # check here for mypy, and reraise if it was None. Report the
                # binned-ISR slot as completed even on failure so the mosaic
                # dispatch isn't held up by a single failed detector.
                expId = int(dRef.dataId["exposure"])
                detector = int(dRef.dataId["detector"])
                self.redisHelper.reportBinnedIsrProduced(self.instrument, expId, detector)
            else:
                raise AssertionError(
                    f"Failed to post-process *failed* isr quantum {quantum} and dRef was None. This shouldn't"
                    " be possible."
                ) from e
            return

        expRecord = dRef.dataId.records["exposure"]
        assert expRecord is not None, "expRecord is None, this shouldn't be possible"

        writeBinnedImage(
            exp=exp,
            instrument=self.instrument,
            dayObs=expRecord.day_obs,
            seqNum=expRecord.seq_num,
            binSize=self.locationConfig.binning,
            dataProduct="post_isr_image",
            locationConfig=self.locationConfig,
        )
        self.log.info(f"Wrote binned {output_dataset_name} for {dRef.dataId}")
        self.redisHelper.reportBinnedIsrProduced(
            self.instrument, int(expRecord.id), int(dRef.dataId["detector"])
        )
        if self.locationConfig.location in ["summit", "bts", "tts"]:  # don't fill ConsDB at USDF
            try:
                detectorNum = exp.getDetector().getId()
                postIsrMedian = float(np.nanmedian(exp.image.array))  # np.float isn't JSON serializable
                ccdvisitId = computeCcdExposureId(self.instrument, expRecord.id, detectorNum)
                # Route through the populator so this write goes on the same
                # background thread as every other consDB write and never
                # blocks ISR post-processing; failures log from that thread.
                self.consDBPopulator._insertIfAllowed(
                    instrument=self.instrument,
                    table=f"cdb_{self.instrument.lower()}.ccdexposure_quicklook",
                    obsId=ccdvisitId,
                    values={"postisr_pixel_median": postIsrMedian},
                    allowUpdate=False,
                )
                self.log.info(f"Queued post_isr_image pixel median for ConsDB for {dRef.dataId}")
                md = {expRecord.seq_num: {"PostISR pixel median": postIsrMedian}}
                shardPath = getShardPath(self.locationConfig, expRecord)
                writeMetadataShard(shardPath, expRecord.day_obs, md)
            except Exception:
                self.log.exception("Failed to populate ccdexposure_quicklook row in ConsDB")

    def postProcessCalibrate(self, quantum: Quantum) -> None:
        output_dataset_name = "preliminary_visit_image"

        try:
            dRef = quantum.outputs[output_dataset_name][0]
            exp = self.cachingButler.get(dRef)
        except Exception:
            self.log.warning(
                f"Failed to post-process *failed* quantum {quantum}. This is not unexpected"
                " but still merits a warning due to the failing quantum."
            )
            return

        visitRecord = dRef.dataId.records["visit"]
        assert visitRecord is not None, "visitRecord is None, this shouldn't be possible"

        writeBinnedImage(
            exp=exp,
            instrument=self.instrument,
            dayObs=visitRecord.day_obs,
            seqNum=visitRecord.seq_num,
            binSize=self.locationConfig.binning,
            dataProduct="preliminary_visit_image",
            locationConfig=self.locationConfig,
        )
        # use a custom "task label" here because step1b on the summit is
        # triggered off the end of calibrate, and so needs to have that key in
        # redis remaining in order to run, and the dequeue action of the
        # creation of the focal plane mosaic removes that (as it should). If
        # anything, the binned post_isr_images should probably use this
        # mechanism too, and anything else which forks off the main processing
        # trunk.
        self.redisHelper.reportTaskFinished(self.instrument, "binnedVisitImageCreation", dRef.dataId)
        self.log.info(f"Wrote binned {output_dataset_name} for {dRef.dataId}")

        summaryStats = exp.getInfo().getSummaryStats()
        if summaryStats:
            detNum = exp.detector.getId()
            self.redisHelper.reportVisitSummaryStats(
                visitRecord.instrument, visitRecord.id, detector=detNum, stats=summaryStats
            )

        try:
            # TODO: DM-45438 either have NV write to a different table or have
            # it know where this is running and stop attempting this write at
            # USDF.
            summaryStats = exp.getInfo().getSummaryStats()
            detectorNum = exp.getDetector().getId()
            # consDBPopulator validates the location and only inserts if it's
            # summit-like (summit, bts, tts)
            self.consDBPopulator.populateCcdVisitRow(visitRecord, detectorNum, summaryStats)
            self.log.info(f"Populated consDB ccd-visit row for {dRef.dataId} for {detectorNum}")
        except Exception:
            if self.locationConfig.location == "summit":
                self.log.exception("Failed to populate ccd-visit row in ConsDB")
            else:
                self.log.info(f"Failed to populate ccd-visit row in ConsDB at {self.locationConfig.location}")

        stats: None | ExposureSummaryStats = exp.getInfo().getSummaryStats()
        if stats:
            detId: int = exp.detector.getId()
            self.redisHelper.reportVisitSummaryStats(self.instrument, visitRecord.id, detId, stats)

    def postProcessVisitSummary(self, quantum: Quantum) -> None:
        output_dataset_name = "preliminary_visit_summary"

        try:
            dRef = quantum.outputs[output_dataset_name][0]
            vs = self.cachingButler.get(dRef)
        except Exception:
            self.log.warning(
                f"Failed to post-process *failed* quantum {quantum}. This is not unexpected"
                " but still merits a warning due to the failing quantum."
            )
            return
        (expRecord,) = self.butler.registry.queryDimensionRecords("exposure", dataId=dRef.dataId)

        # 0.2"/pix is virtually exact - the detector median on an image gave
        # 0.2000821, so round that off for the fallback value.
        nominalPlateScale = 0.2
        SIGMA2FWHM = np.sqrt(8 * np.log(2))

        scales: list[float] = []
        camera = getCameraFromInstrumentName(self.instrument)
        for row in vs:
            detector = camera[row["id"]]
            scales.append(
                row.wcs.getPixelScale(detector.getBBox().getCenter()).asArcseconds()
                if row.wcs is not None
                else nominalPlateScale
            )
        pixToArcseconds = np.nanmedian(scales)
        # check if pixToArcseconds is within 10% of nominalPlateScale
        if not (0.9 * nominalPlateScale < pixToArcseconds < 1.1 * nominalPlateScale):
            self.log.warning(f"Unusual pixel scale {pixToArcseconds=} not within 10% of nominal")

        e1 = (vs["psfIxx"] - vs["psfIyy"]) / (vs["psfIxx"] + vs["psfIyy"])
        e2 = 2 * vs["psfIxy"] / (vs["psfIxx"] + vs["psfIyy"])

        zeropoint = np.nanmean(vs["zeroPoint"])
        expTime = np.nanmean(vs["expTime"])
        realZeropoint = zeropoint - 2.5 * np.log10(expTime)
        outputDict = {
            "PSF FWHM": np.nanmean(vs["psfSigma"]) * SIGMA2FWHM * pixToArcseconds,
            "PSF e1": np.nanmean(e1),
            "PSF e2": np.nanmean(e2),
            "Sky mean": np.nanmean(vs["skyBg"]),
            "Sky RMS": np.nanmean(vs["skyNoise"]),
            "Variance plane mean": np.nanmean(vs["meanVar"]),
            "PSF star count": np.nanmean(vs["nPsfStar"]),
            "Astrometric bias": np.nanmean(vs["astromOffsetMean"]),
            "Astrometric scatter": np.nanmean(vs["astromOffsetStd"]),
            "Zeropoint": zeropoint,
            "Real zeropoint": realZeropoint,
        }

        # flag all these as measured items to color the cell
        labels = {"_" + k: "measured" for k in outputDict.keys()}
        outputDict.update(labels)
        dayObs = expRecord.day_obs
        seqNum = expRecord.seq_num
        rowData = {seqNum: outputDict}

        camera = getCameraFromInstrumentName(self.instrument)
        detectors: list[int] = [det.getId() for det in camera]
        fwhmValues = []
        for detectorId in detectors:
            row = vs[vs["id"] == detectorId]
            if len(row) > 0:
                psfSigma = row["psfSigma"][0]
                fwhm = psfSigma * SIGMA2FWHM * pixToArcseconds  # Convert to microns (0.2"/pixel)
                fwhmValues.append(float(fwhm))

        fwhmValuesArray = np.array(fwhmValues)[~np.isnan(fwhmValues)]
        fwhmValues05, fwhmValues95 = np.percentile(fwhmValuesArray, [5, 95])
        psfGradient = np.sqrt(fwhmValues95**2 - fwhmValues05**2)
        outputDict["PSF gradient"] = psfGradient
        if psfGradient >= PSF_GRADIENT_BAD:  # note this flag must be set after the measured labels
            outputDict["_PSF gradient"] = "bad"
        elif psfGradient >= PSF_GRADIENT_WARNING:
            outputDict["_PSF gradient"] = "warning"

        shardPath = getShardPath(self.locationConfig, expRecord)
        writeMetadataShard(shardPath, dayObs, rowData)
        try:
            # TODO: DM-45438 either have NV write to a different table or have
            # it know where this is running and stop attempting this write at
            # USDF.
            # always write, as consDBPopulator validates location
            self.consDBPopulator.populateVisitRow(vs, expRecord, allowUpdate=True)
            self.log.info(f"Populated consDB visit row for {expRecord.id}")
        except Exception:
            self.log.exception("Failed to populate visit row in ConsDB")

    def postProcessCalcZernikes(self, quantum: Quantum) -> None:
        """Post-process the Zernike table to send results to ConsDB."""
        try:
            dRef = quantum.outputs["zernikes"][0]
            zkTable = self.cachingButler.get(dRef)
        except Exception:
            self.log.warning(
                f"Failed to post-process *failed* quantum {quantum}. This is not unexpected"
                " but still merits a warning due to the failing quantum."
            )
            return

        # Get the physical rotation from the EFD. Ideally this would be pulled
        # from the ConsDB, but that's calculated elsewhere in RA, and although
        # that process is much quicker, using it here is introducing an
        # unnecessary race condition, so it's better to recalculate it here.
        visitRecord = dRef.dataId.records["visit"]
        assert visitRecord is not None, "visitRecord is None, this shouldn't be possible"
        if zkTable.meta is None:  # do the timing before the EFD query
            zkTable.meta = {}
        zkTable.meta["shutter_to_zernike_time"] = float((Time.now() - visitRecord.timespan.end).sec)

        data = getEfdData(self.efdClient, "lsst.sal.MTRotator.rotation", expRecord=visitRecord)
        physicalRotation = np.nanmean(data["actualPosition"])

        detector = dRef.dataId.records["detector"]  # not a detector object, but a detector dimension
        assert detector is not None, "detector is None, this shouldn't be possible"
        detectorId: int = detector.id  # hence .id rather than .getId()

        consDbValues = computeRotatedZernikesForConsDB(zkTable, physicalRotation)

        # consDB validates the location and only inserts if it's summit-like
        self.consDBPopulator.populateCcdVisitRowZernikes(visitRecord, detectorId, consDbValues)

    def postProcessDonutBlitzCorner(self, quantum: Quantum) -> None:
        """Announce the number of blitz Zernike tables written to MTAOS.

        Unlike `postProcessCalcZernikes`, nothing is sent to ConsDB: the
        blitz tables carry only the deviation Zernikes, not the total OPD
        that ConsDB holds for the other pipelines.

        Nothing is announced when the pipeline is configured not to write
        ``zernikes`` at all, as a count for the visit then belongs to
        whichever AOS pipeline did write them.
        """
        assert quantum.dataId is not None, "dataId is None, this shouldn't be possible in RA"
        visitId = int(quantum.dataId["visit"])
        zernikeRefs = list(quantum.outputs.get("zernikes", ()))
        if not zernikeRefs:
            self.log.info(f"Blitz is configured to write no zernikes, so none announced for {visitId}")
            return
        written = [ref for ref, exists in self.cachingButler.stored_many(zernikeRefs).items() if exists]
        self.log.info(f"Blitz wrote {len(written)} of {len(zernikeRefs)} possible zernikes for {visitId}")
        self.redisHelper.sendZernikeCountToMTAOS(self.instrument, visitId, len(written))

    def postProcessAggregateZernikeTables(self, quantum: Quantum) -> None:
        try:
            dRef = quantum.outputs["aggregateZernikesAvg"][0]
            zernikes = self.cachingButler.get(dRef)
        except Exception:
            self.log.warning(
                f"Failed to post-process *failed* quantum {quantum}. This is not unexpected"
                " but still merits a warning due to the failing quantum."
            )
            return
        (expRecord,) = self.butler.registry.queryDimensionRecords("exposure", dataId=dRef.dataId)

        if zernikes.meta is None:
            zernikes.meta = {}
        zernikes.meta["shutter_to_zernike_time"] = float((Time.now() - expRecord.timespan.end).sec)

        residual, donutBlurFwhm = computeAosResidualFwhm(zernikes, self.ofcData)

        outputDict = {"Residual AOS FWHM": f"{residual:.2f}"}
        if not np.isnan(donutBlurFwhm):
            outputDict["Donut Blur FWHM"] = f"{donutBlurFwhm:.2f}"

        labels = {"_" + k: "measured" for k in outputDict.keys()}
        outputDict.update(labels)
        dayObs = expRecord.day_obs
        seqNum = expRecord.seq_num
        rowData = {seqNum: outputDict}

        shardPath = getShardPath(self.locationConfig, expRecord)
        writeMetadataShard(shardPath, dayObs, rowData)

        consDbValues: dict[str, int | float] = {}
        try:
            self.log.info(f"Sending donut blur {donutBlurFwhm:.2f} for {expRecord.id} to consDB")
            # visit_id is required for updates
            consDbValues = {"aos_fwhm": residual, "visit_id": expRecord.id}
            if not np.isnan(donutBlurFwhm):
                consDbValues["donut_blur_fwhm"] = donutBlurFwhm
            self.consDBPopulator.populateArbitrary(
                expRecord.instrument,
                "visit1_quicklook",
                consDbValues,
                expRecord.day_obs,
                expRecord.seq_num,
                True,  # inserting into an existing row requires allowUpdate
            )
        except Exception as e:
            self.log.error(
                f"Failed to write donut blur and/or AOS residual for {expRecord.id} with {consDbValues} {e}"
            )
            raiseIf(self.doRaise, e, self.log)
            return
