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

"""Sync AOS data products from the summit Butler to the USDF ``main`` repo.

AOS (active-optics) data products are produced at the summit and written
into the ``LSSTCam/runs/quickLook`` output chain. This module copies them
into the ``/repo/main`` repo at USDF one ``dayObs`` at a time, as Butler zip
files: one per dataset type per day, each carrying its datasets' dimension
records.

Two roles share the machinery here:

- `SummitSyncExporter` runs at the summit. It zips each day's datasets and
  uploads the zips, then a completion marker listing them, to an S3 scratch
  prefix in the summit embargo bucket, via the `MultiUploader`'s remote
  uploader.
- `SummitSyncImporter` runs at USDF. It reads completed days from that S3
  prefix, ingests each listed zip into the ``main`` repo, and keeps the
  destination CHAINED collection pointed at the imported runs.

The link between the summit and USDF is intermittent, so the design is
idempotent and gap-filling: each side keeps a small local JSON `SyncLedger`
of finished days and every pass retries any day not yet finished. A zip
already in the bucket is not sent again, and ingesting a zip whose datasets
are already in the repo is a no-op. The current ``dayObs`` is never
exported, since it may still be accumulating data.
"""

from __future__ import annotations

import json
import logging
import os
import re
import shutil
import time
import zipfile
from collections import defaultdict
from collections.abc import Collection, Mapping
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

from lsst.daf.butler import Butler, CollectionType, DatasetRef, MissingDatasetTypeError
from lsst.daf.butler.datastores.file_datastore.retrieve_artifacts import ZipIndex
from lsst.summit.utils.dateTime import getCurrentDayObsInt

from .predicates import raiseIf
from .timing import logDuration
from .uploaders import Bucket, EndPoint, MultiUploader, S3Uploader

if TYPE_CHECKING:
    from lsst.rubintv.production.locationConfig import LocationConfig


__all__ = [
    "DATASETS_TO_SYNC",
    "SyncLedger",
    "SummitSyncExporter",
    "SummitSyncImporter",
    "findDaysNeedingWork",
    "findExpiredBundleKeys",
    "getBundleDir",
    "getDestinationChainName",
    "getS3KeyPrefix",
    "orderChainRuns",
    "parseDayObsFromKey",
    "prefixZipIndex",
    "queryDayRefs",
    "writePrefixedZip",
]

_LOG = logging.getLogger(__name__)

DATASETS_TO_SYNC = (
    "zernikes",
    "aggregateAOSVisitTableRaw",
    "aggregateAOSVisitTableAvg",
    "donutStampsIntra",
    "donutStampsExtra",
    "donutTable",
    "donutQualityTable",
    "donutBlitzCornerResults",
    "donutBlitzCornerDetectorImages",
    "donutBlitzCornerSelectionOverlays",
)

INSTRUMENT = "LSSTCam"
COMPLETE_MARKER = "_COMPLETE"
LEDGER_FILENAME_EXPORT = "export_ledger.json"
LEDGER_FILENAME_IMPORT = "import_ledger.json"
SYNC_INTERVAL = 6 * 60 * 60  # seconds to sleep between full sync passes
S3_BUNDLE_PREFIX = "summit_sync"
# The exporter prunes S3 bundles this long after upload (the importer's
# read-only client cannot). A day pruned before it was imported needs a
# manual re-export, so keep this longer than the importer could plausibly
# fall behind.
S3_RETENTION_DAYS = 30

# Ledger statuses.
SENT = "sent"  # bundle uploaded to the S3 scratch prefix
IMPORTED = "imported"  # bundle ingested into the USDF main repo


def getBundleDir(stagingPath: str, instrument: str, dayObs: int) -> str:
    """Return the per-day local working directory inside a staging path.

    Parameters
    ----------
    stagingPath : `str`
        The root staging directory.
    instrument : `str`
        The instrument name, e.g. ``"LSSTCam"``.
    dayObs : `int`
        The ``dayObs`` (``YYYYMMDD``) the bundle is for.

    Returns
    -------
    path : `str`
        The directory ``<stagingPath>/<instrument>/<dayObs>``.
    """
    return os.path.join(stagingPath, instrument, str(dayObs))


def getS3KeyPrefix(instrument: str, dayObs: int) -> str:
    """Return the S3 key prefix a day's bundle is stored under.

    Parameters
    ----------
    instrument : `str`
        The instrument name, e.g. ``"LSSTCam"``.
    dayObs : `int`
        The ``dayObs`` (``YYYYMMDD``) the bundle is for.

    Returns
    -------
    prefix : `str`
        The key prefix, e.g. ``"summit_sync/LSSTCam/20240101"`` (no trailing
        slash).
    """
    return f"{S3_BUNDLE_PREFIX}/{instrument}/{dayObs}"


def parseDayObsFromKey(key: str, prefix: str) -> int | None:
    """Return the dayObs whose bundle an S3 object key belongs to.

    Parameters
    ----------
    key : `str`
        The object key, e.g. ``"summit_sync/LSSTCam/20240101/zernikes.zip"``.
    prefix : `str`
        The per-instrument prefix the key sits under, with a trailing slash,
        e.g. ``"summit_sync/LSSTCam/"``.

    Returns
    -------
    dayObs : `int` or `None`
        The dayObs, or `None` if the key is not in a dayObs directory under
        ``prefix``.
    """
    if not key.startswith(prefix):
        return None
    dayStr = key[len(prefix) :].split("/", 1)[0]
    return int(dayStr) if dayStr.isdigit() else None


def findExpiredBundleKeys(objects: Mapping[str, datetime], prefix: str, cutoff: datetime) -> list[str]:
    """Return the keys of every bundle last written before a cutoff.

    Each day's bundle is judged by its newest object and pruned whole, so a
    bundle whose zips were uploaded over several passes is never split.

    Parameters
    ----------
    objects : `~collections.abc.Mapping` [`str`, `datetime.datetime`]
        Object keys under ``prefix``, mapped to their last-modified times.
    prefix : `str`
        The per-instrument prefix, with a trailing slash.
    cutoff : `datetime.datetime`
        Bundles whose newest object is older than this have expired.

    Returns
    -------
    keys : `list` [`str`]
        The key of every object in an expired bundle, sorted.
    """
    keysByDay: dict[int, list[str]] = defaultdict(list)
    newestByDay: dict[int, datetime] = {}
    for key, modified in objects.items():
        dayObs = parseDayObsFromKey(key, prefix)
        if dayObs is None:
            continue
        keysByDay[dayObs].append(key)
        newestByDay[dayObs] = max(modified, newestByDay.get(dayObs, modified))
    return sorted(key for dayObs, keys in keysByDay.items() if newestByDay[dayObs] < cutoff for key in keys)


def getDestinationChainName(instrument: str, isolationPrefix: str = "") -> str:
    """Return the CHAINED collection name the importer maintains at USDF.

    This mirrors the summit's quickLook output chain so the imported data is
    queryable the same way it is at the summit. When an isolation prefix is
    in effect it is prepended, matching the prefixed RUN names the import
    created.

    Parameters
    ----------
    instrument : `str`
        The instrument name, e.g. ``"LSSTCam"``.
    isolationPrefix : `str`, optional
        The isolation prefix, or empty to preserve the verbatim namespace.

    Returns
    -------
    chain : `str`
        The CHAINED collection name, e.g. ``"LSSTCam/runs/quickLook"``.
    """
    chain = f"{instrument}/runs/quickLook"
    return f"{isolationPrefix.rstrip('/')}/{chain}" if isolationPrefix else chain


def orderChainRuns(runs: Collection[str], chain: str) -> list[str]:
    """Order a chain's RUN children newest first, as the summit orders them.

    Runs named ``<chain>/<N>`` come first, highest ``N`` first; any others
    follow in name order.

    Parameters
    ----------
    runs : `~collections.abc.Collection` [`str`]
        The RUN collections to chain.
    chain : `str`
        The CHAINED collection the runs sit under.

    Returns
    -------
    ordered : `list` [`str`]
        The runs in search order.
    """
    pattern = re.compile(rf"{re.escape(chain)}/(\d+)")
    runNumbers = {run: int(match.group(1)) for run in runs if (match := pattern.fullmatch(run))}
    numbered = sorted(runNumbers, key=runNumbers.__getitem__, reverse=True)
    return numbered + sorted(set(runs) - runNumbers.keys())


def findDaysNeedingWork(
    availableDays: set[int],
    doneDays: set[int],
    before: int | None = None,
) -> list[int]:
    """Return the sorted list of dayObs that still need processing.

    Parameters
    ----------
    availableDays : `set` [`int`]
        All dayObs that have data available to process.
    doneDays : `set` [`int`]
        The dayObs already recorded as done in the ledger.
    before : `int`, optional
        If given, only dayObs strictly less than this are returned. The
        exporter passes the current dayObs here so the in-progress day,
        which may still be accumulating data, is never sent.

    Returns
    -------
    days : `list` [`int`]
        The dayObs needing work, oldest first.
    """
    pending = set(availableDays) - set(doneDays)
    if before is not None:
        pending = {day for day in pending if day < before}
    return sorted(pending)


def prefixZipIndex(index: ZipIndex, prefix: str) -> ZipIndex:
    """Return a copy of a Butler zip index with every RUN name prefixed.

    Used to isolate imported datasets under a dedicated namespace at the
    destination. Only the RUN collection of each dataset changes; dataset
    IDs, data IDs, dimension records and the artifact map are untouched.

    Parameters
    ----------
    index : `ZipIndex`
        The index read from a zip made by
        `lsst.daf.butler.Butler.retrieve_artifacts_zip`.
    prefix : `str`
        The namespace prefix, e.g. ``"summit_sync"``. A trailing slash is
        ignored.

    Returns
    -------
    prefixed : `ZipIndex`
        The index with every RUN name prefixed.
    """
    prefix = prefix.rstrip("/")
    compactRefs = {
        datasetId: ref.model_copy(update={"run": f"{prefix}/{ref.run}"})
        for datasetId, ref in index.refs.compact_refs.items()
    }
    refs = index.refs.model_copy(update={"compact_refs": compactRefs})
    return index.model_copy(update={"refs": refs})


def writePrefixedZip(zipPath: str, outPath: str, prefix: str) -> None:
    """Write a copy of a Butler zip with every RUN name in its index prefixed.

    The members are copied unchanged; only the index is rewritten, so the
    copy ingests into the prefixed runs and the index stored with it in the
    destination datastore agrees with the registry.

    Parameters
    ----------
    zipPath : `str`
        The zip made by `lsst.daf.butler.Butler.retrieve_artifacts_zip`.
    outPath : `str`
        The path to write the prefixed copy to.
    prefix : `str`
        The namespace prefix, as for `prefixZipIndex`.
    """
    with zipfile.ZipFile(zipPath) as source, zipfile.ZipFile(outPath, "w") as dest:
        index = prefixZipIndex(ZipIndex.from_open_zip(source), prefix)
        for info in source.infolist():
            member = zipfile.ZipInfo(info.filename, date_time=info.date_time)
            member.compress_type = info.compress_type
            if info.filename == ZipIndex.index_name:
                dest.writestr(member, index.model_dump_json())
                continue
            member.file_size = info.file_size
            with source.open(info) as fIn, dest.open(member, "w") as fOut:
                shutil.copyfileobj(fIn, fOut)


def queryDayRefs(
    butler: Butler, datasetType: str, collection: str, instrument: str, dayObs: int
) -> list[DatasetRef]:
    """Return one day's datasets of one type, with their dimension records.

    The records travel inside the zip, so the importer can create any that
    the destination lacks. Querying with records silently drops any dataset
    whose records are incomplete, so the result is checked against a plain
    query, and a shortfall raises rather than quietly leaving those datasets
    out of the sync.

    Parameters
    ----------
    butler : `lsst.daf.butler.Butler`
        The Butler to query.
    datasetType : `str`
        The dataset type to find.
    collection : `str`
        The collection to search.
    instrument : `str`
        The instrument name, e.g. ``"LSSTCam"``.
    dayObs : `int`
        The dayObs to find datasets for.

    Returns
    -------
    refs : `list` [`lsst.daf.butler.DatasetRef`]
        The datasets, with dimension records attached. Empty if there are
        none, or if the dataset type is not registered.

    Raises
    ------
    RuntimeError
        Raised if any of the day's datasets lack dimension records.
    """
    where = f"instrument='{instrument}' AND day_obs={dayObs}"
    try:
        refs = butler.query_datasets(
            datasetType,
            collections=collection,
            where=where,
            find_first=False,
            with_dimension_records=True,
            limit=None,
            explain=False,
        )
        nAll = len(
            butler.query_datasets(
                datasetType, collections=collection, where=where, find_first=False, limit=None, explain=False
            )
        )
    except MissingDatasetTypeError:
        return []
    if len(refs) != nAll:
        raise RuntimeError(
            f"{nAll - len(refs)} of {nAll} {datasetType} datasets for {dayObs=} lack dimension records"
        )
    return refs


class SyncLedger:
    """A small JSON-backed record of per-dayObs sync status.

    The ledger is the local state that lets a sync pass be idempotent and
    gap-filling: it records which days are finished so a restarted or re-run
    service does not redo them, and does retry days that never completed.
    Writes are atomic (tmp file + ``os.replace``).

    Parameters
    ----------
    path : `str`
        Absolute path to the JSON ledger file. The file need not exist yet;
        it is created on the first `mark`.
    """

    def __init__(self, path: str) -> None:
        self.path = path

    def load(self) -> dict[int, str]:
        """Return the ledger contents as a ``{dayObs: status}`` mapping.

        Returns
        -------
        data : `dict` [`int`, `str`]
            The mapping, empty if the file does not exist or is empty.
        """
        if not os.path.isfile(self.path) or os.path.getsize(self.path) == 0:
            return {}
        with open(self.path) as f:
            loaded = json.load(f)
        if not isinstance(loaded, dict):
            return {}
        return {int(k): str(v) for k, v in loaded.items()}

    def mark(self, dayObs: int, status: str) -> None:
        """Record ``status`` for ``dayObs``, persisting atomically.

        Parameters
        ----------
        dayObs : `int`
            The dayObs to record.
        status : `str`
            The status string, `SENT` or `IMPORTED`.
        """
        data = self.load()
        data[dayObs] = status
        tmpFile = f"{self.path}.tmp"
        with open(tmpFile, "w") as f:
            json.dump({str(k): v for k, v in sorted(data.items())}, f, indent=2)
        os.replace(tmpFile, self.path)

    def getDaysWith(self, status: str) -> set[int]:
        """Return the set of dayObs currently recorded with ``status``.

        Parameters
        ----------
        status : `str`
            The status to select.

        Returns
        -------
        days : `set` [`int`]
            The dayObs recorded with ``status``.
        """
        return {day for day, value in self.load().items() if value == status}


class SummitSyncExporter:
    """Zip AOS data products a day at a time and deliver them to USDF.

    Runs at the summit. Each pass discovers which dayObs have AOS data,
    exports each not-yet-sent day to the S3 scratch prefix, and records
    progress in a local `SyncLedger`.

    Parameters
    ----------
    locationConfig : `lsst.rubintv.production.locationConfig.LocationConfig`
        The location configuration for the summit.
    instrument : `str`, optional
        The instrument to sync. Defaults to ``"LSSTCam"``.
    doRaise : `bool`, optional
        If `True`, re-raise per-day exceptions rather than logging and
        continuing to the next day.
    """

    def __init__(
        self,
        locationConfig: LocationConfig,
        instrument: str = INSTRUMENT,
        doRaise: bool = False,
    ) -> None:
        self.log = _LOG.getChild("SummitSyncExporter")
        self.instrument = instrument
        self.doRaise = doRaise

        self.stagingPath = locationConfig.summitSyncStagingPath
        self.collection = locationConfig.getOutputChain(instrument)
        self.ledger = SyncLedger(os.path.join(self.stagingPath, LEDGER_FILENAME_EXPORT))

        # The MultiUploader's top-level upload() fires the remote write in a
        # background thread and also writes to the summit bucket, so drive
        # its remote (USDF embargo) uploader directly instead.
        self.remoteUploader = MultiUploader().remoteUploader
        if self.remoteUploader is None:
            raise RuntimeError("Summit sync export needs the remote (USDF) S3 uploader, which is unavailable")

        self.butler = Butler.from_config(
            locationConfig.lsstCamButlerPath,
            instrument=instrument,
            collections=[self.collection],
            writeable=False,
        )

    def discoverDays(self) -> set[int]:
        """Return the set of dayObs that have any AOS data to sync.

        Returns
        -------
        days : `set` [`int`]
            Every dayObs for which at least one `DATASETS_TO_SYNC` dataset
            exists in the source collection.
        """
        self.log.info(f"Discovering days with AOS data in {self.collection} ...")
        days: set[int] = set()
        for datasetType in DATASETS_TO_SYNC:
            try:
                with logDuration(self.log, f"Querying {datasetType!r}"):
                    refs = self.butler.query_datasets(
                        datasetType,
                        collections=self.collection,
                        find_first=False,
                        limit=None,
                        explain=False,
                    )
            except MissingDatasetTypeError:
                self.log.info(f"Dataset type {datasetType!r} not registered; skipping in discovery")
                continue
            typeDays = {int(ref.dataId["day_obs"]) for ref in refs}
            self.log.info(f"  {datasetType}: {len(refs)} datasets across {len(typeDays)} day(s)")
            days.update(typeDays)
        self.log.info(f"Discovery complete: AOS data on {len(days)} day(s)")
        return days

    def exportDay(self, dayObs: int) -> int:
        """Zip and upload a day's AOS datasets, then its completion marker.

        Each dataset type with data that day goes in its own zip. A zip
        already in the bucket from an earlier attempt is neither rebuilt nor
        re-sent. Once every zip is confirmed present, the `COMPLETE_MARKER`,
        listing them, is uploaded and the day is marked sent, so the importer
        never sees a partial day.

        The underlying upload is best-effort (it logs and swallows failures),
        so the zips are verified present before the marker is uploaded, and
        the marker after; anything missing raises, leaving the day unsent for
        the next pass to retry.

        Parameters
        ----------
        dayObs : `int`
            The dayObs to export.

        Returns
        -------
        nZips : `int`
            The number of zips in the day's bundle. Zero means the day had no
            AOS data and nothing was uploaded.
        """
        self.log.info(f"Exporting {dayObs=} ...")
        keyPrefix = getS3KeyPrefix(self.instrument, dayObs)
        alreadyUploaded = self.remoteUploader.listObjects(f"{keyPrefix}/").keys()
        localDir = getBundleDir(self.stagingPath, self.instrument, dayObs)
        shutil.rmtree(localDir, ignore_errors=True)
        os.makedirs(localDir)
        try:
            zipNames: list[str] = []
            for datasetType in DATASETS_TO_SYNC:
                refs = queryDayRefs(self.butler, datasetType, self.collection, self.instrument, dayObs)
                if not refs:
                    continue
                zipName = f"{datasetType}.zip"
                zipNames.append(zipName)
                key = f"{keyPrefix}/{zipName}"
                if key in alreadyUploaded:
                    self.log.info(f"  {datasetType}: already uploaded")
                    continue
                self.log.info(f"  {datasetType}: zipping and uploading {len(refs)} datasets")
                with logDuration(self.log, f"Zip and upload of {datasetType} for {dayObs=}"):
                    zipPath = self.butler.retrieve_artifacts_zip(refs, localDir).ospath
                    self.remoteUploader.upload(key, zipPath)
                os.remove(zipPath)

            if not zipNames:
                self.log.info(f"No AOS datasets found for {dayObs=}; nothing to export")
                return 0

            self._verifyUploaded(keyPrefix, zipNames)
            markerPath = os.path.join(localDir, COMPLETE_MARKER)
            with open(markerPath, "w") as f:
                f.write("\n".join(zipNames) + "\n")
            self.remoteUploader.upload(f"{keyPrefix}/{COMPLETE_MARKER}", markerPath)
            self._verifyUploaded(keyPrefix, [COMPLETE_MARKER])
        finally:
            shutil.rmtree(localDir, ignore_errors=True)

        self.ledger.mark(dayObs, SENT)
        self.log.info(f"Uploaded and verified {len(zipNames)} zip(s) for {dayObs=}")
        return len(zipNames)

    def _verifyUploaded(self, keyPrefix: str, names: list[str]) -> None:
        """Check every expected object is present in the bucket.

        Parameters
        ----------
        keyPrefix : `str`
            The S3 key prefix the bundle was uploaded under.
        names : `list` [`str`]
            The object names expected under ``keyPrefix``.

        Raises
        ------
        RuntimeError
            Raised if any expected object is missing from the bucket.
        """
        present = self.remoteUploader.listObjects(f"{keyPrefix}/")
        missing = sorted(name for name in names if f"{keyPrefix}/{name}" not in present)
        if missing:
            raise RuntimeError(f"Upload incomplete for {keyPrefix!r}: missing {missing}")

    def cleanupOldBundles(self) -> None:
        """Delete S3 bundles uploaded over `S3_RETENTION_DAYS` days ago.

        Age is measured from upload, not from the bundle's dayObs, so that
        backfilling an old day does not make it immediately eligible for
        deletion, before the importer has had a chance to fetch it.
        """
        prefix = f"{S3_BUNDLE_PREFIX}/{self.instrument}/"
        cutoff = datetime.now(UTC) - timedelta(days=S3_RETENTION_DAYS)
        expired = findExpiredBundleKeys(self.remoteUploader.listObjects(prefix), prefix, cutoff)
        if expired:
            self.log.info(f"Deleting {len(expired)} S3 object(s) uploaded before {cutoff:%Y-%m-%d}")
            self.remoteUploader.deleteFiles(expired)

    def runOnce(self) -> None:
        """Run a single export pass over all days needing work."""
        self.log.info("Starting AOS export pass")
        available = self.discoverDays()
        todo = findDaysNeedingWork(available, self.ledger.getDaysWith(SENT), before=getCurrentDayObsInt())
        self.log.info(f"{len(todo)} day(s) to sync: {todo if len(todo) <= 20 else f'{todo[:20]}...'}")
        nSent = 0
        for i, dayObs in enumerate(todo, start=1):
            self.log.info(f"=== Syncing {dayObs=} ({i}/{len(todo)}) ===")
            try:
                if self.exportDay(dayObs):
                    nSent += 1
            except Exception as e:
                raiseIf(self.doRaise, e, self.log, f"Failed to sync {dayObs=}: {e}")
        try:
            self.cleanupOldBundles()
        except Exception as e:
            raiseIf(self.doRaise, e, self.log, f"S3 bundle cleanup failed: {e}")
        self.log.info(f"Export pass complete; sent {nSent} of {len(todo)} day(s)")

    def run(self) -> None:
        """Run export passes forever, sleeping `SYNC_INTERVAL` between them."""
        while True:
            self.runOnce()
            self.log.info(f"Sleeping {SYNC_INTERVAL / 3600:.1f}h until the next export pass")
            time.sleep(SYNC_INTERVAL)


class SummitSyncImporter:
    """Ingest AOS zips delivered from the summit into the USDF main repo.

    Runs at USDF. Each pass lists the S3 scratch prefix for days marked
    complete, ingests each not-yet-imported day's zips into the ``main``
    repo, keeps the destination CHAINED collection pointed at the imported
    runs, and records progress in a local `SyncLedger`. The bucket is read
    with the summit embargo bucket's profile, which the USDF pods must have
    installed in their credentials file.

    Parameters
    ----------
    locationConfig : `lsst.rubintv.production.locationConfig.LocationConfig`
        The location configuration for USDF.
    mainRepo : `str`
        The destination Butler repo to ingest into, e.g. ``/repo/main``.
    instrument : `str`, optional
        The instrument to sync. Defaults to ``"LSSTCam"``.
    isolationPrefix : `str`, optional
        Collection-name prefix applied on ingest to isolate the imported
        datasets from anything already in the destination repo. Empty (the
        default) keeps the summit's RUN names verbatim. Changing it does not
        re-import days already imported under the old names.
    doRaise : `bool`, optional
        If `True`, re-raise per-day exceptions rather than logging and
        continuing to the next day.
    """

    def __init__(
        self,
        locationConfig: LocationConfig,
        mainRepo: str,
        instrument: str = INSTRUMENT,
        isolationPrefix: str = "",
        doRaise: bool = False,
    ) -> None:
        self.log = _LOG.getChild("SummitSyncImporter")
        self.instrument = instrument
        self.doRaise = doRaise

        self.stagingPath = locationConfig.summitSyncStagingPath
        self.isolationPrefix = isolationPrefix
        self.destinationChain = getDestinationChainName(instrument, isolationPrefix)
        self.ledger = SyncLedger(os.path.join(self.stagingPath, LEDGER_FILENAME_IMPORT))

        self.bucket = S3Uploader.from_information(endPoint=EndPoint.USDF_EMBARGO, bucket=Bucket.SUMMIT)
        self.butler = Butler.from_config(mainRepo, writeable=True)

    def discoverDays(self) -> set[int]:
        """Return the set of dayObs with a complete bundle in the S3 prefix.

        Returns
        -------
        days : `set` [`int`]
            Every dayObs whose S3 prefix contains a `COMPLETE_MARKER`.
        """
        prefix = f"{S3_BUNDLE_PREFIX}/{self.instrument}/"
        self.log.info(f"Scanning s3 prefix {prefix!r} for completed bundles ...")
        days = {
            dayObs
            for key in self.bucket.listObjects(prefix)
            if key.endswith(f"/{COMPLETE_MARKER}") and (dayObs := parseDayObsFromKey(key, prefix)) is not None
        }
        self.log.info(f"Found {len(days)} completed bundle(s) in s3")
        return days

    def importDay(self, dayObs: int) -> None:
        """Download and ingest each zip in a day's bundle.

        Each zip is ingested with its dimension records, creating any the
        destination lacks. Ingest skips datasets already in the repo, so
        retrying a day that was partly or wholly ingested before (e.g. the
        pod died before the ledger was written) is safe. The S3 copy is left
        in place for the exporter to prune.

        Parameters
        ----------
        dayObs : `int`
            The dayObs whose bundle should be imported.
        """
        self.log.info(f"Importing {dayObs=} ...")
        keyPrefix = getS3KeyPrefix(self.instrument, dayObs)
        localDir = getBundleDir(self.stagingPath, self.instrument, dayObs)
        shutil.rmtree(localDir, ignore_errors=True)
        os.makedirs(localDir)
        try:
            markerPath = os.path.join(localDir, COMPLETE_MARKER)
            self.bucket.downloadFile(f"{keyPrefix}/{COMPLETE_MARKER}", markerPath)
            with open(markerPath) as f:
                zipNames = [line for line in f.read().splitlines() if line]
            for zipName in zipNames:
                zipPath = os.path.join(localDir, zipName)
                with logDuration(self.log, f"Download of {zipName} for {dayObs=}"):
                    self.bucket.downloadFile(f"{keyPrefix}/{zipName}", zipPath)
                if self.isolationPrefix:
                    prefixedPath = os.path.join(localDir, f"prefixed_{zipName}")
                    writePrefixedZip(zipPath, prefixedPath, self.isolationPrefix)
                    os.remove(zipPath)
                    zipPath = prefixedPath
                with logDuration(self.log, f"Ingest of {zipName} for {dayObs=}"):
                    self.butler.ingest_zip(
                        zipPath, transfer="copy", transfer_dimensions=True, skip_existing=True
                    )
                os.remove(zipPath)
        finally:
            shutil.rmtree(localDir, ignore_errors=True)
        self.ledger.mark(dayObs, IMPORTED)
        self.log.info(f"Imported {len(zipNames)} zip(s) for {dayObs=}")

    def updateChain(self) -> None:
        """Point the destination CHAINED collection at the imported runs.

        Registers the chain if it does not exist, then redefines it to span
        every RUN under it, newest first. Idempotent, and run every pass, so
        a missed update is repaired by the next pass.
        """
        self.butler.collections.register(self.destinationChain, CollectionType.CHAINED)
        runs = self.butler.collections.query(f"{self.destinationChain}/*", CollectionType.RUN)
        self.butler.collections.redefine_chain(
            self.destinationChain, orderChainRuns(runs, self.destinationChain)
        )
        self.log.info(f"Chain {self.destinationChain} now spans {len(runs)} run(s)")

    def runOnce(self) -> None:
        """Run one import pass over all complete, not-yet-imported days."""
        self.log.info("Starting AOS import pass")
        todo = findDaysNeedingWork(self.discoverDays(), self.ledger.getDaysWith(IMPORTED))
        self.log.info(f"{len(todo)} day(s) to import: {todo if len(todo) <= 20 else f'{todo[:20]}...'}")
        nImported = 0
        for i, dayObs in enumerate(todo, start=1):
            self.log.info(f"=== Importing {dayObs=} ({i}/{len(todo)}) ===")
            try:
                self.importDay(dayObs)
                nImported += 1
            except Exception as e:
                raiseIf(self.doRaise, e, self.log, f"Failed to import {dayObs=}: {e}")
        try:
            self.updateChain()
        except Exception as e:
            raiseIf(self.doRaise, e, self.log, f"Updating {self.destinationChain} failed: {e}")
        self.log.info(f"Import pass complete; imported {nImported} of {len(todo)} day(s)")

    def run(self) -> None:
        """Run import passes forever, sleeping `SYNC_INTERVAL` between them."""
        while True:
            self.runOnce()
            self.log.info(f"Sleeping {SYNC_INTERVAL / 3600:.1f}h until the next import pass")
            time.sleep(SYNC_INTERVAL)
