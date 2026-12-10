# Architecture & Data Flow

## System Overview

Rapid analysis is a distributed real-time data processing system. Raw
telescope exposures arrive in a Butler repository; the system detects them,
fans work out to parallel workers via Redis queues, runs LSST Science Pipeline
tasks, and publishes results (plots, focal plane mosaics, metadata JSON) to S3
for the (separate) RubinTV web frontend.

```
Telescope
  |
  v
Butler Repository  <--- ButlerWatcher polls every 0.2 s
  |
  v
Redis queue: INCOMING-{instrument}-raw
  |
  v
HeadProcessController (head node, 5 Hz loop)
  |--- fans out Payloads to per-detector worker queues
  |--- tracks expected detectors per exposure
  |--- dispatches gather (step1b) when all detectors finish step1a
  |--- dispatches mosaics and one-off processors (expRecord, postISR,
  |    visitImage, guiders)
  |
  v
Worker pods (SingleCorePipelineRunner) via RedisWatcher
  |--- execute pipeline quantum graphs, writing to the Butler
  |--- write metadata shards + binned images
  |--- populate ConsDB
  |--- report task completion back to Redis
  |
  +------------------------------------------+
  |                                          |
  v                                          v
TimedMetadataServers (1.5 s cadence)       Mosaic, plotter, one-off and guider pods
  |--- merge JSON shards                     |--- read the Butler + binned images
  |--- upload to S3                          |--- upload plots to S3
  |                                          |
  +------------------------------------------+
  |
  v
S3 Buckets ---> RubinTV Web Frontend
```

## Pod Types and Flavors

Each Kubernetes pod runs one Python script from `scripts/{instrument}/`, or
from `scripts/summit/` for the services only the summit runs. A pod that takes
its work from a Redis queue is identified by a `PodDetails` object containing
instrument, flavor, type, optional depth, and optional detector number. The
pods which don't are described in [Supporting Services](#supporting-services).

LSSTCam and LATISS are the supported instruments. The LSSTComCam and
LSSTComCamSim scripts are dead: the head node raises for any other instrument.

### Pod Types (`PodType` enum)

| Type | Has Depth | Has Detector | Example |
|------|-----------|-------------|---------|
| `PER_DETECTOR` | Yes | Yes | SFM_WORKER, AOS_WORKER |
| `PER_INSTRUMENT` | Yes | No | STEP1B_WORKER, MOSAIC_WORKER, AOS_BLITZ_WORKER |
| `PER_INSTRUMENT_SINGLETON` | No | No | HEAD_NODE, PERFORMANCE_MONITOR |

### Pod Flavors (`PodFlavor` enum)

**Head node:** `HEAD_NODE`

**Per-detector workers (step1a):**
- `SFM_WORKER` - Single Frame Measurement (each is tied to one detector, with
  several per detector)
- `AOS_WORKER` - Active Optics (LSSTCam: corner wavefront sensors only;
  LATISS: identity-less replicas all sharing the detector-0 depth-0 queue,
  running the WEP monolith on CWFS pairs - each payload is atomically
  popped by exactly one replica, so they scale by plain replica count)

**Per-instrument workers (step1a):**
- `AOS_BLITZ_WORKER` - LSSTCam AOS blitz pipelines: all 8 corner wavefront
  sensors in a single visit-level quantum, on a multi-core pod.
  Identity-less replicas all sharing the depth-0 queue - each payload is
  atomically popped by exactly one replica, so they scale by plain replica
  count
- `BACKLOG_WORKER` - LSSTCam step1a overflow, for any detector: the
  [cluster manager](#cluster-manager) moves payloads onto them from
  backed-up `SFM_WORKER` queues

**Per-instrument workers (step1b / aggregation):**
- `STEP1B_WORKER` - SFM gather per visit, and calibration gather per exposure
- `STEP1B_AOS_WORKER` - visit-level AOS gather
- `NIGHTLYROLLUP_WORKER` - nightly aggregation; nothing dispatches to it at
  present

**Plots and per-image metadata**, see
[Downstream Processing](#downstream-processing):
- `MOSAIC_WORKER` - focal plane mosaics
- `ONE_OFF_EXPRECORD_WORKER` - per-exposure metadata, mount and timeline plots
- `ONE_OFF_POSTISR_WORKER` - metadata, a quick PSF and the witness image, from
  one detector's post-ISR image
- `ONE_OFF_VISITIMAGE_WORKER` - visit statistics, pointing offsets and the
  witness image, from one detector's visit image
- `GUIDER_WORKER` - guider camera analysis
- `PSF_PLOTTER` - PSF shape plots
- `FWHM_PLOTTER` - per-visit FWHM focal-plane plot
- `ZERNIKE_PREDICTED_FWHM_PLOTTER` - predicted FWHM from Zernikes
- `RADIAL_PLOTTER` - radial diagnostic plotter
- `PERFORMANCE_MONITOR` - per-exposure timing plots and metrics, see
  [Performance Monitoring](#performance-monitoring)
- `FOCUS_SWEEP_ANALYZER` - focus-sweep parabola plots; nothing triggers
  these at present and there is no launcher script
- `NIGHT_REPORT_WORKER` - AuxTel night report; not deployed, and nothing
  triggers it

### Queue Naming

Redis queue names follow the pattern:

```
{PodFlavor}-{instrument}[-{depth}[-{detector}]]
```

Examples:
- `SFM_WORKER-LSSTCam-001-094`   (depth 001, detector 94)
- `STEP1B_WORKER-LSSTCam-001`    (depth 001, no detector)
- `PERFORMANCE_MONITOR-LSSTCam`  (no depth, no detector)

The head node has a name of this form, `HEAD_NODE-LSSTCam`, but no queue: it
takes new exposures from `INCOMING-LSSTCam-raw`.

### Worker Identity and Depth

SFM, LSSTCam AOS, step1b, backlog and nightly rollup workers each have their
own identity. They are StatefulSets, so `WORKER_NAME` ends in a worker number
(`getPodWorkerNumber()`), which sets the rest:

| Script | Detector | Depth |
|--------|----------|-------|
| `LSSTCam/runSfmRunner.py` | `n % 205` | `n // 205` |
| `LSSTCam/runAosWorker.py` | the 8 corner sensors in turn | `n // 8` |
| `LATISS/runSfmRunner.py` | 0 | `n` |
| step1b, backlog and nightly rollup workers | none | `n` |

For the first two, the depth is which full set of workers a pod belongs to.
With two sets, two workers share each detector's work, and dispatch prefers
a free one, then the one with the lowest depth. SFM workers for detectors 189
and up are never sent work by the head node.

All the other flavors that work from a queue are Deployments with no identity.
Their depth is fixed at 0 (the performance monitor has none), so every replica
shares one queue, and they scale by replica count. They share that queue's
busy flag too, so an idle replica clears the flag of one that is working.

## Pipeline Stages

Processing happens in two main phases:

### Step1a (per-detector, parallel)

Each detector is processed independently on its own worker pod. The exceptions
are all AOS pipelines: LSSTCam's blitz and LATISS's WEP monolith read several
raws in one quantum, and the paired pipelines wait for data from each other's
pods (see AOS below).

**ISR (Instrument Signature Removal):**
- Bias/dark/flat correction
- Produces `post_isr_image`
- Always runs first in any pipeline

**Calibration verification (bias/dark/flat exposures only):**
- cp_verify's ISR configuration (`verifyBiasIsr` etc., writing
  `post_isr_image`) plus the per-detector verification task
  (`verifyBiasDet` etc.), which measures per-amp statistics of the
  residual calibration frame
- Built from `pipelines/<instrument>/verify<Type>.yaml` in this package,
  which wraps drp_pipe's `quickLook<Type>.yaml`; the label split between
  step1a and step1b is `CALIBRATION_PIPELINE_LABELS` in
  `processingControl.py`
- Science detectors only: the worker skips cp_verify's per-detector quanta
  on guiders and wavefront sensors (LSSTCam detectors 189 and up, see
  `pipelineRunning.shouldSkipQuantum()` and `predicates.isScienceDetector()`),
  whose statistics are not comparable with the imaging array. ISR still
  runs on them so the post-ISR mosaics are complete. The eight wavefront
  sensors are in any case sent the plain ISR pipeline by `doAosFanout()`;
  the skip covers the guiders, should they ever be enabled, which nothing
  does at present

**SFM (Single Frame Measurement):**
- Source detection, astrometry, photometry
- Produces `preliminary_visit_image` at end of step1a
- Runs on all science imaging detectors (up to 189 for LSSTCam)
- LATISS's SFM pipeline is atmospec's `processStar.yaml` instead: its step1a
  is ISR only, and its step1b extracts the spectrum

**AOS (Active Optics System):**
- Donut detection and Zernike wavefront estimation
- LSSTCam: on most images, runs on the 8 corner wavefront sensors (191, 192,
  195, 196, 199, 200, 203 and 204) on the `AOS_WORKER`s. On FAM (full array
  mode, `cwfs`) images, runs on the enabled imaging detectors on the
  `SFM_WORKER`s, and the corner sensors are skipped
- Paired pipelines merge intra- and extra-focal donuts, so the extra-focal
  worker needs its partner's outputs: the next detector's, or for FAM the
  previous exposure's. `finishAosQgBuilder()` references them explicitly, as they
  may not exist yet, and a `BlockingLimitedButler` waits for them (up to 60 s,
  or 300 s for FAM)
- LSSTCam blitz: the `AOS_BLITZ_*` pipelines process all 8 corner sensors
  in one visit-level quantum on an `AOS_BLITZ_WORKER`, see
  [AOS blitz pipelines](#aos-blitz-pipelines) below
- LATISS: a single hard-coded pipeline (`AOS_LATISS`, the ts_wep
  `LatissMonolithTask`) processes a whole CWFS intra/extra pair - both
  raws - in one quantum on the dedicated LATISS AOS worker, so the
  potentially-slow wavefront processing never contends with the SFM
  workers' queues. Dispatch is self-triggered by the extra-focal image
  of the pair landing (see `doLatissAosFanout()`); there is no step1b
  and no RubinTV pipeline selection

### AOS blitz pipelines

`AOS_BLITZ_BIN_1` and `AOS_BLITZ_BIN_2` (unbinned and 2x binned Danish fits,
the donut_viz blitz pipeline with `wavefrontFit.binning` overridden) run
ts_wep's `DonutBlitzCornerTask`: ISR, donut selection, cutouts and Zernike
fitting for all the corner sensors in one visit-level quantum, forking across
the pod's cores (`LIMITS_CPU`) and writing no intermediates. They are selected
like any other AOS pipeline, through RubinTV's AOS pipeline control, and are
only used for non-calibration, non-FAM images; see
[Detector Fanout](#detector-fanout) for how they are dispatched. The code
recognises blitz and shadow pipelines by the names of their pipeline files
(`PipelineComponents.isBlitz` and `isShadow`).

**Outputs.** Blitz writes a per-donut `donutBlitzCornerResults` catalog, the
`aggregateAOSVisitTable*` tables and its own diagnostic plots, which it also
uploads. With `doZernikesOutput` on it also writes the per-corner `zernikes`
tables MTAOS reads, keyed on the extra-focal detector. The donut_viz pipeline
turns it off so that blitz can run alongside the regular AOS pipelines, which
write `zernikes` too, so selecting blitz leaves MTAOS without Zernikes.

There is no step1b. An image whose selected AOS pipeline is blitz also has no
post-ISR images for the corner sensors (so they are missing from the focal
plane mosaic), no Zernikes in ConsDB, no residual AOS FWHM or donut blur, no
predicted-FWHM plots, and no `aos_timing` plot.

**Shadows.** The `AOS_BLITZ_SHADOW_BIN_1`/`_2` pipelines run alongside a
selected non-blitz pipeline rather than instead of it. They are donut_viz's
`lsstCamRapidAnalysisPipeline_blitz_shadow_Bin{1,2}x.yaml`, which import the
blitz pipeline without `formatBlitzTask` and with `doZernikesOutput` and
`plot.doRubinTVUpload` off, so a shadow writes only blitz-named datasets (its
catalog and plots, seen only in the butler), uploads nothing and announces
nothing to MTAOS. `aosLSSTCamShadowPipeline` in the site config names the
shadow to run, or `null` for none; the head node won't start if it names
anything else.

**Quantum graph.** The worker waits for the corner sensors' raws to land, for
as long as any worker waits for a raw, then processes whichever are there.
It builds an `AllDimensionsQuantumGraphBuilder` graph constrained to the
exposure's corner detectors and to `visit` = the exposure ID. The visit
constraint matters: an exposure in a multi-exposure sequence also belongs to
the sequence's `by-seq-start-end` visit, named after its first exposure, which
would otherwise get a second quantum writing results under the wrong visit.

**Calib caching.** Because one quantum reads every corner sensor's calibs, the
worker's caching butler holds each per-detector input of the blitz pipelines
for all 8 corner sensors, and the per-filter ones (flats and intrinsic
Zernikes) for all 6 filters (`getPerDetectorCacheSizes()`), so that each calib
is read only once. The pod's memory allowance has to cover this.

### Step1b (per-visit, after step1a)

Triggered by the head node when all the detectors expected for that pipeline
(SFM, AOS or ISR) have finished step1a.

**SFM Step1b:**
- `ConsolidateVisitSummaryTask` - aggregates per-detector stats
- Produces `preliminary_visit_summary`
- Computes PSF FWHM, ellipticity, sky background, astrometry metrics

**AOS Step1b:**
- `AggregateZernikeTables` - combines Zernike measurements
- Applies OFC Y2 correction per detector
- Computes residual AOS FWHM prediction

**Calibration Step1b (bias/dark/flat):**
- Dispatched under `who="ISR"` to a regular `STEP1B_WORKER`, but on an
  *exposure* dataId rather than a visit one, because calibs have no
  visits and cp_verify's merge tasks use exposure dimensions. The head
  node picks the BIAS/DARK/FLAT pipeline from the exposure's
  `observation_type` (`getIsrStep1bPipelineKey()`); other ISR-only image
  types (e.g. `unknown`) have no step1b.
- `verifyBiasExp` etc. merge the per-detector cp_verify results for the
  exposure, then `verifyBias` etc. (cp_verify's *run* merge) and the
  analysis_tools `analyzeBiasCore` etc. run on top. Those last two have
  instrument-only dimensions (instrument + filter for flats), so they
  rewrite the same dataset for every exposure: the worker enables output
  clobbering for any graph containing such tasks
  (`predicates.needsOutputClobbering()`), and the previous exposure's
  copy is pruned before each run. The head node sends every such step1b
  to the same `STEP1B_WORKER` (`RedisHelper.getFixedWorker()`), busy or
  not, so they run one at a time: a worker only finds the previous copy
  if it was written before the worker built its graph, and two running
  at once fail the second put with `ConflictingDefinitionError`.
- `analyzeBiasCore`/`analyzeDarkCore` write a `MetricMeasurementBundle`
  (per-amp medians across the focal plane) which the butler's Sasquatch
  datastore publishes to Chronograf; see "Sasquatch metric publishing"
  below. `analyzeFlatDetCore` currently only produces plots.

### Pipeline Selection Logic

The head node's `getPipelineConfig()` routes exposures:

| Observation Type | Pipeline | Workers |
|-----------------|----------|---------|
| BIAS, DARK, FLAT | cp_verify `verify<Type>`: step1a ISR + per-detector verify, step1b exposure merge + metrics | SFM_WORKER (LSSTCam corner chips: plain ISR on AOS_WORKER), then STEP1B_WORKER |
| UNKNOWN | ISR-only (LSSTCam corner chips: the selected AOS pipeline) | SFM_WORKER + AOS_WORKER or AOS_BLITZ_WORKER; no step1b for the ISR |
| CWFS (LSSTCam, FAM) | AOS FAM | SFM_WORKER, then STEP1B_AOS_WORKER |
| CWFS (LATISS) | ISR-only | SFM_WORKER |
| Anything else | SFM (LSSTCam corner chips: the selected AOS pipeline) | SFM_WORKER + AOS_WORKER, then STEP1B_WORKER + STEP1B_AOS_WORKER; or AOS_BLITZ_WORKER for the corner chips, with no step1b, if a blitz pipeline is selected |

The LSSTCam AOS pipelines are the `AOS_*` entries of `PIPELINE_NAMES` in
`processingControl.py`. RubinTV selects one for normal images and one for FAM
images; they default to `AOS_DANISH` and `AOS_FAM_DANISH`, and the selections
survive a head node restart (see
[redis-coordination.md](redis-coordination.md#9-rubintv-control-interface)).

LATISS CWFS images get per-exposure ISR only (they are donut images, so
SFM would fail downstream); the wavefront processing itself is dispatched
outside `getPipelineConfig()`, by `doLatissAosFanout()`: when the
extra-focal image of a pair lands directly after its intra-focal partner
(checked with the `completesWepPair()` predicate against the previous
exposure record), a single `who="AOS"` payload carrying the `AOS_LATISS`
pipeline is sent to the detector-0 `AOS_WORKER`, covering both exposures.

## Head Node Startup

Before entering its event loop, `HeadProcessController`:

1. **Selects the detectors** to process (LSSTCam only): all the imaging
   detectors, except at BTS (the `5-on-a-die` rafts) and in CI (two rafts). A
   RubinTV chip selection isn't restored
2. **Builds the pipelines** named in `PIPELINE_NAMES` (or
   `LATISS_PIPELINE_NAMES`). It won't start if any can't be built
3. **Restores the AOS pipeline selections** from Redis (LSSTCam only)
4. **Chooses the output run**, see below
5. **Checks the package versions**: it won't start if they differ from the
   Dockerfile pins, except in CI (see
   [testing.md](testing.md#package-version-validation)). The versions are
   recorded on RubinTV's AOS page for each LSSTCam image

**Output runs.** Outputs go in RUN collections named `{outputChain}/{N}`, e.g.
`LSSTCam/runs/quickLook/12`, which the output chain collects, newest first. The
head node carries on with the latest, unless the version of any package differs
from those saved in it, when it starts the next. (CI always starts a new one.)
A new run needs its dataset types registered and every pipeline's init-outputs
written, which `ensureRunCollection()` does.

Workers write to the run named in their payload, but look for inputs in the
*newest* run only, so an exposure which is mid-processing when the head node
starts a new run won't find its own step1a outputs.

## Head Node Event Loop

`HeadProcessController.run()` at 5 Hz:

1. **Check control messages** - `updateConfigsFromRubinTV()` reads Redis for
   pipeline switches, focal plane config changes, reset signals (LSSTCam only)
2. **Get new exposure** - `getNewExposureAndDefineVisit()` pops from incoming
   queue, calls `defineVisit()` to register in Butler. If there is one:
   - **Dispatch one-off** - send expRecord to `ONE_OFF_EXPRECORD_WORKER`
   - **Write metadata shards** for the frontend - the exposure record, and the
     package versions
   - **Detector fanout** - `doDetectorFanout()`, see
     [Detector Fanout](#detector-fanout)
   - **Guider dispatch** - send every LSSTCam exposure to `GUIDER_WORKER`
3. **PostISR mosaic** - `dispatchPostIsrMosaic()` fires when every
   dispatched detector has produced its binned post-ISR image (LSSTCam only).
   Runs *before* the per-who gathers in the loop so it still sees the
   exposure in the active set when the last step1a completes
4. **Check gather readiness** - `dispatchGatherSteps()` for SFM, AOS,
   ISR: compares the finished detectors with the expected ones; dispatches
   step1b, and the downstream one-off and plotter work, when all are done
5. **Repattern** - LSSTCam only, would alternate the detector selection, but
   see [CameraControlConfig](#cameracontrolconfig)
6. **Regulate loop speed** - `regulateLoopSpeed()` caps the loop at 5 Hz

An exception in step 1 or 2 restarts the head node, losing any exposure it was
handling. Those in steps 3 and 4 are logged and the loop carries on.

## Worker Event Loop

`SingleCorePipelineRunner` extends `BaseButlerChannel` with a `RedisWatcher`:

1. **Announce free** - sets Redis existence key, clears busy flag
2. **Blocking dequeue** - `blpop()` with 5 s timeout on assigned queue
3. **Check restart signal** - exit gracefully if RestartPayload received
4. **Announce busy** - sets busy flag with 15 min safety expiry
5. **Deserialize payload** - reconstruct PipelineGraph from base64 bytes
6. **Wait for raw data** - per-detector step1a workers poll Butler for the raw,
   for up to 20 s (60 s at BTS). If it doesn't come, they carry on anyway with
   an empty quantum graph, and the miss is noted on RubinTV
7. **Build quantum graph** - `TrivialQuantumGraphBuilder` (step1a) or
   `AllDimensionsQuantumGraphBuilder` (step1b). LATISS AOS payloads are the
   step1a exception: `makeLatissAosQgBuilder()` uses an
   `AllDimensionsQuantumGraphBuilder` constrained to
   `exposure IN (intra, extra)`, because the monolith's single quantum
   spans both raws of the CWFS pair. AOS payloads with no detector (the
   blitz pipelines) are the other: `makeAosBlitzQgBuilder()` waits for the
   corner raws, then constrains an `AllDimensionsQuantumGraphBuilder` to the
   exposure's 8 corner detectors and its own visit
8. **Execute quanta** - iterate through quantum graph nodes:
   - Run quantum via `SingleQuantumExecutor`
   - Post-process: write binned images, metadata shards, ConsDB rows; see
     [Quantum Post-Processing](#quantum-post-processing).
     (ConsDB writes are fire-and-forget on a single background thread per
     pod, so a slow/timing-out insert never blocks processing; nothing in
     rapid analysis reads ConsDB back, so a dropped write is safe. Failures
     surface as logged tracebacks from the writer thread - see
     `ConsDBPopulator` in `consdbUtils.py`.)
   - Report task finished to Redis
9. **Report completion** - detector-level and visit-level finish signals
   (a step1a payload without a detector reports as a visit-level step1a)
10. **Loop** - back to step 1

An exception abandons the payload: it is reported as failed, logged and sent
to Sentry, and the worker moves on to the next. Payloads are never retried.

### Quantum Post-Processing

`postProcessQuantum()` runs after each successful quantum, choosing what to do
by matching the task's class name, so renaming a task upstream silently turns
its post-processing off. It holds up the worker, so it has to be quick.

| Task | Metadata | ConsDB | Other |
|------|----------|--------|-------|
| ISR | post-ISR pixel median | `ccdexposure_quicklook` | binned image; `_binnedIsr:{det}` in Redis |
| CalibrateImage | - | `ccdvisit1_quicklook` summary stats | binned image; visit summary stats in Redis |
| ConsolidateVisitSummary | PSF, sky, zeropoint and astrometry | `visit1_quicklook` | - |
| CalcZernikes (any variant) | - | `ccdvisit1_quicklook` Zernikes, derotated | - |
| AggregateZernikeTables | residual AOS FWHM, donut blur | `visit1_quicklook` | - |
| DonutBlitzCorner | - | - | Zernike count for MTAOS in Redis |

## Payload Serialization

Payloads are frozen dataclasses serialized to JSON for Redis transport:

```json
{
  "dataId": {"instrument": "LSSTCam", "detector": 94, "exposure": 2025040800123},
  "pipelineGraphBytes": "<base64-encoded serialized PipelineGraph>",
  "run": "LSSTCam/runs/quickLook/12",
  "who": "SFM",
  "specialMessage": "",
  "taskName": null
}
```

Payloads for mosaics, plotters and one-off processors carry no pipeline graph
or run. `taskName` tells the `MOSAIC_WORKER` which image to make a mosaic of.

Workers deserialize with `Payload.from_json(json_str, butler)` which expands
the minimal dataId back to a full `DataCoordinate` via the Butler registry.

## Metadata Shards

A pod that wants to add to one of RubinTV's metadata tables writes a small JSON
file (a "shard") holding `{seqNum: {column: value}}`, in that table's shard
directory:

```
{shardsDirectory}/metadata-dayObs_{dayObs}_{uuid}.json
```

Each table has its own `TimedMetadataServer` pod, which merges the shards every
1.5 s into a per-dayObs sidecar file, `{metadataDirectory}/dayObs_{dayObs}.json`,
deletes them, and uploads the result to S3. The directories are on a filesystem
shared by all the pods.

| Table | Server | Written by |
|-------|--------|------------|
| `lsstcam` | `LSSTCam/runMetadataServer.py` | head node, workers, one-off processors |
| `lsstcam_aos` | `LSSTCam/runMetadataServerAos.py` | head node: pipeline name, task configs, package versions |
| `lsstcam_guider` | `LSSTCam/runMetadataServerGuiders.py` | guider workers |
| `ra_performance` | `LSSTCam/runMetadataServerRaPerformance.py` | performance monitor |
| `auxtel` | `LATISS/runMetadataServer.py` | head node, workers, one-off processors |
| `tma` | `summit/misc/runTmaTelemetry.py`, which merges its own | itself |

The merge uses `deep_update()` to recursively combine nested dicts. NaN values
are sanitized to null. Numeric strings are converted to numbers.

Two column conventions are part of the interface with RubinTV:
- A column named `_X` sets the colour of column `X`'s cell, e.g. `measured`,
  `warning` or `bad`
- A dict with a `DISPLAY_VALUE` key is shown as that value, and expands to show
  the rest. Its contents are left out of the conversion to numbers

## Upload Architecture

`MultiUploader` wraps up to two `S3Uploader` instances:
- **Local**: immediate upload (blocks until complete)
- **Remote**: background thread upload (non-blocking), with no retries

At the summit, the local bucket is on-site S3 and the remote is USDF (via
squid proxy). This ensures the frontend gets data immediately from local S3
while remote backup happens asynchronously. The test stands have a remote too,
but USDF only uploads locally. A failed upload is logged, but never raised; the
cleanup pod copies anything missing from the remote at the end of the night.

The bucket layout is the interface with RubinTV:
```
{page}/{YYYY-MM-DD}/{plotName}/{seqNum:06}/{page}_{plotName}_{YYYY-MM-DD}_{seqNum:06}.{ext}
{page}/{YYYY-MM-DD}/metadata.json
```
A new page has to be added to `KNOWN_INSTRUMENTS` in `channels.py`, and its
metadata table to the lookup there.

The same bucket holds scratch space, under `scratchPath`, which the workers use
to pass binned images to the mosaic plotter.

## Downstream Processing

What happens to an exposure beyond the pipelines themselves. All of these pods
run from Redis queues, as the workers do.

**Mosaics** (`MOSAIC_WORKER`, LSSTCam). Workers write a binned copy of each
post-ISR and visit image to S3 scratch, as part of
[post-processing](#quantum-post-processing). The plotter assembles whichever
it finds there into `focal_plane_mosaic` (post-ISR) or `calexp_mosaic` (visit
image), leaving missing detectors blank. It doesn't read the images from the
Butler.

**One-off processors** are all one class, `OneOffProcessor`, with its job set
by `processingStage`:

| Flavor | Triggered by | Waits for | Makes |
|--------|--------------|-----------|-------|
| `ONE_OFF_EXPRECORD_WORKER` | every new exposure | nothing | metadata from the exposure record; `mount` and, on LSSTCam, `event_timeline` plots, from the EFD; mount errors for ConsDB |
| `ONE_OFF_POSTISR_WORKER` | every who's step1a gather (but not AOS on LATISS), and the post-ISR mosaic | `post_isr_image` of detector 94 (LATISS: 0), 40 s | focus, rotator angle and other header and EFD values; a quick PSF (LSSTCam, not calibs); the `witness_detector` plot of a calib, or on LATISS `monitor`, `imexam` and `specexam`; at the summit, the exposure log's messages |
| `ONE_OFF_VISITIMAGE_WORKER` | SFM step1a gather, LSSTCam only | `preliminary_visit_image` of the RubinTV-selected witness detector, 3 s | PSF FWHM and transparency, pointing offsets, and the `witness_detector` plot |

**Plotters** (LSSTCam). None waits for its inputs: what isn't there when it
runs is left out.

| Flavor | Triggered by | Plot | From |
|--------|--------------|------|------|
| `RADIAL_PLOTTER` | SFM step1a gather | `imexam` | visit images and sources |
| `PSF_PLOTTER` | SFM step1b | `psf_shape_azel` | `single_visit_star_footprints` |
| `FWHM_PLOTTER` | SFM step1b | `fwhm_focal_plane` | `preliminary_visit_summary` |
| `ZERNIKE_PREDICTED_FWHM_PLOTTER` | SFM step1b | `zernike_predicted_fwhm`, `dof_predicted_fwhm` | `aggregateZernikesAvg`, from AOS step1b, and `single_visit_star_footprints` |

**Guiders** (`GUIDER_WORKER`, LSSTCam). Sent every exposure, but only processes
those on sky, and the `BLOCK-T594` daytime checkouts. It waits up to 30 s for
the 8 `guider_raw`s and uses what it gets, making movies of the guider stars
and plots of their motion, flux and PSF.

**AOS plots** are mostly not made here. donut_viz's and ts_wep's own pipeline
tasks make and upload them when `doRubinTVUpload` is on, importing
`MultiUploader`, `makePlotFile` and `getAutomaticLocationConfig` from this
package to do it. Those imports are in a `try` block, so moving or renaming any
of the three breaks nothing until the tasks are created, on the pods.
`tests/test_externalImports.py` pins them.

**ConsDB** rows are only written at the summit, BTS and TTS. Most come from
[post-processing](#quantum-post-processing), but the one-off processors, guider
workers and PSF plotter add some.

## Supporting Services

Pods which don't take work from a Redis queue.

### Butler Watcher

One per instrument (`runButlerWatcher.py`). It only ever looks at the newest
exposure in the repo, by the end of its timespan, and pushes it to the head
node's queue when it changes. So an exposure which lands while the watcher is
down, or just before a newer one, is never processed unless it is sent by hand,
with `RedisHelper.pushNewExposureToHeadNode()`.

### Cluster Manager

`ClusterManager` (`LSSTCam/runClusterManager.py`, LSSTCam only) loops every
0.5 s:

1. **Restarts workers** on command from RubinTV, by putting a restart payload
   on each one's queue. Queues are last-in-first-out, so a worker exits after
   the payload it is working on
2. **Rebalances step1a**: takes a payload from each backed-up `SFM_WORKER`
   queue, longest first, and gives it to an idle pod: a `BACKLOG_WORKER`, or an
   SFM worker whose own detector is deselected, or is never used (189 and up).
   It prefers a pod which last had that detector, as that has its calibs
3. **Publishes the cluster's status** for RubinTV (see
   [redis-coordination.md](redis-coordination.md#11-cluster-status-stream))

### Cleanup

`TempFileCleaner` (`LSSTCam/runCleanup.py`). At sunrise it queues
the night's performance analysis, deletes old plots and scratch files, deletes
`post_isr_image`s and `preliminary_visit_image`s more than 30 days old, and
copies whatever the remote bucket is missing. Then until sunset it deletes the
small datasets named in `DATASETS_TO_CLEAN` that are more than 14 days old. A
new high-volume dataset type needs adding to that list. It only deletes LSSTCam
datasets, never LATISS ones.

### Site-Specific Services

At the summit:
- `runAllSky.py` - annotates and uploads the all-sky camera's images, and makes
  movies of them. It also copies the latest to EPO's public Google Cloud bucket
- `runTmaTelemetry.py` - finds slews and tracking in the EFD, and plots them.
  Its seqNums are event numbers

At USDF, `LSSTCam/runButlerCanary.py` times a raw image read once a minute, and
logs it.

There are also star tracker scripts and an AuxTel night reporter in
`scripts/summit`, which aren't deployed at present.

## Performance Monitoring

`PerformanceMonitor` (`performance.py`, LSSTCam only) shows where each
exposure's processing time went, from the logs its tasks left in the butler.
For each exposure it uploads a Gantt chart of all the tasks
(`timing_diagram`) and, if Zernikes were calculated per detector, a plot of the
AOS tasks on each corner sensor (`aos_timing`). It writes the task runtimes and
failures to RubinTV's RA Performance page. It doesn't run live: at sunrise, at
the summit and test stands, the cleanup pod queues the whole night's exposures
for it (`TempFileCleaner.launchPerformanceAnalysis()`).

- **Time origin.** Times are plotted from shutter close, unless processing
  started more than `MAX_LIVE_PROCESSING_DELAY` (10 minutes) after it, as it
  does when an exposure is reprocessed or replayed by the CI suite. The plots
  then start from the beginning of processing, say how late that was, and
  leave out the readout and ingest times (`getTimeOrigin()`).
- **Blitz.** A blitz quantum isn't per-detector, so `aos_timing` draws it as
  one bar above the corner sensors, split into the stages of
  `DonutBlitzCornerTask`. `BLITZ_STAGE_MARKERS` finds the stages by matching
  ts_wep's log messages, as the parent quantum's log is the only record of
  them; if ts_wep rewords one, its stage merges into the stage before.

## Configuration

`LocationConfig` (in `locationConfig.py`) is the central configuration object. It reads
a YAML config file, `config/config_{location}.yaml`, and provides its entries as
cached properties:

- Butler repository paths per instrument
- Metadata and shard directories
- Pipeline file locations
- Output collection chain names

The location is the script's first argument, or otherwise the
`RAPID_ANALYSIS_LOCATION` environment variable. All the config files must have
the same top-level keys, which a unit test enforces, so a new key goes in every
one.

The S3 buckets are not in the config. `uploaders.py` and `resources.py`
hard-code them per site, and use summit_utils' `getSite()` to find which site
they are at, regardless of the location.

Some behaviour differs by location:

| | `summit` | `bts` | `tts` | `usdf` | `usdf_testing` (CI) |
|---|---|---|---|---|---|
| Output chain | quickLook | quickLook | quickLook | nightlyValidation | quickLookTesting |
| LSSTCam SFM pipeline | quickLook | quickLook | quickLook | nightly-validation | quickLook |
| LATISS | yes | yes | yes | no | yes |
| Imaging detectors at startup | all | 5 rafts | all | all | 2 rafts |
| AOS blitz shadow | `BIN_2` | `BIN_2` | none | none | `BIN_2` |
| Wait for raws | 20 s | 60 s | 20 s | 20 s | 20 s |
| Writes to ConsDB | yes | yes | yes | no | no |
| Deletes old datasets | yes | yes | yes | no | no |

## The Focal Plane and Detector Distribution

### LSSTCam Focal Plane Layout

LSSTCam has **205 detectors** arranged in a 5x5 grid of "rafts", with each
raft containing up to 9 sensors. They break down into three physical types:

- **189 imaging detectors** (science CCDs) - mix of E2V (117) and ITL (72)
- **8 wavefront sensors** (corner chips, type `ITL_WF`) - used for AOS
- **8 guider sensors** (type `ITL_G`)

The wavefront sensors sit in the four corners of the focal plane as
intra/extra focal pairs:
- Bottom-left: 191 (extra), 192 (intra)
- Bottom-right: 195 (extra), 196 (intra)
- Top-left: 199 (extra), 200 (intra)
- Top-right: 203 (extra), 204 (intra)

LATISS (AuxTel) has a single detector, so none of the focal plane fanout
logic applies to it.

### CameraControlConfig

`CameraControlConfig` manages which detectors are active. It maintains a
`_detectorStates` dict mapping every detector ID to a bool. The head node
calls `getEnabledDetIds(excludeCwfs=True)` to get the list of imaging
detectors to fan out to (CWFS detectors are dispatched separately, via
`doAosFanout()`, and not at all for FAM images).

Named patterns can be applied via `applyNamedPattern()`:
- `all` - all 189 imaging detectors
- `raft_checkerboard` - alternating rafts (108 detectors)
- `ccd_checkerboard` - alternating CCDs (96 detectors)
- `5-on-a-die` - 5 rafts in a die pattern (R11, R13, R22, R31, R33)
- `minimal` - diagonal + cardinal cross patterns
- `ultra-minimal` - just the two diagonals

The pattern can be changed at runtime via the RubinTV control interface.
`VisitProcessingMode` is meant to alternate the pattern between visits, but is
always `CONSTANT` at present: nothing sets it, and RubinTV's command to is
ignored.

### Detector Fanout

When a new exposure arrives, `doDetectorFanout()` in the head node:

1. **AOS first** (non-FAM images only): calls `doAosFanout()` which always
   sends all 8 CWFS detectors to `AOS_WORKER` pods, to run the selected AOS
   pipeline under the who-tag "AOS", or for calibration images plain ISR
   under "ISR". It writes them to the tracking hash as that who's expected
   detectors.
   When a blitz pipeline is selected (via RubinTV's AOS pipeline control),
   non-calibration images instead go to `dispatchAosBlitz()`, which sends
   one exposure-level payload to a single `AOS_BLITZ_WORKER` and writes no
   expected detectors, so nothing waits on the corner sensors: no AOS gather
   fires, and the post-ISR mosaic doesn't wait for corner images that blitz
   never writes. The worker itself reports a visit-level step1a for "AOS" and,
   if its pipeline writes `zernikes`, their count for MTAOS (see
   [redis-coordination.md](redis-coordination.md)). When a non-blitz
   pipeline is selected and the site configures a shadow, non-calibration
   images also get a `dispatchAosBlitz()` for the shadow, after the
   per-detector payloads. If no blitz worker exists, the payload is
   dropped, after the same startup retry as the per-detector ones.

2. **Imaging detectors**: gets the enabled detector list from
   `CameraControlConfig`, creates a `Payload` per detector, and adds them to
   the expected detectors of the pipeline's who-tag: "SFM", "AOS" for FAM
   images, or "ISR" for calibration and `unknown` images. Dispatches all
   payloads to `SFM_WORKER` pods.

LATISS has only the second step, for its one detector, except that for a CWFS
image `doLatissAosFanout()` runs first, and dispatches the pair's `AOS_LATISS`
payload if this is the extra-focal image.

The dispatch in `_dispatchPayloads()` uses **detector affinity**: each
`PER_DETECTOR` worker pod is permanently assigned to one detector (the
detector number is part of the queue name). The head node matches each
payload to the worker for that specific detector:

```
Payload for det=94  -->  SFM_WORKER-LSSTCam-000-094
Payload for det=10  -->  SFM_WORKER-LSSTCam-000-010
```

If a worker is busy (still processing the previous image), the payload is
queued anyway - it will be processed when the worker finishes. If no worker
exists at all for a detector (cluster misconfiguration), the payload fails
and that detector is removed from the expected list so it doesn't block
the gather step.

On startup, if workers haven't registered yet, the head node waits 30 s and
retries (only within the first 60 s of head node lifetime).

### The Gather Mechanism (step1a -> step1b)

This is the core coordination pattern. Each worker processes one detector
independently. The system needs to know when *all* detectors for an exposure
have finished so it can trigger the visit-level step1b.

**Setup (head node, at fanout time):**
```
initExposureTracking("LSSTCam", expId=2025040800123)
setExpectedDetectors("LSSTCam", expId=2025040800123, [10,12,...,188], "SFM")
```
This creates a per-exposure tracking hash in Redis and writes the
expected detector IDs as a comma-separated field.

**Reporting (each worker, after finishing step1a):**
```
reportDetectorFinished("LSSTCam", expId=2025040800123, who="SFM", detector=94)
```
This does `HSET` on the tracking hash, writing a single field
`SFM:finished:94`. Failed tasks also call this with `failed=True`
(writing both a `finished` and `failed` field for that detector).

**Checking (head node, every loop iteration at 5 Hz):**
`dispatchGatherSteps("SFM")` runs each iteration:
1. `getActiveExposures()` - `SMEMBERS` on the active exposures set
   to get all exposure IDs currently being tracked
2. For each ID, `getExposureProcessingInfo()` - `HGETALL` on the
   tracking hash, parsed into an `ExposureProcessingInfo` object
3. Compare `finishedDetectors >= expectedDetectors` (set comparison)

**Triggering step1b:**
When an exposure is complete:
1. Create a `Payload` with the step1b pipeline graph: visit-level, or
   exposure-level for calibrations. Plain ISR and `AOS_LATISS` have no step1b,
   and an exposure with no visit record doesn't get one
2. Enqueue to `STEP1B_WORKER` (SFM, ISR) or `STEP1B_AOS_WORKER` (AOS):
   a free one if possible, except for step1b graphs that rewrite
   instrument-level datasets, which all go to one fixed worker (see
   "Calibration Step1b"). For AOS, also send MTAOS the Zernike count
3. Mark dispatched: `markStep1aDispatched()` + `markStep1bDispatched()`
4. If all whos are dispatched, and the post-ISR mosaic too if it's due:
   `completeExposure()` (SREM from active set)
5. Dispatch downstream work: `ONE_OFF_POSTISR_WORKER` (except for AOS on
   LATISS) and, for SFM on LSSTCam, `ONE_OFF_VISITIMAGE_WORKER`,
   `MOSAIC_WORKER` (visit image) and `RADIAL_PLOTTER`

If there are no step1b workers at all, this is tried again every loop.

**The same pattern runs independently for three who-tags**: "SFM", "AOS",
and "ISR". All share the same per-exposure tracking hash. The head node
calls `dispatchGatherSteps()` for each one every loop iteration.

### Handling Failures and Edge Cases

- **Dispatch failures**: if no worker exists for a detector, that detector
  is removed from the expected set via `removeExpectedDetectors()`. This
  prevents the gather step from waiting forever.

- **Task failures**: if processing raises, the worker still calls
  `reportDetectorFinished(failed=True)`. The detector is marked as both
  finished and failed in the tracking hash, so the gather step still
  triggers. The failed set tracks which detectors failed for diagnostics.

- **Dead workers**: a worker that is killed outright (e.g. out of memory)
  reports nothing, so that exposure's step1b never runs.

- **Tracking hash TTL**: the 2.5-day TTL on the per-exposure tracking hash
  means that if something goes completely wrong and workers never report
  back, the hash eventually expires. Because expected and finished
  detectors share the same hash and TTL, they expire together. The head
  node detects expired hashes and removes stale entries from the active
  exposures set.

- **FAM pair safety**: `isBetweenFamPair()` prevents the RubinTV control
  interface from switching the FAM pipeline between the intra and extra focal
  images of a FAM pair. Control commands received between a pair are
  rejected with `"REJECTED_BETWEEN_PAIR!"` read-back.

### Post-step1b Cascade

After step1b completes on a worker, the worker itself triggers further
downstream processing via Redis:
- SFM step1b completion picks one pod of each plotter flavor
  (`PSF_PLOTTER`, `FWHM_PLOTTER`, `ZERNIKE_PREDICTED_FWHM_PLOTTER`), a free
  one if possible, via `RedisHelper.getSingleWorker()` and enqueues a
  visit-level `Payload` on that pod's queue
- AOS and calibration step1b completion trigger nothing; the head node sent
  MTAOS its Zernike count when it dispatched the AOS step1b

### PostISR Mosaic Dispatch

`dispatchPostIsrMosaic()` (LSSTCam only) iterates the active-exposures set and
dispatches the `MOSAIC_WORKER`, and a `ONE_OFF_POSTISR_WORKER`, as soon as every
detector dispatched (under *any* who) for that exposure has produced its binned
post-ISR image. It reads the pipeline-agnostic `_binnedIsr:{det}` fields on the
unified tracking hash and gates on the `_mosaicDispatched` flag so the
mosaic fires exactly once per exposure.

The method runs *before* the per-who `dispatchGatherSteps()` calls in
the head-node event loop. Each step1a worker sets its detector's
`_binnedIsr` field as soon as the ISR quantum completes (well before
the rest of step1a finishes), so by the time the last step1a detector
reports `{who}:finished`, every binned-ISR field should already be populated.
Running the mosaic first means it sees the exposure in the active set
even when that last step1a completion would otherwise complete the
exposure in the same loop iteration. `allGathersDispatched()` (used by
the per-who gathers and the mosaic dispatch to decide whether to
`completeExposure`) holds the exposure open while `_binnedIsr` fields
exist but `_mosaicDispatched` is unset, so either path can be the one
that finally completes the exposure.

If a detector's ISR raises, or its raw never lands, its field is never set, so
that exposure gets no mosaic, and stays in the active set until its tracking
hash expires. LATISS exposures always do, as LATISS workers write the field but
there is no LATISS mosaic.

## Sasquatch metric publishing

Every `MetricMeasurementBundle` a pipeline task writes (the calibration
`analyzeBiasCore` and `analyzeDarkCore` tasks, and at USDF several tasks in
the nightly-validation pipeline) is forwarded to Sasquatch, and so to
Chronograf, by the butler itself rather than by any rapid analysis code:

- The butler configs in `config/config_*.yaml` point at the
  `+sasquatch` (`+sasquatch_dev` at USDF) variants of each repo. These
  are the same repo (same registry, same file datastore) with the
  datastore wrapped in a `ChainedDatastore` whose second child is
  analysis_tools' `SasquatchDatastore`. That child only accepts the
  `MetricMeasurementBundle` storage class, so every other dataset is
  untouched, and it is write-only: reads never touch Sasquatch.
- At USDF the `+sasquatch_dev` configs of the embargo and main repos already
  exist. At the summit, base and Tucson test stands the
  `LSSTCam+sasquatch` / `LATISS+sasquatch` repos must be created by hand
  next to the originals and registered in the site's repository index;
  `scripts/admin/makeSasquatchButlerConfig.py` writes the config, pointing
  at that site's REST proxy (`https://<site>-lsp.lsst.codes/sasquatch-rest-proxy`).
- The summit sites publish to the `lsst.cp` namespace. Each site's REST
  proxy may only create and write topics under the prefixes phalanx
  grants it (`rest-proxy.kafka.topicPrefixes` in
  `applications/sasquatch/values-<site>.yaml`), and a namespace only
  reaches Chronograf if that site's Telegraf ingests it. `lsst.cp` is
  granted and ingested at the summit and base, and the summit's is
  mirrored to USDF; the Tucson test stand has neither, so publishing
  there fails with 403 Forbidden until the Sasquatch team adds it.
- Records are tagged: `dataset_tag=<Instrument>/rapid_analysis` (set via
  `extra_fields` in the generated config at the summit sites, and via the
  `SASQUATCH_EXTRAS` env var in phalanx at USDF), and
  `dataset_tag=rapid_analysis_ci` for the CI suite so test data can be
  filtered out. Timestamps are the dispatch time, since our run names
  carry no timestamp of their own.
- Records are findable by exposure. analysis_tools fills each record's
  `exposure`, `day_obs` etc. fields from the bundle's own data id, which
  for the calibration metrics is just the instrument. So around each
  quantum the workers add the payload's `exposure` and `day_obs` (where it
  has them) to the Sasquatch datastores' extra fields
  (`pipelineRunning.addSasquatchFields`), filling those columns as strings
  like the rest so that the topics' schemas are unchanged.
- Publishing is best-effort and must never break processing. The
  datastore swallows dispatch failures and applies an HTTP timeout, and
  on top of that the workers' `MetricTolerantCachingLimitedButler`
  (`pipelineRunning.py`) logs and swallows *any* exception from a
  metric-bundle put, so a task's remaining outputs are still written and
  the quantum still succeeds. The head node and butler watcher never
  write bundles and constructing the butler never contacts Sasquatch, so
  an outage only ever costs the metrics themselves.

## External Dependencies

- **Butler**: LSST data access framework (read/write datasets)
- **Redis**: Work distribution and coordination (see [redis-coordination.md](redis-coordination.md))
- **S3**: Object storage for frontend consumption
- **ConsDB**: Consolidated database for engineering metrics
- **MTAOS**: Reads the `zernikes` the AOS pipelines write
- **EFD**: Engineering Facilities Database (telescope telemetry)
- **Sasquatch**: Metrics/time-series service behind Chronograf; receives
  `MetricMeasurementBundle`s via the butler (see above)
- **Sentry**: Error tracking and monitoring
- **Google Cloud Storage**: EPO's public copy of the all-sky images
