# Architecture & Data Flow

## System Overview

Rapid analysis is a distributed real-time data processing system. Raw
telescope exposures arrive in a Butler repository; the system detects them,
fans work out to parallel workers via Redis queues, runs LSST Science Pipeline
tasks, and publishes results (binned images, metadata JSON, plots) to S3 for
the (separate) RubinTV web frontend.

```
Telescope
  |
  v
Butler Repository  <--- ButlerWatcher polls every 1 s
  |
  v
Redis queue: INCOMING-{instrument}-raw
  |
  v
HeadProcessController (head node, 5 Hz loop)
  |--- fans out Payloads to per-detector worker queues
  |--- tracks expected detectors per exposure
  |--- dispatches gather (step1b) when all detectors finish step1a
  |--- dispatches one-off processors (expRecord, postISR, visitImage, guiders)
  |
  v
Worker pods (SingleCorePipelineRunner) via RedisWatcher
  |--- execute pipeline quantum graphs
  |--- write metadata shards + binned images
  |--- populate ConsDB
  |--- report task completion back to Redis
  |
  v
TimedMetadataServer (1.5 s cadence)
  |--- merges JSON shards
  |--- uploads to S3
  |
  v
S3 Buckets ---> RubinTV Web Frontend
```

## Pod Types and Flavors

Each Kubernetes pod runs one Python script from `scripts/{instrument}/`.
Pods are identified by a `PodDetails` object containing instrument, flavor,
type, optional depth, and optional detector number.

### Pod Types (`PodType` enum)

| Type | Has Depth | Has Detector | Example |
|------|-----------|-------------|---------|
| `PER_DETECTOR` | Yes | Yes | SFM_WORKER, AOS_WORKER |
| `PER_INSTRUMENT` | Yes | No | STEP1B_WORKER, MOSAIC_WORKER, AOS_BLITZ_WORKER |
| `PER_INSTRUMENT_SINGLETON` | No | No | HEAD_NODE, PERFORMANCE_MONITOR |

### Pod Flavors (`PodFlavor` enum)

**Head node:** `HEAD_NODE`

**Per-detector workers (step1a):**
- `SFM_WORKER` - Source Finding & Measurement (one per detector)
- `AOS_WORKER` - Adaptive Optics (LSSTCam: corner wavefront sensors only;
  LATISS: identity-less replicas all sharing the detector-0 depth-0 queue,
  running the WEP monolith on CWFS pairs - each payload is atomically
  popped by exactly one replica, so they scale by plain replica count)

**Per-instrument step1a worker:**
- `AOS_BLITZ_WORKER` - LSSTCam AOS blitz pipelines: all 8 corner wavefront
  sensors in a single visit-level quantum, on a multi-core pod.
  Identity-less replicas all sharing the depth-0 queue - each payload is
  atomically popped by exactly one replica, so they scale by plain replica
  count

**Per-instrument workers (step1b / aggregation):**
- `STEP1B_WORKER` - visit-level SFM gather
- `STEP1B_AOS_WORKER` - visit-level AOS gather
- `NIGHTLYROLLUP_WORKER` - nightly aggregation (pod exists; head-node
  dispatch currently disabled)
- `MOSAIC_WORKER` - focal plane mosaics
- `GUIDER_WORKER` - guider camera analysis
- `BACKLOG_WORKER` - runs any step1 workload for backlog exposures (no
  detector affinity; depth only)

**One-off / plotting:**
- `ONE_OFF_EXPRECORD_WORKER` - per-exposure metadata
- `ONE_OFF_POSTISR_WORKER` - post-ISR mosaics
- `ONE_OFF_VISITIMAGE_WORKER` - visit image mosaics
- `PSF_PLOTTER` - PSF shape plots
- `FWHM_PLOTTER` - per-visit FWHM focal-plane plot
- `ZERNIKE_PREDICTED_FWHM_PLOTTER` - predicted FWHM from Zernikes
- `RADIAL_PLOTTER` - radial diagnostic plotter
- `PERFORMANCE_MONITOR` - per-exposure timing plots and metrics, see
  [Performance Monitoring](#performance-monitoring)
- `FOCUS_SWEEP_ANALYZER` - focus-sweep parabola plots; nothing triggers
  these at present and there is no launcher script

### Queue Naming

Redis queue names follow the pattern:

```
{PodFlavor}-{instrument}[-{depth}[-{detector}]]
```

Examples:
- `HEAD_NODE-LSSTCam`
- `SFM_WORKER-LSSTCam-001-094`   (depth 001, detector 94)
- `STEP1B_WORKER-LSSTCam-001`    (depth 001, no detector)
- `PERFORMANCE_MONITOR-LSSTCam`  (no depth, no detector)

## Pipeline Stages

Processing happens in two main phases:

### Step1a (per-detector, parallel)

Each detector is processed independently on its own worker pod, except by
the two AOS pipelines that read several raws in one quantum: LSSTCam's blitz
and LATISS's WEP monolith.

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
  the skip covers the guiders, which the science fanout includes when
  they are enabled

**SFM (Source Finding & Measurement):**
- Source detection, astrometry, photometry
- Produces `preliminary_visit_image` at end of step1a
- Runs on all science imaging detectors (up to 189 for LSSTCam)

**AOS (Adaptive Optics System):**
- Donut detection and Zernike wavefront estimation
- LSSTCam: runs only on 8 corner wavefront sensors (detectors 191-204);
  handles paired (intra/extra focal) and FAM (full array mode) observations,
  with a special quantum graph builder handling donut pair merging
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

### Step1b (per-visit, sequential)

Triggered by the head node when all expected detectors finish step1a.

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
| BIAS, DARK, FLAT | cp_verify `verify<Type>`: step1a ISR + per-detector verify, step1b exposure merge + metrics | SFM_WORKER, then STEP1B_WORKER |
| UNKNOWN | ISR-only | SFM_WORKER |
| CWFS (LSSTCam, FAM) | AOS FAM | SFM_WORKER |
| CWFS (LATISS) | ISR-only | SFM_WORKER |
| Science images | SFM | SFM_WORKER + AOS_WORKER (corner chips), or AOS_BLITZ_WORKER if a blitz AOS pipeline is selected |

LATISS CWFS images get per-exposure ISR only (they are donut images, so
SFM would fail downstream); the wavefront processing itself is dispatched
outside `getPipelineConfig()`, by `doLatissAosFanout()`: when the
extra-focal image of a pair lands directly after its intra-focal partner
(checked with the `completesWepPair()` predicate against the previous
exposure record), a single `who="AOS"` payload carrying the `AOS_LATISS`
pipeline is sent to the detector-0 `AOS_WORKER`, covering both exposures.

## Head Node Event Loop

`HeadProcessController.run()` at 5 Hz:

1. **Check control messages** - `updateConfigsFromRubinTV()` reads Redis for
   pipeline switches, focal plane config changes, reset signals
2. **Get new exposure** - `getNewExposureAndDefineVisit()` pops from incoming
   queue, calls `defineVisit()` to register in Butler
3. **Dispatch one-off** - send expRecord to `ONE_OFF_EXPRECORD_WORKER`
4. **Write exposure record metadata shard** - for the frontend
5. **Detector fanout** - `doDetectorFanout()` creates a Payload per enabled
   detector and enqueues to the matching `SFM_WORKER` queue; it also calls
   `doAosFanout()` internally for LSSTCam corner chips (8 detectors), and
   `doLatissAosFanout()` for LATISS CWFS images (which dispatches the
   pair-covering `AOS_LATISS` payload when the extra-focal image lands)
6. **Guider dispatch** - for on-sky LSSTCam observations, send the
   expRecord to `GUIDER_WORKER`
7. **PostISR mosaic** - `dispatchPostIsrMosaic()` fires when every
   dispatched detector has produced its binned post-ISR image. Runs
   *before* the per-who gathers in the loop so it still sees the
   exposure in the active set when the last step1a completes
8. **Check gather readiness** - `dispatchGatherSteps()` for SFM, AOS,
   ISR: compares finished detector count vs expected; dispatches step1b
   when ready. For ISR the step1b dispatched is the calibration
   pipeline's (bias/dark/flat, chosen from the exposure's
   `observation_type`, on an exposure dataId); other ISR-only images have
   none. `dispatchGatherSteps("ISR")` also fans out downstream
   one-off/plotter work from within itself
9. **Repattern** - LSSTCam only, apply the focal plane detector pattern if
   configured (runs after fanout so commands apply to the next image)
10. **Regulate loop speed** - `regulateLoopSpeed()` caps the loop at 5 Hz

*Nightly rollup dispatch has been removed from the head node; the
`NIGHTLYROLLUP_WORKER` pod flavor and scripts still exist but are not
currently triggered.*

## Worker Event Loop

`SingleCorePipelineRunner` extends `BaseButlerChannel` with a `RedisWatcher`:

1. **Announce free** - sets Redis existence key, clears busy flag
2. **Blocking dequeue** - `blpop()` with 5 s timeout on assigned queue
3. **Check restart signal** - exit gracefully if RestartPayload received
4. **Announce busy** - sets busy flag with 15 min safety expiry
5. **Deserialize payload** - reconstruct PipelineGraph from base64 bytes
6. **Wait for raw data** - poll Butler until raw exposure is available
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
   - Post-process: write binned images, metadata shards, ConsDB rows
     (ConsDB writes are fire-and-forget on a single background thread per
     pod, so a slow/timing-out insert never blocks processing; nothing in
     rapid analysis reads ConsDB back, so a dropped write is safe. Failures
     surface as logged tracebacks from the writer thread — see
     `ConsDBPopulator` in `consdbUtils.py`.)
   - Report task finished to Redis
9. **Report completion** - detector-level and visit-level finish signals
   (a step1a payload without a detector reports as a visit-level step1a)
10. **Loop** - back to step 1

## Payload Serialization

Payloads are frozen dataclasses serialized to JSON for Redis transport:

```json
{
  "dataId": {"detector": 94, "exposure": 2025040800123, ...},
  "pipelineGraphBytes": "<base64-encoded serialized PipelineGraph>",
  "run": "LSSTCam/runs/rapidAnalysis/2026-03-15T12:00:00Z",
  "who": "SFM",
  "specialMessage": ""
}
```

Workers deserialize with `Payload.from_json(json_str, butler)` which expands
the minimal dataId back to a full `DataCoordinate` via the Butler registry.

## Metadata Shards

Workers write small JSON files ("shards") to per-instrument shard directories.
The `TimedMetadataServer` (running as its own pod) merges these every 1.5 s
into a per-dayObs sidecar file and uploads to S3.

Shard path: `{shardsDirectory}/{dayObs}/{seqNum}/{taskName}.json`

The merge uses `deep_update()` to recursively combine nested dicts. NaN values
are sanitized to null. Numeric strings are converted to numbers.

## Upload Architecture

`MultiUploader` wraps two `S3Uploader` instances:
- **Local**: immediate upload (blocks until complete)
- **Remote**: background thread upload (non-blocking)

At the summit, the local bucket is on-site S3 and the remote is USDF (via
squid proxy). This ensures the frontend gets data immediately from local S3
while remote backup happens asynchronously.

## Performance Monitoring

`PerformanceMonitor` (`performance.py`, LSSTCam only) shows where each
exposure's processing time went, from the logs its tasks left in the butler.
For each exposure it uploads a Gantt chart of all the tasks
(`timing_diagram`) and a plot of the AOS tasks on each corner sensor
(`aos_timing`), and writes the task runtimes and failures to RubinTV's RA
Performance page. It doesn't run live: at sunrise, at the summit and test
stands, the cleanup pod queues the whole night's exposures for it
(`TempFileCleaner.launchPerformanceAnalysis()`).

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
a YAML config file selected by the `RAPID_ANALYSIS_LOCATION` environment
variable and provides ~100 cached properties for all paths:

- Butler repository paths per instrument
- Metadata and shard directories
- Pipeline file locations
- Output collection chain names
- ConsDB connection URL
- S3 bucket configuration

Config files: `config/config_summit.yaml`, `config/config_usdf.yaml`, etc.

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
detectors to fan out to (CWFS detectors are always dispatched separately via
`doAosFanout()`).

Named patterns can be applied via `applyNamedPattern()`:
- `all` - all 189 imaging detectors
- `raft_checkerboard` - alternating rafts (108 or 81 detectors)
- `ccd_checkerboard` - alternating CCDs (96 or 93 detectors)
- `5-on-a-die` - 5 rafts in a die pattern (R11, R13, R22, R31, R33)
- `minimal` - diagonal + cardinal cross patterns
- `ultra-minimal` - just the two diagonals

The pattern can be changed at runtime via the RubinTV control interface.
`VisitProcessingMode` can also alternate the pattern between visits:
- `CONSTANT` - same pattern every visit
- `ALTERNATING` - invert the detector selection each visit
- `ALTERNATING_BY_TWOS` - invert every 2 visits

### Detector Fanout

When a new exposure arrives, `doDetectorFanout()` in the head node:

1. **AOS first** (non-FAM images only): calls `doAosFanout()` which always
   sends all 8 CWFS detectors to `AOS_WORKER` pods. Writes expected
   detectors into the tracking hash for both "AOS" and "ISR" who-tags.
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
   `CameraControlConfig`, creates a `Payload` per detector, and writes
   expected detectors into the tracking hash for both "ISR" and the
   pipeline's who-tag (e.g. "SFM"). Dispatches all payloads to
   `SFM_WORKER` pods.

The dispatch in `_dispatchPayloads()` uses **detector affinity**: each
`PER_DETECTOR` worker pod is permanently assigned to one detector (the
detector number is part of the queue name). The head node matches each
payload to the worker for that specific detector:

```
Payload for det=94  -->  SFM_WORKER-LSSTCam-001-094
Payload for det=10  -->  SFM_WORKER-LSSTCam-001-010
```

If a worker is busy (still processing the previous image), the payload is
queued anyway - it will be processed when the worker finishes. If no worker
exists at all for a detector (cluster misconfiguration), the payload fails
and that detector is removed from the expected list so it doesn't block
the gather step.

On startup, if workers haven't registered yet, the head node waits 30 s and
retries once (only within the first 60 s of head node lifetime).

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
1. Create a visit-level `Payload` with the step1b pipeline graph
2. Enqueue to `STEP1B_WORKER` (SFM, ISR) or `STEP1B_AOS_WORKER` (AOS):
   a free one, except for step1b graphs that rewrite instrument-level
   datasets, which all go to one fixed worker (see "Calibration Step1b")
3. Mark dispatched: `markStep1aDispatched()` + `markStep1bDispatched()`
4. If all whos are dispatched: `completeExposure()` (SREM from active set)
5. Dispatch downstream one-off workers (postISR mosaic, visit image, etc.)
6. For SFM: also dispatch `ONE_OFF_POSTISR_WORKER`, `ONE_OFF_VISITIMAGE_WORKER`,
   `MOSAIC_WORKER`, and radial plotter

**The same pattern runs independently for three who-tags**: "SFM", "AOS",
and "ISR". All share the same per-exposure tracking hash. The head node
calls `dispatchGatherSteps()` for each one every loop iteration.

### Handling Failures and Edge Cases

- **Dispatch failures**: if no worker exists for a detector, that detector
  is removed from the expected set via `removeExpectedDetectors()`. This
  prevents the gather step from waiting forever.

- **Worker failures**: if a worker crashes mid-processing, it still calls
  `reportDetectorFinished(failed=True)`. The detector is marked as both
  finished and failed in the tracking hash, so the gather step still
  triggers. The failed set tracks which detectors failed for diagnostics.

- **Tracking hash TTL**: the 2.5-day TTL on the per-exposure tracking hash
  means that if something goes completely wrong and workers never report
  back, the hash eventually expires. Because expected and finished
  detectors share the same hash and TTL, they always expire together —
  there is no state where finished data persists after expected data
  disappears. The head node detects expired hashes and removes stale
  entries from the active exposures set.

- **FAM pair safety**: `isBetweenFamPair()` prevents the RubinTV control
  interface from switching AOS pipelines between the intra and extra focal
  images of a CWFS pair. Control commands received between a pair are
  rejected with `"REJECTED_BETWEEN_PAIR!"` read-back.

### Post-step1b Cascade

After step1b completes on a worker, the worker itself triggers further
downstream processing via Redis:
- SFM step1b completion picks one free pod of each plotter flavor
  (`PSF_PLOTTER`, `FWHM_PLOTTER`, `ZERNIKE_PREDICTED_FWHM_PLOTTER`) via
  `RedisHelper.getSingleWorker()` and enqueues a visit-level `Payload`
  on that pod's queue
- AOS step1b completion triggers nothing; the head node sent MTAOS its
  Zernike count when it dispatched the step1b

### PostISR Mosaic Dispatch

`dispatchPostIsrMosaic()` iterates the active-exposures set and
dispatches the `MOSAIC_WORKER` as soon as every detector dispatched
(under *any* who) for that exposure has produced its binned post-ISR
image. It reads the pipeline-agnostic `_binnedIsr:{det}` fields on the
unified tracking hash and gates on the `_mosaicDispatched` flag so the
mosaic fires exactly once per exposure.

The method runs *before* the per-who `dispatchGatherSteps()` calls in
the head-node event loop. Each step1a worker sets its detector's
`_binnedIsr` field as soon as the ISR quantum completes (well before
the rest of step1a finishes), so by the time the last step1a detector
reports `{who}:finished`, every binned-ISR field is already populated.
Running the mosaic first means it sees the exposure in the active set
even when that last step1a completion would otherwise complete the
exposure in the same loop iteration. `allGathersDispatched()` (used by
the per-who gathers and the mosaic dispatch to decide whether to
`completeExposure`) holds the exposure open while `_binnedIsr` fields
exist but `_mosaicDispatched` is unset, so either path can be the one
that finally completes the exposure.

This replaces the old `binnedIsrCreation` per-task HINCRBY counter,
which was incremented once per ISR quantum — and therefore overcounted
for on-sky images, since every step1a pipeline (SFM, AOS, ISR)
contains an ISR quantum.

## Sasquatch metric publishing

Every `MetricMeasurementBundle` a pipeline task writes (currently only
the calibration `analyze*Core` tasks) is forwarded to Sasquatch, and so
to Chronograf, by the butler itself rather than by any rapid analysis
code:

- The butler configs in `config/config_*.yaml` point at the
  `+sasquatch` (`+sasquatch_dev` at USDF) variants of each repo. These
  are the same repo (same registry, same file datastore) with the
  datastore wrapped in a `ChainedDatastore` whose second child is
  analysis_tools' `SasquatchDatastore`. That child only accepts the
  `MetricMeasurementBundle` storage class, so every other dataset is
  untouched, and it is write-only: reads never touch Sasquatch.
- At USDF the `/repo/embargo+sasquatch_dev` and `/repo/main+sasquatch_dev`
  configs already exist. At the summit, base and Tucson test stands the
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
- **EFD**: Engineering Facilities Database (telescope telemetry)
- **Sasquatch**: Metrics/time-series service behind Chronograf; receives
  `MetricMeasurementBundle`s via the butler (see above)
- **Sentry**: Error tracking and monitoring
- **Google Cloud Storage**: Legacy upload path (being replaced by S3)
