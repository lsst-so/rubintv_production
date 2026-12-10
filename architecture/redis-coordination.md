# Redis Coordination

Redis is the central nervous system for distributed work coordination in
the rapid analysis backend. All dispatch and status passes through it, while
data products go through the butler, S3 and shard files. Pods never connect
to each other directly.

## Connection

Configured via environment variables:
- `REDIS_HOST` (required)
- `REDIS_PORT` (default: 6379)
- `REDIS_PASSWORD` (if the server has one)

All Redis operations go through `RedisHelper` (in `redisUtils.py`), which
wraps a `redis.Redis` client and provides domain-specific methods; a few
callers, such as the head node's control handling, use its raw client. Key
names are built by the functions in `redisKeys.py`. A pod which can't reach
Redis at startup fails to come up.

## Key Categories

### 1. Work Queues (LIST)

**Incoming exposure queue:**
```
INCOMING-{instrument}-raw
```
- Direction: LIFO (`lpush` by ButlerWatcher, `lpop` by head node)
- Content: JSON-serialized `ExposureRecord` (Butler dimension record)
- Purpose: New raw exposures waiting for the head node to process

**Per-worker payload queues:**
```
{PodFlavor}-{instrument}-{depth}-{detector}   (PER_DETECTOR)
{PodFlavor}-{instrument}-{depth}              (PER_INSTRUMENT)
{PodFlavor}-{instrument}                      (PER_INSTRUMENT_SINGLETON)
```
- Depth and detector are zero-padded to three digits
- Content: JSON-serialized `Payload`, see
  [Payload Serialization](architecture.md#payload-serialization)
- Direction: LIFO (`lpush` by the dispatcher, `blpop` by the worker, blocking
  with a 5 s timeout), so the newest image always goes first
- Most are dispatched by the head node. Step1b workers also dispatch the
  plotters, the cluster manager moves backlogged payloads between queues and
  sends restarts, and the cleanup pod queues the night's performance analysis
- The head node picks a free worker's queue for each payload, or a busy
  worker's if none is free, except for step1bs that rewrite instrument-level
  datasets, which all go to the first `STEP1B_WORKER` queue
  (`getFixedWorker()`) so they run in turn
- Delivery is at most once: a popped payload is gone, so a worker killed
  outright (e.g. out of memory) loses it and never reports

**Butler watcher history:**
```
{instrument}-fromButlerWacher
```
- Type: LIST (append-only)
- Content: JSON-serialized ExposureRecords that have been seen
- Purpose: stop a restarted watcher re-sending the latest exposure, the only
  one it checks (note: typo in key is intentional)

### 2. Queue Length Tracking (HASH)

```
_QUEUE-LENGTHS
```
- Fields: `{queue_name}` -> integer count
- Updated on every `enqueuePayload()` (increment) and `dequeuePayload()` (decrement)
- Reset to 0 when a worker finds its queue empty, to prevent drift
- Used by the cluster manager, for rebalancing and status; dispatch doesn't
  look at it

### 3. Pod Health (STRING with TTL)

These belong to a queue, so replicas which share a queue share them too.

**Existence heartbeat:**
```
{queue_name}+EXISTS
```
- Value: `1`
- TTL: **30 seconds** (`POD_EXISTENCE_TIMEOUT`)
- Reasserted by `announceFree()`, before every dequeue (so every 5 s when
  idle) and after every payload, but not while one is being processed
- A worker counts as present while either this or `+IS_BUSY` is set, so a
  pod which dies idle is gone within 30 s, but one which dies busy still
  looks alive until `+IS_BUSY` expires

**Busy flag:**
```
{queue_name}+IS_BUSY
```
- Value: `1`
- TTL: **900 seconds** (15 min, `BUSY_EXPIRY`) - safety net for hung workers
- Set by `announceBusy()` when worker starts processing
- Deleted by `announceFree()` when worker finishes
- Head node checks this to avoid sending work to busy pods

**Running affirmation:**
```
{queue_name}+IS_RUNNING
```
- Value: `1`
- TTL: dynamic, set via `affirmRunning(timePeriod)`
- Only set by the head node, every loop, for 5 s. Only the CI suite reads it

**Secondary status:**
```
{queue_name}+SECONDARY_STATUS
```
- Value: the `specialMessage` of the pod's latest payload: `"RESTARTING"`,
  `"GUEST"` for one moved onto it by the cluster manager, or otherwise empty
- No TTL; deleted once the pod finds its queue empty
- Read by the cluster manager, for the cluster status it sends RubinTV

### 4. Unified Exposure Tracking (HASH with TTL + SET)

All per-exposure tracking state lives in a single Redis hash per exposure,
with a unified TTL. This prevents lifecycle mismatches where some keys
expire while others persist.

**Per-exposure tracking hash:**
```
{instrument}-TRACKING-{expId}
```
- TTL: **2.5 days** (216,000 seconds), set on creation and renewed whenever
  expected detectors are written
- Contains all detector-level tracking, dispatch flags, and pipeline config
- Field naming convention:
  - `_initialized` -> "1" (sentinel, forces hash creation)
  - `{who}:expected` -> comma-separated detector IDs ("10,12,...,188")
  - `{who}:finished:{det}` -> "1" (one field per finished detector)
  - `{who}:failed:{det}` -> "1" (one field per failed detector)
  - `{who}:step1aDispatched` -> "1" (gather triggered for this who)
  - `{who}:step1bDispatched` -> "1" (step1b sent to worker)
  - `{who}:step1bFinished` -> "1" (step1b worker completed)
  - `_binnedIsr:{det}` -> "1" (binned post-ISR image produced, whichever
    pipeline the ISR quantum belonged to)
  - `_mosaicDispatched` -> "1" (post-ISR focal-plane mosaic dispatched)
  - `pipeline_config` -> AOS pipeline name ("AOS_DANISH",
    "AOS_BLITZ_BIN_2", etc.; always "AOS_LATISS" on LATISS)
- Workers write `{who}:finished:{det}` via atomic `HSET` (no races)
- Head node writes expected detectors and dispatch flags
- Completion check: `finished_detectors >= expected_detectors` (set ops)
- Hash is NOT deleted on completion - only removed from active set.
  TTL handles cleanup so async consumers (mosaic plotter) can still read it.

**Active exposures set:**
```
{instrument}-ACTIVE-EXPOSURES
```
- Type: SET (no TTL, self-heals via stale entry cleanup)
- Members: exposure IDs currently being tracked
- `SADD` by head node during fanout
- `SREM` by head node when all gathers for an exposure are dispatched, and its
  post-ISR mosaic too if any binned post-ISR images were produced
- Head node iterates this in `dispatchGatherSteps()` to find work
- If a member's tracking hash has expired, the head node removes the
  stale entry automatically

### 5. Completion Counters

Tallies of finished work. Nothing is dispatched from them: the CI suite
checks them, and they are there to look at when debugging.

**Visit-level (STRING):**
```
{instrument}-{step}-{who}-VISIT_FINISIHED_COUNTER
{instrument}-{step}-{who}-VISIT_FAILED_COUNTER
```
- Integer counter (note: typo "FINISIHED" is intentional in the code)
- Incremented when step1b completes for a visit (global counter), and with
  `step1a` when a visit-level step1a completes, which is only the AOS blitz
  pipelines (`{instrument}-step1a-AOS-VISIT_FINISIHED_COUNTER`)
- A failure increments both

**Night-level rollup (STRING):**
```
{instrument}-{who}-NIGHTLYROLLUP-FINISHEDCOUNTER
```
- Integer counter for nightly aggregation completion, which nothing triggers
  at present

**Per-task (HASH):**
```
{instrument}-{taskName}-FINISHEDCOUNTER
{instrument}-{taskName}-FAILEDCOUNTER
```
- Fields: `{dataId_json}` (without the detector) -> count
- Written for every quantum; a failure increments both

### 6. Visit Summary Stats (HASH with TTL)

```
{instrument}-VISIT_SUMMARY_STATS-{visit}
```
- Fields: `{detector}` -> JSON-serialized summary statistics dict
- TTL: **1.5 days** (129,600 seconds)
- Written by SFM workers after calibration
- Read by the `ONE_OFF_VISITIMAGE_WORKER` for the visit-level medians (FWHM,
  etc.) it puts in RubinTV's metadata

### 7. WEP Processing Results (HASH)

```
{INSTRUMENT_UPPER}_WEP_PROCESSING_RESULT
```
- Fields: `{visitId}` -> zernike count
- Announces, for MTAOS, that a visit's wavefront processing has finished.
  Within rapid analysis only the CI suite reads it
- Written by the head node when it dispatches an AOS step1b (the count is
  the number of detectors which finished step1a, failures included: CWFS
  detectors, or the imaging ones for a FAM image), and by the blitz worker
  once its quantum completes (the count is the number of `zernikes` tables
  written, one per corner with any fits). A blitz pipeline configured not to
  write `zernikes` (`doZernikesOutput` off) announces nothing

### 8. ConsDB Announcements (HASH with TTL)

```
consdb-announcements-{obsId // 100_000}
```
- The number is the dayObs for a visit-level row. It isn't for a
  detector-level row, whose obsId is a CCD exposure ID
- Fields: `{instrument}-{table}-{obsId}`, lower-cased -> `1`
- TTL: **2 days** (172,800 seconds)
- Written when a `visit1_quicklook` or `ccdvisit1_quicklook` summary stats
  insert completes (in the live pods the insert runs on a background thread,
  so the announcement is published from that thread once the row actually
  lands, not when the write was queued)
- Lets another pod wait for a row via `waitForResultInConsDb()`, without
  polling ConsDB. Only the focus sweep analysis does, which nothing runs at
  present

### 9. RubinTV Control Interface

**Control commands (STRING, consumed via `getdel()`):**

The LSSTCam head node consumes these:
```
RUBINTV_CONTROL_RESET_HEAD_NODE       -> trigger head node restart
RUBINTV_CONTROL_AOS_PIPELINE          -> set AOS pipeline config
RUBINTV_CONTROL_AOS_FAM_PIPELINE      -> set AOS FAM pipeline
RUBINTV_CONTROL_CHIP_SELECTION        -> set focal plane pattern
RUBINTV_CONTROL_VISIT_PROCESSING_MODE -> set visit mode (not yet implemented)
```
- The two AOS pipeline controls take a pipeline name without its `AOS_` or
  `AOS_FAM_` prefix, e.g. `BLITZ_BIN_2` for `AOS_BLITZ_BIN_2`. A name that
  isn't a known pipeline is logged and ignored

The cluster manager consumes these, each of which restarts a set of workers:
```
RUBINTV_CONTROL_RESET_SFM_SET_{0,1}
RUBINTV_CONTROL_RESET_SFM_STEP1B_SET_0
RUBINTV_CONTROL_RESET_AOS_SET_{0,1,2,3}
RUBINTV_CONTROL_RESET_AOS_STEP1B_SET_0
```

**Witness detector (STRING, not consumed):**
```
RUBINTV_CONTROL_WITNESS_DETECTOR
```
- The detector the LSSTCam `ONE_OFF_VISITIMAGE_WORKER` processes, as a number
  or a name like `R22_S11`. Detector 94 if unset

**Readback keys (STRING):**
```
{control_key}_READBACK
```
- Only the two AOS pipeline controls have one; RubinTV polls them to confirm
  a command was processed
- Set to the full pipeline name (e.g. `"AOS_TIE"`) when the selection changes
  and when the head node starts
- Set to `"REJECTED_BETWEEN_PAIR!"` if a FAM pipeline change arrives between
  the two images of a FAM pair

**Persisted-state keys (STRING):**
```
{control_key}_STATE
```
- Only the two AOS pipeline controls have one
- Holds the live selected value (e.g. `"AOS_TIE"`), written in lockstep
  with `_READBACK` whenever the value actually changes (`setControlState`)
- The command key itself is consumed with `getdel()`, so it cannot survive a
  restart; this key is the durable source of truth the head node reloads on
  startup (`restoreAosPipelinesFromRedis`) so a RubinTV selection persists
  across the routine head-node restarts instead of resetting to the default
- Restore uses `_STATE` if it exists, or otherwise `_READBACK`. If that isn't
  a known pipeline, or neither exists, it uses the hard-coded default:
  `AOS_DANISH`, or `AOS_FAM_DANISH` for FAM. So a corrupt or stale value can
  never select an invalid pipeline. Restore re-asserts `_STATE` and
  `_READBACK` so memory, the persisted value, and the frontend display all
  agree (clearing any stale `"REJECTED_BETWEEN_PAIR!"` left on `_READBACK`)
- A rejection writes only `_READBACK` (`setControlReadbackMessage`), leaving
  `_STATE` untouched so the real value is what survives a restart

### 10. Head Node State

**Ignored detectors:**
```
{instrument}-HEADNODE-IGNORED_DETECTORS
```
- Value: CSV list of the detectors not being processed, leaving out the CWFS
  detectors
- Published by the LSSTCam head node at startup and when the chip selection
  changes. The cluster manager gives those detectors' SFM workers backlogged
  payloads

### 11. Cluster Status (STREAM)

```
stream:CLUSTER_STATUS_{SFM,AOS}_SET_{depth}
stream:CLUSTER_STATUS_{SFM,AOS}_STEP1B_SET_0
stream:CLUSTER_STATUS_SPAREWORKERS_SET_0
stream:CLUSTER_STATUS_OTHER_QUEUES
```
- What RubinTV's cluster status page shows: whether each worker is free, busy
  or restarting, and the lengths of their queues. `SPAREWORKERS` is the
  backlog workers, and `OTHER_QUEUES` every other flavor with work queued
- Each entry has one field, `data`, holding the whole state as JSON
- Written by the cluster manager when the state changes, trimmed to the last
  few entries

## Work Distribution Flow

### Dispatch (Head Node -> Workers)

When a new exposure arrives, the head node fans it out to workers. For
LSSTCam, this involves up to 189 imaging detectors (SFM) plus 8 corner
wavefront sensors (AOS), each dispatched to a dedicated worker pod.

**Tracking** (`doDetectorFanout`, before anything else):
```
HSET LSSTCam-TRACKING-{expId} _initialized 1
EXPIRE LSSTCam-TRACKING-{expId} 216000
SADD LSSTCam-ACTIVE-EXPOSURES {expId}
```

**AOS fanout** (`doAosFanout`, always 8 CWFS detectors; LSSTCam only, and not
for FAM images):
```
1. Write expected detectors under the actual who for this dispatch
   ("AOS" for non-calibration, "ISR" for calibration):
     HSET LSSTCam-TRACKING-{expId} {who}:expected "191,192,195,196,199,200,203,204"
2. Record which AOS pipeline is active:
     HSET LSSTCam-TRACKING-{expId} pipeline_config "AOS_DANISH"
3. For each CWFS detector:
     LPUSH AOS_WORKER-LSSTCam-{depth}-{det} <payload JSON>
     HINCRBY _QUEUE-LENGTHS AOS_WORKER-LSSTCam-{depth}-{det} 1
```

**Blitz dispatch** (`dispatchAosBlitz`, when the selected AOS pipeline is
`AOS_BLITZ_BIN_1` or `AOS_BLITZ_BIN_2`, non-calibration images only): a
single exposure-level payload replaces the 8 per-detector ones, and no
`AOS:expected` field is written. Blitz writes no binned post-ISR images, so
expected CWFS detectors would block the post-ISR mosaic, and there is no
step1b to gather for. The same dispatch sends the site's shadow pipeline
(`AOS_BLITZ_SHADOW_BIN_*`) alongside a selected non-blitz pipeline, after
its per-detector fanout, but skips step 1: `pipeline_config` stays the
selected pipeline's, which the AOS step1b dispatch reads to pick its graph.
```
1. Record which AOS pipeline is active (not for a shadow):
     HSET LSSTCam-TRACKING-{expId} pipeline_config "AOS_BLITZ_BIN_2"
2. Pick the blitz queue via getSingleWorker. Every replica shares depth 0,
   so this is the one queue, and the first free replica pops the payload:
     LPUSH AOS_BLITZ_WORKER-LSSTCam-000 <payload JSON, no detector>
   If no replica has registered, the payload is dropped (after a 30 s wait
   and a retry, in the head node's first minute).
```

**Imaging detector fanout** (`doDetectorFanout`, enabled imaging detectors):
```
1. Get enabled detectors from CameraControlConfig (up to 189)
2. Write expected detectors under the dispatch who ("SFM", "ISR", or "AOS"
   for a FAM image). append=True so the calibration case, where doAosFanout
   has already written "ISR:expected" with the CWFS detectors, keeps those
   and unions in the imaging ones:
     HGET + merge + HSET LSSTCam-TRACKING-{expId} {who}:expected
3. For each detector, match to its dedicated worker via detector affinity:
     LPUSH SFM_WORKER-LSSTCam-{depth}-{det} <payload JSON>
     HINCRBY _QUEUE-LENGTHS SFM_WORKER-LSSTCam-{depth}-{det} 1
```

**LATISS** has one detector, so its fanout is a single payload. The
extra-focal image of a CWFS pair gets a second, to the `AOS_WORKER` queue,
with `AOS:expected` "0" and `pipeline_config` "AOS_LATISS"
(`doLatissAosFanout`).

`who:expected` is keyed by the pipeline actually being dispatched —
"SFM", "AOS", or "ISR". It is **not** piggy-backed across pipelines:
binned-ISR production is tracked independently via the pipeline-agnostic
`_binnedIsr:{det}` fields (see "PostISR Mosaic" below), so the ISR
expected set only carries detectors that have a real ISR-pipeline
payload dispatched to them (calibration images, `unknown` images, and
LATISS CWFS images).

**Detector affinity**: the head node sends a PER_DETECTOR worker only its own
detector, though the cluster manager may give an idle one another's backlog.
The head node finds the right worker by matching `detectorNumber` in the
`PodDetails`. It prefers a free worker, falls back to a busy one (the
payload queues), and logs an error if no worker exists for that detector at
all (after a 30 s wait and a retry, in the head node's first minute).
On dispatch failure, the detector is removed from expected-detectors so it
won't block the gather step.

### Execution (Worker)

```
1. Worker calls announceFree():
     SET {queue}+EXISTS 1 EX 30
     DEL {queue}+IS_BUSY
2. BLPOP on queue (5 s timeout)
3. On payload received:
     if it's a restart signal, SET {queue}+SECONDARY_STATUS RESTARTING and exit
     SET {queue}+IS_BUSY 1 EX 900
     SET {queue}+SECONDARY_STATUS {specialMessage}
4. Deserialize Payload, execute pipeline quanta
5. For each completed quantum:
     HINCRBY {instrument}-{taskLabel}-FINISHEDCOUNTER {dataIdNoDetector} 1
   Additionally, each ISR quantum (from ANY step1a pipeline) records that
   a binned post-ISR image has been produced for its detector:
     HSET {instrument}-TRACKING-{expId} _binnedIsr:{det} 1
   A quantum which raises increments the FINISHED and FAILED counters, and
   ends the payload.
6. After all quanta are done, or one raised, report detector-level completion:
     HSET {instrument}-TRACKING-{expId} {who}:finished:{det} 1
     HSET {instrument}-TRACKING-{expId} {who}:failed:{det} 1  (if one raised)
   or, for a payload with no detector (the blitz pipelines), visit-level:
     INCR {instrument}-step1a-{who}-VISIT_FINISIHED_COUNTER
7. Back to step 1
```

The `_binnedIsr:{det}` field is deliberately *not* who-keyed, so the set of
detectors that have produced a binned ISR image is pipeline-agnostic. Step 6
writes to the tracking hash under the specific dispatched `who`.

### Gather Trigger (Head Node)

The head node calls `dispatchGatherSteps()` **three times per loop iteration**
at 5 Hz - once each for "SFM", "AOS", and "ISR". Each operates independently
on the same per-exposure tracking hash.

```
1. SMEMBERS {instrument}-ACTIVE-EXPOSURES
   -> returns set of expIds currently being tracked

2. For each expId:
   a. HGETALL {instrument}-TRACKING-{expId}
      -> parse into ExposureProcessingInfo (expected/finished/failed sets,
         dispatch flags, pipeline config)
      -> if hash expired (None), SREM from active set and skip
   b. Check: has expected detectors for this who? Already dispatched?
   c. Compare: finished_detectors >= expected_detectors (set comparison)
      -> If True: this exposure is COMPLETE for this pipeline

3. For each complete exposure:
   a. Pick the step1b graph, if there is one. For AOS, read the pipeline from
      the tracking hash (e.g. "AOS_DANISH"):
        HGET {instrument}-TRACKING-{expId} pipeline_config
      For ISR, choose by image type: bias, dark and flat have a step1b, and
      other images don't. Nor does AOS_LATISS.
   b. Create its Payload, with a visit-level dataId, or an exposure-level one
      for calibs. An exposure with no visit record gets no step1b.
   c. Enqueue to STEP1B_WORKER (SFM, ISR) or STEP1B_AOS_WORKER (AOS). If there
      are none at all, stop here and try again next loop.
   d. Mark dispatched:
        HSET {instrument}-TRACKING-{expId} {who}:step1bDispatched 1
        HSET {instrument}-TRACKING-{expId} {who}:step1aDispatched 1
      The first only if a step1b was sent.
   e. If all whos with expected detectors are dispatched, and the post-ISR
      mosaic too if any binned images were produced:
        SREM {instrument}-ACTIVE-EXPOSURES {expId}
   f. Dispatch downstream:
      - ONE_OFF_POSTISR_WORKER (SFM/ISR, and AOS except on LATISS)
      - ONE_OFF_VISITIMAGE_WORKER (SFM, non-LATISS)
      - MOSAIC_WORKER for visit_image mosaic (SFM, non-LATISS)
      - RADIAL_PLOTTER (SFM, non-LATISS)
```

**Key subtlety**: each `{who}:expected` field only covers detectors
actually dispatched with that `who`. On LSSTCam the SFM field covers only
imaging detectors, the AOS field covers the CWFS detectors, or for a FAM
image the imaging detectors, and the ISR field is written only for genuine
ISR-pipeline dispatches. Binned-ISR production from ISR quanta running
*inside* SFM/AOS pipelines is tracked separately via the `_binnedIsr:{det}`
fields - deliberately pipeline-agnostic, so we don't have to fake the ISR
expected set to make the post-ISR mosaic trigger fire.

### Post-step1b Worker-Initiated Dispatch

After the step1b worker finishes, it pushes directly to downstream pod
queues (no head node involvement). Each plotter dispatch picks one pod of
the chosen flavor via `RedisHelper.getSingleWorker()`, a free one if
possible, and enqueues a minimal `Payload` carrying the visit-level dataId
on that pod's queue:

```
Every step1b completion (SFM, AOS or ISR):
  INCR {instrument}-step1b-{who}-VISIT_FINISIHED_COUNTER
  HSET {instrument}-TRACKING-{expId} {who}:step1bFinished 1

SFM step1b completion, in addition:
  enqueuePayload(visit dataId) -> PSF_PLOTTER pod
  enqueuePayload(visit dataId) -> FWHM_PLOTTER pod
  enqueuePayload(visit dataId) -> ZERNIKE_PREDICTED_FWHM_PLOTTER pod

Step1b failure:
  INCR {instrument}-step1b-{who}-VISIT_FINISIHED_COUNTER
  INCR {instrument}-step1b-{who}-VISIT_FAILED_COUNTER
```

### PostISR Mosaic (Pipeline-Agnostic Gather)

The post-ISR focal-plane mosaic (LSSTCam only) fires when every detector that
had *any* per-detector step1a pipeline dispatched to it (SFM, AOS, or ISR)
has produced its binned ISR image. Because each of those pipelines contains
an ISR quantum, binned-ISR production is tracked per-detector on the unified
tracking hash, with no `who` key - a single `_binnedIsr:{det}` field is set
"1" regardless of which pipeline the ISR quantum belonged to.

```
1. Each worker, after an ISR quantum that ran without raising, whether or not
   it produced an image:
     HSET {instrument}-TRACKING-{expId} _binnedIsr:{det} 1

2. Head node, in dispatchPostIsrMosaic() (runs before the per-who
   gather dispatches so it still sees the exposure in the active set):
     SMEMBERS {instrument}-ACTIVE-EXPOSURES
     For each active expId:
       HGETALL {instrument}-TRACKING-{expId}
       -> parse into ExposureProcessingInfo
       If _mosaicDispatched is set: skip
       If binnedIsrProduced >= union(expected across all whos): dispatch
         - enqueue to MOSAIC_WORKER
         - HSET {instrument}-TRACKING-{expId} _mosaicDispatched 1
         - enqueue to ONE_OFF_POSTISR_WORKER

3. allGathersDispatched() (used by dispatchGatherSteps and dispatch-
   PostIsrMosaic to decide whether to complete the exposure) will hold
   the exposure in the active set while _binnedIsr fields exist but
   _mosaicDispatched is unset.
```

There are two cases where the mosaic never fires, so the exposure stays in
the active set until its hash expires:
- A detector's ISR quantum raises, or its raw never lands, so its
  `_binnedIsr` field is never written
- LATISS, whose workers write `_binnedIsr:0` but which has no mosaic

## Timeout Summary

| Key Pattern | TTL | Purpose |
|------------|-----|---------|
| `+EXISTS` | 30 s | Worker heartbeat |
| `+IS_BUSY` | 900 s (15 min) | Safety net for hung workers |
| `+IS_RUNNING` | 5 s | Head node liveness |
| `TRACKING-{expId}` | 216,000 s (2.5 days) | Unified per-exposure tracking |
| `ACTIVE-EXPOSURES` | None (self-heals) | Active exposure enumeration |
| `VISIT_SUMMARY_STATS` | 129,600 s (1.5 days) | Per-visit stat retention |
| `consdb-announcements` | 172,800 s (2 days) | Cross-pod result signals |
| `DEQUE_TIMEOUT` (blpop) | 5 s | Worker queue poll interval |

## Design Patterns

1. **Heartbeat + Busy flag**: Two-key health system. `+EXISTS` (30 s TTL,
   reasserted while idle) proves an idle pod is alive. `+IS_BUSY` (15 min
   safety TTL) shows a pod is working, so that work goes to a free one first.
   Together they let the head node distinguish "free", "busy", and "dead"
   workers, though a pod which dies while busy looks busy until its flag
   expires.

2. **Unified tracking hash**: All per-exposure state (expected detectors,
   finished detectors, failed detectors, dispatch flags, pipeline config)
   lives in a single Redis hash with a single TTL. This prevents lifecycle
   mismatches where some keys expire while others persist. Workers report
   per-detector completion via atomic `HSET` (one field per detector).
   The head node checks completion via set comparison
   (`finished >= expected`). The `dispatched` flags prevent re-triggering
   even if the hash hasn't been cleaned up yet.

3. **Active set + TTL self-healing**: The `ACTIVE-EXPOSURES` set tracks
   which exposures need checking. When the tracking hash expires (TTL),
   the head node detects it (`HGETALL` returns empty) and removes the
   stale entry from the active set. The tracking hash is NOT deleted on
   completion - only removed from the active set - so async consumers
   (mosaic plotter) can still read it until TTL expiry.

4. **Atomic control consumption**: RubinTV control commands use `getdel()`
   for atomic read-and-delete, ensuring each command is processed exactly once.
   For the AOS pipeline selections, readback keys confirm processing to the
   frontend.

5. **ConsDB announcements**: Instead of polling the database, pods announce
   results in Redis, for other pods to wait on. The keys are grouped by
   obsId, so that old announcements expire together.
