# Redis Coordination

Redis is the central nervous system for distributed work coordination in
the rapid analysis backend. All inter-pod communication flows through Redis
- there is no direct pod-to-pod communication.

## Connection

Configured via environment variables:
- `REDIS_HOST` (required)
- `REDIS_PORT` (default: 6379)
- `REDIS_PASSWORD` (required)

All Redis operations go through `RedisHelper` (in `redisUtils.py`), which
wraps a `redis.Redis` client and provides domain-specific methods.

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
{PodFlavor}-{instrument}                      (SINGLETON)
```
- Direction: `lpush` by head node, `blpop` by worker (blocking, 5 s timeout)
- Content: JSON-serialized `Payload` (dataId + base64 pipeline graph bytes)
- The head node picks a free worker's queue for each payload, except for
  step1bs that rewrite instrument-level datasets, which all go to the
  first `STEP1B_WORKER` queue (`getFixedWorker()`) so they run in turn

**Butler watcher history:**
```
{instrument}-fromButlerWacher
```
- Type: LIST (append-only)
- Content: JSON-serialized ExposureRecords that have been seen
- Purpose: Prevent reprocessing on restart (note: typo in key is intentional)

### 2. Queue Length Tracking (HASH)

```
_QUEUE-LENGTHS
```
- Fields: `{queue_name}` -> integer count
- Updated on every `enqueuePayload()` (increment) and `dequeuePayload()` (decrement)
- Reset to 0 when queue empties to prevent drift
- Used by head node to check backlog depth

### 3. Pod Health (STRING with TTL)

**Existence heartbeat:**
```
{queue_name}+EXISTS
```
- Value: `1`
- TTL: **30 seconds** (`POD_EXISTENCE_TIMEOUT`)
- Reasserted on every successful work cycle via `announceExistence()`
- If key expires, pod is considered dead
- Removed explicitly via `announceExistence(remove=True)` on shutdown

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
- General-purpose liveness signal

**Secondary status:**
```
{queue_name}+SECONDARY_STATUS
```
- Value: string status ("RESTARTING", "GUEST_PAYLOAD", etc.)
- No TTL
- Read/written via `getPodSecondaryStatus()` / `setPodSecondaryStatus()`

### 4. Unified Exposure Tracking (HASH with TTL + SET)

All per-exposure tracking state lives in a single Redis hash per exposure,
with a unified TTL. This prevents lifecycle mismatches where some keys
expire while others persist.

**Per-exposure tracking hash:**
```
{instrument}-TRACKING-{expId}
```
- TTL: **2.5 days** (216,000 seconds), set on creation
- Contains all detector-level tracking, dispatch flags, and pipeline config
- Field naming convention:
  - `_initialized` -> "1" (sentinel, forces hash creation)
  - `{who}:expected` -> comma-separated detector IDs ("10,12,...,188")
  - `{who}:finished:{det}` -> "1" (one field per finished detector)
  - `{who}:failed:{det}` -> "1" (one field per failed detector)
  - `{who}:step1aDispatched` -> "1" (gather triggered for this who)
  - `{who}:step1bDispatched` -> "1" (step1b sent to worker)
  - `{who}:step1bFinished` -> "1" (step1b worker completed)
  - `_binnedIsr:{det}` -> "1" (binned post-ISR image produced; pipeline-
    agnostic since every step1a pipeline contains an ISR quantum)
  - `_mosaicDispatched` -> "1" (post-ISR focal-plane mosaic dispatched)
  - `pipeline_config` -> AOS pipeline name ("AOS_DANISH",
    "AOS_BLITZ_BIN_2", etc.; always "AOS_LATISS" on LATISS)
- Workers write `{who}:finished:{det}` via atomic `HSET` (no races)
- Head node writes expected detectors and dispatch flags
- Completion check: `finished_detectors >= expected_detectors` (set ops)
- Hash is NOT deleted on completion — only removed from active set.
  TTL handles cleanup so async consumers (mosaic plotter) can still read it.

**Active exposures set:**
```
{instrument}-ACTIVE-EXPOSURES
```
- Type: SET (no TTL, self-heals via stale entry cleanup)
- Members: exposure IDs currently being tracked
- `SADD` by head node during fanout
- `SREM` by head node when all gathers for an exposure are dispatched
- Head node iterates this in `dispatchGatherSteps()` to find work
- If a member's tracking hash has expired, the head node removes the
  stale entry automatically

**Visit-level finished counter (STRING):**
```
{instrument}-{step}-{who}-VISIT_FINISIHED_COUNTER
{instrument}-{step}-{who}-VISIT_FAILED_COUNTER
```
- Integer counter (note: typo "FINISIHED" is intentional in the code)
- Incremented when step1b completes for a visit (global counter), and with
  `step1a` when a visit-level step1a completes, which is only the AOS blitz
  pipelines (`{instrument}-step1a-AOS-VISIT_FINISIHED_COUNTER`)

**Night-level rollup counter (STRING):**
```
{instrument}-{who}-NIGHTLYROLLUP-FINISHEDCOUNTER
```
- Integer counter for nightly aggregation completion

**Per-task counter (HASH):**
```
{instrument}-{taskName}-FINISHEDCOUNTER
{instrument}-{taskName}-FAILEDCOUNTER
```
- Fields: `{dataId_json}` -> count
- Used for per-task tracking within a pipeline
- Separate from the tracking hash — different abstraction layer

Post-ISR mosaic triggering does **not** use this per-task counter any more
— it uses the `_binnedIsr:{det}` / `_mosaicDispatched` fields on the
per-exposure tracking hash instead (see "PostISR Mosaic" below).

### 7. Visit Summary Stats (HASH with TTL)

```
{instrument}-VISIT_SUMMARY_STATS-{visit}
```
- Fields: `{detector}` -> JSON-serialized summary statistics dict
- TTL: **1.5 days** (129,600 seconds)
- Written by SFM workers after calibration
- Read by step1b to compute visit-level aggregates (median FWHM, etc.)

### 8. WEP Processing Results (HASH)

```
{INSTRUMENT_UPPER}_WEP_PROCESSING_RESULT
```
- Fields: `{visitId}` -> zernike count
- Reports wavefront processing completion to MTAOS system
- Written by the head node when it dispatches an AOS step1b (the count is
  the number of finished CWFS detectors), and by the blitz worker once its
  quantum completes (the count is the number of `zernikes` tables written,
  one per corner with any fits). A blitz pipeline configured not to write
  `zernikes` (`doZernikesOutput` off) announces nothing

### 9. ConsDB Announcements (HASH with TTL)

```
consdb-announcements-{dayObs}
```
- dayObs derived as `obsId // 100_000`
- Fields: `{instrument}-{table}-{obsId}` -> `1`
- TTL: **2 days** (172,800 seconds)
- Written when a ConsDB insert completes (in the live pods the insert runs
  on a background thread, so the announcement is published from that thread
  once the row actually lands, not when the write was queued)
- Other pods can poll/wait for results via `waitForResultInConsdDb()`
- Enables cross-pod coordination without direct communication

### 10. RubinTV Control Interface

**Control commands (STRING, consumed via `getdel()`):**
```
RUBINTV_CONTROL_RESET_HEAD_NODE     -> trigger head node restart
RUBINTV_CONTROL_AOS_PIPELINE        -> set AOS pipeline config
RUBINTV_CONTROL_AOS_FAM_PIPELINE    -> set AOS FAM pipeline
RUBINTV_CONTROL_VISIT_PROCESSING_MODE -> set visit mode (not yet implemented)
RUBINTV_CONTROL_CHIP_SELECTION      -> set focal plane pattern
RUBINTV_CONTROL_WITNESS_DETECTOR    -> set reference detector for AOS
```
- The two AOS pipeline controls take a pipeline name without its `AOS_` or
  `AOS_FAM_` prefix, e.g. `BLITZ_BIN_2` for `AOS_BLITZ_BIN_2`. A name that
  isn't a known pipeline is logged and ignored

**Readback keys (STRING):**
```
{control_key}_READBACK
```
- Set to command value on success
- Set to `"REJECTED_BETWEEN_PAIR!"` if rejected (e.g., mid-FAM-pair)
- RubinTV frontend polls these to confirm commands were processed

**Persisted-state keys (STRING):**
```
{control_key}_STATE
```
- Currently used for the two AOS pipeline controls
  (`RUBINTV_CONTROL_AOS_PIPELINE`, `RUBINTV_CONTROL_AOS_FAM_PIPELINE`)
- Holds the live selected value (e.g. `"AOS_TIE"`), written in lockstep
  with `_READBACK` whenever the value actually changes (`setControlState`)
- The command key itself is consumed with `getdel()`, so it cannot survive a
  restart; this key is the durable source of truth the head node reloads on
  startup (`restoreAosPipelinesFromRedis`) so a RubinTV selection persists
  across the routine head-node restarts instead of resetting to the default
- Restore cascade: persisted `_STATE` -> `_READBACK` (migrates selections
  made before `_STATE` existed) -> hard-coded `AOS_DANISH` default, validated
  against the known pipelines so a corrupt/stale value can never select an
  invalid pipeline. Restore re-asserts `_STATE` and `_READBACK` so memory,
  the persisted value, and the frontend display all agree (clearing any stale
  `"REJECTED_BETWEEN_PAIR!"` left on `_READBACK`)
- A rejection writes only `_READBACK` (`setControlReadbackMessage`), leaving
  `_STATE` untouched so the real value is what survives a restart

### 11. Head Node State

**Ignored detectors:**
```
{instrument}-HEADNODE-IGNORED_DETECTORS
```
- Value: CSV list of detector numbers not being processed
- Published by head node for frontend display

## Work Distribution Flow

### Dispatch (Head Node -> Workers)

When a new exposure arrives, the head node fans it out to workers. For
LSSTCam, this involves up to 189 imaging detectors (SFM) plus 8 corner
wavefront sensors (AOS), each dispatched to a dedicated worker pod.

**AOS fanout** (`doAosFanout`, always 8 CWFS detectors):
```
1. Initialize tracking (idempotent):
     SADD LSSTCam-ACTIVE-EXPOSURES {expId}
     HSET LSSTCam-TRACKING-{expId} _initialized 1
     EXPIRE LSSTCam-TRACKING-{expId} 216000
2. Write expected detectors under the actual who for this dispatch
   ("AOS" for non-calibration, "ISR" for calibration):
     HSET LSSTCam-TRACKING-{expId} {who}:expected "191,192,195,196,199,200,203,204"
3. Record which AOS pipeline is active:
     HSET LSSTCam-TRACKING-{expId} pipeline_config "AOS_DANISH"
4. For each CWFS detector:
     LPUSH AOS_WORKER-LSSTCam-001-{det} <payload JSON>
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
   If no replica has registered, the payload is dropped.
```

**SFM fanout** (`doDetectorFanout`, enabled imaging detectors):
```
1. Initialize tracking (idempotent, may already exist from doAosFanout):
     SADD LSSTCam-ACTIVE-EXPOSURES {expId}
     HSET LSSTCam-TRACKING-{expId} _initialized 1
     EXPIRE LSSTCam-TRACKING-{expId} 216000
2. Get enabled detectors from CameraControlConfig (up to 189)
3. Write expected detectors under the dispatch who (append=True so the
   calibration case, where doAosFanout has already written "ISR:expected"
   with the CWFS detectors, keeps those and unions in the imaging ones):
     HGET + merge + HSET LSSTCam-TRACKING-{expId} {who}:expected
4. For each detector, match to its dedicated worker via detector affinity:
     LPUSH SFM_WORKER-LSSTCam-001-{det} <payload JSON>
     HINCRBY _QUEUE-LENGTHS SFM_WORKER-LSSTCam-001-{det} 1
```

`who:expected` is keyed by the pipeline actually being dispatched —
"SFM", "AOS", or "ISR". It is **not** piggy-backed across pipelines:
binned-ISR production is tracked independently via the pipeline-agnostic
`_binnedIsr:{det}` fields (see "PostISR Mosaic" below), so the ISR
expected set only carries detectors that have a real ISR-pipeline
payload dispatched to them (calibration images).

**Detector affinity**: each PER_DETECTOR worker handles exactly one detector.
The head node finds the right worker by matching `detectorNumber` in the
`PodDetails`. It prefers a free worker, falls back to a busy one (the
payload queues), and errors if no worker exists for that detector at all.
On dispatch failure, the detector is removed from expected-detectors so it
won't block the gather step.

### Execution (Worker)

```
1. Worker calls announceFree():
     SET {queue}+EXISTS 1 EX 30
     DEL {queue}+IS_BUSY
2. BLPOP on queue (5 s timeout)
3. On payload received, calls announceBusy():
     SET {queue}+IS_BUSY 1 EX 900
4. Deserialize Payload, execute pipeline quanta
5. For each completed quantum:
     HINCRBY {instrument}-{taskLabel}-FINISHEDCOUNTER {dataIdNoDetector} 1
   Additionally, each ISR quantum (from ANY step1a pipeline) records that
   a binned post-ISR image has been produced for its detector:
     HSET {instrument}-TRACKING-{expId} _binnedIsr:{det} 1
6. After all quanta done, report detector-level completion:
     HSET {instrument}-TRACKING-{expId} {who}:finished:{det} 1
   or, for a payload with no detector (the blitz pipelines), visit-level:
     INCR {instrument}-step1a-{who}-VISIT_FINISIHED_COUNTER
7. Back to step 1
```

Note: step 5's per-task counter is written for every task label but is
not currently consumed by the head node — the post-ISR mosaic trigger
reads `_binnedIsr:{det}` from the tracking hash instead. The
`_binnedIsr:{det}` field is deliberately *not* who-keyed: every step1a
pipeline contains an ISR quantum, so the set of detectors that have
produced a binned ISR image is pipeline-agnostic. Step 6 writes to the
tracking hash under the specific dispatched `who`.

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
   a. Create step1b Payload with visit-level dataId (no detector dimension)
   b. For AOS: read pipeline config from tracking hash:
      HGET {instrument}-TRACKING-{expId} pipeline_config
      -> e.g. "AOS_DANISH", determines which step1b graph to use
   c. Enqueue to STEP1B_WORKER or STEP1B_AOS_WORKER
   d. Mark dispatched:
      HSET {instrument}-TRACKING-{expId} {who}:step1aDispatched 1
      HSET {instrument}-TRACKING-{expId} {who}:step1bDispatched 1
   e. If all whos with expected detectors are dispatched:
      SREM {instrument}-ACTIVE-EXPOSURES {expId}
   f. Dispatch downstream:
      - ONE_OFF_POSTISR_WORKER (always for SFM/ISR/AOS)
      - ONE_OFF_VISITIMAGE_WORKER (SFM, non-LATISS)
      - MOSAIC_WORKER for visit_image mosaic (SFM, non-LATISS)
      - RADIAL_PLOTTER (SFM, non-LATISS)
```

**Key subtlety**: each `{who}:expected` field only covers detectors
actually dispatched with that `who`. The SFM field covers only imaging
detectors, the AOS field covers only CWFS detectors, and the ISR field
is written only for genuine ISR-pipeline dispatches (calibration
images). Binned-ISR production from ISR quanta running *inside* SFM/AOS
pipelines is tracked separately via the `_binnedIsr:{det}` fields —
deliberately pipeline-agnostic, so we don't have to fake the ISR
expected set to make the post-ISR mosaic trigger fire.

### Post-step1b Worker-Initiated Dispatch

After the step1b worker finishes, it pushes directly to downstream pod
queues (no head node involvement). Each plotter dispatch picks one
free pod of the chosen flavor via `RedisHelper.getSingleWorker()` and
enqueues a minimal `Payload` carrying the visit-level dataId on that
pod's queue:

```
SFM step1b completion:
  HSET {instrument}-TRACKING-{expId} SFM:step1bFinished 1
  enqueuePayload(visit dataId) -> PSF_PLOTTER pod
  enqueuePayload(visit dataId) -> FWHM_PLOTTER pod
  enqueuePayload(visit dataId) -> ZERNIKE_PREDICTED_FWHM_PLOTTER pod
  INCR {instrument}-step1b-SFM-VISIT_FINISIHED_COUNTER

AOS step1b completion:
  HSET {instrument}-TRACKING-{expId} AOS:step1bFinished 1
  INCR {instrument}-step1b-AOS-VISIT_FINISIHED_COUNTER
```

### PostISR Mosaic (Pipeline-Agnostic Gather)

The post-ISR focal-plane mosaic fires when every detector that had *any*
step1a pipeline dispatched to it (SFM, AOS, or ISR) has produced its
binned ISR image. Because every step1a pipeline contains an ISR quantum,
binned-ISR production is tracked per-detector on the unified tracking
hash, with no `who` key — a single `_binnedIsr:{det}` field is set "1"
regardless of which pipeline the ISR quantum belonged to.

```
1. Each worker's ISR quantum, on success or failure:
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

3. allGathersDispatched() (used by dispatchGatherSteps and dispatch-
   PostIsrMosaic to decide whether to complete the exposure) will hold
   the exposure in the active set while _binnedIsr fields exist but
   _mosaicDispatched is unset. LATISS never writes _binnedIsr fields, so
   the gate is a no-op there.
```

## Timeout Summary

| Key Pattern | TTL | Purpose |
|------------|-----|---------|
| `+EXISTS` | 30 s | Worker heartbeat |
| `+IS_BUSY` | 900 s (15 min) | Safety net for hung workers |
| `TRACKING-{expId}` | 216,000 s (2.5 days) | Unified per-exposure tracking |
| `ACTIVE-EXPOSURES` | None (self-heals) | Active exposure enumeration |
| `VISIT_SUMMARY_STATS` | 129,600 s (1.5 days) | Per-visit stat retention |
| `consdb-announcements` | 172,800 s (2 days) | Cross-pod result signals |
| `DEQUE_TIMEOUT` (blpop) | 5 s | Worker queue poll interval |

## Design Patterns

1. **Heartbeat + Busy flag**: Two-key health system. `+EXISTS` (30 s TTL,
   continuously reasserted) proves the pod is alive. `+IS_BUSY` (15 min
   safety TTL) prevents double-dispatch. Together they let the head node
   distinguish "free", "busy", and "dead" workers.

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
   completion — only removed from the active set — so async consumers
   (mosaic plotter) can still read it until TTL expiry.

4. **Atomic control consumption**: RubinTV control commands use `getdel()`
   for atomic read-and-delete, ensuring each command is processed exactly once.
   Readback keys confirm processing to the frontend.

5. **ConsDB announcements**: Instead of polling the database, pods announce
   results in Redis. Other pods that need those results can wait on the
   announcement key. This is much faster than polling ConsDB directly.

6. **Append-only history**: The butler watcher list is append-only and
   checked on startup to prevent reprocessing exposures that were already
   seen in a previous pod lifecycle.

7. **Per-dayObs grouping**: ConsDB announcement keys are grouped by dayObs
   so old announcements naturally expire together.
