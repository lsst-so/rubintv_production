# Testing Guide

## Type Checking (mypy)

`mypy` is the type checker for this repo. Pre-commit doesn't run it, and the
GitHub workflow only does after a long image build (see
[GitHub Workflows](#github-workflows)), so it must be run by hand on any Python
change before a task is considered done.

```bash
source ~/stack.sh && . ~/setup_packages.sh && mypy
```

Run from the repo root with no arguments: `mypy.ini` sets
`files = python/, scripts/, tests/`, which covers the whole package plus
scripts and tests, apart from `uploaders.py`, which is excluded. Passing a
specific path (e.g. `mypy python/...`) will miss errors in the paths you didn't
name.

The stack must be sourced (see the `rapid-analysis-lsst-stack` skill) —
without it, mypy cannot resolve sibling `lsst.*` imports and reports a flood
of spurious missing-import errors.

If a new third-party package lands in `lsst.*` that mypy can't find stubs
for, add an `[mypy-<package>]` block with `ignore_missing_imports = True` to
`mypy.ini` rather than suppressing errors at call sites.

## Unit Tests (`tests/`)

Run with pytest. Some tests require a live Butler connection (only available on
`staff-rsp` or `rubin-devl` hosts) and are skipped otherwise, including on
GitHub, so pipeline graphs are only tested when someone runs `test_pipelines.py`
at USDF. That needs `RAPID_ANALYSIS_LOCATION=usdf_testing`, and your own copy of
the [test collections](#test-collection-setup).

Run the full suite in parallel via pytest-xdist (one worker per logical CPU);
serial is only worth it when you're running a single targeted file:

```bash
source ~/stack.sh && . ~/setup_packages.sh && pytest tests/ -q -n logical
```

### Test Files

| File | What it tests | Butler needed? |
|------|---------------|----------------|
| `test_utils.py` | Environment/instrument/filter/AOS helpers across `predicates`, `parsers` and `formatters` | No |
| `test_timing.py` | `BoxCarTimer` (lap timing, statistics, pause/resume) — uses a fake clock for determinism | No |
| `test_performance.py` | AOS timing and Gantt plots: legend markers, the blitz stage bar, and plotting replayed runs (CI, reprocessing) from their processing start | No |
| `test_processingControl.py` | `CameraControlConfig` (focal plane detector patterns) and head-node logic: the pipeline lists and calibration pipelines, AOS selection restore, blitz dispatch, step1b worker choice | No |
| `test_podDefinition.py` | `PodDetails` construction, queue name round-trips | No |
| `test_payloads.py` | `Payload` construction, equality, JSON round-trip | Partially |
| `test_metadataService.py` | `TimedMetadataServer` shard merging, NaN sanitization | No, but skipped off-site as it needs a real uploader |
| `test_s3_uploader.py` | `S3Uploader` using moto (mock AWS) | No |
| `test_exposureLogUtils.py` | `getLogsForDayObs` with mocked HTTP responses | No |
| `test_redisKeys.py` | Pure Redis key-construction helpers in `redisKeys.py` | No |
| `test_aosUtils.py` | `parseDofStr` | No |
| `test_consdbUtils.py` | `consdbUtils` mappings, helpers, and the async background-write path | No |
| `test_clusterManagement.py` | Dataclasses in `clusterManagement.py` | No |
| `test_workerSets.py` | `WorkerSet` registry helpers | No |
| `test_pipelines.py` | Full pipeline graph generation and validation | Yes |
| `test_locationConfig.py` | `LocationConfig` accessors and dispatch helpers, against a fixture YAML dict; that every site's config file has the same keys | No |
| `test_resources.py` | `getBasePath` per-site URI / endpoint selection | No |
| `test_shardIo.py` | Shard write / read / delete helpers (uses `tmp_path`) | No |
| `test_timedServices.py` | `deep_update` recursive dict merge | No |
| `test_exposureProcessingInfo.py` | `ExposureProcessingInfo.fromRedisHash` parsing and predicates | No |
| `test_redisUtils.py` | `RedisHelper` lifecycle / queueing / tracking, against `fakeredis` | No |
| `test_pipelineRunning.py` | Worker helpers: step1a completion reporting (per-detector vs visit-level, against `fakeredis`), blitz calib cache sizes and MTAOS counts, cp_verify skipping, Sasquatch fields | No |
| `test_allSky.py` | The all-sky stills and movie, end to end. Needs ImageMagick and ffmpeg, and fails without them | No |
| `test_externalImports.py` | That what donut_viz and ts_wep import from this package keeps its names and arguments | No |
| `test_fixtureExposures.py` | The shared fixture exposures: ID parsing, and agreement with `makePlotFile` and the calibration pipelines | No |
| `test_highLevelTools.py` | ConsDB quicklook table checks and the package-version backfill | No |
| `test_packageVersions.py` | Version scraping and the Dockerfile cross-check, including that the real `Dockerfile` parses | No |
| `test_startupChecks.py` | Sentry environment and integration setup | No |
| `test_view_ci_logs.py` | The helpers in `tests/ci/view_ci_logs.py`, against captured and synthetic logs | No |

### Test Data

- `tests/data/sampleExpRecord.json` - sample Butler exposure record
- `tests/data/butlerDimensionUniverse.json` - Butler dimension configuration
- `tests/data/LATISS_raw_2023101100291.json` - LATISS raw exposure metadata
- `tests/data/all_sky/` - all-sky camera images
- `tests/data/ci_logs/`, `tests/data/ci_logs_synthetic/` - CI suite logs, kept
  byte-exact (pre-commit's whitespace fixes skip them)
- `tests/files/test_file_0001.txt` - test file for S3 uploader

### Mocking Patterns

- **S3**: `moto` library (`mock_aws()` context manager) for full S3 simulation
- **HTTP**: `responses` library (`@responses.activate`) for REST API mocking
- **Butler**: conditional skip with `@unittest.skipIf(NO_BUTLER, ...)` when
  Butler is not available
- **Redis**: `fakeredis` (`fakeredis.FakeStrictRedis()`) for in-memory Redis
  in unit tests. Patch `lsst.rubintv.production.redisUtils.redis.Redis` with
  a side-effect that returns a fakeredis client, then construct
  `RedisHelper(butler=None, locationConfig=None)` — see
  `tests/test_redisUtils.py` for the fixture pattern. The CI suite still
  uses a real Redis server for end-to-end coverage.

### Import Style

Put **all** imports at the top of the test module — do **not** defer them
into function or method bodies unless it is absolutely unavoidable (e.g. a
genuine import cycle that has no other fix). This applies even to imports
that only a couple of tests use, and even to ones that pull in heavy
machinery (a Butler, the dimension universe, sample-data fixtures) and so
add to import time.

The reasoning is deliberate: if an import can ever fail at runtime — a
missing data fixture, a moved symbol, a broken transitive dependency — we
want that failure surfaced **upfront, at collection time**, where it is
loud and unambiguous, rather than hidden inside the one test that happens
to exercise it. A module-level import that breaks fails the whole file
immediately and obviously; a deferred import that breaks looks like a test
failure in a single unrelated-looking test. The increased import time is a
price worth paying for that early, honest failure.

(For example, `getSampleExpRecord` in `test_redisUtils.py` is imported at
module scope even though only two tests use it — see the third-party
import group at the top of that file.)

## GitHub Workflows

`.github/workflows/build_and_push.yaml` runs on PRs to `main`, pushes to it,
and tags. It builds the pod image, pushes it, and then runs `mypy` and the unit
tests inside it. So a failure turns the check red, but the image is already
there to deploy. A second job checks the
[Dockerfile pins](#package-version-validation). `mypy-coverage.yaml` annotates
the PR with any missing type annotations, but never fails it.

Nothing on GitHub runs `flake8`, `black` or `isort`, only pre-commit locally.
The lint and formatting workflows in the top-level `workflows/` directory are
outside `.github`, so never run.

## CI Integration Suite (`tests/ci/`)

The CI suite is a custom test framework (not pytest) that spins up a real Redis
server and runs actual processing scripts as subprocesses. It validates the
full distributed system and pipelines end-to-end, including all work
distribution, payload handling, and S3 uploads (mocked). It can only run at
USDF, and is started by hand.

### Entry Point

```bash
python tests/ci/test_rapid_analysis.py -l <label_name>
```

Before running it, know that:
- It won't start on a host with fewer cores than round 1 has scripts, or one
  where any `redis-server` is running, even somebody else's
- It deletes the previous run's output: `config_usdf_testing.yaml`'s
  `plotPath`, the S3 scratch area, and the copies of the plots in
  `~/public_html/ra_ci_automated_output/`
- The paths in `config_usdf_testing.yaml` are in one user's home directory

### Architecture

The CI suite has its own mini-framework:

- **`TestConfig`** - centralized config (timeouts, Redis port, test scripts)
- **`TestRunner`** - runs the phases and checks in order
- **`RedisManager`** - starts/stops a local Redis server on port 6111, and
  checks Redis (and the blitz outputs) at the end
- **`LogManager`** - creates timestamped log directories under `ci_logs/`,
  with `latest` linked to the newest
- **`ProcessManager`** - launches test scripts as `multiprocessing.Process`
- **`ResultCollector`** - aggregates pass/fail results

The scripts are forked from the suite's own process after it calls
`disable_implicit_threading()`, so, like the pods (whose Dockerfile sets
the thread variables), they run numpy's BLAS and OpenMP single-threaded
rather than each sizing its thread pools to the whole node.

### Package Version Validation

At startup the suite scrapes the versions of the tracked science packages —
git tags/SHAs for the checkouts (`ts_wep`, `donut_viz`, `rubintv_production`,
`tarts`, `summit_utils`, `ts_aos_ai`, located via their `*_DIR` env var) and
the installed distribution version for `danish` (conda-installed, no env
var) — and
cross-checks them against the refs pinned in the `Dockerfile` (`ARG
<name>_ref` for the git packages, the `name=version` conda spec for `danish`).
A git package matches its pin if both name the same commit in its checkout,
so a new weekly tag on an unchanged commit (which `git describe` then
reports) is not a mismatch.
The stack is scraped, recorded with each image's package versions and
checked the same way: its version is the release tags (`w_*`, `d_*` or `v*`)
of the set-up `lsst_distrib`, which must include the Dockerfile's
`STACK_TAG`, the scipipe image the pods are built from.

- A mismatch on one of these packages prints a loud bold-red banner up
  front and is shown again, scarily, in a version summary printed beneath the
  test results at the end. This is **not** a CI failure, since the tests can
  pass before the Dockerfile pins are bumped, but the banner says plainly that
  the combination can't run on BTS or the summit as-is: everywhere except the
  CI location (`usdf_testing`, where it only warns) the head node raises
  `PackageVersionMismatchError` at startup on the same mismatch.
  `rubintv_production` is excluded (it tracks a SHA under development and has
  no pin).
- A package whose version can't be determined **is** a hard failure: a missing
  `*_DIR` env var (a git package isn't set up), an unimportable `danish`, or an
  `lsst_distrib` that isn't set up or has no release tag means the running
  environment is broken, so the run goes red.

To check just the package versions, without running the suite, use
`python tests/ci/test_rapid_analysis.py -p`. It prints the same version
summary and exits non-zero unless every pinned package matches and every
version could be determined, so pins can be adjusted until it passes.

The image is always built from the Dockerfile pins as written. A ticket that
needs an unmerged change in a dependency pins that repo's branch or SHA in its
`ARG <name>_ref` while under development. Prefer a SHA: the build cache keys
each checkout layer on the ref string, so new commits pushed to a pinned
branch can be silently missed by a rebuild. (Not for `ts_aos_ai_ref`, which has
to be a branch or tag, as it goes to `git clone --branch`.) The `Dockerfile
pins are tags or SHAs` job in `.github/workflows/build_and_push.yaml` fails
while any `*_ref` is neither a commit SHA nor a tag of the repo the Dockerfile
clones it from, so a branch pin shows up red on the PR until it is replaced
with one. The job is separate from the build, so the image is still built and
pushed.

### Test Phases

Each phase runs for its whole duration. The pods' scripts never exit, so what
is still running at the end is terminated, and counts as passing.

**Phase 1: Meta Tests** (30 s)
Small scripts validating the test framework itself:
- `meta_test_runs_ok.py` - verifies process management works
- `meta_test_raise.py` - verifies exception capture
- `meta_test_sys_exit_non_zero.py` - verifies exit code handling
- `meta_test_patching.py` - verifies patching of the current dayObs
- `meta_test_logging_capture.py` - verifies log capture
- `meta_test_s3_upload.py` - verifies uploader mock
- `meta_test_debug_config.py` - verifies lsstDebug patching
- `meta_test_env.py` - verifies env vars and Redis lifecycle

**Phase 2: Round 1** (900 s / 15 min)
Full pipeline execution, with nearly every pod:
- For both LATISS and LSSTCam, the head node, SFM workers, step1b workers and
  one-off workers
- LATISS's dedicated AOS worker (detector 0), for the WEP monolith pair
  processing
- 18 SFM detectors for LSSTCam (90-98, 144-152)
- LSSTCam's 8 AOS workers, step1b AOS workers, guider analysis, and the mosaic,
  PSF, FWHM, predicted FWHM and radial plotters
- The drip feeder, `drip_feed_data.py`, see [Data Feeding](#data-feeding)
- One LSSTCam `AOS_BLITZ_WORKER`, run with `LIMITS_CPU=8` like the summit
  pods (via the per-script `env` on `TestScript`)
- Real Butler queries against test data
- Test exposures, defined once in `tests/fixtureExposures.py` (shared with
  the unit tests) as full exposure ids, so nothing assumes they share a
  night: LSSTCam 2025111500226 (SFM), 2025111500227+228 (FAM CWFS pair),
  2026070200203 (bias), 2026070200201 (dark), 2026070200192 (flat),
  2025111500229 (SFM, with its AOS run through `AOS_BLITZ_BIN_2`); 226's
  AOS also runs `AOS_BLITZ_SHADOW_BIN_2`, the CI site's shadow. The
  calibs are deliberately from a much newer night than the on-sky images,
  because older raw headers lack information cp_verify needs
- The butlers are the `+sasquatch_dev` ones, so metric bundles really are
  published to the USDF dev Sasquatch, tagged `dataset_tag=rapid_analysis_ci`
  (set in `setup_environment()`) so they can be filtered out
- Every expected plot path, visit id and query is built from the
  `FixtureExposure` objects in `tests/fixtureExposures.py` (which derive
  dayObs and seqNum from the exposure id), never from hard-coded numbers

**Result checks** (all must pass):
- every script exits cleanly, or is still running at the end of its phase
- the expected plots exist, and aren't suspiciously small. An unexpected plot
  only warns
- the Redis step1b counters and MTAOS Zernike counts match, and there are no
  `FAILED` keys
- LATISS's CWFS pair produced its AOS outputs
- the blitz and calibration checks described next

`check_calib_step1b_datasets()` checks for every step1b output of each
calibration exposure's pipeline in the CI output run (the dataset types are
read off the pipeline graphs). It also fails outright if the fed exposures
do not include a bias, a dark and a flat, so all three calibration
pipelines are always exercised. Each step1b's metric bundles and plots
are compared with the hand-kept `CALIB_STEP1B_ANALYSIS_OUTPUTS`: an
expected one the pipeline doesn't write fails, and one that isn't
listed warns. Flats write plots but no metric bundle until DM-52068.
The dataset check exists because a step1b whose inputs never landed
builds an empty quantum graph and "finishes" with nothing written, which
no other check can see.

`_check_lsstcam_blitz()` checks the two images that go through blitz, 226's
shadow and 229, looking only in the current run's collection:
- two visit-level `step1a`/`AOS` finished, and blitz wrote results for no
  other visit
- `donutBlitzCornerResults` holds a successful fit with finite Zernikes on
  every corner. A corner without one names its sensors' errors, such as a
  cutout worker killed at its unit timeout, and a cutout slower than
  ts_wep's default `unitTimeout` warns
- the three blitz plots are there, read back as PNG artifacts through
  `butler.getURI`, as the `Plot` storage class can't be read with
  `butler.get`
- 229 has `aggregateAOSVisitTable{Raw,Avg}`
- `BLITZ_WRITES_ZERNIKES` in `test_rapid_analysis.py` follows the blitz
  pipeline's `doZernikesOutput`: on, 229 must have its four extra-focal
  `zernikes` and an MTAOS Zernike count of 4; off, it must have neither

Each blitz visit's per-sensor cutout timings, from the results table's meta,
print beneath the test results. That a shadow writes nothing the selected
pipeline writes is checked on its graph, in `test_pipelines.py`.

**Phase 3: Round 2** (200 s)
`runPerformanceMonitor.py` only, once round 1's pods are gone. It makes the
`timing_diagram` and `aos_timing` plots, from the payloads the drip feeder
queued for it during round 1.

### Data Feeding

`drip_feed_data.py` feeds the test exposures into Redis, while the pods run:
1. Initializes Butler and RedisHelper
2. Waits for SFM workers, the head node and the blitz worker to come
   online (the in-focus image's shadow payload is dropped if there is no
   blitz worker)
3. Pushes exposures to Redis with specific ordering and delays:
   - The intra-focal FAM image first (it must arrive before the extra-focal)
   - Then the bias, dark and flat, the in-focus SFM image, and the
     extra-focal FAM image
   - 2 s delays between pushes
   - Each LSSTCam exposure is also queued for the performance monitor
4. Switches the AOS pipeline to blitz the way RubinTV does, then pushes the
   blitz image (`LSSTCAM_BLITZ`): once the head node has popped every other
   image, sets `RUBINTV_CONTROL_AOS_PIPELINE` to `BLITZ_BIN_2`, waits for
   the head node's readback to show `AOS_BLITZ_BIN_2`, then pushes it
5. Also tests LATISS:
   - its on-sky fixture exposure (2024081300632, exercises SFM)
   - its CWFS intra/extra pair (2026062500012+13, pushed intra first; the
     extra-focal image landing triggers the `AOS_LATISS` WEP monolith
     processing of the pair). The final checks assert the AOS detector
     finished in the tracking hash and that `zernikes`, `donutStampsExtra`
     and `donutStampsIntra` landed in the butler for the extra-focal visit

### Redis in CI

- Real Redis server started on `127.0.0.1:6111` with password `redis_password`
- `FLUSHALL` once, before round 1. Round 2 and the final checks use what
  round 1 leaves behind
- All S3 uploaders are mocked via `MockUploader` (tracks uploads without I/O).
  The S3 scratch area, which the mosaics are made through, is real

### Log Analysis

After a CI run, use the interactive log viewer:

```bash
python tests/ci/view_ci_logs.py
```

Features:
- Browse test runs, newest first
- View individual pod logs
- View all the tracebacks, with context, or all the warnings
- Find logs by name, which includes the script and PID
- Search for a string

### Test Collection Setup

`tests/createUnitTestCollections.py` builds the collections that
`test_pipelines.py` needs, replacing any you already have. There is one RUN per
pipeline, at `u/$USER/RAPID_ANALYSIS_CI/<pipeline>`. The CI suite doesn't use
them.
- Sets `RAPID_ANALYSIS_LOCATION=usdf_testing`
- Runs pipelines in parallel via `ThreadPoolExecutor`
- Creates collections for: FAM, AOS (including the blitz pipelines and
  their shadows), SFM, ISR, calibration pipelines (LSSTCam), plus `AOS_LATISS`
  (the LATISS WEP monolith, run on the CWFS pair 2026062500012+13)
- Passes each pipeline's `PipelineComponents.overrides` to `pipetask` as
  `-c` options, so the collections are made with the same configs the pods
  build (e.g. the blitz binning)
- Turns off every `doRubinTVUpload` in the pipelines, so that running it
  neither uploads plots nor writes them where the CI looks for its own
- The calibration pipelines are run with both their step1a labels (cp_verify
  ISR plus the per-detector verify task) so that the collections hold the
  inputs the calib step1b tests (`testCalibPipelinesStep1b`) build their
  graphs from; the fixture exposures are `CALIB_EXPOSURES` in
  `tests/fixtureExposures.py`, shared with `test_pipelines.py` and the CI
- The step1b tests pin their input collections to the pipeline's own test
  collection and first check it holds the step1a products the step1b
  consumes, failing with a "rebuild the collections" message rather than an
  empty graph if it doesn't. Without that a stale collection shows up as a
  bare `0 != 1` quanta count, and a test could pass by finding outputs the CI
  happened to leave in the output chain instead
- Only needs to be rerun when outputs change

## Key Testing Notes

- The CI suite uses real Butler and real (local) Redis, but mocked S3 uploaders
- Pipeline tests (`test_pipelines.py`) are the most comprehensive unit tests
  but require a Butler connection. They cover step1a of every LSSTCam pipeline,
  step1b of the calibration and paired CWFS pipelines, and `AOS_LATISS`
- `CameraControlConfig` tests validate the detector counts of its selections,
  though not the named patterns (no external dependencies needed)
- The CI suite validates the full head-node-to-worker flow including Redis
  queue dispatch, payload serialization, and task completion tracking
