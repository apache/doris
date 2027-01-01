# AGENTS.md — BE unit tests

Scope: `be/test/` (`doris_be_test`). How to write, review and run BE unit tests so that each test
passes whatever ran before it in its process, on Linux and macOS, and the tests stay fast to build
and run. Repository-wide rules are in the root `AGENTS.md`, BE compile-time rules in `be/AGENTS.md`.

## How the tests run

`./run-be-ut.sh --run -j N` builds with N jobs, then runs up to N `doris_be_test` processes at a
time (`build-support/run-be-ut-parallel.py`), each on a batch of whole suites chosen from recorded
times and memory; every worker has its own working directory, `DORIS_HOME` and `TMPDIR`. `-j 1`,
`GTEST_REPEAT` or a filter naming one suite runs a single process (`./run-be-ut.sh -h`). Which tests
share a process with a test, and in what order, changes from run to run: no test may depend on it.

Before a test change is done, run the suites it touches four ways:

- alone in a new process: `--run --filter='Suite.*'`;
- among other suites: `--run -j N` with a filter naming several suites, or the full run;
- shuffled: `GTEST_SHUFFLE=1 GTEST_RANDOM_SEED=<n>` (the same seed gives the same order again);
- twice in one process: `GTEST_REPEAT=2`.

A parallel run lists each failure with its log in `<build>/gtest_output/parallel/`, which shows the
suites that ran before it in that process. Bisect them with `-j 1` to find the one that leaks into
it; filtering keeps their relative order, also when shuffled with the same seed.

A test that fails only alone, after certain tests, shuffled, repeated or under load has a real
defect, in the test or in the code under test: find the leaked state or the race and fix it there,
in product code if that is where it is. No retries, longer sleeps, `DISABLED_`, looser assertions
or special cases in the runner, and never trade coverage (assertions, boundary cases, sanitizer
checks) for speed or stability.

## Process-wide state

- **Put back what you install.** ExecEnv members (storage engine, `FileCacheFactory`, caches,
  `TmpFileDirs`, executors, thread pools), signal handlers, allocator hooks, `SyncPoint` callbacks
  and environment variables reach every later test in the process. A fixture that replaces one
  restores the previous value, not null, in TearDown and in reverse dependency order: background
  threads and executors first, then the engine, then what they used. Never leave a destroyed
  object installed or destroy one you did not install; install your own
  (`test::ScopedTmpFileDirs`). Clear only the sync point callbacks you set.
- **Do not rely on what earlier tests left.** If the code under test needs a process-level object
  that `doris_be_test` does not create, such as a `FileCacheFactory`, the fixture installs its own
  or declares config that avoids it. No test may start a JVM; mock the seam.
- **Process-level caches outlive the test** (segment, page, tablet schema and FD caches, metrics,
  bvars, function-local statics in mocks). Keep their keys unique per test: take rowset ids from
  the engine or a generator, not constants, and never rewrite a file at a path already read. Never
  modify an object a shared cache handed out, compare process-wide counters as deltas, and keep
  mock state in members.
- **A fatal assertion in a helper returns only from the helper**; the caller goes on with
  half-built state. Call such helpers through `ASSERT_NO_FATAL_FAILURE`, or return a `Status`.

## Config

Outside the declarations below, never assign `config::xxx` in a test or save and restore it. Every
test starts from the same config; change it only through `testutil/test_config.h`:

- `DORIS_TEST_SUITE_CONFIG(Suite) { config::x = v; }` for all tests of a suite and
  `DORIS_TEST_CONFIG(Suite, Test) { ... }` for one test. The suite's applies before
  `SetUpTestSuite`, the test's before its fixture is constructed, so objects that read config when
  built see the values.
- `test::set_config(config::x, v)` to change a value in the middle of a test;
  `test::expect_config_change(config::x)` when the code under test changes config itself;
  `test::on_config_reset(fn)` for state that follows config only when refreshed.

Any other write, also in `SetUpTestSuite`, `SetUp` or `TearDown`, is undone and fails the run
(`DORIS_UT_CONFIG_STRICT=0` only reports it, for local debugging). Values pass the config
validators: use values that production accepts.

## Files, ports and the machine

- Write only in a directory named after the suite below the working directory (such as
  `./ut_dir/<suite>`) or in a unique temporary directory (`test::ScopedTempDirectory`, which honors
  `TMPDIR`). The working directory is the repository root, or a worker directory that links to its
  tracked entries, so never write under `be/`, `regression-test/` or another tracked path, to a
  fixed absolute path, or to a build directory named in the code. Golden files are inputs;
  regenerate them only in an explicit mode such as `--gen_out`.
- Listen on port 0 and read the bound port; never use a fixed port.
- Assume nothing about the machine: simulate disk usage with `io::ScopedSimulatedDiskUsage`
  (`doris_be_test` simulates 50%), and do not depend on free inodes or memory, the core count, the
  time zone, `/proc`, exact libm results, the C++ library (libc++ with Clang, libstdc++ with
  GCC) or external services (use a local mock).

## Waiting

- **No fixed sleep as synchronization.** Wait for the event (latch, condition variable, future,
  callback, `SyncPoint::load_dependency`) or poll the condition. A sleep is too long on an idle
  machine, too short under parallel load, and a signal can cut it short. Bound every wait, and
  make a callback that holds a background thread release it when the test fails early, so a
  failure does not become a hang.
- Wait until a component that starts asynchronously is ready before using it, such as a new file
  cache (`get_async_open_success()`).
- To assert on timing, inject a known delay at a `TEST_SYNC_POINT` in the timed section and assert
  a lower bound; timers tick in microseconds on macOS, so a short section can time as 0.

## Speed

- The suite is the unit of scheduling: the longest suite bounds the wall time of a parallel run,
  and a suite that needs 2 GB or more runs alone. Keep suites short; move an independent slow or
  memory-heavy test into a suite of its own.
- Use the smallest input that still crosses the boundary under test, check results directly
  instead of serializing everything, and reuse expensive objects. A test that takes seconds
  usually sleeps or processes more data than its boundary needs; gtest prints each test's time.
- Keep `main()` (`testutil/run_all_tests.cpp`) and global `::testing::Environment`s cheap, and
  start services on first use: they run in every test process, including each parallel batch
  and every `threadsafe` death test.

## Building

- Test sources compile in unity batches of up to four files from one directory
  (`ENABLE_BE_UT_UNITY`, default ON), where file-scope names (helpers in anonymous namespaces,
  `static` functions, constants, mocks, `using` declarations, macros) meet the batch's other
  files. Name them after the file or put them in a namespace named after it, `#undef` file-local
  macros, give every test header `#pragma once`, and include what you use so that the file also
  compiles alone (`ENABLE_BE_UT_UNITY=OFF`). Adding a file regroups its directory, so a clash can
  surface between files you did not touch. `BE_UT_UNITY_SKIP` in `be/test/unity.cmake` is the
  fallback for files that cannot be batched, such as those including a be/src `.cpp` or
  rewriting access specifiers.
- A test that `#include`s a be/src `.cpp` also needs that file opted out of unity batching via
  `doris_skip_unity_inclusion` in its owning `be/src/.../CMakeLists.txt`; configure checks this
  (`build-support/check-unity-skip-coverage.py`) and names the entry. Prefer testing through
  headers.
- Shared test helpers (`testutil/`, mocks) are included by hundreds of tests: keep their headers
  light, with bodies and heavy includes in a `.cpp`, as for hub headers in `be/AGENTS.md`.
- Tests compile with `-fno-access-control` and may use private members directly.
