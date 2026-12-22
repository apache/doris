# jemalloc

BE, Cloud, and the native allocator-hook tests build jemalloc 5.4.0 with
CMake ExternalProject. The version and SHA256 are pinned in CMakeLists.txt.
No jemalloc headers or archives from thirdparty/installed are used.

The ExternalProject runs upstream configure and GNU make out of source. It
preserves Doris's `je` public-symbol prefix, static PIC library, heap profiling,
Linux GNU libunwind backend, and 64KiB allocator pages on ARM64. The hook patch
omits jemalloc_mangle.h from the generated public header for Doris's malloc hooks.
macOS retains its previous profiler backend. ASAN/tcmalloc builds skip jemalloc.

ExternalProject keeps its downloaded archive, sources, objects, installation,
and completion stamps inside each CMake build directory. Incremental builds
reuse those files and do not rebuild jemalloc.
Compiler launchers (including ccache) are passed to
configure. `build.sh` and `run-be-ut.sh` pass their job count to
`JEMALLOC_BUILD_JOBS`.

The second patch backports [jemalloc #2996](https://github.com/jemalloc/jemalloc/pull/2996)
from upstream commits `fad15aaf` and `62b1a279`. Its boot-time mapping keeps CPU
IDs within the automatic arena range, including CPUs added after startup.
This also protects the dedicated arena used at the 64 MiB oversize threshold.

It also backports [jemalloc #3006](https://github.com/jemalloc/jemalloc/pull/3006)
from upstream commit `c42af462`. When selecting a per-CPU arena, jemalloc checks
the current CPU even if the same thread last used the arena. This lets a thread
that moved to another CPU pick the new CPU's arena on a thread cache refill.
Remove the per-CPU patch once the release includes both upstream fixes.

To restore the previous oversize allocation policy, change only
`oversize_threshold:67108864` to `oversize_threshold:0` and restart the service.

- BE reads `JEMALLOC_CONF` from `be.conf`. An existing explicit zero still applies.
- Cloud's launcher (`cloud/script/start.sh`, packaged as `ms/bin/start.sh`)
  overwrites `JEMALLOC_CONF` after reading the environment and configuration.
  Change the value in the launcher's `export JEMALLOC_CONF` line.

To exercise a sparse CPU mask, choose an allowed nonzero CPU (here 27) and run
`taskset -c 27 bash run-be-ut.sh --jemalloc-hook --run --filter='JemallocArenaTest.*' -j 1`.
The test checks that ordinary allocations use arena 0 and 64 MiB allocations
use arena 1.

To upgrade, update the version and SHA256, check both patches against the source,
and run `bash run-be-ut.sh --jemalloc-hook --run -j 8`, followed by a BE build with
jemalloc enabled and heap-profile collection. A patch change selects a fresh
source tree. Configure options and compiler changes invalidate the configure
step; an unchanged invocation reuses the completed build.
