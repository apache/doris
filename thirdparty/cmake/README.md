# Third-party wrappers (`thirdparty/<lib>-cmake/CMakeLists.txt`)

Every C/C++ library Doris links is built from source by one `<lib>-cmake`
directory under `thirdparty/`, inside the same CMake/Ninja graph as the Doris
targets. This file is the contract every wrapper follows.

## How a wrapper is loaded

`thirdparty/CMakeLists.txt` loads each `<lib>-cmake/CMakeLists.txt` via
`add_subdirectory(... EXCLUDE_FROM_ALL)` in the dependency order of its
`TP_LIBS` list, giving each library its own isolated directory scope:

- Local variables do not leak between wrappers.
- Targets defined by earlier wrappers are visible; link against them by their
  Doris names (`libz`, `zstd`, `crypto`, `openssl`, `protobuf`, ...).
- Do not change global properties outside your target unless genuinely required
  for an isolated sub-build. Use `target_compile_options`,
  `target_compile_definitions`, `target_include_directories`.

## Flags you get for free

`cmake/build_mode.cmake` decides, per `CMAKE_BUILD_TYPE`
(`RELEASE DEBUG ASAN ASAN_UT LSAN UBSAN TSAN MSAN`), the optimization level,
the sanitizer flags, the ISA flags, `-fPIC`, `-fno-omit-frame-pointer` and
`-w`. Do not add `-O*`, `-g`, `-fsanitize*`, `-march`, `-Werror` yourself. If a
library genuinely needs an exception (e.g. code that must never be
instrumented), add it per target and explain why in a comment.

Clang builds on Linux compile all C++ against the libc++ built by
`libcxx-cmake`, which `MSAN` and `TSAN` also instrument; that is transparent to
a wrapper.

## Targets

- Define targets under **exactly** the names Doris links: see
  `be/cmake/thirdparty.cmake`, `cloud/cmake/thirdparty.cmake` and
  `be/CMakeLists.txt` (`Boost::*`, `absl::*`, `hadoop_hdfs`, ...). If the real
  target has another name, add the Doris name with `tp_alias()`.
- Express real dependencies with `target_link_libraries(... PUBLIC|PRIVATE ...)`
  (e.g. `curl` -> `openssl crypto libz`), so a static link resolves in order.
- Header-only libraries are `INTERFACE` targets.

## Code generators

Define the executable in its thirdparty component. Use
`COMMAND "$<TARGET_FILE:protoc>"` and `DEPENDS protoc` in build rules.
The executable becomes available during the build, so configure-time
generation cannot rely on it. Cross compilation is unsupported.

The native build configures thirdparty, gensrc, BE and Cloud in one graph.
Like brpc, gensrc uses `tp_protobuf_generate` to run the in-tree `protoc`.
Thrift rules depend on `thrift_compiler`. Both generate C++ under
`<build>/gensrc/gen_cpp`, shared by BE and Cloud in a combined build.

Maven and the gensrc Makefiles use the executables staged by
`thirdparty_codegen` in this checkout's `thirdparty/installed/bin`.
Run `bash generated-source.sh --java` to prepare them without BE or Cloud.
`DORIS_THIRDPARTY` selects the source cache only for this build.

## Headers

Doris includes third-party headers through `${THIRDPARTY_DIR}/include`
(`TP_INCLUDE_DIR`), which mirrors the layout of the old prebuilt
`thirdparty/installed/include` exactly: `<lz4/lz4.h>`, `<snappy/snappy.h>`,
`<jemalloc/jemalloc.h>`, `<brpc/...>`, `<arrow/...>`. Stage the same public
headers at the same relative paths:

- `tp_stage_dir(<src dir> <dest>)` symlink a whole directory,
- `tp_stage_files(<dest dir> <files>...)` copy single headers,
- `tp_stage_tree(<src dir> <dest dir> [PATTERNS ...])` copy a header tree,
- `tp_write_header(<dest path> <content>)` write a generated public header.

Private generated headers (a `config.h` replacement) go under
`${CMAKE_CURRENT_BINARY_DIR}/<lib>/` and are added with
`target_include_directories(<t> BEFORE PRIVATE ...)`. Put the library's own
source directories first the same way: every third-party target already sees
`TP_INCLUDE_DIR` through the directory include path.

Headers generated at build time (protobuf `.pb.h`) are exported through the
target's `PUBLIC`/`INTERFACE` include directories instead.

## Forbidden

- Writing into `thirdparty/src`, `contrib/` or any tracked file at configure
  or build time. Patches are applied by `download-thirdparty.sh`: put them in
  `thirdparty/patches/source-build/<SOURCE dir name>/NN-what.patch` (`-p1`).
- Running `./configure`, `make`, `perl Configure`, `b2`, `autoreconf`, a
  nested `cmake --build`, or `ExternalProject`. Autotools libraries get a
  hand-written `config.h` (generated with `tp_write_header`/`file(CONFIGURE)`)
  and an explicit source list.
- `file(DOWNLOAD)` or anything touching the network.
- `install()`/`export()` (they are no-ops here anyway).

## Upstream CMake projects vs. hand-written targets

Prefer writing each library's CMake target directly with an explicit source
list and generated private config headers (the ClickHouse `contrib/*-cmake`
style). Do **not** add `Find<X>.cmake` shims or `<X>Config.cmake` stubs: every
in-graph target links its dependencies directly by CMake target name (`libz`,
`zstd`, `openssl`, `protobuf`, `Boost::headers`, `absl::*`, ...). Only
self-contained upstream CMake projects with zero external `find_package()`
calls (such as `abseil-cpp`) may use `tp_add_subdirectory()`, with options set
as normal variables beforehand (`CMP0077` is NEW).

## Platform and ABI rules

- Platforms: Linux x86_64, Linux aarch64, macOS arm64 (`OS_LINUX`,
  `OS_MACOSX`, `ARCH_AMD64`, `ARCH_AARCH64`).
- Linux binaries must not require any glibc symbol newer than 2.17: do not
  enable `explicit_bzero`, `getrandom`/`<sys/random.h>`, `getentropy`,
  `reallocarray`, `copy_file_range`, `statx`, `memfd_create`, ... in a
  hand-written config. When in doubt, use what `./configure` finds on
  CentOS 7.
- Match the configuration `thirdparty/build-thirdparty.sh` used for the
  library (enabled features, `-D` macros, symbol prefixes, build-time patches).
  Any `sed`/`patch`/file copy it does at build time becomes a download-time
  patch under `patches/source-build/`.

## Upgrading a third-party library

Bumping a version in `thirdparty/vars.sh` falls into three cases:

1. **Header-only, prebuilt/Java/JS, Rust, or `tp_add_subdirectory` / `file(GLOB)` wrappers**:
   usually require **zero** changes under `thirdparty/*-cmake/` unless upstream
   renamed public headers or added mandatory compile definitions.
2. **Small hand-written wrappers** (`zlib`, `lz4`, `zstd`, `curl`, `krb5`, ...):
   only need an edit when upstream added or removed `.c`/`.cc` files or new
   `config.h` `#define`s.
3. **Large wrappers with checked-in generated lists**: run the generator script
   next to the wrapper after unpacking the new tarball (`download-thirdparty.sh <KEY>`),
   and commit the regenerated file (`--check` verifies it is up to date):
   - OpenSSL (`OPENSSL`): `python3 thirdparty/openssl-cmake/generate_sources.py`
   - Apache Arrow / Parquet (`ARROW`): `python3 thirdparty/arrow-cmake/generate_sources.py`
   - gRPC (`GRPC`): `python3 thirdparty/grpc-cmake/generate_sources.py`
   - jemalloc (`JEMALLOC_DORIS`): `python3 thirdparty/jemalloc-cmake/generate_private_namespace.py`

## Verifying a wrapper

Standalone, without the BE:

    cmake -S thirdparty -B <build dir> -G Ninja -DCMAKE_BUILD_TYPE=<MODE> \
          -DTP_ONLY="<deps...>;<lib>"
    ninja -C <build dir> <targets>

Check at least `RELEASE` and `ASAN`, plus `MSAN` once `libcxx` exists, and
confirm instrumentation with `llvm-nm <lib>.a | grep __asan_report` /
`__msan_`.
