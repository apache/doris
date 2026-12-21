# AGENTS.md — Doris BE

Scope: `be/`. This file is operational — what to do while developing or
reviewing BE C++ code so the compile-time invariants hold. The gate mechanics
and the `*_fwd.h` convention are documented in `be/README.md` (read it when a
gate fires). Repository-wide rules (commit format, build/test commands,
clang-format/clang-tidy) live in the root `AGENTS.md`; nothing here overrides
them.

## Machine-Checked Obligations (configure-time gates)

BE configure runs `build-support/check-build-hygiene.sh` (option
`ENABLE_BUILD_HYGIENE`, default ON; scripts and self-tests live in
`build-support/` and `build-support/tests/`). It is pure text and takes about
a second — **run it directly after any change touching BE headers, includes,
template instantiations, unity skip lists, or test files that include src
sources**; do not wait for configure or CI to tell you.

Every failure message carries the mechanism and the fix path. The legal way
past a gate is never to bypass it, but one of:

- fix the edge as the message says (forward-declare + include in the `.cpp`,
  or route declarations through a `*_fwd.h`);
- when the change is deliberate, edit the corresponding table
  (rule exception set / `ANGLE_BANS` / `FORWARD_CLOSURE_BUDGETS` /
  `REVERSE_REACH_BASELINES` / `PCH_QUOTED_WHITELIST` / `ALLOW`) **in the same
  commit** and justify it in the commit message — the table diff is the
  review signal.

## Rules while writing BE code

- **Make non-obvious comments concrete.** Comments should explain why the
  code works this way, including the underlying invariant, algorithm, or
  trade-off. When that explanation is abstract or requires careful reasoning,
  also include a small representative example (such as sample inputs, a state
  transition, or an edge case) that shows the principle in action. The example
  should clarify the reasoning rather than merely restate the code, and it must
  be updated when the behavior changes.
- **Document conditional branches introduced by bug fixes.** Whenever a bug
  fix adds or changes an `if`/`else` condition, add a nearby comment that
  describes the concrete failure scenario and explains why the condition is
  required. If the boundary is not immediately obvious, include a concise
  example showing which path the affected input or state must take. The
  comment does not replace the requirement that every error check have a known,
  inevitable failure path.
- **Adding an `#include` to a widely-included (hub) header is a design
  decision, not a convenience.** Everything a hub includes is reparsed by
  every TU behind it (~1000 TUs for `exec_env.h`, `thread_context.h`,
  `runtime_state.h`, `function.h`, `dependency.h`, `column.h`, ...). Prefer
  forward declarations; put the real include in the `.cpp`. If many files
  need the declarations, use a `*_fwd.h` (declarations and lightweight
  aliases only — never bodies or non-fwd project includes).
- **Never add a quoted include to `pch/pch.h`.** Every header on the PCH
  rebuilds the whole backend (plus the PCH itself) when touched; it is the
  single most leveraged regression surface in the repo.
- **Keep `extern template` families paired.** An explicit instantiation in a
  `.cpp` needs the matching `extern template` in the header, spelled with the
  same template arguments — a missing extern compiles and links fine and just
  silently re-instantiates in every TU. Instantiations expanded from macros
  (e.g. `DECLARE_OPERATOR` in `operator.cpp`) are invisible to the pairing
  gate on both sides: keep those in sync by hand.
- **A test that `#include`s a be/src `.cpp`** needs that file opted out of
  unity batching via `doris_skip_unity_inclusion` in the owning
  `be/src/.../CMakeLists.txt`; otherwise the BE UT link fails with duplicate
  symbols an hour later. The gate error names the exact entry to add.
- **Do not re-add banned third-party includes** (`fmt`/`boost`/
  `concurrentqueue.h`/`<ranges>`) to the headers listed in `ANGLE_BANS`:
  their bodies were deliberately moved out of line, and `<ranges>` in a src
  header additionally breaks the `-fno-access-control` UT build on libc++.
- **Keep integer types consistent across Linux and macOS.** PR CI builds BE
  only on Linux, but BE is also built on macOS (libc++), where `int64_t` is
  `long long` instead of `long` and `uint64_t` is `unsigned long long`
  instead of `unsigned long`; `size_t` is `unsigned long` on both. So
  `size_t` and `uint64_t`, or `int64_t` and `long`, are one type on Linux
  and two on macOS, and code that mixes them compiles on Linux but fails,
  or silently selects other code, on macOS. Use the fixed-width types, not
  `long` or `long long` (convert at the boundary of an API that uses them),
  and give an expression that mixes such a pair one explicit type:
  - `std::max` and `std::min` deduce one type from both arguments: cast
    first, or name the type (`std::max<uint64_t>(a, b)`). Do not let `auto`
    take the type of a mixed sum: with `int64_t count`,
    `auto size = values.size() + count;` is `unsigned long long` on macOS,
    so `std::max(size, values.capacity())` fails there; write
    `const size_t size = values.size() + static_cast<size_t>(count);`.
  - A call with `long` to overloads for `int32_t` and `int64_t` is
    ambiguous on macOS, and a specialization for `int64_t` does not match
    `long` there, so the primary template is used instead.
  - Print 64-bit integers with fmt or `PRId64`/`PRIu64`, not `%ld`/`%lu`.

## Review checkpoints (AI review and self-review)

- [ ] Non-obvious comments explain the reasoning, and abstract principles are
      backed by a concise, representative example that still matches the code.
- [ ] An `if`/`else` condition added or changed by a bug fix has a nearby
      comment describing the concrete failure scenario and why the branch is
      required.
- [ ] New includes in hub headers: could a forward declaration or `*_fwd.h`
      carry this instead? Does the PR pay a closure/reach budget bump — and
      if so, does the commit message justify it?
- [ ] Any edit to a gate table (`RULES` exceptions, budgets, whitelist,
      `ALLOW`) must be deliberate, minimal, and explained in the same
      commit; an unexplained table edit is a red flag, not a fix.
- [ ] Any change to `pch/pch.h` is near-always wrong; demand the reasoning.
- [ ] New explicit instantiation lists or `extern template` blocks: both
      sides present, same spelling? New test `#include` of a src `.cpp`:
      skip entry present?
- [ ] `git grep` for a deleted/renamed header in skip lists and gate tables:
      stale entries fail configure loudly — fix them in the same PR.
- [ ] Integer types mixed in `std::max`/`std::min`, `auto`, overload calls,
      specializations, or printf formats (`size_t` with `uint64_t` or
      `int64_t`, `long` with `int64_t`): does it compile, and select the same
      code, on macOS (`int64_t` is `long long`) as on Linux?

## Preserve the glibc 2.17 runtime baseline

Treat glibc 2.17 compatibility as part of the ABI contract of a production Doris BE release.
The final `doris_be` executable and the shared libraries shipped with it must not contain an
undefined symbol-version requirement newer than `GLIBC_2.17` on any supported architecture.
A successful build on a newer Linux distribution is not sufficient evidence of compatibility.

The 2.17 baseline is specifically required for CentOS 7, which ships glibc 2.17 and still has a
large Doris deployment base. Do not dismiss a `GLIBC_2.18` requirement as a minor version increase:
the CentOS 7 dynamic loader cannot satisfy it, so `doris_be` fails during process startup before any
application-level fallback can run. Requiring even one `GLIBC_2.18` symbol therefore drops CentOS 7
compatibility and is a release-blocking regression.

Apply this requirement when reviewing changes to BE source code, CMake or linker options, the LDB
toolchain/sysroot, third-party libraries, Rust crates or static archives, and
`be/src/glibc-compatibility/`. A sysroot helps constrain symbol selection, but it does not by itself
guarantee the final ABI: an archive built against newer headers/libraries or a symbol resolved from
the wrong library or in the wrong link order can still add a newer GLIBC requirement.

For every relevant release build, inspect the completed ELF artifacts rather than only their
individual inputs. At minimum, audit `doris_be` with one of the following and investigate every
version greater than 2.17:

```shell
objdump -T path/to/doris_be \
  | grep -oE 'GLIBC_[0-9]+(\.[0-9]+)*' \
  | sort -Vu

readelf --version-info --wide path/to/doris_be
```

Use `objdump -T path/to/doris_be | grep GLIBC_...` or `readelf --dyn-syms --wide` to identify the
specific undefined symbols. Repeat the audit for shipped BE shared libraries; a clean executable
does not make a bundled library with a newer requirement safe. When a glibc 2.17 environment is
available, also start and exercise the release artifact there.

Known accidental bindings that deserve explicit attention include `logf`, `log2f`, and `expf` at
`GLIBC_2.27`, `copy_file_range` at `GLIBC_2.27`, `strfromf128` at `GLIBC_2.26`, and
`__cxa_thread_atexit_impl` at `GLIBC_2.18`. These version tags describe what the final binary asks
the dynamic loader to provide; they do not necessarily mean that the underlying API was first
created in that glibc release.

When a dependency needs a post-2.17 libc API, use an existing Doris compatibility implementation
or add a narrowly scoped implementation with matching semantics. If a raw syscall is appropriate,
preserve the caller's expected `ENOSYS` or other fallback behavior on old kernels. If a compatible
definition lives in a static archive or object library, ensure the final link actually extracts and
binds that definition; verify this in the completed ELF symbol table. Do not treat an implementation
present in an archive as proof that it was selected.

Do not solve a compatibility regression by bundling a newer glibc, changing `LD_LIBRARY_PATH` to a
private libc, or allowing host include/library paths to leak into the build. Such changes can mix an
incompatible loader, libc, and NSS/runtime components. Fix the build input, symbol implementation,
or link selection, then repeat the final-artifact audit.
