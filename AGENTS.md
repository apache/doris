# AGENTS.md — Apache Doris

This is the codebase for Apache Doris, an MPP OLAP database. It primarily consists of the Backend module BE (`be/`, execution and storage engine), the Frontend module FE (`fe/`, optimizer and transaction core), and the Cloud module (`cloud/`, storage-compute separation). Your basic development workflow is: modify code, build using standard procedures, add and run tests, and submit relevant changes.

## Development and PR Skills

Unless the user asks otherwise, work through two skills from the `doris-skills` submodule ([apache/doris-skills](https://github.com/apache/doris-skills)):

- `develop-with-evidence` for any task that changes this repository, such as fixing a bug, developing a feature, refactoring, optimizing, or changing tests, CI, configs, or dependencies.
- `doris-pr-description` for any task that opens or updates a PR, or writes or checks a PR title and description.

A request such as "fix this and submit a PR" takes both, in that order: `develop-with-evidence` leaves a handoff file under `.git/pr-handoff/` with a description draft, which the commit message follows (see Commit Standards), and `doris-pr-description` opens the PR from it.

If your tool has not installed these skills, read `doris-skills/skills/contributor/develop-with-evidence/SKILL.md` or `doris-skills/skills/contributor/doris-pr-description/SKILL.md` when the task reaches that skill, and follow it; paths in a skill are relative to its own directory. An empty `doris-skills/` means the submodule is not checked out: run `git submodule update --init doris-skills` first, and if that fails, for example without network access, ask the user to run it. Leave a moved `doris-skills` pointer out of your commits unless the task is to update it. The rules in this file still apply while a skill is in use.

## Security Threat Model

For security scans, vulnerability triage, security reviews, and changes involving authentication, authorization, network boundaries, external catalogs, cloud tenancy, or other security-sensitive behavior, read `SECURITY.md` first, then follow it to `threat-model.md`. Use `threat-model.md` to determine in-scope components, trust boundaries, attacker roles, explicit non-goals, and triage classification. Findings that are out of model or by design under `threat-model.md` should be reported as such, not treated as Doris vulnerabilities. Such reviews will not be conducted unless explicitly requested by the user, and no conclusions regarding this matter need to be provided.

## Remote Artifacts and Dynamic Code Loading

Do not add any new code path that fetches an artifact from a user-supplied URL and loads it into a Doris process. This covers `driver_url`-style catalog/resource properties, plugin and UDF locations, and any other property whose value reaches a `URLClassLoader`, `Class.forName`, `System.load`/`dlopen`, or an equivalent BE-side loader. A user who can write such a property gets code execution inside the process that loads it, so the property's effective privilege is that process, not the DDL privilege it was gated on.

The existing `driver_url` paths (jdbc / iceberg-jdbc / paimon-jdbc catalogs) remain for backward compatibility. They are grandfathered, not a precedent — do not copy the pattern into a new connector or feature.

When a feature genuinely needs an operator-supplied artifact, read it from a local, operator-controlled directory (the `jdbc_drivers_dir` / plugin-directory pattern), not from a URL. The ADBC catalog's `AdbcDriverPathResolver` is the model: remote schemes rejected outright, a scheme-less value restricted to a bare file name so no path separator can escape the configured directory, and the check placed where the artifact is loaded rather than only at CREATE.

Every consumer of the **jdbc-flavored** `driver_url` (the jdbc / iceberg-jdbc / paimon-jdbc catalogs, which do accept a URL) must route the raw value through `JdbcDriverUrlSecurity.check` (`fe-foundation`, `foundation.security`) from its property holder's statement-time validation — `JdbcCatalogProperties.checkCreateTimeOnlyRules` and the iceberg/paimon JDBC metastore holders' `validate()` — which the engine reaches on both CREATE and ALTER CATALOG and never on replay or a catalog rebuild. That class is the single source of truth for the rule; do not fork or re-derive it per connector, and never call it from a holder's `of()`. The connector must also declare those `driver_url` property keys (with their flavor condition) in its `ConnectorProvider.securitySurface()` via `ConnectorSecuritySurface.ofJdbcDriverUrls(...)`: the engine looks that surface up by catalog type (without initializing a connector) and applies the operator's `jdbc_driver_secure_path` / `jdbc_driver_url_white_list` policy from `PluginDrivenExternalCatalog`'s CREATE and ALTER validation, never on replay. ALTER never runs `Connector.preCreateValidation`, where CREATE applies that policy, so a key missing from the surface lets an ALTER repoint the jar past the operator's configuration.

Separately, any new outbound HTTP request the FE or BE issues to a host named by a non-SUPER user is an SSRF surface. Call it out explicitly in the PR description together with the privilege required to reach it. A catalog connector whose user-supplied property names a host the FE connects to also declares that key in its `ConnectorProvider.securitySurface()` via `ConnectorSecuritySurface.ofSsrfEndpoints(...)`; the engine's CREATE / ALTER CATALOG SSRF gate — active only when `security_checker_class_name` is configured — probes those endpoints through it, so the engine never hard-codes a catalog type's property names.

## Thrift and Protobuf Field Ids

Every change under `gensrc/thrift` and `gensrc/proto` must keep every upgrade compatible (branch-3.1 → 4.0 → 4.1 → 4.2 → master): a field id or enum value means the same thing on every branch, an id is never reused, and a new field is optional. A new id or enum value is added on master first; a release-branch PR that adds one master does not have is not mergeable. The rule and how to review against it are in `gensrc/AGENTS.md`; read it before touching those directories.

## When running in a WORKTREE directory

To ensure smooth test execution without interference between worktrees, the first thing to do upon entering a worktree directory is to check if `.worktree_initialized` exists. If not, execute `hooks/setup_worktree.sh`, setting `$ROOT_WORKSPACE_PATH` to the base directory (typically `${DORIS_REPO}`) beforehand. After successful execution, verify that `.worktree_initialized` has been touched and that `thirdparty/installed` dependencies exist correctly.

Submodules are not part of the default worktree setup. If the task does not need submodule content for builds, tests, or skills, leave all submodules uninitialized. Build and test entry points initialize the submodule paths they require. Only initialize a submodule manually when the task actually needs it and an entry point does not handle it; initialize the exact required path instead of running an unscoped recursive update for every submodule.

The `develop-with-evidence` and `doris-pr-description` skills must be loaded from the `doris-skills/` submodule in the current worktree:

- `develop-with-evidence`: `doris-skills/skills/contributor/develop-with-evidence/SKILL.md`
- `doris-pr-description`: `doris-skills/skills/contributor/doris-pr-description/SKILL.md`

If the submodule is uninitialized or either required skill is missing, first run `git submodule update --init -- doris-skills` from the worktree root to fetch or update it. Then read the corresponding `SKILL.md` at the path above before using the skill.

When working in worktree mode, all operations must be confined to the current worktree directory. Do not enter `${DORIS_REPO}` or use any resources there. Git's own storage in `${DORIS_REPO}/.git`, which every worktree shares, is not such a resource. This includes the PR handoff files in `${DORIS_REPO}/.git/pr-handoff/`, which a development skill such as `develop-with-evidence` writes and the `doris-pr-description` skill reads. Compilation and execution must be done within the current worktree directory. The compiled Doris cluster must use random ports not used by other worktrees (modify BE and FE conf before compilation, using a uniform offset of `${DORIS_PORT_OFFSET_RANGE}` from default ports without conflicting with other worktrees' ports). Run from the `output` directory within the worktree. To run regression tests, modify `regression-test/conf/regression-conf.groovy` and set the port numbers in `jdbcUrl` and other configuration items to your new ports so the corresponding worktree cluster can be used for regression testing.

## Coding Standards

Assert correctness only—never use defensive programming with `if` or similar constructs. Any `if` check for errors must have a clearly known inevitable failure path (not speculation). If no such scenario is found, strictly avoid using `if(valid)` checks. However, you may use the `DORIS_CHECK` macro for precondition assertions (if inside performance-sensitive areas like loops, it can only be `DCHECK`). For example, if logically A=true should always imply B=true, then strictly avoid `if (A && B)` and instead use `if (A) { DORIS_CHECK(B); ... }`. In short, the principle is: upon discovering errors or unexpected situations, report errors or crash—never allow the process to continue.

For `PaddedPODArray` and its peripheral packaging types, such as some certain Column, negative alignment allows the use of -1 as a valid index. No additional special handling is needed when the index may be -1.

When adding code, strictly follow existing similar code in similar contexts, including interface usage, error handling, and locking patterns. When adding any code, first try to reference existing functionality. Second, examine the relevant context paragraphs to fully understand the logic.

After adding code, conduct self-review and refactoring attempts to ensure good abstraction and reuse as much as possible.

### Code Style Enforcement

All code must pass style checks before committing. Use the corresponding skill for detailed step-by-step procedures.

**BE (C++) Formatting**: Run `build-support/clang-format.sh` to auto-fix formatting. This script enforces clang-format v16; do not use other versions. Run `build-support/check-format.sh` to check without modifying files. See the `be-code-style` skill for details.

**BE (C++) Static Analysis**: After building BE (which generates `compile_commands.json`), run `build-support/run-clang-tidy.sh` to check modified C++ files against the `.clang-tidy` config. The script parses `git diff` to filter warnings to changed lines where possible, reducing noise from pre-existing code (diagnostics from included headers may still appear). For Cloud C++ files, pass `--build-dir` pointing to the Cloud compilation database (e.g., `cloud/build_ASAN`). Try to fix all reported warnings; if a warning cannot be reasonably fixed, add a `// NOLINT` comment with justification and report it. See the `clang-tidy-check` skill for details.

**BE (C++) Header Hygiene**: BE configure enforces compile-time hygiene gates (header layering rules, include-closure/reach budgets, pch whitelist, extern-template pairing, unity-skip coverage) via `build-support/check-build-hygiene.sh` (~1s, pure text). Run it directly after touching BE headers, includes, template instantiation lists, or unity skip lists — do not wait for CI. Violations are build errors whose messages carry the mechanism and fix; deliberate budget/whitelist changes are one-line table edits in the same commit with justification. Rules and review checkpoints: `be/AGENTS.md`; mechanics: `be/README.md`.

**FE (Java) Style**: Checkstyle is integrated into the Maven build (`maven-checkstyle-plugin`). Running `build.sh --fe` automatically validates style via `mvn validate`. If checkstyle fails, fix the reported issues according to `fe/check/checkstyle/checkstyle.xml`. See the `fe-code-style` skill for details.

## Code Review

When conducting code review (including self-review and review tasks), complete the key checkpoints from the `code-review` skill and provide conclusions for each key checkpoint when applicable. Other content does not require item-by-item responses; check them during the review process.

## Build and Run Standards

Use the `build.sh` script with its correct parameters for full Doris BE and FE builds. For example, the simplest BE+FE build command is `./build.sh --be --fe`.

For changes limited to a few Java files under `fe/fe-core`, when a complete FE build already exists, first use `./tools/fast-compile-fe.sh` for incremental compilation. Pass the changed source file paths explicitly to limit compilation, for example `./tools/fast-compile-fe.sh fe/fe-core/src/main/java/org/apache/doris/.../Foo.java`. For test source compilation, use `./tools/fast-compile-fe.sh --test <test-file-path>`. If incremental compilation fails, fall back to Maven using the appropriate FE modules and build parameters. This FE incremental workflow is an explicit exception to the `build.sh` rule above. Incremental compilation does not replace the required Checkstyle validation or test execution.

Build type can be set via `BUILD_TYPE` in `custom_env.sh`, but only set it to `RELEASE` when explicitly required for performance testing; otherwise, keep it as `ASAN`.
You may modify BE and FE ports and network settings in `conf/` before compilation to ensure correctness and avoid conflicts.
Build artifacts are in the current directory's `output/`. If starting the service, ensure all process artifacts have their conf set with appropriate non-conflicting ports and the correct `priority_networks` that match the current network environment, for example `priority_networks = 10.16.10.3/24`. Use `--daemon` when starting. Cluster startup is slow; wait at least 30s for success. If still not ready after waiting, continue waiting. If not ready after a long time, check BE and FE logs to investigate.
For first-time cluster startup, you may need to manually add the backend.

## Testing Standards

All kernel features must have corresponding tests. Prioritize adding regression tests under `regression-test/`, while also having BE unit tests (`be/test/`) and FE unit tests (`fe/fe-core/src/test/`) where possible. Interface usage in test cases must first reference similar cases.

You must use the preset scripts in the codebase with their correct parameters to run tests (`run-regression-test.sh`, `run-be-ut.sh`, `run-fe-ut.sh`). Regression test result files must not be handwritten; they must be auto-generated via test scripts. When running regression tests, if using `-s` to specify a case, also try to use `-d` to specify the parent directory for faster execution. For example, for cases under `nereids_p0`, you can use `-d nereids_p0 -s xxx`, where `xxx` is the name from `suite("xxx")` in the groovy file.

Key utility functions in BE code, as well as the core logic of complete features, must have corresponding unit tests. If it is inconvenient to add unit tests, revisit the module design and function decomposition to ensure high cohesion and low coupling.

BE unit tests run in several processes at once, in an order that changes from run to run, and compile in unity batches. Read `be/test/AGENTS.md` before adding, changing, reviewing, or running them.

Added regression tests must comply with the following standards:

1. Use `order_qt` prefix or manually add `order by` to ensure ordered results
2. For cases expected to error, use the `test{sql,exception}` pattern
3. After completing tests, do not drop tables; instead drop tables before using them in tests, to preserve the environment for debugging
4. For ordinary single test tables, do not use `def tableName` form; instead hardcode your table name in all SQL
5. Except for variables you explicitly need to adjust for testing current functionality, other variables do not need extra setup before testing. For example, nereids optimizer and pipeline engine settings can use default states
6. For determined expected results, do not using methods like `assert` in test groovy files, but instead generate the `.out` file using `qt_sql` and similar methods.

## Commit Standards

Files in git commit should only be related to the current modification task. Environment modifications for running (e.g., `conf/`, `AGENTS.md`, `hooks/`, etc.) must not be `git add`ed. When delivering the final task, you must ensure all actual code modifications have been committed.

Commit messages follow the PR template, `.github/PULL_REQUEST_TEMPLATE.md`: the title on the first line, a blank line, and then the template's sections, filled in, with the guidance comments deleted. The `doris-pr-description` skill explains each section and field.

Key rules for commit messages:

1. The title is `[<tag>](<scope>) <Summary>`, which the PR title checker (`.github/workflows/title-checker.yml`) validates. The tag follows the PR type: `fix` (Bugfix), `opt` (Performance), `feature` (Feature), `improvement` (Enhancement), `refactor` (Refactor), `test` (Test), `chore` (Build/CI/Chore, including documentation in this repository), `deps` (Release/Dependency), and `other` (Other). A revert keeps GitHub's `Revert "<original title>"`. The scope is lowercase and names the area whose behavior changes, such as `nereids`, `iceberg`, `load`, `storage`, `cloud`, `fe`, `be`, `build`, or `regression`.
2. The summary is concise and in imperative mood (e.g., `[fix](fe) Fix null pointer in scan node`, not `[fix](fe) Fixed null pointer`).
3. `Issue Number` is `close #N` when the change resolves the issue, `#N` when it only relates to it, and `None` otherwise. A Feature needs an issue; when its issue will be opened together with the PR, write `Issue Number: TODO(author): the issue is opened with the PR` until then.
4. The `Details` section answers the required fields of the PR type, such as the root cause and why existing tests missed the bug for a Bugfix, or the numbers for a Performance change.
5. The `Release note` section describes what users will notice; write `None` for refactors, tests, and other changes users don't see.
6. The `Testing` section and the pre-submission status must honestly reflect the testing performed; do not claim tests that were not actually run.
7. Do not mention JIRA numbers or other internal tracker IDs, private links, or customer names.
