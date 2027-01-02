<!-- Recommended: develop the change with the develop-with-evidence skill and write this description with the doris-pr-description skill, both from https://github.com/apache/doris-skills (the doris-skills submodule of this repository). -->

### Background

<!-- How the feature or module this PR touches works today, in two to four plain sentences, for a reviewer who doesn't know it. Link the user doc if there is one. Leave the problem and the fix to Problem Summary. -->

### What problem does this PR solve?

<!-- Issue Number: "close #N" if this PR resolves the issue, "#N" if it only relates to it, "None" if there is none. A Feature needs an issue. -->
<!-- Related PR: "#N (relation)" for each PR a reviewer should know about, such as "#123 (introduced the bug)", separated by commas. Write "None" if no related PR is known. -->
<!-- PR Type: Bugfix, Performance, Feature, Enhancement, Refactor, Test, Build/CI/Chore, Revert, Release/Dependency, or Other. -->

Issue Number:
Related PR:
PR Type:

Problem Summary:

<!-- Two to five sentences: the problem or need and who is affected; the approach in one sentence; when the diff is larger than that suggests, what else it had to handle, or that most of it is tests; and what existing users see after an upgrade. Then, whenever the change can be shown in a few lines, one concrete example: the statement and its results before and after, copied from a run. When users who upgrade and change no settings can see any difference, list each one in a table: Case | Before | After | To keep the old behavior. -->

### Details

<!--
For a diff of more than about 300 changed lines, start with "- **Change map:**": how many lines are production code, tests, generated files, and docs, then the code in parts, each with the problem it handles and its size.
Then answer each field of your PR type on its own line, as "- **Field:** answer", in this order:
  Bugfix: Frequency, Root cause, Why existing tests missed it, Fix, Other paths and branches
  Performance: Why it was slow, Optimization, Results, Applicability and cost
  Feature: Scope, Design, Usage, Interface changes, Default behavior, Compatibility
  Enhancement: Before and after, Configs and defaults, Impact on existing users
  Refactor: Moves vs. logic changes, Behavior change, Compatibility, Performance impact, Rollback
  Test, adding tests: Scenarios, What existing tests miss, Fails when broken
  Test, fixing a test: Failure, Cause, Stability evidence
  Build/CI/Chore: Affected, Developer and release impact, License and third-party, Rollback
  Revert: Why not fix forward, Original author notified, Follow-up
  Release/Dependency: Versions, Upstream changes, Compatibility, Rollback
  Other: Why Other
Any type adds "- **Interface changes:**" when the PR adds or changes a name that users type, set, or read, such as syntax, a property, a config, a session variable, or an error message: a table with one row per name, its values, and its default.
"None" is a valid answer when it is true. Don't restate the diff.
-->

### Testing

<!-- The tests, suites, or commands that ran, what each shows, and where it ran (locally or in CI). For a fix, the test that fails before it and passes after. -->

### Notes for Reviewers

<!-- Optional; delete this section if there is nothing to say. Why each non-obvious edit was made, what you are unsure about, and where to start reading if Details has no Change map. -->

### Release note

<!-- One paragraph on what users will notice, or None. -->

### Check List (For Author)

<!-- Behavior changed: "No", or "Yes (see Problem Summary)" with each difference in the table there. -->
<!-- Does this need documentation: "No", or "Yes" with the apache/doris-website PR or the plan. -->
<!-- Pre-submission status: "Ready"; "Partially verified: " and what is not verified; or "Not ready: " and why, for a Draft PR. -->

- Behavior changed:
- Does this need documentation:
- Pre-submission status:

### AI Disclosure

<!-- Tool: the agent and model, or None. Generated: the parts it wrote (code, tests, this description), or None. Human review: what you reviewed of the generated parts, or "Not applicable" without AI tools. When an agent wrote code or tests, add "- Process:" with four sub-items that show how the work was done: Investigated (what was researched or tried), Weighed (the options compared, the one taken, and who took it: you, or the agent), Checked (what the self-review covered), and Not examined (where the work stopped). You may add "- Prompts:" to summarize how you directed the agent. -->

- Tool:
- Generated:
- Human review:
