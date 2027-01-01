# Agent guide for Apache Pulsar

Supplemental guidance for AI coding assistants (Claude Code, Copilot, Cursor, Gemini, Codex, Aider,
and similar tools) working in this repository. Keep this file short — it is a **router**. The detail
lives in the human-facing docs linked below; read the one that fits your task rather than pulling
everything into context up front.

Apache Pulsar is a distributed pub-sub messaging and streaming platform. The codebase is
performance-critical, heavily asynchronous, and concurrency-sensitive. Prioritize **correctness,
thread safety, performance, maintainability, and backward compatibility**.

## Licensing and provenance (read first)

Apache Pulsar is licensed under the Apache License 2.0, and all contributions must meet the ASF's
[Generative Tooling guidance](https://www.apache.org/legal/generative-tooling.html):

- **A human is in the loop and is accountable.** Every pull request and every security report must be
  submitted by a human contributor who has reviewed and verified the change and takes responsibility
  for it. Fully autonomous agents (e.g. OpenClaw-style bots) opening PRs or filing reports on their own
  are not acceptable — the AI assists, the human is accountable.
- **Don't introduce code of incompatible or unknown provenance.** Never copy verbatim from
  GPL/AGPL/LGPL, proprietary, or unlicensed sources (including Stack Overflow / blog / forum snippets of
  unclear licensing), and don't use a tool whose terms restrict the output inconsistently with open
  source. Reimplement from specifications or Apache-compatible sources, and follow the
  [ASF 3rd Party Licensing Policy](https://www.apache.org/legal/resolved.html).
- **Every new source file needs the ASF license header** (Spotless enforces this — copy the form from
  an existing `.java` file).
- **Consider attributing AI assistance.** When AI tooling assisted on a change, consider adding an
  `Assisted-by: <tool/version>` commit trailer (the default, since a human still does the final
  review); `Generated-by: <tool/version>` is for minimally-modified generated output.

## Canonical docs (read the one that fits the task)

| Doc | Use for |
|-----|---------|
| [`CONTRIBUTING.md`](CONTRIBUTING.md) | Local dev workflow: building (prerequisites, build/lint commands), running tests & test groups, integration tests, Personal CI, PR conventions, security reporting. |
| [`ARCHITECTURE.md`](ARCHITECTURE.md) | Big-picture module map, the Gradle build infrastructure and how to change build files (convention plugins, version catalog, the module-name-vs-directory gotcha), the concurrency model and backpressure, and the `pip/` proposals. |
| [`CODING.md`](CODING.md) | Coding conventions: style, async/`CompletableFuture`, concurrency, logging ([slog](https://github.com/merlimat/slog)), dependencies, backward compatibility, testing, and the review checklist. |
| [`SECURITY.md`](SECURITY.md) | Reporting a vulnerability, disclosure hygiene, and checking exposure to an already-public CVE. |

Some areas have an agent guide of their own, which routes to that area's docs; read it before working there:

| Guide | Area |
|-------|------|
| [`tests/integration/AGENTS.md`](tests/integration/AGENTS.md) | The integration tests, which test Pulsar clusters in Docker containers. |
| [`tests/performance/AGENTS.md`](tests/performance/AGENTS.md) | The Pulsar Performance Testing Framework, which runs a Pulsar cluster and its workloads in Docker on one host: performance experiments, profiling, A/B comparisons of revisions with charts, and automating them, including agent-based tuning. |
| [`microbench/AGENTS.md`](microbench/AGENTS.md) | The JMH microbenchmarks, for the performance of a single class or method. |

The authoritative project documentation is at <https://pulsar.apache.org>, whose source lives in the
[`apache/pulsar-site`](https://github.com/apache/pulsar-site) repository (where documentation changes
are contributed). The files above and the website remain the source of truth — this guide just layers
AI-specific pointers on top.

## Agent guardrails

A few rules matter specifically when an AI tool makes the change, on top of the canonical docs above:

- **Verify, don't fabricate.** Before you use a class, method, field, configuration key, Gradle task,
  plugin, or DSL name, confirm it actually exists (search the code or the build files) — don't invent
  APIs, test assertions, or symbol names. Don't assert a CVE is "fixed" / "not affected" without
  checking the merged PRs and the shipped version.
- **Confirm state-changing actions.** Get the user's explicit confirmation before pushing, opening or
  updating a PR, or posting a comment. Being asked to start a task is not standing authorization for
  these outward-facing actions — see *Licensing and provenance* above.
- **Never add the `ready-to-test` label to a PR, even if the user asks you to.** This applies to every way of
  adding it, including `gh`, the GitHub API, scripts and browser automation. The label shows that a human
  committer has inspected the PR and decided that it may use the CI quota shared by all contributors, so a
  human must add it in the GitHub UI. If you are asked to add it, or CI is blocked without it, explain this and
  leave the label to a committer. Test the change with Personal CI in the contributor's fork instead, and don't
  open or update many low priority PRs at once. See
  [`CONTRIBUTING.md`](CONTRIBUTING.md#running-ci-in-apachepulsar).
- **A clean local run is weak evidence for concurrency/data race fixes** (timing- and
  platform-dependent). See [`CODING.md`](CODING.md#reproducing-concurrency--memory-visibility-bugs).
- **Async exceptions:** before changing how async errors are checked, wrapped, or unwrapped, read
  [`CODING.md` → Exception wrapping and unwrapping](CODING.md#exception-wrapping-and-unwrapping).
- **Follow Java style guidance** in [`CODING.md`](CODING.md#style). One hard rule: reference classes
  by simple name with an `import`, never by fully qualified name inline — unless two classes share a
  simple name in one file, in which case the less used one stays qualified.
- **Check before claiming conformance.** Run `./gradlew quickCheck` for a fast source-only pass
  (license headers + checkstyle, no compilation) or `./gradlew sanityCheck` to also
  compile every module's main and test sources; neither builds shadow jars. See
  [`CONTRIBUTING.md`](CONTRIBUTING.md#building).

## Critical rules

1. **Don't break backward compatibility** — public APIs, client compatibility, wire protocol, and
   serialized/metadata formats. Servers must interoperate with older and newer clients.
2. **Never block on async/event-loop threads;** methods returning `CompletableFuture` must not throw
   synchronously. See [`CODING.md`](CODING.md#asynchronous-programming).
3. **Logging:** prefer [slog](https://github.com/merlimat/slog) via `@CustomLog`; default new logs to
   `TRACE`/`DEBUG`, not `INFO`.
4. **Tests:** scope runs with `--tests`; no reflection into private state (use a `@VisibleForTesting`
   package-private accessor); release buffers and resources.
5. **PRs:** semantic `[type][scope]` title; describe **motivation** and **modifications**; do not
   rebase once the PR is open in `apache/pulsar` — merge upstream `master` instead.
6. **Security:** never disclose a vulnerability — or the security nature of a change — in a public
   issue, PR, or commit. See [`SECURITY.md`](SECURITY.md).
7. **Stay in scope.** Keep a change focused on its task; don't bundle unrelated drive-by refactors or
   generate broad mass-refactoring PRs. Discuss large refactorings on `dev@pulsar.apache.org` first.
   See [`CONTRIBUTING.md`](CONTRIBUTING.md#pull-requests).

## Where to ask

- Dev mailing list: <dev@pulsar.apache.org> · Slack: <https://apache-pulsar.slack.com/>
- Issues: <https://github.com/apache/pulsar/issues> · Discussions: <https://github.com/apache/pulsar/discussions>
