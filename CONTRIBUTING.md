<!--

    Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.

-->

# Contributing to Apache Pulsar

We would love for you to contribute to Apache Pulsar and make it even better! The **authoritative**
contributor guide is the [Apache Pulsar Contributing Guide](https://pulsar.apache.org/contribute/) —
please read it before starting. This file is a quick, in-repo reference for the local development
workflow (build, test, PR, CI). For the big-picture module map and the Gradle build infrastructure see
[`ARCHITECTURE.md`](ARCHITECTURE.md); for code style see [`CODING.md`](CODING.md).

## Building

Standard Pulsar 5 server components and Functions implementations require Java 21 or later.
Client CLI tools remain Java 17 compatible.
Client libraries (including V5), their shared dependencies, and Functions/IO public interfaces
remain Java 17 compatible. Functions compiled on Java 17 can run in a Java 21+ Functions instance.
The build uses `--release` and publishes the corresponding JVM requirement in Gradle metadata.

`assemble` checks Java 17 client/API bytecode and its compile/runtime dependencies, including shaded
jars. Run `./gradlew :tests:pulsar-client-java-compatibility:test -PtestRetryCount=0` to compile and run
consumer examples on an installed JDK 17. Ordinary tests target Java 21 because even client tests
can depend on broker/Functions fixtures. `-PtestJavaVersion=17` is only suitable for test modules
whose entire test dependency graph supports Java 17; it does not lower the server baseline.

For custom builds, `-PpulsarJavaVersion=17` targets Java 17 for server code and ordinary test
sources. `-PpulsarClientJavaVersion=17` controls the client/public API target and consumer test
toolchain (17 is already the default). For example:

```shell
./gradlew assemble -PpulsarJavaVersion=17
PULSAR_MIN_JAVA_VERSION=17 bin/pulsar standalone
```

Gradle Docker builds bake `pulsarJavaVersion` into the image as `PULSAR_MIN_JAVA_VERSION`.
Direct Docker builds can set `--build-arg PULSAR_MIN_JAVA_VERSION=17`; both Alpine and Wolfi
Dockerfiles default to 21. The environment variable can also be overridden when running a container.

`PULSAR_MIN_JAVA_VERSION` overrides the launcher check, which defaults to 21; it does not change
compiled bytecode or dependency requirements. A custom Java 17 build is only possible while the
sources and dependencies remain compatible; use of Java 21 features such as virtual threads will
prevent targeting Java 17. Java 17 server builds are not part of CI. These properties do not change
Gradle's build-JDK requirement. Use `-PtestJavaVersion=17` as well to run ordinary tests on an installed Java 17 JDK.

**JDK 21, 25 or 26** is required to build `master` (`-PskipJavaVersionCheck` bypasses the check);
`zip` is also needed. Use the bundled wrapper `./gradlew` (Linux/macOS) or
`gradlew.bat` (Windows) — no separate Gradle install. See the
[build-tooling setup guide](https://pulsar.apache.org/contribute/setup-buildtools/) and the
[IDE setup guide](https://pulsar.apache.org/contribute/setup-ide/).

```bash
# Compile and assemble everything (or a single module)
./gradlew assemble
./gradlew :pulsar-broker:assemble

# Source-code conformance across all modules — license headers (rat + spotlessCheck) and checkstyle
# (checkstyleMain + checkstyleTest). Fast: compiles nothing, never builds shadow jars. Each module has
# its own quickCheck and sanityCheck, so `./gradlew :pulsar-broker:quickCheck` checks one module.
./gradlew quickCheck
./gradlew spotlessApply            # auto-fix license headers

# Pre-PR gate — quickCheck plus compiling main + test sources of every module. Modules that depend
# on shaded artifacts on their compile classpath are skipped for compilation so no shadow jar is built.
./gradlew sanityCheck

# Verify bundled-dependency LICENSE/NOTICE coverage (after changing a runtime dependency)
./gradlew checkBinaryLicense
# Update the jar versions in the distribution LICENSE/NOTICE files after a dependency upgrade
./gradlew updateBinaryLicense

# Start a standalone Pulsar service (broker + bookie + metadata in one JVM)
bin/pulsar standalone

# Build docker images apachepulsar/pulsar(-all):latest
./gradlew docker        # or docker-all
```

For the Gradle build infrastructure and how to change build files (convention plugins, version
catalog, configuration-cache rules), see
[`ARCHITECTURE.md` → Build infrastructure](ARCHITECTURE.md#build-infrastructure).

### Publishing artifacts

See [Publishing Maven artifacts](build-logic/PUBLISHING.md) for ordinary publishing, the
API/SPI subset, custom repositories, groups and credentials.

## Running tests

Most of these per-module "unit tests" are actually **integration-style** — they start a real in-JVM
broker (`MockedPulsarServiceBaseTest` / `pulsarTestContext`) rather than testing a class in isolation.
The **container-based integration tests** that run against a Pulsar Docker image are separate; see
[Integration tests](#integration-tests) below.

```bash
# Always scope test runs with --tests — running a whole module's test task is slow.
# Run a single test class
./gradlew :pulsar-client-original:test --tests "ConsumerBuilderImplTest"
# Run a single test method
./gradlew :pulsar-client-original:test --tests "ConsumerBuilderImplTest.<methodName>"
# Run all tests in a specific package
./gradlew :pulsar-broker:test --tests "org.apache.pulsar.broker.admin.*"
```

> Note the [module-name-vs-directory gotcha](ARCHITECTURE.md#module-name-vs-directory-name-gotcha):
> directory `pulsar-client/` is the Gradle project `:pulsar-client-original`.

### Test groups (TestNG)

Tests use **TestNG** and are tagged with `@Test(groups = "...")`. By default the build **excludes the
`quarantine` and `flaky` groups** (`excludedTestGroups` default = `quarantine,flaky`), so to run a
single test that lives in one of those groups you must clear the exclusion:

```bash
# Run a specific test that is in the flaky/quarantine group (otherwise excluded by default)
./gradlew :pulsar-broker:test -PexcludedTestGroups='' --tests "<SomeFlakyTest>"
```

CI selects whole groups with `-PtestGroups=<groups>` and `-PexcludedTestGroups=<groups>` (e.g.
`broker,broker-admin`); locally prefer `--tests` to scope to specific classes instead of running an
entire group. CI splits `pulsar-broker` tests into groups (see
`pulsar-build/run_unit_group_gradle.sh` and `build-logic/conventions/src/main/kotlin/VerifyTestGroups.kt`). Tests with no
group are treated as `other` at runtime. `./gradlew verifyTestGroups` reports group assignments and
flags tests not covered by any CI group.

Other test-related properties: `-PtestJavaVersion=21` (compile and run tests for a different JDK toolchain),
`-PtestRetryCount=N`, `-PtestFailFast=true|false`, `-PprotobufVersion=4.31.1` (protobuf v4
compatibility tests).

Test JVMs default to a `1300m` heap and up to four forks per task. Override these with
`-PtestMaxHeapSize=1500m` and `-PtestMaxParallelForks=2`; `--max-workers=2` also limits
concurrent workers across projects. Task-specific limits, such as the integration tests' single
fork and `1G` heap, take precedence.

`-PtestCpuCount=1` (or `TEST_CPU_COUNT=1`) makes test JVMs see a single CPU by passing
`-XX:ActiveProcessorCount=1`, and the integration tests limit the CPUs of the Pulsar containers to
the same count, like `docker run --cpus=1`. Thread pools, the common `ForkJoinPool` and Netty event
loops size themselves by the CPU count, so this catches code that stalls or deadlocks on hosts with
few CPUs. The scheduled JDK 25 CI run uses one CPU; the `test_cpu_count` input of a manually
dispatched Pulsar CI or Pulsar CI Flaky run sets it.

A test task deals its classes to its forks round-robin, in class name order, before any of them runs,
so a few slow classes can end up on one fork. CI therefore runs most unit test groups as `testShards`.
With `-PtestShards=4 -PtestShardDurations=<file>` (lines of `<seconds> <class name>`, which CI takes
from the `unit-test-durations-<GROUP>` artifact of the group's latest successful run on master), it runs
`testShard1` to `testShard4`, test tasks with one fork each that run in parallel when the configuration
cache is on, with the classes packed longest-first by those durations; a class missing from the file goes
by a hash of its name. Without recorded durations, `testShards` runs `test`.

Use `-PtestForkEvery=50` to replace a test JVM after 50 detected test classes, limiting state
retained across classes. The default is `0` (no class limit). Gradle counts candidate classes
passed to test workers before TestNG group filtering, so classes excluded by groups still count
toward each batch. `--tests` can narrow candidates, but wildcard filters may still count classes
that execute no matching tests. Test methods, data-provider rows and factory instances do not
count separately.
Tasks using TestNG XML suites and async-profiler keep recycling disabled; task-specific
isolation, such as SASL's one class per worker, takes precedence.

Test JVMs write heap dumps on heap exhaustion to `/tmp/java_pid<PID>.hprof`, collected by CI's
existing failure artifacts. Set `-PtestHeapDumpPath=<existing-directory>` to use another directory.
[The Pulsar Performance Testing Framework](tests/performance/README.md) leads to tools for analyzing them.

Failed tests are retried once by default (`testRetryCount=1`; `0` when running inside the IDE). When
running tests locally, prefer **`-PtestRetryCount=0`** to catch failures (including flakiness) early
instead of having retries mask them.

### Netty buffer leak detection

Tests enable Netty's `paranoid` leak detection by default, using `ExtendedNettyLeakDetector`
to include test names in leak reports and write `netty_leak_*.txt` files. Leaks are detected with a
GC after the test methods of each test class and when the test JVM finishes, and a report names the
test that was running when the leaked buffer was allocated. Set
`NETTY_LEAK_DUMP_DIR` to choose the output directory (the default is the JVM's temporary directory).

`NETTY_LEAK_DETECTION=report` (the default) reports leaks without failing tests.
In CI, `NETTY_LEAK_DETECTION=fail_on_leak` makes the leak-reporting step fail the job when dumps
are found. Unit, integration, and system test jobs collect dumps from both the test JVMs and
Pulsar Docker containers, including reports generated during container shutdown. For local tests, use `-PtestExitJvmOnLeak=true` to fail the test JVM on a detected leak:

```bash
NETTY_LEAK_DUMP_DIR=/tmp/pulsar-netty-leaks ./gradlew :pulsar-client-original:test \
  --tests "ConsumerBuilderImplTest" -PtestExitJvmOnLeak=true -PtestRetryCount=0
```

Set `NETTY_LEAK_DETECTION=off` to disable detection, or use
`-PtestLeakDetectionLevel=simple|advanced|paranoid|disabled` to change its level.
`-PtestExitJvmOnLeakDelayMillis=1000` controls the delay before exiting on a leak.
Detection is disabled automatically for `-PtestAsyncProfiler` and `profilingIntegrationTest`
to avoid distorting profiles.

### Micro benchmarks (JMH)

For a **micro**-level question — what a single method, data structure or codec costs — write a
[JMH](https://openjdk.org/projects/code-tools/jmh/) benchmark under `microbench/`. JMH handles warm-up,
dead-code elimination and measurement, none of which hand-written timing code gets right, and
[`CODING.md`](CODING.md#performance) asks for optimizations to be backed by evidence: for a small
self-contained change, a benchmark is the strongest kind. [`microbench/README.md`](microbench/README.md)
describes building and running the benchmarks, profiling them with async-profiler and visualizing the
results.

### Profiling tests with async-profiler

Profiling a *test run* answers the question a micro benchmark cannot: not what one method costs, but
where a broker actually spends its time end to end.

> **When the numbers matter, profile and benchmark on Linux x86_64.** That is Pulsar's most common
> deployment target, and results from elsewhere do not carry over. Two differences bite in
> particular: async-profiler supports only some of its sampling engines on macOS, so a profile taken
> there is less reliable; and `System.nanoTime()` is far more expensive on macOS than on Linux, which
> skews the results in some cases — code that times itself, and JMH's own measurement loop, both pay
> that cost. Working on macOS or arm64 is fine for finding your way around the code — just treat what
> it tells you as provisional until it is confirmed on Linux x86_64.

#### Profiling a module's tests

Pass **`-PtestAsyncProfiler`** to run a test task under
[async-profiler](https://github.com/async-profiler/async-profiler). The build finds the profiler
library in `LIBASYNCPROFILER_PATH`, and falls back to the copy that Amazon Corretto ships inside the
JDK that runs the tests, so on Corretto no setup is needed at all:

```bash
# only needed when the JDK does not ship async-profiler
export LIBASYNCPROFILER_PATH=$(ls $JAVA_HOME/lib/libasyncProfiler.*)
./gradlew :pulsar-broker:test -PtestAsyncProfiler --tests "<SomeTest>"
```

Enabling it runs the tests in a single JVM with retries off and a pre-touched fixed-size heap, and
sends log4j output to a file, so that one run produces one profile that isn't distorted by console
logging or by heap resizing. The task always re-runs and is never cached. **Manual tests are enabled
automatically** whenever profiling is on — the long-running, load-generating tests that are otherwise
skipped are usually the ones worth profiling — so `ENABLE_MANUAL_TEST` does not have to be exported. Recordings are written to
`build/test-profiles/` in the repository root, named after the test task and stamped with the start
time and the pid — for example `test_profile_pulsar-broker-test_20260904-114040_23420.jfr`, next to
`test_profile_pulsar-broker-test.log`. See
[Performance recording analysis](#performance-recording-analysis) below.

The defaults can be tuned with `-Ptest.asyncprofiler.event=<event>` (the CPU sampling engine:
`cpu` on Linux, `itimer` elsewhere — see
[CPU sampling engines](https://github.com/async-profiler/async-profiler/blob/master/docs/CpuSamplingEngines.md)),
`-Ptest.asyncprofiler.opts=<agent options>` (default `event=<event>,all,alloc=2m,jfrsync=profile`),
`-Ptest.asyncprofiler.outputformat=jfr|html|collapsed`, `-Ptest.asyncprofiler.dir=<dir>` (use it to
keep the profiles of an A/B comparison apart) and `-Ptest.asyncprofiler.libpath=<path>`.

`outputformat` only sets the file extension; the format itself comes from the agent options, and the
default `jfrsync=profile` forces a JFR recording. To get something other than JFR, override both — to
profile exception creation, for example (Linux only):

```bash
./gradlew :pulsar-broker:test -PtestAsyncProfiler --tests "<SomeTest>" \
  "-Ptest.asyncprofiler.opts=event=Java_java_lang_Throwable_fillInStackTrace,tree,reverse" \
  -Ptest.asyncprofiler.outputformat=html
```

#### Profiling an integration-test cluster

The module tests above profile the JVM the tests run in. `profilingIntegrationTest` profiles the
**broker, bookies and other components inside the containers** of an integration test's cluster, for
any integration test and without changing it. See
[Profiling an integration test](tests/README.md#profiling-an-integration-test).

#### Profiling a performance scenario, including off-CPU time

The performance testing framework's `profile` task profiles a whole scenario — a cluster and its workload
applications — with three recorders running at the same time in each profiled JVM:
[async-profiler](https://github.com/async-profiler/async-profiler) samples CPU time and allocations,
JDK Flight Recorder (JFR) records the JVM's own events, such as monitor contention, thread parking and
garbage collection, into the same recording, and [jonoffcpu](https://github.com/jonoffcpu/jonoffcpu),
which bundles async-profiler, records from the kernel every interval in which a thread was blocked.
Joined to the Java stacks, those intervals give **off-CPU** profiles: where threads wait on locks,
monitors, queues, I/O or GC, not only where they use CPU. See
[Pulsar Performance Testing Framework](#pulsar-performance-testing-framework).

#### Performance recording analysis

[The framework's guide](tests/performance/README.md) leads to rendering these recordings into
flame graphs, opening them in JDK Mission Control or IntelliJ IDEA, analyzing them with an AI agent,
and investigating memory leaks in heap dumps.

### Integration tests

The integration tests under `tests/` start Pulsar clusters in Docker containers with
[Testcontainers](https://testcontainers.com/) and test them with TestNG, so **Docker must be installed
and running**. `integrationTest` builds the Docker test image when something that goes into it has
changed. The full integration suite is heavy and slow: **in local development, always run individual
integration tests**, selected with `--tests`, and run the **entire** set with Personal CI (below).
[`tests/README.md`](tests/README.md) describes running them, selecting TestNG suites and groups, the test
images and profiling a test's cluster.

### Pulsar Performance Testing Framework

The Pulsar Performance Testing Framework, in [`tests/performance`](tests/performance/README.md), is for
running performance experiments: it runs a Pulsar cluster and its workloads in Docker on one host, as a
scenario file describes them, and writes a report for every run with throughput, latency, delivery and
ordering checks and the host's CPU state. Runs can be profiled with async-profiler, JDK Flight Recorder
and jonoffcpu's off-CPU recording at the same time, and two revisions can be compared, with A/B charts
of their throughput, backlog and latency. Everything runs from the command line and writes its results
to files, which makes the experiments automatable, including tuning by AI agents.
[`tests/performance/README.md`](tests/performance/README.md) is a tutorial for configuring a Linux host
for consistent results, running a scenario, reading its report, profiling a run and comparing
revisions.

### Running the full CI pipeline (Personal CI)

The shared `setup-gradle` action automatically selects a smaller memory profile on Linux runners
with up to 8 GiB of physical RAM: a `2g` Gradle heap, two workers across projects, up to two test
forks per task, and new test workers after 50 detected classes. Larger runners retain the usual
settings. The action's `memory-profile` input accepts `auto` (default), `low-memory` (force the
smaller profile), or `standard` (leave the memory settings unchanged). Command-line `-Dorg.gradle.jvmargs`,
`--max-workers` and `-Ptest*` options can override the profile settings.

Develocity injection and build-scan publishing are disabled when the workflow repository is
private or its visibility is unavailable, even if an access key is configured. Public repositories
can also disable them with the action's `build-scan-publish: 'false'` input. CodeQL runs by default
for public repositories; private repositories with GitHub Code Security enabled can opt in by
setting the repository variable `CI_ENABLE_CODEQL=true`.

The CI workflows declare the token permissions needed by their jobs, including reading PR changes.
This supports repositories whose organization or enterprise enforces read-only default workflow
permissions. Explicit permissions do not override restrictions on tokens for fork pull requests or
enterprise policies that prohibit particular actions.

The full test suite is large and slow to run locally. While iterating on a change, run only the
narrowly-scoped tests relevant to the change (a single test class or package, see above) rather than
a module's entire test task. To validate a larger change against the **full** CI pipeline, do not run
everything locally — use **Personal CI**, which runs Pulsar's CI workflows in the contributor's own
GitHub fork.

If Personal CI is not yet set up, follow the
[Personal CI documentation](https://pulsar.apache.org/contribute/personal-ci/) to enable it on your
fork. Once it is set up, the loop is:

1. Keep the local `master` up-to-date with `apache/pulsar` and rebase the feature branch on it.
2. Push the feature branch to the **fork** to trigger CI runs there. CI runs against the PR opened in
   your own fork (it is normal to have a PR open in the fork *and* a PR for the same branch open in
   `apache/pulsar` at the same time).
3. Monitor CI status on the fork and fix failures.
4. Open the PR to `apache/pulsar` only after the fork's CI is green.

Once the PR to `apache/pulsar` has been opened, stop rebasing as part of this loop: step 1's rebase
no longer applies — bring in upstream changes by merging instead (see [Pull requests](#pull-requests)).

### Running CI in `apache/pulsar`

The CI quota of `apache/pulsar` is shared by all contributors, and the very high number of automated issues
and PRs overuses it. When the queue is full of small PRs for low priority issues, higher priority work has
to wait. CI therefore runs in `apache/pulsar` after a PR has been reviewed, instead of running again after
each review round. The main CI workflows fail in the `Preconditions` job until the PR is ready. A PR is
ready when either

- it has at least 2 approvals from committers, no committer is requesting changes, no review thread with
  committer comments is unresolved, it isn't a draft, and it isn't stacked on top of another open PR, or
- a committer has added the `ready-to-test` label to it.

This also affects merging. Branch protection of `master` requires one approval, but it also requires the
`Pulsar CI checks completed` check, which fails until the PR is ready. A PR with code changes therefore needs
either 2 committer approvals or the `ready-to-test` label before it can be merged into `master`.

Until a PR is ready, test the change with **Personal CI** (above) and link the PR in your fork in the PR
description. The workflows don't restart on their own when the PR is approved, review threads are resolved
or the label is added: comment `/pulsarbot rerun` on the PR to start them.

A rerun tests the same merge commit as the original run, so it doesn't include changes made to `master` since
the last push. When `master` has moved a lot since then, merge the latest `master` into the PR branch and push
it once the PR is ready, instead of using `/pulsarbot rerun`. Do the same when the workflow run is older than
30 days, since GitHub doesn't allow re-running it.

Review threads that only have comments from the PR author don't count as unresolved, and documentation-only
changes aren't subject to this check. If the check itself fails unexpectedly, for example because of a GitHub
API error, it logs a warning and CI runs. The number of approvals and the other rules are configured with the
inputs of the [`check-pr-ready-to-test`](.github/actions/check-pr-ready-to-test/action.yml) action.

**Use the `ready-to-test` label only when you are sure that the PR needs a CI run in `apache/pulsar` before
it has been reviewed, or when it has one committer approval and you consider it ready to be merged.** It
isn't meant to be added by default.

**A human must add the label in the GitHub UI, after inspecting the PR.** AI agents, bots and scripts must never
add it, even if a committer asks them to or they run with a committer's credentials. The label shows that a
human committer has made the decision, and it loses its meaning when automation adds it.

**Pace your changes.** Committers should be aware of what CI runs cost and spend the shared resources in a
reasonable way. Spread PRs for low priority issues over a longer period of time instead of opening or
updating many of them at once, so that higher priority work doesn't have to wait in the queue.

### Retrying CI after flaky-test failures

Pulsar has a large number of flaky tests, so GitHub Actions jobs on a PR sometimes fail for reasons
unrelated to the change. When a failure appears to be flakiness rather than a regression caused by the
PR, comment **`/pulsarbot rerun`** on the PR to re-run the failed jobs of the workflow run. It only
takes effect once the workflow run has **completed** (all jobs finished), so wait for the run to
finish before commenting.

For a PR from a fork, a project maintainer must **approve** the workflow runs before they execute, and
approval is required again whenever new changes are pushed. This adds latency to each run and makes it
slow to tell flaky failures apart from genuine ones. Setting up **Personal CI** (above) sidesteps this
— the full pipeline runs in your own fork without maintainer approval — so it is especially useful when
a PR has legitimate test failures that you need to iterate on.

If a flaky test that is unrelated to your change blocks your PR, you can move it to the `flaky` group
or disable it within your PR to unblock merging — and report it (search the
[existing flaky-test issues](https://github.com/apache/pulsar/issues?q=is%3Aissue+state%3Aopen+flaky)
first). Don't push empty "trigger CI" commits to force a rerun; use `/pulsarbot rerun` instead.

## Pull requests

PRs must follow `.github/PULL_REQUEST_TEMPLATE.md`. PR titles follow the
`[<type>][<optional scope>] <description>` convention (e.g. `[fix][broker] ...`,
`[improve][build] ...`) — refer to `.github/workflows/ci-semantic-pull-request.yml` for the valid
`[type]` and `[scope]` prefixes, which are enforced by CI. The `<description>` should be in
imperative form, like a good commit message's subject line, and **should not reference issue numbers**
(put `Fixes #N` / `Closes #N` in the description instead).

**Keep each PR focused on one change.** Don't bundle unrelated drive-by refactoring (for example,
de-duplicating code you happened to touch) into a feature or bug-fix PR — it widens the review surface
and the risk; note such improvements as follow-ups instead. Likewise, **don't reformat unrelated files
or lines that aren't part of your change** (whitespace, import reordering, re-wrapping) — drive-by
formatting hides the real change in review and pollutes `git blame`. **Discuss large refactorings on
dev@pulsar.apache.org before investing effort**: there are many similar code duplications across
Pulsar, and a PR for each creates more maintainer burden than value. AI agents make it easy to generate
large volumes of refactoring PRs, and the project pushes back on these. Every change needs a real,
identifiable contributor who takes responsibility for it; unattributed AI-agent-style contributions —
especially larger ones from anonymous profiles or from people not actually using Pulsar — are typically
rejected.

**Describe the change.** The PR description must cover, at minimum, the **Motivation (why?)** and the
**Modifications (what / how?)** — these map to the corresponding sections of the PR template. A title
alone, or a description that only restates the title, is not sufficient. Link the related issue with
`Fixes #N` (or equivalently `Closes #N`) for an issue the PR resolves, `Main Issue: #N` for one task
of a larger issue, or `PIP: #N` for a proposal.

**Never rebase a PR branch once the PR is opened in `apache/pulsar`.** Rebasing rewrites history and
disrupts reviewers (it invalidates review comments and makes incremental diffs unreadable). To bring
in upstream changes, instead fetch from the `apache/pulsar` remote and **merge** its `master` into the
PR branch:

```bash
git fetch <apache-pulsar-remote>          # e.g. `upstream` or `apache`
git merge <apache-pulsar-remote>/master
```

(Rebasing onto an updated `master` is fine *before* the PR is opened — see the Personal CI loop above
— but not after.)

### Limit on open pull requests

A contributor without write access to `apache/pulsar` can have at most **5 pull requests open** at the
same time, draft pull requests included. Committers are not affected. The limit is configured with
`creation_cap` in [`.asf.yaml`](.asf.yaml).

- With 5 or more open pull requests, GitHub refuses a new one. You can open a new pull request once
  fewer than 5 of yours are open, for example when one is merged or closed. Existing pull requests are
  not closed, so a contributor with more than 5 open pull requests has to get below 5 first.
- The limit is on pull requests open at the same time, not on how many you contribute over time. You
  can keep working on branches in your fork and open the pull request when you are below the limit.
- Reviewing other contributors' pull requests is welcome and is not limited.
- If reviews of your pull requests are delayed, ask for a review on the dev@pulsar.apache.org mailing
  list or in the Apache Pulsar Slack (see [Discussions](https://pulsar.apache.org/community/#section-discussions)).

Review capacity is the project's bottleneck. The limit keeps the amount of work in progress
manageable: a contributor at the limit responds to review feedback and gets a pull request merged or
closed before opening the next one. It limits submission volume and does not judge anyone's tools;
pull requests opened with AI tools count toward the same limit. Fully automated pull requests are not
accepted in Pulsar: the contributor must be a human who personally reviews the change, submits it and
takes responsibility for it, as described in [AI coding agents](#ai-coding-agents).

#### Exemptions

The GitHub logins listed in `bypass_users` in `.asf.yaml` are exempt from the limit. Exemptions are
generally for regular contributors with a track record of merged pull requests and timely responses to
review feedback, whose GitHub account has a public history.

To request an exemption, send an email to dev@pulsar.apache.org with your GitHub login and a short
description of your contributions. If your GitHub account is new, your profile doesn't show your real
name, or your activity is private, explain why in the request, since otherwise it is hard to tell a
person from an automated account. If there are no objections, a committer adds the login to
`bypass_users` with a pull request.

### Reviewing pull requests

At the beginning of a review, check the related issue and search for other PRs addressing the same
problem, including closed and merged PRs. Check whether the issue author volunteered to submit a PR
or another contributor is already working on it. If work overlaps or the problem is already fixed,
resolve that with the contributors before spending time on a detailed code review. Also check that
the PR description links the issue it resolves with `Fixes #N` or `Closes #N`.

### Branches and backports

Target `master` first. Once the change is merged, **project maintainers handle backporting** a bug or
security fix to the supported maintenance branches (`branch-4.2`, `branch-4.0`, …) when
the bug is also present there, per the
[release/support policy](https://pulsar.apache.org/contribute/release-policy/). New **features** are
**not** added to LTS / maintenance branches without a dev@pulsar.apache.org discussion (and usually a
PIP), to avoid regressions in stable releases.

Backporting is done by **cherry-picking commits in their original merge order**, which avoids
unnecessary merge conflicts; sometimes a dependent change must be cherry-picked before the fix itself.
AI tools are effective at resolving the merge conflicts that arise during a backport.

## Reporting security vulnerabilities

See [`SECURITY.md`](SECURITY.md) (latest at <https://github.com/apache/pulsar/security/policy>) and
<https://pulsar.apache.org/security/>. In short: report a
suspected vulnerability **privately** (never in a public issue, PR, or commit), and never reveal the
security nature of a change in public until it is announced. An **already-public** CVE that you only
want to check Pulsar's exposure to is *not* a private disclosure — search the CVE id in apache/pulsar
PRs/issues first, then ask via a GitHub issue or dev@pulsar.apache.org.

## AI coding agents

AI-assisted contributions must follow the
[ASF Generative Tooling guidance](https://www.apache.org/legal/generative-tooling.html).
A human contributor must review and verify the change, submit it, and take responsibility for it,
including responding to review feedback. Fully autonomous agents opening PRs or filing reports
without human oversight are not acceptable.

Before asking an agent to implement a fix, perform these checks or verify the agent's findings:

1. **Confirm the bug still exists on the latest `master` from `apache/pulsar`.** Run the reproducing
   test with only the test changes, without the proposed fix, and check that it fails for the reported
   reason. Confirm it passes with the fix applied; follow the [testing conventions](CODING.md#testing-conventions).
2. **Check existing issues and who is working on them.** Read the description, comments, and assignees,
   including whether the issue author selected **"I'm willing to submit a PR!"**. An unassigned issue
   may still have someone working on it. Coordinate with them before directing an agent to implement it.
3. **Search open, closed, and merged PRs for the same problem.** Check issue references as well as
   keywords, since a PR may not be linked to the issue. Coordinate with existing PR authors before
   starting overlapping work. If an author does not respond promptly or you want to demonstrate an
   alternative solution, a new PR is acceptable; reference the earlier work and explain the difference.

Before pushing, inspect the changes and validate the agent's output with the relevant checks and tests.
After pushing or posting, check the actual result on GitHub: the diff, PR title and description,
and review replies. Ensure descriptions and replies contain the intended text, with no unresolved
placeholders or local file references left by the tooling.

When using an agent to address review feedback, verify that its replies answer the individual comment
threads. A generated summary that claims all feedback is addressed does not replace those replies.
Respond personally to questions about human oversight of the agent.

The [review checks](#reviewing-pull-requests) also apply to AI-assisted PRs.

If you use an AI coding assistant (Claude Code, Copilot, Cursor, Gemini, Codex, Aider, …), see
[`AGENTS.md`](AGENTS.md) for the agent-facing guidance — a routing index into this guide,
[`ARCHITECTURE.md`](ARCHITECTURE.md), [`CODING.md`](CODING.md), and [`SECURITY.md`](SECURITY.md), plus
the guardrails that apply specifically to AI-made changes. The integration tests, the Pulsar Performance
Testing Framework and the microbenchmarks have agent guides of their own, which `AGENTS.md` links.
