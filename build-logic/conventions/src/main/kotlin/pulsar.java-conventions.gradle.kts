/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

import java.io.File
import org.gradle.api.attributes.java.TargetJvmVersion
import org.gradle.api.tasks.testing.logging.TestExceptionFormat

plugins {
    `java-library`
    id("pulsar.code-quality-conventions")
}

val catalog = the<VersionCatalogsExtension>().named("libs")

// Versions for dependencies injected by the component-metadata rules below, captured as plain
// strings so the rule closures stay configuration-cache compatible (and so the injected deps carry
// explicit versions rather than relying on the alignment platform being on every classpath).
val jakartaActivationApiVersion = catalog.findVersion("jakarta-activation").get().requiredVersion
val angusActivationVersion = catalog.findVersion("angus-activation").get().requiredVersion
val grpcVersion = catalog.findVersion("grpc").get().requiredVersion

// Internal version-alignment platform bucket.
// The enforced platform (:pulsar-dependencies) must align the build's OWN resolution but must NOT
// leak into the published apiElements/runtimeElements variants: an enforcedPlatform recorded in
// published Gradle Module Metadata forces Pulsar's internal versions onto downstream Gradle
// consumers and strips their ability to override (Gradle's platforms docs warn against using
// enforcedPlatform on a component intended for consumption). Declaring it on a non-consumable,
// non-resolvable bucket that only the resolvable build classpaths extend keeps full build-time
// alignment (and feeds versionMapping for POM versions) while leaving it out of publication.
// Consumers get the separate, non-enforced pulsar-bom for version recommendations instead.
val internalPlatform = configurations.dependencyScope("internalPlatform") {
    description = "Enforced version-alignment platform for build resolution only; never published."
}
// Wire the alignment platform onto the build's resolvable classpaths by name. These configurations
// are created by the Java plugin before this convention's body runs, so the name match reliably
// fires for them. (Matching on the mutable isCanBeResolved/isCanBeConsumed flags is NOT reliable for
// configurations created later via `configurations.creating {}` — their flags are set inside the
// creation block, after a flag-based configureEach predicate has already evaluated the legacy
// defaults.) The consumable variants apiElements/runtimeElements are intentionally not listed, so
// the enforced platform stays out of published Gradle Module Metadata. Custom resolvable
// configurations that collect artifacts and need the same alignment (notably the distributions'
// `distLib`, which feeds the binary distribution checked by checkBinaryLicense) extend
// `internalPlatform` explicitly where they are declared.
val platformAlignedClasspaths = setOf(
    "compileClasspath", "runtimeClasspath",
    "testCompileClasspath", "testRuntimeClasspath",
    "annotationProcessor", "testAnnotationProcessor",
)
configurations.matching { it.name in platformAlignedClasspaths }.configureEach {
    extendsFrom(internalPlatform.get())
}

// Java 17 is a compatibility promise for client libraries and user-written Functions/IO APIs.
// Keep this list explicit: a new server module must not silently lower its baseline, and a new
// client dependency must be reviewed before joining the Java 17 dependency closure. Gradle's JVM
// attributes reject project dependencies from this group onto Java 21 modules.
val clientProjects = setOf(
    ":pulsar-client-api", ":pulsar-client-api-v5", ":pulsar-client-admin-api",
    ":pulsar-tls-factory-api", ":pulsar-http-client-api", ":pulsar-common",
    ":pulsar-client-original", ":pulsar-client-v5", ":pulsar-client-admin-original",
    ":pulsar-client-auth-athenz", ":pulsar-client-auth-sasl", ":pulsar-client-messagecrypto-bc",
    ":pulsar-client-shaded", ":pulsar-client-all", ":pulsar-client-admin-shaded",
    ":pulsar-client-v5-shaded", ":pulsar-client-v5-all", ":pulsar-client-fastutil-minimized",
    ":pulsar-client-tools-api", ":pulsar-client-tools", ":pulsar-client-tools-test",
    ":pulsar-client-tools-customcommand-example", ":pulsar-cli-utils",
    ":pulsar-package-management:pulsar-package-core",
    ":pulsar-functions:pulsar-functions-api", ":pulsar-io:pulsar-io-core",
    // Bundled with the client CLI tools, whose conf/log4j2.yaml configures its appender.
    ":pulsar-log4j2-prometheus-metrics",
    // Test support must also load in the Java 17 consumer compatibility test JVM.
    ":buildtools", ":testmocks", ":tests:pulsar-client-java-compatibility",
)
val pulsarJavaVersion = providers.gradleProperty("pulsarJavaVersion").map { it.toInt() }.orElse(21)
val pulsarClientJavaVersion = providers.gradleProperty("pulsarClientJavaVersion").map { it.toInt() }.orElse(17)
val mainJavaVersion = if (path in clientProjects) pulsarClientJavaVersion.get() else pulsarJavaVersion.get()
// Client tests can embed the broker and Functions implementation. Test bytecode and dependency
// resolution therefore have their own baseline, independent of the published main artifact.
val testJavaVersion = if (path == ":tests:pulsar-client-java-compatibility") {
    pulsarClientJavaVersion
} else {
    providers.gradleProperty("testJavaVersion").map { it.toInt() }
}
// A newer test JVM (-PtestJavaVersion=25) only changes the test launcher; test sources are still
// compiled by the Gradle JDK, which may not support a release above the server baseline.
val testRelease = minOf(testJavaVersion.getOrElse(pulsarJavaVersion.get()), pulsarJavaVersion.get())
if (path == ":tests:pulsar-client-java-compatibility") {
    tasks.withType<Test>().configureEach {
        systemProperty("pulsarClientJavaVersion", pulsarClientJavaVersion.get())
    }
}
java {
    sourceCompatibility = JavaVersion.toVersion(mainJavaVersion)
    targetCompatibility = JavaVersion.toVersion(mainJavaVersion)
}
configurations.matching { it.name in setOf("testCompileClasspath", "testRuntimeClasspath") }.configureEach {
    // Follow explicit module overrides too (for example the Java 21 performance tools).
    attributes.attributeProvider(TargetJvmVersion.TARGET_JVM_VERSION_ATTRIBUTE,
        tasks.named<JavaCompile>("compileTestJava").flatMap { it.options.release })
}

tasks.withType<JavaCompile>().configureEach {
    options.encoding = "UTF-8"
    options.release.set(mainJavaVersion)
    options.compilerArgs.addAll(listOf("-parameters", "-Xlint:deprecation", "-Xlint:unchecked"))
}

tasks.named<JavaCompile>("compileTestJava") {
    options.release.set(testRelease)
}

if (path in clientProjects) {
    val verifyClientJavaCompatibility = tasks.register<VerifyJavaCompatibility>("verifyClientJavaCompatibility") {
        group = "verification"
        description = "Check client/API classes and dependencies against pulsarClientJavaVersion."
        javaVersion.set(pulsarClientJavaVersion)
        classpath.from(sourceSets.main.get().output.classesDirs,
            configurations.named("compileClasspath"), configurations.named("runtimeClasspath"))
    }
    tasks.named("check") { dependsOn(verifyClientJavaCompatibility) }
    tasks.named("assemble") { dependsOn(verifyClientJavaCompatibility) }
}

configurations.configureEach {
    // Force Jackson version to match the version catalog. Transitive dependencies
    // (e.g. from jackson-bom) can pull in newer versions that break API compatibility
    // (EnumResolver.constructUsingToString signature changed in 2.19+).
    resolutionStrategy.eachDependency {
        if (requested.group.startsWith("com.fasterxml.jackson")) {
            if (requested.name == "jackson-annotations") {
                useVersion(catalog.findVersion("jackson-annotations").get().requiredVersion)
            } else {
                useVersion(catalog.findVersion("jackson").get().requiredVersion)
            }
        }
    }
}

dependencies {
    // Strip conflicting transitive dependencies from bookkeeper-server at the source. Handling them
    // here (rather than with a build-wide `configurations.all { exclude(...) }`) keeps them off the
    // classpath without leaking a per-dependency <exclusion> onto every dependency in every
    // published POM.
    //   - All BouncyCastle: BookKeeper's transitive bc-fips bundles a CryptoServicesRegistrar that
    //     conflicts with the non-FIPS bcprov-jdk18on. Pulsar manages its own BC deps; the FIPS
    //     modules (bcfips, pulsar-common/pulsar-broker-common tests) declare bc-fips directly.
    //   - log4j-slf4j-impl: the SLF4J 1.x bridge conflicts with Pulsar's SLF4J 2.x setup
    //     (log4j-slf4j2-impl), causing NoSuchMethodError in Log4jLoggerFactory at startup.
    components {
        withModule("org.apache.bookkeeper:bookkeeper-server") {
            allVariants {
                withDependencies {
                    removeAll {
                        it.group == "org.bouncycastle" ||
                            (it.group == "org.apache.logging.log4j" && it.name == "log4j-slf4j-impl")
                    }
                }
            }
        }
        // com.sun.activation:jakarta.activation bundles the jakarta.activation API classes together
        // with the implementation and was not republished past 2.0.x, so it conflicts with
        // jakarta.activation:jakarta.activation-api 2.1.x. Replace it everywhere with the API artifact
        // plus the Eclipse Angus implementation (the EE10 successor). async-http-client still depends
        // on it (https://github.com/AsyncHttpClient/async-http-client/issues/2190) and this rule also
        // guards against any future dependency pulling it in. The replacements carry explicit catalog
        // versions so they resolve on any classpath without relying on the alignment platform being
        // present (e.g. the protobuf plugin's *ProtoPath configurations do not extend it).
        all {
            allVariants {
                withDependencies {
                    if (removeAll { it.group == "com.sun.activation" && it.name == "jakarta.activation" }) {
                        add("jakarta.activation:jakarta.activation-api:$jakartaActivationApiVersion")
                        add("org.eclipse.angus:angus-activation:$angusActivationVersion")
                    }
                }
            }
        }
        // grpc-netty-shaded bundles its own relocated copy of Netty, which duplicates the Netty that
        // Pulsar already ships and stays outside Pulsar's Netty version management. The BookKeeper
        // stream-storage modules depend on it, but only reach the transport through gRPC's provider
        // lookup (ManagedChannelBuilder/ServerBuilder), so the unshaded grpc-netty, which uses
        // Pulsar's Netty, works in its place.
        all {
            allVariants {
                withDependencies {
                    if (removeAll { it.group == "io.grpc" && it.name == "grpc-netty-shaded" }) {
                        add("io.grpc:grpc-netty:$grpcVersion")
                    }
                }
            }
        }
        // async-http-client depends on the classic io.netty:netty-codec module, which in Netty 4.2
        // is an empty backwards-compatibility aggregator that only adds the unused
        // netty-codec-marshalling and netty-codec-protobuf modules to the classpath. The codec
        // modules async-http-client actually needs (netty-codec-base, netty-codec-compression)
        // come in through its netty-codec-http dependency.
        withModule("org.asynchttpclient:async-http-client") {
            allVariants {
                withDependencies {
                    removeAll { it.group == "io.netty" && it.name == "netty-codec" }
                }
            }
        }
        // libthrift is a transitive dependency of distributedlog-core.
        // libthrift 0.23.0 upgraded to jakarta.* and HttpComponents 5 deps for its HTTP/servlet
        // transports, which distributedlog-core does not use (only TJSON/TMemory serialization is needed).
        // Add a component metadata rule to exclude the unnecessary dependencies.
        withModule("org.apache.thrift:libthrift") {
            allVariants {
                withDependencies {
                    removeAll {
                        (it.group == "jakarta.annotation" && it.name == "jakarta.annotation-api") ||
                        (it.group == "jakarta.servlet" && it.name == "jakarta.servlet-api") ||
                        it.group == "org.apache.httpcomponents.client5" ||
                        it.group == "org.apache.httpcomponents.core5"
                    }
                }
            }
        }
    }

    // Enforced platform pins all dependency versions from the version catalog (the Gradle
    // equivalent of Maven's dependencyManagement). Declared on the internal, non-published
    // `internalPlatform` bucket (see above) so it aligns the build's resolvable classpaths
    // without leaking the enforced platform into published apiElements/runtimeElements metadata.
    "internalPlatform"(enforcedPlatform(project(":pulsar-dependencies")))

    // Resolve lz4-java capability conflict: at.yawk.lz4:lz4-java (used by Pulsar) and
    // org.lz4:lz4-java (used by kafka-clients) both provide the org.lz4:lz4-java capability.
    // Prefer at.yawk.lz4 which is the version Pulsar standardizes on.
    configurations.configureEach {
        resolutionStrategy.capabilitiesResolution.withCapability("org.lz4:lz4-java") {
            select("at.yawk.lz4:lz4-java:0")
        }
    }

    // Annotation processing for Lombok
    "compileOnly"(catalog.findLibrary("lombok").get())
    "annotationProcessor"(catalog.findLibrary("lombok").get())
    "testCompileOnly"(catalog.findLibrary("lombok").get())
    "testAnnotationProcessor"(catalog.findLibrary("lombok").get())

    // Common test dependencies (from parent POM)
    if (project.name != "buildtools") {
        "testRuntimeOnly"(project(":buildtools"))
    }
    "testImplementation"(catalog.findLibrary("testng").get())
    "testImplementation"(catalog.findLibrary("mockito-core").get())
    "testImplementation"(catalog.findLibrary("assertj-core").get())
    "testImplementation"(catalog.findLibrary("awaitility").get())
    "testImplementation"(catalog.findLibrary("system-lambda").get())
    "testImplementation"(catalog.findLibrary("slf4j-api").get())
    // log4j-jul is needed at test runtime to support the JUL bridge JVM argument below
    "testRuntimeOnly"(catalog.findLibrary("log4j-jul").get())
}

// Allow overriding the JDK used for running tests via -PtestJavaVersion=17.
val javaToolchains = extensions.getByType<JavaToolchainService>()
// Effective Java major version used to run tests: the -PtestJavaVersion override when set,
// otherwise the JVM running Gradle.
val testJavaMajorVersion = testJavaVersion.orNull ?: JavaVersion.current().majorVersion.toInt()
val asyncProfilerEnabled = providers.gradleProperty("testAsyncProfiler")
    .map { it.isBlank() || it.toBoolean() }
    .getOrElse(false)
// The number of CPUs that test JVMs see, -PtestCpuCount=1 or TEST_CPU_COUNT=1, to catch code that stalls or
// deadlocks when there are few CPUs: thread pools, the common pool and event loops size themselves by the CPU
// count. Unset or blank means no limit.
val testCpuCount = providers.gradleProperty("testCpuCount")
    .orElse(providers.environmentVariable("TEST_CPU_COUNT"))
    .map { it.trim() }
    .filter { it.isNotEmpty() }
    .map { value ->
        value.toIntOrNull()?.takeIf { it > 0 }
            ?: throw GradleException("testCpuCount must be a positive integer, was '$value'")
    }
    .orNull

tasks.withType<Test>().configureEach {
    testJavaVersion.orNull?.let { version ->
        javaLauncher.set(javaToolchains.launcherFor {
            languageVersion.set(JavaLanguageVersion.of(version))
        })
    }
    useTestNG {
        // Group classes and factory instances so their fixtures are released promptly.
        isPreserveOrder = true
        isGroupByInstances = true
        listeners.addAll(listOf(
            "org.apache.pulsar.tests.PulsarTestListener",
            "org.apache.pulsar.tests.AnnotationListener",
            "org.apache.pulsar.tests.FailFastNotifier",
            "org.apache.pulsar.tests.ThreadLeakDetectorListener",
            "org.apache.pulsar.tests.SingletonCleanerListener",
        ))
        // TestNG group filtering: -PtestGroups=broker,broker-admin -PexcludedTestGroups=flaky
        providers.gradleProperty("testGroups").orNull?.let { groups ->
            includeGroups(*groups.split(",").map { it.trim() }.toTypedArray())
        }
        val excludedTestGroups = providers.gradleProperty("excludedTestGroups").getOrElse("quarantine,flaky")
        excludeGroups(*(excludedTestGroups.split(",").map { it.trim() }.toTypedArray()))
    }
    testLogging {
        events("FAILED")
        exceptionFormat = TestExceptionFormat.FULL
        showStackTraces = true
        showExceptions = true
        showCauses = true
    }
    maxHeapSize = providers.gradleProperty("testMaxHeapSize").getOrElse("1300m")
    maxParallelForks = providers.gradleProperty("testMaxParallelForks").map { it.toInt() }.getOrElse(4)
    forkEvery = providers.gradleProperty("testForkEvery").map { it.toLong() }.getOrElse(0L)
    val failFastValue = providers.gradleProperty("testFailFast").getOrElse("true").toBoolean()
    failFast = failFastValue
    val ideaActive = providers.systemProperty("idea.active").map { it.toBoolean() }.getOrElse(false)
    val defaultTestRetryCount = if (ideaActive) "0" else "1"
    systemProperty("testRetryCount", providers.gradleProperty("testRetryCount").getOrElse(defaultTestRetryCount))
    systemProperty("testFailFast", failFastValue.toString())
    // Restore the test leak detector defaults from the Maven build. CI's report_netty_leaks
    // step handles report vs. fail_on_leak after collecting the dumps from all test JVMs.
    val nettyLeakDetectionEnabled =
        providers.environmentVariable("NETTY_LEAK_DETECTION").getOrElse("report") != "off" && !asyncProfilerEnabled
    if (nettyLeakDetectionEnabled) {
        systemProperty("io.netty.customResourceLeakDetector", "org.apache.pulsar.tests.ExtendedNettyLeakDetector")
        systemProperty("org.apache.pulsar.tests.ExtendedNettyLeakDetector.exitJvmOnLeak",
            providers.gradleProperty("testExitJvmOnLeak").getOrElse("false"))
        systemProperty("org.apache.pulsar.tests.ExtendedNettyLeakDetector.exitJvmDelayMillis",
            providers.gradleProperty("testExitJvmOnLeakDelayMillis").getOrElse("1000"))
        systemProperty("io.netty.leakDetection.level",
            providers.gradleProperty("testLeakDetectionLevel").getOrElse("paranoid"))
        // Track every allocation with less overhead by recording only acquire/release operations.
        systemProperty("io.netty.leakDetection.targetRecords", "16")
        systemProperty("io.netty.leakDetection.acquireAndReleaseOnly", "true")
        systemProperty("io.netty.leakDetection.samplingInterval", "32")
        // Process weak references promptly when the test listener triggers leak detection.
        jvmArgs("-XX:+UnlockExperimentalVMOptions", "-XX:ReferencesPerThread=0", "-XX:+ParallelRefProcEnabled")
    } else {
        systemProperty("io.netty.leakDetection.level", "disabled")
    }
    jvmArgs(
        "-XX:+HeapDumpOnOutOfMemoryError",
        "-XX:HeapDumpPath=${providers.gradleProperty("testHeapDumpPath").getOrElse("/tmp")}",
        "--add-opens", "java.base/jdk.internal.loader=ALL-UNNAMED",
        "--add-opens", "java.base/java.lang=ALL-UNNAMED",
        "--add-opens", "java.base/java.io=ALL-UNNAMED",
        "--add-opens", "java.base/java.util=ALL-UNNAMED",
        "--add-opens", "java.base/sun.net=ALL-UNNAMED",
        "--add-opens", "java.management/sun.management=ALL-UNNAMED",
        "--add-opens", "jdk.management/com.sun.management.internal=ALL-UNNAMED",
        "--add-opens", "java.base/jdk.internal.platform=ALL-UNNAMED",
        "--add-opens", "java.base/java.nio=ALL-UNNAMED",
        "--add-opens", "java.base/jdk.internal.misc=ALL-UNNAMED",
        "-XX:+EnableDynamicAgentLoading",
        "-Xshare:off",
        "-Dio.netty.tryReflectionSetAccessible=true",
        "-Dpulsar.allocator.type=pooled",
        "-Dpulsar.allocator.exit_on_oom=false",
        "-Dpulsar.allocator.out_of_memory_policy=FallbackToHeap",
        "-Dpulsar.test.preventExit=true",
        // Bridge java.util.logging (JUL) to Log4j2 so that JUL logs from third-party libraries
        // (Jersey, gRPC, Guava, etc.) are bridged into the Log4j2 configuration
        "-Djava.util.logging.manager=org.apache.logging.log4j.jul.LogManager",
        // Force IPv4 to match Pulsar's runtime scripts (bin/pulsar, bin/bookkeeper). BookKeeper's
        // BookieId validation rejects IPv6 zone identifiers (e.g. fe80::1%lo0), so on hosts where the
        // loopback interface resolves to an IPv6 link-local address (notably macOS) bookies bound to
        // loopback would otherwise fail to start.
        "-Djava.net.preferIPv4Stack=true",
    )
    // Don't fsync the transaction log of the ZooKeeper servers that tests start: the requests that arrive
    // during an fsync wait for it, the clients' pings included, so a slow disk can stall a server long enough
    // for its clients to drop their connection.
    systemProperty("zookeeper.forceSync", "no")
    testCpuCount?.let { cpuCount ->
        jvmArgs("-XX:ActiveProcessorCount=$cpuCount")
        // The integration tests limit the CPUs of the Pulsar containers to the same count.
        systemProperty("testCpuCount", cpuCount.toString())
    }
    // Deliberately no org.apache.avro.SERIALIZABLE_* system properties here. Avro 1.12.2 (AVRO-4189)
    // only reflects over classes that are explicitly trusted, and Pulsar declares them where the
    // application hands over a class: building a schema from a class trusts it and everything the
    // derived schema references. Granting the whole Pulsar namespace here would give every test a
    // safety net that production does not have, so a path that fails to declare something would pass
    // in CI and fail for users.
    if (testJavaMajorVersion >= 24) {
        // Netty loads its native libraries (epoll, io_uring, tcnative) through
        // java.lang.System::loadLibrary, which is a restricted method as of Java 24. Without this
        // every test JVM that touches a Netty native transport prints a multi-line warning to
        // stderr, which is noise in test output and breaks assertions on empty stderr.
        jvmArgs("--enable-native-access=ALL-UNNAMED")
    }
}

// CI runs the unit test groups as `testShards` (see pulsar-build/run_unit_group_gradle.sh). A test task
// deals its classes to its forks round-robin, in class name order, before any of them runs, so a few slow
// classes that sort close together can share a fork while the other forks finish early. With
// `-PtestShards=N` and the durations in `-PtestShardDurations` (lines of "<seconds> <class name>", which CI
// records from its previous run of the group), `testShards` runs N test tasks with one fork each, which
// Gradle runs in parallel when the configuration cache is on, with the classes packed longest-first. A
// class missing from that file goes by a hash of its name. Every test class goes to exactly one shard, so
// the shards run the same tests as `test`. Without recorded durations, `testShards` runs `test`.
val testShardCount = providers.gradleProperty("testShards").map { it.toInt() }.getOrElse(0)
if (testShardCount > 0) {
    // Locals, so that the exclude spec below doesn't capture the script object (configuration cache).
    val shardCount = testShardCount
    val shardOfClass = mutableMapOf<String, Int>()
    val shardSeconds = DoubleArray(shardCount)
    providers.gradleProperty("testShardDurations")
        .flatMap { providers.fileContents(isolated.rootProject.projectDirectory.file(it)).asText }
        .getOrElse("")
        .lines()
        .mapNotNull { line ->
            val fields = line.trim().split(Regex("\\s+"))
            val seconds = fields[0].toDoubleOrNull()
            // No test class runs for an hour in a CI job that times out after 60 to 75 minutes, so a duration that
            // long is a recording error. Packing by it would give the class a shard of its own and leave all the
            // other classes to the other shards, so the class goes by a hash of its name, like a class not in the file.
            if (seconds != null && seconds < 3600 && fields.size == 2) fields[1] to seconds else null
        }
        .sortedWith(compareByDescending<Pair<String, Double>> { it.second }.thenBy { it.first })
        .forEach { (className, seconds) ->
            val shard = shardSeconds.indices.minBy { shardSeconds[it] }
            shardOfClass[className] = shard
            shardSeconds[shard] += seconds
        }
    if (shardOfClass.isEmpty()) {
        tasks.register("testShards") {
            description = "Runs the tests with `test`, as there are no recorded durations to balance shards by."
            group = "verification"
            dependsOn("test")
        }
    } else {
        // FailFastNotifier creates this file when a test fails and, with testFailFast, skips the remaining
        // tests while it exists, so that a failure stops the other shards too. The shards share it, so it is
        // neither an output nor local state of theirs: Gradle doesn't run tasks whose outputs or local state
        // overlap at the same time.
        val failFastFile = layout.buildDirectory.file("test-shards/fail-fast")
        val resetFailFast = tasks.register<Delete>("testShardsResetFailFast") {
            delete(failFastFile)
        }
        val testSourceSet = project.the<SourceSetContainer>()["test"]
        // The `withType<Test>` blocks, in this plugin and in the modules, configure the shards like `test`, with
        // the same system properties, JVM arguments, TestNG options and task dependencies.
        val shards = (0 until shardCount).map { shard ->
            tasks.register<Test>("testShard${shard + 1}") {
                description = "Runs shard ${shard + 1} of $shardCount of the tests, in one fork."
                group = "verification"
                testClassesDirs = testSourceSet.output.classesDirs
                classpath = testSourceSet.runtimeClasspath
                maxParallelForks = 1
                exclude { element ->
                    val path = element.relativePath.pathString
                    if (element.isDirectory || !path.endsWith(".class")) {
                        false
                    } else {
                        // A nested class goes with its top-level class.
                        val className = path.removeSuffix(".class").substringBefore('$').replace('/', '.')
                        (shardOfClass[className] ?: Math.floorMod(className.hashCode(), shardCount)) != shard
                    }
                }
                systemProperty("testFailFastFile", failFastFile.get().asFile.absolutePath)
                dependsOn(resetFailFast)
            }
        }
        tasks.register("testShards") {
            description = "Runs the tests as $shardCount test tasks with one fork each, balanced by recorded durations."
            group = "verification"
            dependsOn(shards)
        }
    }
}

// Run tests under async-profiler, enabled with the single property `-PtestAsyncProfiler`
// (see CONTRIBUTING.md). The `test.asyncprofiler.*` properties below only tune the defaults and keep
// the names of the `testAsyncProfiler` Maven profile that the 4.x branches use. This is a second
// `configureEach` block so that it overrides the settings above, and so that the environment
// variable and JDK lookups it does stay out of the configuration cache inputs when profiling is off.
if (asyncProfilerEnabled) {
    // Locate the agent library: an explicit -Ptest.asyncprofiler.libpath wins, then the
    // LIBASYNCPROFILER_PATH environment variable (the variable microbench/README.md already uses for
    // profiling JMH benchmarks), and finally the copy that Amazon Corretto ships inside the JDK that
    // runs the tests.
    val testJvmHome = testJavaVersion
        .flatMap { version ->
            javaToolchains.launcherFor { languageVersion.set(JavaLanguageVersion.of(version)) }
                .map { it.metadata.installationPath.asFile.absolutePath }
        }
        .orElse(providers.systemProperty("java.home"))
    val libraryPath = providers.gradleProperty("test.asyncprofiler.libpath")
        .orElse(providers.environmentVariable("LIBASYNCPROFILER_PATH"))
        .orElse(testJvmHome.map { jvmHome ->
            sequenceOf("libasyncProfiler.so", "libasyncProfiler.dylib")
                .map { File(jvmHome, "lib/$it") }
                .firstOrNull(File::isFile)
                ?.absolutePath
        })
        .orNull
    if (libraryPath == null || !File(libraryPath).isFile) {
        throw GradleException(
            "-PtestAsyncProfiler is set but the async-profiler agent library "
                + (libraryPath?.let { "'$it' does not exist" } ?: "could not be located")
                + ". Set the LIBASYNCPROFILER_PATH environment variable (or "
                + "-Ptest.asyncprofiler.libpath) to the full path of libasyncProfiler.so (Linux) or "
                + "libasyncProfiler.dylib (macOS). Amazon Corretto ships one in \$JAVA_HOME/lib; "
                + "otherwise install async-profiler from "
                + "https://github.com/async-profiler/async-profiler/releases."
        )
    }
    // itimer is the only CPU sampling engine available outside Linux; on Linux the perf_events based
    // "cpu" engine produces the most accurate method profile.
    // https://github.com/async-profiler/async-profiler/blob/master/docs/CpuSamplingEngines.md
    val defaultEvent =
        if (providers.systemProperty("os.name").get().startsWith("Linux")) "cpu" else "itimer"
    val event = providers.gradleProperty("test.asyncprofiler.event").getOrElse(defaultEvent)
    // "all" (async-profiler 4.1+) adds wall clock, allocation, lock and native profiling on top of
    // the CPU engine that `event` selects.
    val profilerOptions = providers.gradleProperty("test.asyncprofiler.opts")
        .getOrElse("event=$event,all,alloc=2m,jfrsync=profile")
    // async-profiler derives the output format from the file name extension (jfr, html, collapsed,
    // folded), but only when nothing in `opts` already selects one — and the default `jfrsync` does.
    // Changing this to html therefore also means overriding test.asyncprofiler.opts, otherwise the
    // file is a JFR recording with an .html name.
    val outputFormat = providers.gradleProperty("test.asyncprofiler.outputformat").getOrElse("jfr")
    val outputDir = providers.gradleProperty("test.asyncprofiler.dir")
        .map { rootDir.resolve(it) }
        .getOrElse(rootDir.resolve("build/test-profiles"))

    tasks.withType<Test>().configureEach {
        val taskPath = path
        // async-profiler expands %t (start timestamp) and %p (pid) itself, which keeps the profiles
        // of separate runs, and of separate forks of one run, apart.
        val baseName = "test_profile_" + taskPath.removePrefix(":").replace(':', '-')
        val profileFile = File(outputDir, "${baseName}_%t_%p.$outputFormat")
        val logFile = File(outputDir, "$baseName.log")

        jvmArgs(
            // DebugNonSafepoints is a diagnostic option. It makes the profiler's stack traces of
            // JIT compiled frames accurate.
            "-XX:+UnlockDiagnosticVMOptions",
            "-XX:+DebugNonSafepoints",
            "-agentpath:$libraryPath=start,$profilerOptions,quiet,file=$profileFile",
        )
        // Logging to the console distorts the profile, so send log4j2 output to a file next to it.
        systemProperty("pulsar.test.logging.appender", "FILE")
        systemProperty("pulsar.test.logging.file", logFile.absolutePath)
        // The tests worth profiling are often the manual ones — long-running, load-generating cases
        // that ManualTestUtil skips unless this is set. Profiling one is exactly the situation they
        // exist for, so asking for a profile enables them. See ManualTestUtil.
        systemProperty("pulsar.test.enableManualTest", "true")
        // One test JVM at a time and no retries, so that a run produces a single comparable profile.
        maxParallelForks = 1
        forkEvery = 0
        systemProperty("testRetryCount", "0")
        // A profiling run has to actually run the tests, even when the task is up-to-date. Don't
        // "fix" this by declaring inputs: the point is to re-run, not to track a missing input. The
        // profiler settings are not task inputs, so a profiling run would otherwise also store a
        // build cache entry under the same key as an ordinary run.
        outputs.upToDateWhen { false }
        outputs.cacheIf("test runs under async-profiler are never cached") { false }
        doFirst {
            // async-profiler does not create the directory it writes the profile into.
            outputDir.mkdirs()
            val test = this as Test
            // Pre-touch a fixed size heap so that heap growth and GC resizing don't distort the
            // profile. This is read at execution time because a module may change maxHeapSize after
            // this convention has run, and because Gradle folds a jvmArgs("-Xmx...") into it.
            if (test.minHeapSize == null) {
                test.minHeapSize = test.maxHeapSize
                test.jvmArgs("-XX:+AlwaysPreTouch")
            }
            test.logger.lifecycle("Profiling {} with async-profiler into {}", taskPath, profileFile)
        }
    }
}

// Expose test classes for cross-module test dependencies (Maven test-jar equivalent), as a variant
// that only a dependency asking for its capability gets: see TestJars.kt
val testJar = tasks.register<Jar>("testJar") {
    archiveClassifier.set("tests")
    from(project.the<SourceSetContainer>()["test"].output)
}

configurations.consumable("testJarElements") {
    description = "The test jar, with the test dependencies, for the tests of other modules."
    extendsFrom(configurations["testImplementation"], configurations["testRuntimeOnly"])
    attributes {
        attribute(Usage.USAGE_ATTRIBUTE, objects.named<Usage>(Usage.JAVA_RUNTIME))
        attribute(Category.CATEGORY_ATTRIBUTE, objects.named<Category>(Category.LIBRARY))
        attribute(LibraryElements.LIBRARY_ELEMENTS_ATTRIBUTE, objects.named<LibraryElements>(LibraryElements.JAR))
        attribute(Bundling.BUNDLING_ATTRIBUTE, objects.named<Bundling>(Bundling.EXTERNAL))
    }
    outgoing {
        capability("${testJarCapability(project.path)}:${project.version}")
        artifact(testJar)
    }
}

// Set archive names to match Maven artifactId for nested modules, see defaultArchivesName.
the<BasePluginExtension>().archivesName.set(defaultArchivesName())

tasks.withType<Jar>().configureEach {
    manifest {
        attributes(
            "Implementation-Title" to project.name,
            "Implementation-Version" to project.version,
        )
    }
}

// Add a task for viewing all configurations for all projects in a simple way
tasks.register<DependencyReportTask>("allDependencies") {
    group = "help"
    description = "Displays the dependencies of all configurations of this project"
}

// ── sanityCheck ─────────────────────────────────────────────────────────────
// Pre-PR gate of this module: quickCheck plus compiling the main and test sources, unless that needs the
// shadow jar of a shaded module, which would be slow to build; the sources are still covered by
// quickCheck then. A shaded module's own compilation doesn't build its shadow jar, so the shaded and
// *-minimized modules are compiled. `./gradlew sanityCheck` runs it in every module.
pluginManager.withPlugin("com.gradleup.shadow") {
    PulsarShadedProjects.checkListed(project)
}
tasks.register("sanityCheck") {
    group = "verification"
    description = "Pre-PR check: quickCheck plus compiling main + test sources, unless that needs a " +
        "shaded module's shadow jar."
    dependsOn(tasks.named("quickCheck"))
    // Decided when the task graph is built, once the build script has declared the dependencies
    dependsOn(provider {
        if (PulsarShadedProjects.compilationNeedsShadowJar(project)) {
            emptyList()
        } else {
            listOf(tasks.named("compileJava"), tasks.named("compileTestJava"))
        }
    })
}