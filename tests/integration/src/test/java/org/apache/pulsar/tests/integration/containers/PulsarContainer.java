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
package org.apache.pulsar.tests.integration.containers;

import static java.time.temporal.ChronoUnit.SECONDS;
import static org.apache.commons.lang3.StringUtils.isNotBlank;
import com.github.dockerjava.api.command.InspectContainerResponse;
import com.github.dockerjava.api.model.Capability;
import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import lombok.CustomLog;
import lombok.Getter;
import lombok.Setter;
import org.apache.commons.io.FileUtils;
import org.apache.pulsar.tests.ExtendedNettyLeakDetector;
import org.apache.pulsar.tests.integration.docker.ContainerExecResult;
import org.apache.pulsar.tests.integration.profiling.JonoffcpuAgent;
import org.apache.pulsar.tests.integration.utils.DockerUtils;
import org.rnorth.ducttape.ratelimits.RateLimiter;
import org.rnorth.ducttape.ratelimits.RateLimiterBuilder;
import org.testcontainers.containers.BindMode;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.HostPortWaitStrategy;
import org.testcontainers.containers.wait.strategy.HttpWaitStrategy;

/**
 * Abstract Test Container for Pulsar.
 */
@CustomLog
public abstract class PulsarContainer<SelfT extends PulsarContainer<SelfT>> extends ChaosContainer<SelfT> {

    public static final int INVALID_PORT = -1;
    public static final int ZK_PORT = 2181;
    public static final int CS_PORT = 2184;
    public static final int BOOKIE_PORT = 3181;
    public static final int BROKER_PORT = 6650;
    public static final int BROKER_PORT_TLS = 6651;
    public static final int BROKER_HTTP_PORT = 8080;
    public static final int BROKER_HTTPS_PORT = 8081;

    public static final String ALPINE_IMAGE_NAME = "alpine:3.24";
    public static final String DEFAULT_IMAGE_NAME = System.getenv().getOrDefault("PULSAR_TEST_IMAGE_NAME",
            "apachepulsar/pulsar-test-latest-version:latest");
    public static final String UPGRADE_TEST_IMAGE_NAME = System.getenv().getOrDefault("PULSAR_UPGRADE_TEST_IMAGE_NAME",
            DEFAULT_IMAGE_NAME);
    public static final String LAST_RELEASE_IMAGE_NAME = System.getenv().getOrDefault("PULSAR_LAST_RELEASE_IMAGE_NAME",
            "apachepulsar/pulsar:3.0.7");
    public static final String DEFAULT_HTTP_PATH = "/metrics";
    public static final String PULSAR_2_5_IMAGE_NAME = "apachepulsar/pulsar:2.5.0";
    public static final String PULSAR_2_4_IMAGE_NAME = "apachepulsar/pulsar:2.4.0";
    public static final String PULSAR_2_3_IMAGE_NAME = "apachepulsar/pulsar:2.3.0";
    public static final String PULSAR_2_2_IMAGE_NAME = "apachepulsar/pulsar:2.2.0";
    public static final String PULSAR_2_1_IMAGE_NAME = "apachepulsar/pulsar:2.1.0";
    public static final String PULSAR_2_0_IMAGE_NAME = "apachepulsar/pulsar:2.0.0";

    /**
     * For debugging purposes, it is useful to have the ability to leave containers running.
     * This mode can be activated by setting environment variables
     * PULSAR_CONTAINERS_LEAVE_RUNNING=true and TESTCONTAINERS_REUSE_ENABLE=true
     * After debugging, one can use this command to kill all containers that were left running:
     * docker kill $(docker ps -q --filter "label=pulsarcontainer=true")
     */
    public static final boolean PULSAR_CONTAINERS_LEAVE_RUNNING =
            Boolean.parseBoolean(System.getenv("PULSAR_CONTAINERS_LEAVE_RUNNING"));

    @Getter
    protected final String hostname;
    private final String serviceName;
    private final String serviceEntryPoint;
    private final int servicePort;
    private final int servicePortTls;
    private final int httpPort;
    private final int httpsPort;
    private final String httpPath;
    @Setter
    private boolean enableAsyncProfiler = false;
    /**
     * Directory the profiler writes into, letting a test keep its recordings apart from every other
     * test's. Unset means the {@code inttest.asyncprofiler.dir} system property the build passes in,
     * and failing that the working directory's {@code build}.
     */
    @Setter
    private String profileDirectory;
    /**
     * Host path of the jonoffcpu agent JAR. When set, profiling attaches jonoffcpu (which embeds
     * async-profiler and adds kernel-measured off-CPU samples) instead of the async-profiler library
     * installed in the image. Unset means the {@code inttest.jonoffcpu.agent} system property, and failing
     * that plain async-profiler.
     */
    @Setter
    private String jonoffcpuAgentJar;
    /**
     * The jonoffcpu agent's {@code sampling} block, deciding which off-CPU intervals are recorded. Only
     * used when jonoffcpu is attached.
     */
    @Setter
    private Map<String, Object> jonoffcpuOptions = Map.of();

    public PulsarContainer(String clusterName,
                           String hostname,
                           String serviceName,
                           String serviceEntryPoint,
                           int servicePort,
                           int httpPort) {
        this(clusterName, hostname, serviceName, serviceEntryPoint, servicePort, httpPort, "/metrics");
    }

    public PulsarContainer(String clusterName,
                           String hostname,
                           String serviceName,
                           String serviceEntryPoint,
                           int servicePort,
                           int httpPort,
                           String httpPath) {
        this(clusterName, hostname, serviceName, serviceEntryPoint, servicePort, httpPort, httpPath,
                DEFAULT_IMAGE_NAME);
    }

    public PulsarContainer(String clusterName,
                           String hostname,
                           String serviceName,
                           String serviceEntryPoint,
                           int servicePort,
                           int httpPort,
                           String httpPath,
                           String pulsarImageName) {
        this(clusterName, hostname, serviceName, serviceEntryPoint, servicePort, 0, httpPort, 0, httpPath,
                pulsarImageName);
    }

    public PulsarContainer(String clusterName,
                           String hostname,
                           String serviceName,
                           String serviceEntryPoint,
                           int servicePort,
                           int servicePortTls,
                           int httpPort,
                           int httpsPort,
                           String httpPath,
                           String pulsarImageName) {
        super(clusterName, pulsarImageName);
        this.hostname = hostname;
        this.serviceName = serviceName;
        this.serviceEntryPoint = serviceEntryPoint;
        this.servicePort = servicePort;
        this.servicePortTls = servicePortTls;
        this.httpPort = httpPort;
        this.httpsPort = httpsPort;
        this.httpPath = httpPath;

        configureLeaveContainerRunning(this);
    }

    public static void configureLeaveContainerRunning(
            GenericContainer<?> container) {
        if (PULSAR_CONTAINERS_LEAVE_RUNNING) {
            // use Testcontainers reuse containers feature to leave the container running
            container.withReuse(true);
            // add label that can be used to find containers that are left running.
            container.withLabel("pulsarcontainer", "true");
            // add a random label to prevent reuse of containers
            container.withLabel("pulsarcontainer.random", UUID.randomUUID().toString());
        }
    }

    @Override
    protected void beforeStop() {
        super.beforeStop();
        if (null != getContainerId()) {
            try {
                // stop the "tail -f ..." commands started in afterStart method
                // so that shutdown output doesn't clutter logs
                execCmd("/usr/bin/pkill", "tail");
            } catch (Exception e) {
                // will fail if there's no tail running
                log.debug().exception(e).log("Cannot run 'pkill tail'");
            }
        }
    }

    @Override
    public void stop() {
        if (PULSAR_CONTAINERS_LEAVE_RUNNING) {
            log.warn("Ignoring stop due to PULSAR_CONTAINERS_LEAVE_RUNNING=true.");
            return;
        }
        super.stop();
    }

    @Override
    protected void doStop() {
        try {
            if (getContainerId() != null) {
                if (serviceEntryPoint.equals("bin/pulsar")) {
                    // attempt graceful shutdown using "docker stop"
                    dockerClient.stopContainerCmd(getContainerId())
                            .withTimeout(15)
                            .exec();
                } else {
                    // use "supervisorctl stop all" for graceful shutdown
                    try {
                        ContainerExecResult result = execCmd("/usr/bin/supervisorctl", "stop", "all");
                        log.info().attr("exitCode", result.getExitCode())
                                .attr("stdout", result.getStdout())
                                .attr("stderr", result.getStderr())
                                .log("Stopped supervisor services");
                    } catch (Exception e) {
                        log.error().exception(e).log("Cannot run 'supervisorctl stop all'");
                    }
                }
            }
        } finally {
            try {
                if (getContainerId() != null) {
                    // The leak detector's JVM shutdown hook can produce additional reports. Copy them
                    // after stopping the services, while the container still exists.
                    DockerUtils.dumpContainerDirToTargetCompressed(
                            getDockerClient(), getContainerId(), "/var/log/pulsar");
                }
            } finally {
                super.doStop();
            }
        }
    }

    @Override
    public String getContainerName() {
        return clusterName + "-" + hostname;
    }

    @Override
    protected void configure() {
        super.configure();
        if (httpPort > 0) {
            addExposedPorts(httpPort);
        }
        if (httpsPort > 0) {
            addExposedPorts(httpsPort);
        }
        if (servicePort > 0) {
            addExposedPort(servicePort);
        }
        if (servicePortTls > 0) {
            addExposedPort(servicePortTls);
        }
    }

    protected void beforeStart() {}

    protected void afterStart() {}

    /**
     * A rate limiter for an HTTP wait strategy of one container. By default, all the HTTP wait strategies of the JVM
     * share a single poll a second, such as those of the containers that start at the same time.
     */
    protected static RateLimiter newHttpWaitRateLimiter() {
        return RateLimiterBuilder.newBuilder()
                .withRate(10, TimeUnit.SECONDS)
                .withConstantThroughput()
                .build();
    }

    @Override
    protected void containerIsStarting(InspectContainerResponse containerInfo) {
        super.containerIsStarting(containerInfo);
        if (!serviceEntryPoint.equals("bin/pulsar")) {
            // supervisord starts the service after its first wait for requests, which lasts 1 s unless a request
            // comes in: send one as soon as supervisord listens. Should that fail, the service starts 1 s later
            try {
                execInContainer("sh", "-c",
                        "for i in $(seq 20); do supervisorctl pid > /dev/null 2>&1 && exit; sleep 0.05; done");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (Exception e) {
                log.debug().exception(e).log("Cannot run 'supervisorctl pid'");
            }
        }
    }

    @Override
    public void start() {
        if (httpPort > 0 && servicePort < 0) {
            this.waitStrategy = new HttpWaitStrategy()
                .forPort(httpPort)
                .forStatusCode(200)
                .forPath(httpPath)
                .withRateLimiter(newHttpWaitRateLimiter())
                .withStartupTimeout(Duration.of(300, SECONDS));
        } else if (httpPort > 0 || servicePort > 0) {
            this.waitStrategy = new HostPortWaitStrategy()
                .withStartupTimeout(Duration.of(300, SECONDS));
        }
        this.withCreateContainerCmdModifier(createContainerCmd -> {
            createContainerCmd.withHostName(hostname);
            createContainerCmd.withName(getContainerName());
            createContainerCmd.withEntrypoint(serviceEntryPoint);
        });
        applyCpuLimit(this);

        if (isCodeCoverageEnabled()) {
            configureCodeCoverage();
        }

        if (enableAsyncProfiler) {
            configureAsyncProfiler();
        }

        if (isPassNettyLeakDetectionSystemProperties()) {
            passNettyLeakDetectionSystemProperties();
        }

        beforeStart();
        super.start();
        afterStart();
        log.info().attr("container", getContainerName())
                .attr("service", serviceName)
                .attr("containerId", getContainerId())
                .log("Start pulsar service");
    }

    /**
     * Limits the container to the number of CPUs in the {@code testCpuCount} system property, like
     * {@code docker run --cpus}, which the build sets from {@code -PtestCpuCount} or {@code TEST_CPU_COUNT}. The JVM
     * in the container then sees that many CPUs. Without the property, the container has no limit.
     */
    public static void applyCpuLimit(GenericContainer<?> container) {
        String cpuCount = System.getProperty("testCpuCount");
        if (isNotBlank(cpuCount)) {
            long nanoCpus = Long.parseLong(cpuCount.trim()) * 1_000_000_000L;
            container.withCreateContainerCmdModifier(cmd -> cmd.getHostConfig().withNanoCPUs(nanoCpus));
        }
    }

    protected boolean isPassNettyLeakDetectionSystemProperties() {
        return true;
    }

    protected void passNettyLeakDetectionSystemProperties() {
        if (isPassNettyLeakDetectionSystemProperties()) {
            String envKey = "PULSAR_EXTRA_OPTS";
            // pass similar defaults as there is in conf/pulsar_env.sh
            initializePulsarExtraOpts();
            passSystemPropertyInEnv(envKey, ExtendedNettyLeakDetector.NETTY_CUSTOM_LEAK_DETECTOR_SYSTEM_PROPERTY_NAME);
            if (ExtendedNettyLeakDetector.isExtendedNettyLeakDetectorEnabled()) {
                // enable shutdown hook for extended leak detector in containers
                passSystemPropertyInEnv(envKey, ExtendedNettyLeakDetector.USE_SHUTDOWN_HOOK_SYSTEM_PROPERTY_NAME,
                        "true");
            }
            passSystemPropertyInEnv(envKey, ExtendedNettyLeakDetector.EXIT_JVM_ON_LEAK_SYSTEM_PROPERTY_NAME);
            passSystemPropertyInEnv(envKey, ExtendedNettyLeakDetector.EXIT_JVM_DELAY_MILLIS_SYSTEM_PROPERTY_NAME);
            passSystemPropertyInEnv(envKey, "io.netty.leakDetection.level");
            passSystemPropertyInEnv(envKey, "io.netty.leakDetection.targetRecords");
            passSystemPropertyInEnv(envKey, "io.netty.leakDetection.samplingInterval");
            passSystemPropertyInEnv(envKey, "io.netty.leakDetection.acquireAndReleaseOnly");
            addEnv("NETTY_LEAK_DUMP_DIR", "/var/log/pulsar");
        }
    }

    protected void initializePulsarExtraOpts() {
    }

    protected boolean isCodeCoverageEnabled() {
        return Boolean.getBoolean("integrationtest.coverage.enabled");
    }

    protected void configureCodeCoverage() {
        File coverageDirectory;
        if (System.getProperty("integrationtest.coverage.dir") != null) {
            coverageDirectory = new File(System.getProperty("integrationtest.coverage.dir"));
        } else {
            coverageDirectory = new File("build");
        }

        if (!coverageDirectory.isDirectory()) {
            coverageDirectory.mkdirs();
        }
        withFileSystemBind(coverageDirectory.getAbsolutePath(), "/jacocoDir", BindMode.READ_WRITE);

        String jacocoVersion = System.getProperty("jacoco.version");
        File jacocoAgentJar = new File(System.getProperty("user.home"),
                ".m2/repository/org/jacoco/org.jacoco.agent/" + jacocoVersion + "/" + "org.jacoco.agent-"
                        + jacocoVersion + "-runtime.jar");

        if (jacocoAgentJar.isFile()) {
            try {
                FileUtils.copyFileToDirectory(jacocoAgentJar, coverageDirectory);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            appendToEnv("OPTS", "-javaagent:/jacocoDir/" + jacocoAgentJar.getName()
                    + "=destfile=/jacocoDir/jacoco_" + getContainerName() + "_" + System.currentTimeMillis() + ".exec"
                    + ",includes=org.apache.pulsar.*:org.apache.bookkeeper.mledger.*"
                    + ",excludes=*.proto.*:*.shade.*:*.shaded.*");
        } else {
            log.error().attr("path", jacocoAgentJar.getAbsolutePath())
                    .log("Cannot find jacoco agent jar");
        }
    }

    protected void configureAsyncProfiler() {
        // configure privileged container for profiling
        // in addition to this, it is necessary to separate run
        // docker run --rm -it --privileged --cap-add SYS_ADMIN --security-opt seccomp=unconfined \
        //   alpine sh -c "echo 1 > /proc/sys/kernel/perf_event_paranoid \
        //           && echo 0 > /proc/sys/kernel/kptr_restrict \
        //           && echo 1024 > /proc/sys/kernel/perf_event_max_stack \
        //           && echo 2048 > /proc/sys/kernel/perf_event_mlock_kb"
        // or to run:
        // echo 1 | sudo tee /proc/sys/kernel/perf_event_paranoid
        // echo 0 | sudo tee /proc/sys/kernel/kptr_restrict
        // echo 1024 | sudo tee /proc/sys/kernel/perf_event_max_stack
        // echo 2048 | sudo tee /proc/sys/kernel/perf_event_mlock_kb
        withCreateContainerCmdModifier(cmd -> {
            cmd.getHostConfig()
                    .withCapAdd(Capability.SYS_ADMIN)
                    .withCapAdd(Capability.SYS_PTRACE)
                    .withCapAdd(Capability.PERFMON)
                    .withSecurityOpts(List.of("seccomp=unconfined"))
                    .withPrivileged(true);
        });

        File asyncProfilerDir = new File(resolveProfileDirectory());
        if (!asyncProfilerDir.exists()) {
            if (!asyncProfilerDir.mkdirs()) {
                throw new IllegalArgumentException("Profiler directory '" + asyncProfilerDir.getAbsolutePath()
                        + "' doesn't exist and cannot be created.");
            }
        }
        if (!asyncProfilerDir.isDirectory()) {
            throw new IllegalArgumentException(
                    "Profiler directory '" + asyncProfilerDir.getAbsolutePath() + "' isn't a directory.");
        }
        // change access to asyncProfilerDir to allow all access so the the container user can write to it
        // This matters only on Linux
        try {
            Files.setPosixFilePermissions(asyncProfilerDir.toPath(), PosixFilePermissions.fromString("rwxrwxrwx"));
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot change access to profiler directory", e);
        }
        withFileSystemBind(asyncProfilerDir.getAbsolutePath(), "/profiles", BindMode.READ_WRITE);

        String profilerOptions =
                System.getProperty("inttest.asyncprofiler.opts", "event=cpu,lock=1ms,alloc=2m,jfrsync=profile");
        StringBuilder fileName = new StringBuilder("inttest_profile");
        // Set by the build; left out of the name when the revision could not be determined
        String commitId = System.getProperty("git.commit.id.abbrev", "");
        if (isNotBlank(commitId)) {
            fileName.append('_').append(commitId);
        }
        String agentArgument;
        String agentJar = resolveJonoffcpuAgentJar();
        if (agentJar != null) {
            // jonoffcpu fixes both of its output paths up front, so runs are kept apart by a timestamp
            // chosen here rather than by async-profiler's %t/%p expansion
            fileName.append('_').append(System.currentTimeMillis()).append('_').append(getContainerName());
            try {
                agentArgument = JonoffcpuAgent.writeConfig(asyncProfilerDir.toPath(), "/profiles",
                        fileName.toString(), profilerOptions, jonoffcpuOptions);
            } catch (IOException e) {
                throw new UncheckedIOException("Cannot write jonoffcpu configuration", e);
            }
            JonoffcpuAgent.attach(this, Path.of(agentJar));
            // supervisord would otherwise drop the JVM back to the image's unprivileged user
            withEnv(JonoffcpuAgent.PROCESS_USER_ENV, JonoffcpuAgent.ROOT_USER);
        } else {
            // async-profiler expands %t (the time profiling started) and %p (the pid inside the
            // container) itself, which is what keeps the profiles of separate runs apart
            fileName.append("_%t_").append(getContainerName()).append("_%p.")
                    .append(System.getProperty("inttest.asyncprofiler.outputformat", "jfr"));
            agentArgument = "-agentpath:/opt/async-profiler/lib/libasyncProfiler.so=start," + profilerOptions
                    + ",file=/profiles/" + fileName;
        }
        initializePulsarExtraOpts();
        appendToEnv("PULSAR_EXTRA_OPTS", "-XX:+UnlockDiagnosticVMOptions -XX:+DebugNonSafepoints " + agentArgument);
    }

    private String resolveJonoffcpuAgentJar() {
        if (isNotBlank(jonoffcpuAgentJar)) {
            return jonoffcpuAgentJar;
        }
        String fromBuild = System.getProperty(JonoffcpuAgent.AGENT_JAR_PROPERTY);
        return isNotBlank(fromBuild) ? fromBuild : null;
    }

    /**
     * Where the profiler writes, most specific first: the directory the test asked for through
     * {@code PulsarClusterSpec.profileDirectory}, then the {@code inttest.asyncprofiler.dir} system
     * property the build passes in, and finally {@code build} in the working directory.
     *
     * @return the directory to bind as /profiles in the container
     */
    private String resolveProfileDirectory() {
        if (isNotBlank(profileDirectory)) {
            return profileDirectory;
        }
        String fromBuild = System.getProperty("inttest.asyncprofiler.dir");
        return isNotBlank(fromBuild) ? fromBuild : "build";
    }

    @Override
    public boolean equals(Object o) {
        if (!(o instanceof PulsarContainer)) {
            return false;
        }

        PulsarContainer<?> another = (PulsarContainer<?>) o;
        return getContainerId().equals(another.getContainerId())
            && super.equals(another);
    }

    @Override
    public int hashCode() {
        return 31 * super.hashCode() + Objects.hash(
                getContainerId());
    }

    public String getPlainTextServiceUrl() {
        return "pulsar://" + getHost() + ":" + getMappedPort(servicePort);
    }

    public String getServiceUrlTls() {
        return "pulsar+ssl://" + getHost() + ":" + getMappedPort(servicePortTls);
    }

    public String getHttpServiceUrl() {
        return "http://" + getHost() + ":" + getMappedPort(httpPort);
    }

    public String getHttpsServiceUrl() {
        return "https://" + getHost() + ":" + getMappedPort(httpsPort);
    }
}
