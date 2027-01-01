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
package org.apache.pulsar.tests.performance.launcher;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import java.io.BufferedReader;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.StringTokenizer;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.IntStream;
import java.util.zip.CRC32;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.tests.integration.containers.BrokerContainer;
import org.apache.pulsar.tests.integration.docker.ContainerExecException;
import org.apache.pulsar.tests.performance.report.RunReport;
import org.apache.pulsar.tests.performance.tools.BrokerRestartMarkers;
import org.apache.pulsar.tests.performance.tools.IotScenario;
import org.apache.pulsar.tests.performance.tools.MeasurementStartMarker;

/**
 * Stops each broker once and starts it again, one after the other, as {@code behaviors.brokerRestarts} sets. The next
 * one stops only when the last is ready and every application has received a message published after its stop from
 * every partition or segment, except those that join later, which read a backlog. A stop that ends with a kill, or a
 * restart that takes too long, fails the run. With
 * {@code kill}, each broker's process is killed instead, and started again only when these applications receive from
 * every partition or segment without it.
 */
final class BrokerRestarts implements AutoCloseable {
    /** The part of the brokers' supervisor that replaces the image's. */
    static final String SUPERVISOR_FILE = "/etc/supervisord/conf.d/broker.conf";
    /** How continuously each application received from each source, which the applications write. */
    static final String GAPS_FILE = "source-gaps.csv";
    // Of each step that isn't the stop
    private static final long STEP_TIMEOUT_SECONDS = 90;
    // The other brokers take over once a killed broker's metadata session has expired, 30 s by default, and the clients
    // that wait between two attempts by then come back later
    private static final long RECOVERY_WITHOUT_BROKER_SECONDS = 180;
    // The windows go on for this long after the last source has delivered again
    private static final long AFTER_RECOVERY_MILLIS = 10_000;
    private static final String SUPERVISOR_LOG = "/var/log/supervisord.log";
    private static final String BROKER_LOG = "/var/log/pulsar/broker.log";
    private static final Pattern UNLOADED = Pattern.compile("closeTopicsTimeSeconds\\W+([0-9.]+)");
    private static final Pattern EXIT = Pattern.compile("stopped: broker \\(exit status (\\d+)");
    private static final String KILLED = "exited: broker (terminated by SIGKILL";
    private static final Pattern CLOSED = Pattern.compile(
            "PulsarService - (Closed(?: \\(shutdown \\w+\\)| with errors)?)(?: \\{.*)?$", Pattern.MULTILINE);
    private static final ObjectMapper MAPPER = new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);

    /**
     * A restart.
     *
     * @param signalEpochMs just before the supervisor was asked to stop the broker
     * @param stoppedEpochMs when the process had ended
     * @param readyEpochMs when the new process was ready and the other brokers listed it
     * @param recoveredEpochMs when the last source of the last application that was there from the start had
     *                         delivered again
     * @param exit how the stop ended, by the supervisor's and the broker's logs
     * @param unloadSeconds how long unloading the bundles took by the broker's log, null if it doesn't tell
     * @param bundles the bundles of the topics' namespace that the broker had before, -1 if unknown
     * @param loadedBundles those of them that have a partition or segment
     * @param sources the partitions or segments that the broker had
     * @param gaps the sources' longest times without a message, over all the applications, around the restart
     * @param undisturbed the same in as long a time before the first restart, null if that is too short
     * @param lateGaps the {@code gaps} of the applications that joined later, which the others don't include; null
     *                 without any
     * @param lateUndisturbed the same before the first restart, null if they hadn't received a measured message
     *                        from every source at that time's start
     */
    record Restart(String broker, long signalEpochMs, long stoppedEpochMs, long readyEpochMs, long recoveredEpochMs,
                   String exit, Double unloadSeconds, int bundles, int loadedBundles, int sources, Gaps gaps,
                   Gaps undisturbed, Gaps lateGaps, Gaps lateUndisturbed) {
        private Restart withGaps(Gaps gaps, Gaps undisturbed, Gaps lateGaps, Gaps lateUndisturbed) {
            return new Restart(broker, signalEpochMs, stoppedEpochMs, readyEpochMs, recoveredEpochMs, exit,
                    unloadSeconds, bundles, loadedBundles, sources, gaps, undisturbed, lateGaps, lateUndisturbed);
        }
    }

    /**
     * Percentiles over each application's sources.
     *
     * @param count the sources of all the applications that had delivered before the window's end
     * @param longestCutOff whether the longest time went on at the window's end, so that it was longer
     */
    record Gaps(int count, long medianMillis, long p99Millis, long longestMillis, boolean longestCutOff) {
        static Gaps of(List<Long> millis, boolean longestCutOff) {
            long[] sorted = millis.stream().mapToLong(Long::longValue).sorted().toArray();
            return sorted.length == 0 ? new Gaps(0, 0, 0, 0, false) : new Gaps(sorted.length, percentile(sorted, 50),
                    percentile(sorted, 99), sorted[sorted.length - 1], longestCutOff);
        }

        private static long percentile(long[] sorted, int percentile) {
            return sorted[(int) Math.ceil(percentile / 100.0 * sorted.length) - 1];
        }
    }

    private record Owned(int bundles, int loadedBundles, int sources) {
    }

    private final List<BrokerContainer> brokers;
    private final String adminToken;
    private final IotScenario scenario;
    private final Set<String> sources;
    private final Path runOutput;
    private final Path coordinationDirectory;
    private final String runId;
    private final Consumer<String> status;
    private final NewTopics newTopics;
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
    private final CompletableFuture<Void> failure = new CompletableFuture<>();
    private final CompletableFuture<List<Restart>> made = new CompletableFuture<>();
    private volatile boolean closing;
    private Thread thread;

    /** @param newTopics creates a topic at the start and after each restart; null for none */
    BrokerRestarts(List<BrokerContainer> brokers, String adminToken, IotScenario scenario, Set<String> sources,
                   Path runOutput, Path coordinationDirectory, String runId, Consumer<String> status,
                   NewTopics newTopics) {
        this.newTopics = newTopics;
        this.brokers = brokers;
        this.adminToken = adminToken;
        this.scenario = scenario;
        this.sources = sources;
        this.runOutput = runOutput;
        this.coordinationDirectory = coordinationDirectory;
        this.runId = runId;
        this.status = status;
    }

    /**
     * Writes the supervisor's settings of the broker into the directory and returns the file. The image has the same
     * but for the time that a stop may take, 15 s there. The supervisor doesn't start a broker again by itself, and
     * doesn't rotate its log, of which the launcher reads the part of each stop.
     */
    static Path writeSupervisorFile(Path directory, int stopTimeoutSeconds) throws IOException {
        Path file = directory.resolve("broker-supervisor.conf");
        Files.writeString(file, """
                [program:broker]
                autostart=true
                autorestart=false
                redirect_stderr=true
                stdout_logfile=%s
                stdout_logfile_maxbytes=0
                directory=/pulsar
                command=/pulsar/bin/pulsar broker
                user=pulsar
                stopwaitsecs=%d
                """.formatted(BROKER_LOG, stopTimeoutSeconds));
        return file;
    }

    /** How long a broker waits for its services to close. */
    static long shutdownTimeoutMillis(ClusterSettings settings) {
        Map<String, String> env = settings.brokers().env();
        return Long.parseLong(env.getOrDefault("PULSAR_PREFIX_brokerShutdownTimeoutMs",
                env.getOrDefault("brokerShutdownTimeoutMs", "60000")));
    }

    /** Fails when the cluster doesn't support the restarts. */
    static void requireSupported(IotScenario.BrokerRestarts restarts, ClusterSettings settings, boolean profiled) {
        Map<String, String> env = settings.brokers().env();
        long shutdownMillis = shutdownTimeoutMillis(settings);
        if (settings.brokers().replicas() < 2 || !settings.allBrokersBootstrap() || settings.remote() != null
                || settings.tls().enabled() || settings.jwt().enabled() || profiled
                || env.containsKey("PULSAR_PROCESS_USER")) {
            throw new IllegalArgumentException("behaviors.brokerRestarts needs at least 2 brokers and"
                    + " cluster.brokers.bootstrap all, and doesn't support cluster.remote, tls and jwt, profiling the"
                    + " brokers or PULSAR_PROCESS_USER");
        }
        if (!restarts.kill() && TimeUnit.SECONDS.toMillis(restarts.stopTimeoutSeconds()) <= shutdownMillis) {
            throw new IllegalArgumentException("behaviors.brokerRestarts.stopTimeoutSeconds must be more than the"
                    + " brokers' brokerShutdownTimeoutMs, " + shutdownMillis + " ms, or a slow stop ends with a kill");
        }
    }

    /** Starts to wait for the measurement in the background, and then restarts the brokers. */
    void start() {
        thread = new Thread(this::run, "broker-restarts");
        thread.setDaemon(true);
        thread.start();
    }

    private void run() {
        IotScenario.BrokerRestarts settings = scenario.behaviors().brokerRestarts();
        List<Restart> restarts = new ArrayList<>();
        try {
            // The launcher closes this when the run ends without the measurement
            long measurementStart = MeasurementStartMarker.await(coordinationDirectory, runId,
                    System.nanoTime() + TimeUnit.DAYS.toNanos(1));
            long next = measurementStart + TimeUnit.SECONDS.toMillis(settings.startSeconds());
            long measurementEnd = measurementStart + scenario.plannedMeasurementMillis();
            if (newTopics != null) {
                newTopics.add(0, measurementEnd);
            }
            for (int i = 0; i < brokers.size(); i++) {
                Thread.sleep(Math.max(0, next - System.currentTimeMillis()));
                Restart restart = restart(i);
                restarts.add(restart);
                write(restarts);
                next = Math.max(restart.signalEpochMs() + TimeUnit.SECONDS.toMillis(settings.intervalSeconds()),
                        windowEnd(restart));
                status.accept(String.format(Locale.ROOT, "Restarted %s: stopped in %.1f s, ready %.1f s and every"
                        + " partition or segment delivering %.1f s after the signal", restart.broker(),
                        seconds(restart.signalEpochMs(), restart.stoppedEpochMs()),
                        seconds(restart.signalEpochMs(), restart.readyEpochMs()),
                        seconds(restart.signalEpochMs(), restart.recoveredEpochMs())));
                if (newTopics != null) {
                    Thread.sleep(Math.max(0, windowEnd(restart) - System.currentTimeMillis()));
                    newTopics.add(i + 1, measurementEnd);
                }
            }
            made.complete(restarts);
        } catch (Exception e) {
            if (!closing) {
                failure.completeExceptionally(e);
            }
            made.completeExceptionally(e);
        }
    }

    // Nothing of a restart is left then, and the next one mustn't begin before
    private static long windowEnd(Restart restart) {
        return Math.max(restart.readyEpochMs(), restart.recoveredEpochMs()) + AFTER_RECOVERY_MILLIS;
    }

    private static double seconds(long from, long to) {
        return (to - from) / 1000.0;
    }

    private Restart restart(int index) throws Exception {
        BrokerContainer broker = brokers.get(index);
        String name = broker.getHostName();
        Owned owned = owned(broker);
        int others = 0;
        for (BrokerContainer other : brokers) {
            others += other == broker ? 0 : Math.max(0, owned(other).sources());
        }
        if (owned.sources() + others != sources.size()) {
            status.accept("WARNING: before the stop of " + name + ", the brokers have " + (owned.sources() + others)
                    + " of the " + sources.size() + " partitions or segments");
        }
        long supervisorLines = lines(broker, SUPERVISOR_LOG);
        long brokerLines = lines(broker, BROKER_LOG);
        long signal = System.currentTimeMillis();
        long killDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(RECOVERY_WITHOUT_BROKER_SECONDS);
        boolean kill = scenario.behaviors().brokerRestarts().kill();
        if (kill) {
            execute(broker, STEP_TIMEOUT_SECONDS, "supervisorctl", "signal", "KILL", "broker");
            awaitExit(broker, supervisorLines);
        } else {
            // Returns once the process has ended
            execute(broker, scenario.behaviors().brokerRestarts().stopTimeoutSeconds() + STEP_TIMEOUT_SECONDS,
                    "supervisorctl", "stop", "broker");
        }
        long stopped = System.currentTimeMillis();
        BrokerRestartMarkers.markStopped(coordinationDirectory, runId, index, stopped);
        // The stop's part of the logs, before anything else can fail
        String supervisorLog = after(broker, SUPERVISOR_LOG, supervisorLines);
        String brokerLog = after(broker, BROKER_LOG, brokerLines);
        Files.writeString(runOutput.resolve("broker-stop-" + index + ".log.txt"), supervisorLog + "\n" + brokerLog);
        String exit = kill ? killOutcome(supervisorLog, brokerLog) : outcome(supervisorLog, brokerLog);
        if (exit == null) {
            throw new IllegalStateException((kill ? "The kill of " + name + " didn't end its process, or the broker"
                    + " was closing already:" : "The stop of " + name + " ended with a kill, or it isn't known how:")
                    + " see broker-stop-" + index + ".log.txt");
        }
        long recovered = 0;
        if (kill) {
            recovered = awaitRecovered(index, killDeadline, RECOVERY_WITHOUT_BROKER_SECONDS + " s of the kill");
        }
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(STEP_TIMEOUT_SECONDS);
        execute(broker, STEP_TIMEOUT_SECONDS, "supervisorctl", "start", "broker");
        awaitReady(index, deadline);
        long ready = System.currentTimeMillis();
        if (!kill) {
            recovered = awaitRecovered(index, deadline, STEP_TIMEOUT_SECONDS + " s of the start");
        }
        return new Restart(name, signal, stopped, ready, recovered, exit, unloadSeconds(brokerLog), owned.bundles(),
                owned.loadedBundles(), owned.sources(), null, null, null, null);
    }

    private static String execute(BrokerContainer broker, long timeoutSeconds, String... command) throws Exception {
        try {
            return broker.execCmdAsync(command).get(timeoutSeconds, TimeUnit.SECONDS).getStdout();
        } catch (TimeoutException e) {
            throw new IllegalStateException(String.join(" ", command) + " on " + broker.getHostName()
                    + " didn't end within " + timeoutSeconds + " s");
        } catch (ExecutionException e) {
            throw e.getCause() instanceof ContainerExecException failed ? failed : e;
        }
    }

    // The supervisor logs the end of a process that it didn't stop
    private static void awaitExit(BrokerContainer broker, long supervisorLines) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(STEP_TIMEOUT_SECONDS);
        while (!after(broker, SUPERVISOR_LOG, supervisorLines).contains("exited: broker")) {
            if (System.nanoTime() - deadline > 0) {
                throw new IllegalStateException("The process of " + broker.getHostName() + " didn't end within "
                        + STEP_TIMEOUT_SECONDS + " s of its kill");
            }
            Thread.sleep(100);
        }
    }

    private static long lines(BrokerContainer broker, String file) throws Exception {
        return Long.parseLong(execute(broker, STEP_TIMEOUT_SECONDS, "sh", "-c", "wc -l < " + file).trim());
    }

    private static String after(BrokerContainer broker, String file, long lines) throws Exception {
        return execute(broker, STEP_TIMEOUT_SECONDS, "tail", "-n", "+" + (lines + 1), file);
    }

    /**
     * How the broker's stop ended, or null when it was killed, ended in a way that isn't known, or the logs don't tell.
     * One that ran out of the broker's own time, or closed with errors, is a result of the run, not a failure.
     */
    static String outcome(String supervisorLog, String brokerLog) {
        Matcher exit = EXIT.matcher(supervisorLog);
        Matcher closed = CLOSED.matcher(brokerLog);
        // 143 is a JVM's status after SIGTERM
        if (supervisorLog.contains("SIGKILL") || !exit.find() || !exit.group(1).equals("143") || !closed.find()) {
            return null;
        }
        return closed.group(1).equals("Closed") ? "graceful" : closed.group(1);
    }

    /** How a broker ended that was to be killed, or null when something else ended it, or it had begun to close. */
    static String killOutcome(String supervisorLog, String brokerLog) {
        return supervisorLog.contains(KILLED) && !brokerLog.contains("Closing PulsarService") ? "killed" : null;
    }

    /** How long the broker unloaded its bundles by its log, or null when it doesn't tell. */
    static Double unloadSeconds(String brokerLog) {
        return brokerLog.lines().filter(line -> line.contains("Unloading namespace-bundles completed"))
                .map(UNLOADED::matcher).filter(Matcher::find).map(found -> Double.valueOf(found.group(1))).findFirst()
                .orElse(null);
    }

    private void awaitReady(int index, long deadline) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create(brokers.get(index).getHttpServiceUrl()
                + "/admin/v2/brokers/ready")).timeout(Duration.ofSeconds(5)).build();
        String last = "no answer";
        try (PulsarAdmin other = admin(brokers.get((index + 1) % brokers.size()))) {
            while (System.nanoTime() - deadline < 0) {
                try {
                    int code = http.send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
                    int listed = other.brokers().getActiveBrokers().size();
                    if (code == 200 && listed == brokers.size()) {
                        return;
                    }
                    last = "status " + code + ", " + listed + " active broker(s)";
                } catch (IOException | PulsarAdminException e) {
                    last = e.toString();
                }
                Thread.sleep(100);
            }
        }
        throw new IllegalStateException(brokers.get(index).getHostName() + " wasn't ready within "
                + STEP_TIMEOUT_SECONDS + " s of its start: " + last);
    }

    /**
     * Waits until the last application that was there from the start receives from every source again, and returns when
     * it did. One that joined later gets what was published after the stop only at the end of its backlog.
     */
    private long awaitRecovered(int restart, long deadline, String limit) throws Exception {
        long recovered = 0;
        for (int application : applications(scenario, false)) {
            recovered = Math.max(recovered, awaitRecovered(restart, application, deadline, limit));
        }
        return recovered;
    }

    private long awaitRecovered(int restart, int application, long deadline, String limit) throws Exception {
        boolean inTime;
        do {
            inTime = System.nanoTime() - deadline < 0;
            long recovered = BrokerRestartMarkers.recoveredEpochMs(coordinationDirectory, runId, restart, application);
            if (recovered > 0) {
                return recovered;
            }
            Thread.sleep(100);
        } while (inTime);
        throw new IllegalStateException(scenario.subscriptionName(application) + " didn't receive from every partition"
                + " or segment within " + limit + " of "
                + brokers.get(restart).getHostName());
    }

    private PulsarAdmin admin(BrokerContainer broker) throws PulsarClientException {
        return JwtSettings.adminBuilder(broker.getHttpServiceUrl(), adminToken).connectionTimeout(5, TimeUnit.SECONDS)
                .readTimeout(10, TimeUnit.SECONDS).build();
    }

    // Only described: a run goes on without it
    private Owned owned(BrokerContainer broker) {
        String namespace = scenario.topicNamespace();
        try (PulsarAdmin admin = admin(broker)) {
            String id = admin.brokers().getActiveBrokers().stream()
                    .filter(active -> active.startsWith(broker.getHostName() + ":")).findFirst().orElseThrow();
            Set<String> active = new HashSet<>();
            admin.brokers().getOwnedNamespaces(admin.clusters().getClusters().get(0), id).forEach((bundle, status) -> {
                if (status.is_active) {
                    active.add(bundle);
                }
            });
            return owned(active, namespace);
        } catch (Exception e) {
            status.accept("WARNING: the bundles of " + broker.getHostName() + " before its stop aren't known: " + e);
            return new Owned(-1, -1, -1);
        }
    }

    // A topic is in the bundle with the hash of its name, as the broker's ConsistentHashingTopicBundleAssigner has it
    private Owned owned(Set<String> bundles, String namespace) {
        int owned = 0;
        int loaded = 0;
        int ownedSources = 0;
        for (String bundle : bundles) {
            if (!bundle.startsWith(namespace + "/0x")) {
                continue;
            }
            owned++;
            int inBundle = (int) sources.stream().filter(source -> contains(bundle, source)).count();
            ownedSources += inBundle;
            loaded += inBundle > 0 ? 1 : 0;
        }
        return new Owned(owned, loaded, ownedSources);
    }

    /** Whether the topic is in the bundle {@code tenant/namespace/0x<start>_0x<end>}, whose last end is inclusive. */
    static boolean contains(String bundle, String topic) {
        String[] range = bundle.substring(bundle.lastIndexOf('/') + 1).split("_");
        long start = Long.decode(range[0]);
        long end = Long.decode(range[1]);
        CRC32 crc = new CRC32();
        crc.update(topic.getBytes(StandardCharsets.UTF_8));
        long hash = crc.getValue();
        return hash >= start && (hash < end || end == 0xffffffffL && hash == end);
    }

    private void write(List<Restart> restarts) throws IOException {
        MAPPER.writeValue(runOutput.resolve(RunReport.BROKER_RESTARTS_FILE).toFile(), restarts);
    }

    /** Fails unless every restart was over when the measurement ended, and adds the sources' gaps to their record. */
    void finish(long measurementStartEpochMs, long measurementEndEpochMs, Path applicationsDirectory)
            throws Exception {
        List<Restart> restarts;
        try {
            // The request that asks for a new topic's stats at the measurement's end may take longer
            restarts = made.get(newTopics != null ? 20 : 1, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            throw new IllegalStateException("The workloads finished before every restart of behaviors.brokerRestarts");
        }
        Restart last = restarts.get(restarts.size() - 1);
        if (windowEnd(last) > measurementEndEpochMs) {
            throw new IllegalStateException("The measurement ended less than " + AFTER_RECOVERY_MILLIS / 1000
                    + " s after the last broker's restart: make it longer");
        }
        // The undisturbed time doesn't include the wait for the first new topic
        write(withGaps(restarts, scenario, sources.size(), newTopics != null ? newTopics.firstEndedEpochMs()
                : measurementStartEpochMs, applicationsDirectory));
        requireBacklogRead(restarts, scenario, sources.size(), applicationsDirectory);
    }

    /**
     * Fails unless each application that joined later read its backlog during all the stops: at the first one it had
     * received a measured message from every source, and at the last one it hadn't caught up with any.
     */
    static void requireBacklogRead(List<Restart> restarts, IotScenario scenario, int sources,
                                   Path applicationsDirectory) throws IOException {
        long first = restarts.get(0).signalEpochMs();
        for (int application : applications(scenario, true)) {
            String name = scenario.subscriptionName(application);
            Path directory = applicationsDirectory.resolve(name);
            JsonNode summary = MAPPER.readTree(directory.resolve("application-summary.json").toFile());
            long opened = summary.path("openedEpochMs").asLong();
            if (opened == 0 || opened > first || !received(List.of(directory.resolve(GAPS_FILE)), sources, first)) {
                throw new IllegalStateException(name + " hadn't opened its pods and received a measured message from"
                        + " every partition or segment before the first broker's stop: have it join earlier, since it"
                        + " reads the warmup's messages first");
            }
            requireBehind(name, summary, restarts.get(restarts.size() - 1).signalEpochMs());
        }
    }

    // Whether each file has every source, with a measured message until then
    private static boolean received(List<Path> files, int sources, long epochMs) throws IOException {
        return gaps(files, epochMs, epochMs).count() == files.size() * sources;
    }

    // The applications that join later, or those that are there from the start
    private static List<Integer> applications(IotScenario scenario, boolean late) {
        return IntStream.range(0, scenario.applicationCount())
                .filter(application -> scenario.joinSeconds(application) > 0 == late).boxed().toList();
    }

    /**
     * Fails when an application that joined later had caught up with a source before the last broker's stop, which then
     * didn't interrupt the reading of its backlog.
     */
    static void requireBehind(String application, JsonNode summary, long lastSignalEpochMs) {
        JsonNode firstCaughtUp = summary.path("firstCaughtUpEpochMs");
        long caughtUp = firstCaughtUp.asLong();
        if (!summary.path("tracksCatchUp").asBoolean() || !firstCaughtUp.isIntegralNumber()
                || caughtUp > 0 && caughtUp <= lastSignalEpochMs) {
            throw new IllegalStateException(application + " had caught up with a partition or segment "
                    + (lastSignalEpochMs - caughtUp) + " ms before the last broker's stop, or it isn't known when:"
                    + " lower applications.lateReceiveRate, or have it join later");
        }
    }

    /** Adds the sources' gaps, separately for the applications that joined later. */
    static List<Restart> withGaps(List<Restart> restarts, IotScenario scenario, int sources,
                                  long measurementStartEpochMs, Path applicationsDirectory) throws IOException {
        List<Path> files = files(scenario, false, applicationsDirectory);
        List<Path> lateFiles = files(scenario, true, applicationsDirectory);
        long first = restarts.get(0).signalEpochMs();
        List<Restart> complete = new ArrayList<>();
        for (Restart restart : restarts) {
            long end = windowEnd(restart);
            long before = first - (end - restart.signalEpochMs());
            complete.add(restart.withGaps(allGaps(files, sources, restart.signalEpochMs(), end),
                    before >= measurementStartEpochMs ? gaps(files, before, first) : null,
                    // Without every source, the run fails once this is written
                    lateFiles.isEmpty() ? null : gaps(lateFiles, restart.signalEpochMs(), end),
                    !lateFiles.isEmpty() && received(lateFiles, sources, before)
                            ? gaps(lateFiles, before, first) : null));
        }
        return complete;
    }

    private static List<Path> files(IotScenario scenario, boolean late, Path applicationsDirectory) {
        return applications(scenario, late).stream().map(application -> applicationsDirectory
                .resolve(scenario.subscriptionName(application)).resolve(GAPS_FILE)).toList();
    }

    private static Gaps allGaps(List<Path> files, int sources, long startEpochMs, long endEpochMs) throws IOException {
        Gaps gaps = gaps(files, startEpochMs, endEpochMs);
        if (gaps.count() != files.size() * sources) {
            throw new IllegalStateException("The applications recorded " + gaps.count() + " sources, not "
                    + files.size() * sources);
        }
        return gaps;
    }

    /**
     * Each file's sources' longest gaps that ended after the start and at the end at the latest. One that goes on at
     * the end counts up to it, so that a source that delivered nothing in the window counts too.
     */
    static Gaps gaps(List<Path> files, long startEpochMs, long endEpochMs) throws IOException {
        List<Long> longest = new ArrayList<>();
        long longestEnded = 0;
        long longestCutOff = 0;
        for (Path file : files) {
            try (BufferedReader reader = Files.newBufferedReader(file)) {
                reader.readLine();
                for (String line = reader.readLine(); line != null; line = reader.readLine()) {
                    int gapsAt = line.lastIndexOf(',');
                    int firstAt = line.lastIndexOf(',', gapsAt - 1);
                    long received = Long.parseLong(line.substring(firstAt + 1, gapsAt));
                    if (received > endEpochMs) {
                        continue;
                    }
                    long ended = 0;
                    long cutOff = 0;
                    StringTokenizer gaps = new StringTokenizer(line.substring(gapsAt + 1), " ");
                    while (gaps.hasMoreTokens() && received < endEpochMs) {
                        long next = received + Long.parseLong(gaps.nextToken());
                        if (next > endEpochMs) {
                            cutOff = endEpochMs - received;
                        } else if (next > startEpochMs) {
                            ended = Math.max(ended, next - received);
                        }
                        received = next;
                    }
                    // Or after its last message
                    cutOff = Math.max(cutOff, endEpochMs - received);
                    longest.add(Math.max(ended, cutOff));
                    longestEnded = Math.max(longestEnded, ended);
                    longestCutOff = Math.max(longestCutOff, cutOff);
                }
            }
        }
        return Gaps.of(longest, longestCutOff > 0 && longestCutOff >= longestEnded);
    }

    /** Completes exceptionally when a restart fails. */
    CompletableFuture<Void> failure() {
        return failure;
    }

    @Override
    public void close() throws InterruptedException {
        closing = true;
        if (thread != null) {
            thread.interrupt();
            thread.join(TimeUnit.SECONDS.toMillis(10));
        }
        http.shutdownNow();
    }
}
