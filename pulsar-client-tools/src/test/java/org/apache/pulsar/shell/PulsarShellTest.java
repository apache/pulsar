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
package org.apache.pulsar.shell;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import lombok.CustomLog;
import lombok.SneakyThrows;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminBuilder;
import org.apache.pulsar.client.admin.Topics;
import org.apache.pulsar.client.cli.CmdProduce;
import org.jline.reader.Candidate;
import org.jline.reader.Completer;
import org.jline.reader.EndOfFileException;
import org.jline.reader.LineReader;
import org.jline.reader.Parser;
import org.jline.reader.UserInterruptException;
import org.jline.reader.impl.DefaultParser;
import org.jline.reader.impl.LineReaderImpl;
import org.jline.terminal.Terminal;
import org.jline.terminal.TerminalBuilder;
import org.jline.terminal.impl.DumbTerminal;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

@CustomLog
public class PulsarShellTest {

    private PulsarAdmin pulsarAdmin;

    private Topics topics;

    static class MockLineReader extends LineReaderImpl implements PulsarShell.InteractiveLineReader {

        private BlockingQueue<String> commandsQueue = new LinkedBlockingQueue<>();

        public MockLineReader(Terminal terminal) throws IOException {
            super(terminal);
        }

        public void addCmd(String cmd) {
            commandsQueue.add(cmd);
        }

        @Override
        @SneakyThrows
        public String readLine() throws UserInterruptException, EndOfFileException {
            final String cmd = commandsQueue.take();
            log.info().attr("command", cmd).log("Writing command");
            return cmd;

        }

        @Override
        public List<String> parseLine(String line) {
            return getParser().parse(line, 0, Parser.ParseContext.SPLIT_LINE).words();
        }
    }

    private static class TestPulsarShell extends PulsarShell {

        private final PulsarAdmin pulsarAdmin;
        AtomicReference<CmdProduce> cmdProduceHolder = new AtomicReference<>();
        Consumer<CmdProduce> cmdProduceCustomizer = cmdProduce -> { };
        Integer exitCode;

        public TestPulsarShell(String[] args, Properties props, PulsarAdmin pulsarAdmin) throws IOException {
            super(args, props);
            this.pulsarAdmin = pulsarAdmin;
        }

        @Override
        protected AdminShell createAdminShell(Properties properties) throws Exception {
            final AdminShell adminShell = new AdminShell(properties);
            PulsarAdminBuilder builder = mock(PulsarAdminBuilder.class);
            doReturn(pulsarAdmin).when(builder).build();
            adminShell.getPulsarAdminSupplier().setAdminBuilder(builder);
            return adminShell;
        }

        @Override
        protected ClientShell createClientShell(Properties properties) {
            final CmdProduce cmdProduce = mock(CmdProduce.class);
            cmdProduceCustomizer.accept(cmdProduce);
            cmdProduceHolder.set(cmdProduce);
            ClientShell clientShell = new ClientShell(properties);
            clientShell.replaceProducerCommand(cmdProduce);
            return clientShell;
        }

        @Override
        protected void exit(int exitCode) {
            this.exitCode = exitCode;
            if (exitCode != 0) {
                throw new SystemExitCalledException(exitCode);
            }
        }
    }

    private static class SystemExitCalledException extends RuntimeException {
        private final int code;

        public SystemExitCalledException(int code) {
            this.code = code;
        }
    }

    @BeforeMethod(alwaysRun = true)
    public void setup() throws Exception {
        pulsarAdmin = mock(PulsarAdmin.class);
        topics = mock(Topics.class);
        when(pulsarAdmin.topics()).thenReturn(topics);
    }

    // Writes reach the stream before flush() returns. A TerminalBuilder terminal over these streams is backed by a
    // PTY when a native provider is available, and a pump thread copies its output to the stream later.
    private static Terminal newDumbTerminal(OutputStream output) throws IOException {
        return new DumbTerminal("test", Terminal.TYPE_DUMB, new ByteArrayInputStream(new byte[0]), output,
                StandardCharsets.UTF_8);
    }


    @Test
    @SuppressWarnings("unchecked")
    public void testInteractiveMode() throws Exception {
        Terminal terminal = TerminalBuilder.builder().build();
        final MockLineReader linereader = new MockLineReader(terminal);

        final Properties props = new Properties();
        props.setProperty("webServiceUrl", "http://localhost:8080");
        linereader.addCmd("admin topics create my-topic --metadata a=b ");
        linereader.addCmd("client produce -m msg my-topic");
        linereader.addCmd("client produce -m \"hello pulsar\" my-topic");
        linereader.addCmd("quit");
        final TestPulsarShell testPulsarShell = new TestPulsarShell(new String[]{}, props, pulsarAdmin);
        testPulsarShell.run((a) -> linereader, () -> terminal);
        verify(topics).createNonPartitionedTopic(eq("persistent://public/default/my-topic"), any(Map.class));
        verify(testPulsarShell.cmdProduceHolder.get(), times(2)).call();
        assertEquals((int) testPulsarShell.exitCode, 0);

    }

    @Test
    @SuppressWarnings("unchecked")
    public void testFileMode() throws Exception {
        Terminal terminal = TerminalBuilder.builder().build();
        final MockLineReader linereader = new MockLineReader(terminal);
        final Properties props = new Properties();
        props.setProperty("webServiceUrl", "http://localhost:8080");

        final String shellFile = Thread.currentThread()
                .getContextClassLoader().getResource("test-shell-file").getFile();

        final TestPulsarShell testPulsarShell = new TestPulsarShell(new String[]{"-f", shellFile},
                props, pulsarAdmin);
        testPulsarShell.run((a) -> linereader, () -> terminal);
        verify(topics).createNonPartitionedTopic(eq("persistent://public/default/my-topic"), any(Map.class));
        verify(testPulsarShell.cmdProduceHolder.get()).call();
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testFileModeExitOnError() throws Exception {
        Terminal terminal = TerminalBuilder.builder().build();
        final MockLineReader linereader = new MockLineReader(terminal);
        final Properties props = new Properties();
        props.setProperty("webServiceUrl", "http://localhost:8080");

        final String shellFile = Thread.currentThread()
                .getContextClassLoader().getResource("test-shell-file-error").getFile();

        final TestPulsarShell testPulsarShell = new TestPulsarShell(new String[]{"-f", shellFile, "--fail-on-error"},
                props, pulsarAdmin);
        try {
            testPulsarShell.run((a) -> linereader, () -> terminal);
            fail();
        } catch (SystemExitCalledException ex) {
            assertEquals(ex.code, 1);
        }

        verify(topics).createNonPartitionedTopic(eq("persistent://public/default/my-topic"), any(Map.class));
        verify(testPulsarShell.cmdProduceHolder.get(), times(0)).run();
    }

    @Test
    public void testInterruptRunningCommand() throws Exception {
        final ByteArrayOutputStream output = new ByteArrayOutputStream();
        Terminal terminal = newDumbTerminal(output);
        final MockLineReader linereader = new MockLineReader(terminal);
        final Properties props = new Properties();
        props.setProperty("webServiceUrl", "http://localhost:8080");
        linereader.addCmd("client produce -m msg my-topic");

        final TestPulsarShell testPulsarShell = new TestPulsarShell(new String[]{}, props, pulsarAdmin);
        final CountDownLatch commandStarted = new CountDownLatch(1);
        final AtomicBoolean commandInterrupted = new AtomicBoolean();
        testPulsarShell.cmdProduceCustomizer = cmdProduce -> {
            try {
                doAnswer(invocation -> {
                    commandStarted.countDown();
                    try {
                        Thread.sleep(TimeUnit.SECONDS.toMillis(30));
                    } catch (InterruptedException e) {
                        commandInterrupted.set(true);
                        throw e;
                    }
                    return 0;
                }).when(cmdProduce).call();
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        };

        // Press Ctrl-C while the command is running, then quit
        final Thread signaller = new Thread(() -> {
            try {
                assertTrue(commandStarted.await(10, TimeUnit.SECONDS));
                testPulsarShell.handleSignal(Terminal.Signal.INT);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                linereader.addCmd("quit");
            }
        });
        signaller.start();
        testPulsarShell.run((a) -> linereader, () -> terminal);
        signaller.join();

        assertTrue(commandInterrupted.get());
        assertEquals((int) testPulsarShell.exitCode, 0);
        final String out = output.toString(StandardCharsets.UTF_8);
        assertTrue(out.contains("Interrupted"), out);
        assertFalse(out.contains("InterruptShellException"), out);
    }

    @Test
    public void testInterruptRacingCommandCompletionDoesNotReachNextCommand() throws Exception {
        final ByteArrayOutputStream output = new ByteArrayOutputStream();
        Terminal terminal = newDumbTerminal(output);
        final MockLineReader linereader = new MockLineReader(terminal);
        final Properties props = new Properties();
        props.setProperty("webServiceUrl", "http://localhost:8080");
        linereader.addCmd("client produce -m first my-topic");
        linereader.addCmd("client produce -m second my-topic");
        linereader.addCmd("quit");

        final TestPulsarShell testPulsarShell = new TestPulsarShell(new String[]{}, props, pulsarAdmin);
        final CountDownLatch firstStarted = new CountDownLatch(1);
        final CountDownLatch firstMayFinish = new CountDownLatch(1);
        final CountDownLatch firstFinished = new CountDownLatch(1);
        final AtomicBoolean secondInterrupted = new AtomicBoolean();
        final AtomicBoolean secondRan = new AtomicBoolean();
        testPulsarShell.cmdProduceCustomizer = cmdProduce -> {
            try {
                doAnswer(invocation -> {
                    firstStarted.countDown();
                    assertTrue(firstMayFinish.await(10, TimeUnit.SECONDS));
                    firstFinished.countDown();
                    return 0;
                }).doAnswer(invocation -> {
                    secondRan.set(true);
                    try {
                        Thread.sleep(200);
                    } catch (InterruptedException e) {
                        secondInterrupted.set(true);
                    }
                    return 0;
                }).when(cmdProduce).call();
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        };

        // Deliver Ctrl-C after the first command's work is done but before the shell retires it: holding the
        // lock keeps the shell from retiring the command until the signal has been delivered.
        final Thread signaller = new Thread(() -> {
            try {
                assertTrue(firstStarted.await(10, TimeUnit.SECONDS));
                synchronized (testPulsarShell.interruptLock) {
                    firstMayFinish.countDown();
                    assertTrue(firstFinished.await(10, TimeUnit.SECONDS));
                    testPulsarShell.handleSignal(Terminal.Signal.INT);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        signaller.start();
        testPulsarShell.run((a) -> linereader, () -> terminal);
        signaller.join();

        assertTrue(secondRan.get());
        assertFalse(secondInterrupted.get(), "the interrupt for the first command reached the second one");
        assertEquals((int) testPulsarShell.exitCode, 0);
        final String out = output.toString(StandardCharsets.UTF_8);
        assertTrue(out.contains("Interrupted"), out);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testAdminAndClientModes() throws Exception {
        Terminal terminal = TerminalBuilder.builder().build();
        final MockLineReader linereader = new MockLineReader(terminal);
        final Properties props = new Properties();
        props.setProperty("webServiceUrl", "http://localhost:8080");
        linereader.addCmd("admin");
        linereader.addCmd("topics create my-topic --metadata a=b");
        linereader.addCmd("exitmode");
        linereader.addCmd("client produce -m msg my-topic");
        linereader.addCmd("quit");
        final TestPulsarShell testPulsarShell = new TestPulsarShell(new String[]{}, props, pulsarAdmin);
        testPulsarShell.run((a) -> linereader, () -> terminal);
        verify(topics).createNonPartitionedTopic(eq("persistent://public/default/my-topic"), any(Map.class));
        verify(testPulsarShell.cmdProduceHolder.get(), times(1)).call();
        assertEquals((int) testPulsarShell.exitCode, 0);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testModePrefixScopeIsPerSession() throws Exception {
        Terminal terminal = TerminalBuilder.builder().build();
        final MockLineReader linereader = new MockLineReader(terminal);
        final Properties props = new Properties();
        props.setProperty("webServiceUrl", "http://localhost:8080");
        linereader.addCmd("admin");
        linereader.addCmd("client produce -m msg my-topic");
        linereader.addCmd("exitmode");
        linereader.addCmd("client produce -m msg my-topic");
        linereader.addCmd("quit");
        final TestPulsarShell testPulsarShell = new TestPulsarShell(new String[]{}, props, pulsarAdmin);
        testPulsarShell.run((a) -> linereader, () -> terminal);
        verify(testPulsarShell.cmdProduceHolder.get(), times(1)).call();
        assertEquals((int) testPulsarShell.exitCode, 0);
        assertTrue(PulsarShell.createPrompt("default(localhost)", "admin").contains("default(localhost) admin>"));
        assertTrue(PulsarShell.createPrompt("default(localhost)", null).contains("default(localhost)>"));
        assertTrue(PulsarShell.createPrompt("default(localhost)", "client").contains("default(localhost) client>"));
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testExitModeWithoutMode() throws Exception {
        Terminal terminal = TerminalBuilder.builder().build();
        final MockLineReader linereader = new MockLineReader(terminal);
        final Properties props = new Properties();
        props.setProperty("webServiceUrl", "http://localhost:8080");
        linereader.addCmd("exitmode");
        linereader.addCmd("client produce -m msg my-topic");
        linereader.addCmd("quit");
        final TestPulsarShell testPulsarShell = new TestPulsarShell(new String[]{}, props, pulsarAdmin);
        testPulsarShell.run((a) -> linereader, () -> terminal);
        verify(testPulsarShell.cmdProduceHolder.get(), times(1)).call();
        assertEquals((int) testPulsarShell.exitCode, 0);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testFullLineCommentInModeIsSkipped() throws Exception {
        final ByteArrayOutputStream output = new ByteArrayOutputStream();
        Terminal terminal = newDumbTerminal(output);
        final MockLineReader linereader = new MockLineReader(terminal);
        final Properties props = new Properties();
        props.setProperty("webServiceUrl", "http://localhost:8080");
        final Path commentTarget = Files.createTempFile("pulsar-shell-comment-target", ".txt");
        Files.write(commentTarget, "precious".getBytes(StandardCharsets.UTF_8));
        linereader.addCmd("admin");
        linereader.addCmd("# save output > " + commentTarget.toAbsolutePath());
        linereader.addCmd("topics create my-topic --metadata a=b");
        linereader.addCmd("exitmode");
        linereader.addCmd("quit");
        final TestPulsarShell testPulsarShell = new TestPulsarShell(new String[]{}, props, pulsarAdmin);
        testPulsarShell.run((a) -> linereader, () -> terminal);
        verify(topics).createNonPartitionedTopic(eq("persistent://public/default/my-topic"), any(Map.class));
        assertEquals((int) testPulsarShell.exitCode, 0);
        assertEquals(new String(Files.readAllBytes(commentTarget), StandardCharsets.UTF_8), "precious",
                "the comment line in a mode must not run and must not overwrite the file");
        assertFalse(output.toString(StandardCharsets.UTF_8).contains("Unmatched arguments"),
                "the comment line in a mode must not be dispatched: " + output);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testClientModeDispatchesBareProduce() throws Exception {
        Terminal terminal = TerminalBuilder.builder().build();
        final MockLineReader linereader = new MockLineReader(terminal);
        final Properties props = new Properties();
        props.setProperty("webServiceUrl", "http://localhost:8080");
        linereader.addCmd("client");
        linereader.addCmd("produce -m msg my-topic");
        linereader.addCmd("exitmode");
        linereader.addCmd("quit");
        final TestPulsarShell testPulsarShell = new TestPulsarShell(new String[]{}, props, pulsarAdmin);
        testPulsarShell.run((a) -> linereader, () -> terminal);
        verify(testPulsarShell.cmdProduceHolder.get(), times(1)).call();
        assertEquals((int) testPulsarShell.exitCode, 0);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testBatchModeProgressCountsModeTransitions() throws Exception {
        final ByteArrayOutputStream output = new ByteArrayOutputStream();
        Terminal terminal = newDumbTerminal(output);
        final MockLineReader linereader = new MockLineReader(terminal);
        final Properties props = new Properties();
        props.setProperty("webServiceUrl", "http://localhost:8080");
        final TestPulsarShell testPulsarShell = new TestPulsarShell(
                new String[]{"-e", "admin\ntopics create my-topic --metadata a=b\nexitmode"}, props, pulsarAdmin);
        testPulsarShell.run((a) -> linereader, () -> terminal);
        verify(topics).createNonPartitionedTopic(eq("persistent://public/default/my-topic"), any(Map.class));
        assertEquals((int) testPulsarShell.exitCode, 0);
        final String out = output.toString(StandardCharsets.UTF_8);
        assertTrue(out.contains("[3/3]"),
                "the batch progress should account for all the lines, including the mode transitions: " + out);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testFileModeSkipsIndentedComments() throws Exception {
        final ByteArrayOutputStream output = new ByteArrayOutputStream();
        Terminal terminal = newDumbTerminal(output);
        final MockLineReader linereader = new MockLineReader(terminal);
        final Properties props = new Properties();
        props.setProperty("webServiceUrl", "http://localhost:8080");
        final Path shellFile = Files.createTempFile("pulsar-shell-comments", ".txt");
        Files.write(shellFile, Arrays.asList(
                        "admin",
                        "  # save output > report.txt",
                        "",
                        "topics create my-topic --metadata a=b",
                        "exitmode"),
                StandardCharsets.UTF_8);
        final TestPulsarShell testPulsarShell = new TestPulsarShell(
                new String[]{"-f", shellFile.toAbsolutePath().toString()}, props, pulsarAdmin);
        testPulsarShell.run((a) -> linereader, () -> terminal);
        verify(topics).createNonPartitionedTopic(eq("persistent://public/default/my-topic"), any(Map.class));
        assertEquals((int) testPulsarShell.exitCode, 0);
        final String out = output.toString(StandardCharsets.UTF_8);
        assertTrue(out.contains("[3/3]"),
                "comments and blank lines should not count in the batch progress: " + out);
    }

    @Test
    public void testCompletionFollowsTheSelectedMode() throws Exception {
        final Terminal terminal = TerminalBuilder.builder().build();
        final MockLineReader linereader = new MockLineReader(terminal);
        final Properties props = new Properties();
        props.setProperty("webServiceUrl", "http://localhost:8080");
        linereader.addCmd("admin");
        linereader.addCmd("quit");
        final TestPulsarShell testPulsarShell = new TestPulsarShell(new String[]{}, props, pulsarAdmin);
        try {
            testPulsarShell.run((a) -> linereader, () -> terminal);
        } catch (SystemExitCalledException ex) {
            assertEquals((int) ex.code, 0);
        }

        final Completer completer = testPulsarShell.createCompleter();
        final List<Candidate> candidates = complete(linereader, completer, "top");
        assertTrue(candidates.stream().anyMatch(c -> "topics".equals(c.value())),
                "the commands of the admin provider should be completed: " + candidates);
        final List<Candidate> controlCandidates = complete(linereader, completer, "exit");
        assertTrue(controlCandidates.stream().anyMatch(c -> "exitmode".equals(c.value())),
                "the shell control commands should stay available: " + controlCandidates);
        final List<String> commandPositionValues = candidateValues(complete(linereader, completer, ""));
        assertTrue(commandPositionValues.containsAll(SHELL_CONTROL_COMMANDS),
                "the standalone shell commands should be completed in command position: "
                        + commandPositionValues);
        final List<String> argumentValues = candidateValues(complete(linereader, completer, "topics create "));
        for (String controlCommand : SHELL_CONTROL_COMMANDS) {
            assertFalse(argumentValues.contains(controlCommand),
                    "the standalone shell command '" + controlCommand + "' must not be completed in "
                            + "argument position: " + argumentValues);
        }
    }

    @Test
    public void testClientModeCompletionOffersShellControlsOnlyInCommandPosition() throws Exception {
        final Terminal terminal = TerminalBuilder.builder().build();
        final MockLineReader linereader = new MockLineReader(terminal);
        final Properties props = new Properties();
        props.setProperty("webServiceUrl", "http://localhost:8080");
        linereader.addCmd("client");
        linereader.addCmd("quit");
        final TestPulsarShell testPulsarShell = new TestPulsarShell(new String[]{}, props, pulsarAdmin);
        try {
            testPulsarShell.run((a) -> linereader, () -> terminal);
        } catch (SystemExitCalledException ex) {
            assertEquals((int) ex.code, 0);
        }

        final Completer completer = testPulsarShell.createCompleter();
        final List<String> providerValues = candidateValues(complete(linereader, completer, "pro"));
        assertTrue(providerValues.contains("produce"),
                "the commands of the client provider should be completed: " + providerValues);
        final List<String> commandPositionValues = candidateValues(complete(linereader, completer, ""));
        assertTrue(commandPositionValues.containsAll(SHELL_CONTROL_COMMANDS),
                "the standalone shell commands should be completed in command position: "
                        + commandPositionValues);
        final List<String> argumentValues = candidateValues(complete(linereader, completer, "produce -m ex"));
        for (String controlCommand : SHELL_CONTROL_COMMANDS) {
            assertFalse(argumentValues.contains(controlCommand),
                    "the standalone shell command '" + controlCommand + "' must not be completed in "
                            + "argument position: " + argumentValues);
        }
    }

    @Test
    public void testCompletionIsRestoredAfterExitMode() throws Exception {
        final Terminal terminal = TerminalBuilder.builder().build();
        final MockLineReader linereader = new MockLineReader(terminal);
        final Properties props = new Properties();
        props.setProperty("webServiceUrl", "http://localhost:8080");
        linereader.addCmd("admin");
        linereader.addCmd("exitmode");
        linereader.addCmd("quit");
        final TestPulsarShell testPulsarShell = new TestPulsarShell(new String[]{}, props, pulsarAdmin);
        try {
            testPulsarShell.run((a) -> linereader, () -> terminal);
        } catch (SystemExitCalledException ex) {
            assertEquals((int) ex.code, 0);
        }

        final Completer completer = testPulsarShell.createCompleter();
        final List<Candidate> candidates = complete(linereader, completer, "top");
        assertFalse(candidates.stream().anyMatch(c -> "topics".equals(c.value())),
                "the provider commands should not be completed outside of a mode: " + candidates);
    }

    /**
     * The commands the shell handles itself as standalone lines, which stay available in every mode.
     */
    private static final List<String> SHELL_CONTROL_COMMANDS =
            List.of("exit", "quit", "exitmode", "help", "admin", "client");

    private static List<String> candidateValues(List<Candidate> candidates) {
        return candidates.stream().map(Candidate::value).collect(Collectors.toList());
    }

    private static List<Candidate> complete(LineReader reader, Completer completer, String line) {
        final List<Candidate> candidates = new ArrayList<>();
        final Parser parser = new DefaultParser();
        completer.complete(reader, parser.parse(line, line.length(), Parser.ParseContext.COMPLETE), candidates);
        return candidates;
    }

    @Test
    public void testSubstituteVariables() throws Exception {
        Map<String, String> vars = new HashMap<>();
        vars.put("mytopic", "the-topic");
        assertEquals(
                PulsarShell.substituteVariables(Arrays.asList("admin", "topics", "create", "${mytopic}"), vars),
                Arrays.asList("admin", "topics", "create", "the-topic")
        );
        assertEquals(
                PulsarShell.substituteVariables(Arrays.asList("admin", "topics", "create", "\\${mytopic}"), vars),
                Arrays.asList("admin", "topics", "create", "${mytopic}")
        );
        assertEquals(
                PulsarShell.substituteVariables(Arrays.asList("admin", "topics", "create", "${MYTOPIC}"), vars),
                Arrays.asList("admin", "topics", "create", "${MYTOPIC}")
        );
        assertEquals(
                PulsarShell.substituteVariables(Arrays.asList("admin", "topics", "create", "$mytopic"), vars),
                Arrays.asList("admin", "topics", "create", "the-topic")
        );
        assertEquals(
                PulsarShell.substituteVariables(Arrays.asList("admin", "topics", "create", "\\$mytopic"), vars),
                Arrays.asList("admin", "topics", "create", "$mytopic")
        );

    }
}