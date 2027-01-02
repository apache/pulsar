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

import com.google.common.annotations.VisibleForTesting;
import java.io.BufferedReader;
import java.io.File;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.StringReader;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Scanner;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import lombok.AllArgsConstructor;
import lombok.Getter;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.text.StringSubstitutor;
import org.apache.pulsar.internal.CommanderFactory;
import org.apache.pulsar.internal.ShellCommandsProvider;
import org.apache.pulsar.shell.config.ConfigStore;
import org.apache.pulsar.shell.config.FileConfigStore;
import org.jline.console.impl.SystemRegistryImpl;
import org.jline.reader.Candidate;
import org.jline.reader.Completer;
import org.jline.reader.LineReader;
import org.jline.reader.LineReaderBuilder;
import org.jline.reader.ParsedLine;
import org.jline.reader.Parser;
import org.jline.reader.impl.DefaultParser;
import org.jline.terminal.Terminal;
import org.jline.terminal.TerminalBuilder;
import org.jline.utils.AttributedStringBuilder;
import org.jline.utils.AttributedStyle;
import org.jline.utils.InfoCmp;
import picocli.CommandLine;
import picocli.CommandLine.ArgGroup;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import picocli.shell.jline3.PicocliCommands;

/**
 * Main Pulsar shell class invokable from the pulsar-shell script.
 */
@Command
public class PulsarShell {

    private static final String EXIT_MESSAGE = "Goodbye!";
    private static final String PROPERTY_PULSAR_SHELL_DIR = "shellHistoryDirectory";
    private static final String PROPERTY_PERSIST_HISTORY_ENABLED = "shellHistoryPersistEnabled";
    private static final String CHECKMARK = new String(Character.toChars(0x2714));
    private static final String XMARK = new String(Character.toChars(0x2716));
    private static final AttributedStyle LOG_STYLE = AttributedStyle.DEFAULT
            .foreground(25, 143, 255)
            .background(230, 241, 255);

    private static final Substitutor[] SUBSTITUTORS = {
            (str, vars) -> new StringSubstitutor(vars, "${", "}", '\\').replace(str),
            (str, vars) -> {
                // unfortunately StringSubstitutor doesn't handle empty suffix regex
                if (str.startsWith("\\$")) {
                    return str.substring(1);
                }
                if (str.startsWith("$")) {
                    final String key = str.substring(1);
                    if (!vars.containsKey(key)) {
                        return str;
                    }
                    return vars.get(key);
                }
                return str;
            }
    };

    private static final String DEFAULT_PULSAR_SHELL_ROOT_DIRECTORY = computeDefaultPulsarShellRootDirectory();
    private SystemRegistryImpl systemRegistry;
    private final DefaultParser parser = new DefaultParser().eofOnUnclosedQuote(true);
    private Terminal terminal;

    interface Substitutor {
        String replace(String str, Map<String, String> vars);
    }

    static final class MainOptions {

        @Option(names = {"-c", "--config"}, description = "Client configuration file.")
        String configFile;

        @Option(names = {"-f", "--filename"}, description = "Input filename with a list of commands to be executed."
                + " Each command must be separated by a newline.")
        String filename;

        @Option(names = {"--fail-on-error"}, description = "If true, the shell will be interrupted "
                + "if a command throws an exception.")
        boolean failOnError;

        @Option(names = {"-"}, description = "Read commands from the standard input.")
        boolean readFromStdin;

        @Option(names = {"-e", "--execute-command"}, description = "Execute this command and exit.")
        String inlineCommand;

        @Option(names = {"-np", "--no-progress"}, description = "Display raw output of the commands without the "
                + "fancy progress visualization.")
        boolean noProgress;
    }

    enum ExecState {
        IDLE,
        RUNNING
    }
    private Properties properties;
    @Getter
    private final ConfigStore configStore;
    private final File pulsarShellDir;
    private final CommandLine mainCommander;
    @ArgGroup(exclusive = false)
    private final MainOptions mainOptions = new MainOptions();
    private CommandLine shellCommander;
    private Function<Map<String, ShellCommandsProvider>, InteractiveLineReader> readerBuilder;
    private InteractiveLineReader reader;
    private String basePrompt;
    private String prompt;
    private String currentMode;
    private Completer rootCompleter;
    private final ConfigShell configShell;
    private volatile ExecState execState = ExecState.IDLE;
    /**
     * Serializes interrupt delivery from the signal handler with the start and end of a command, so an interrupt
     * meant for one command can never land on the next one. Never held while a command runs.
     */
    @VisibleForTesting
    final Object interruptLock = new Object();
    // Guarded by interruptLock: the thread running the current command, or null between commands
    private Thread interruptTarget;
    // Guarded by interruptLock: whether a signal interrupted the current command
    private boolean interruptRequested;

    public PulsarShell(String args[]) throws IOException {
        this(args, new Properties());
    }
    public PulsarShell(String args[], Properties props) throws IOException {
        properties = props;
        mainCommander = new CommandLine(this);
        mainCommander.setCommandName("pulsar-shell");
        try {
            mainCommander.parseArgs(args);
        } catch (Exception e) {
            System.err.println(e.getMessage());
            System.err.println();
            mainCommander.usage(System.out);
            exit(1);
            throw new IllegalArgumentException(e);
        }

        pulsarShellDir = computePulsarShellFile();
        Files.createDirectories(pulsarShellDir.toPath());
        System.out.println(String.format("Using directory: %s", pulsarShellDir.getAbsolutePath()));

        ConfigStore.ConfigEntry defaultConfig = null;
        String configFile;

        if (mainOptions.configFile != null) {
            configFile = mainOptions.configFile;
        } else {
            configFile = System.getProperty("pulsar.shell.config.default");
        }
        if (configFile != null) {
            final String defaultConfigValue =
                    new String(Files.readAllBytes(new File(configFile).toPath()), StandardCharsets.UTF_8);
            defaultConfig = new ConfigStore.ConfigEntry(ConfigStore.DEFAULT_CONFIG, defaultConfigValue);
        }

        configStore = new FileConfigStore(
                Paths.get(pulsarShellDir.getAbsolutePath(), "configs.json").toFile(),
                defaultConfig);

        final ConfigStore.ConfigEntry lastUsed = configStore.getLastUsed();
        String configName = ConfigStore.DEFAULT_CONFIG;
        if (lastUsed != null) {
            properties.load(new StringReader(lastUsed.getValue()));
            configName = lastUsed.getName();
        } else if (defaultConfig != null) {
            properties.load(new StringReader(defaultConfig.getValue()));
        }
        configShell = new ConfigShell(this, configName);
    }

    private static File computePulsarShellFile() {
        String dir = System.getProperty(PROPERTY_PULSAR_SHELL_DIR, null);
        if (dir == null) {
            return Paths.get(DEFAULT_PULSAR_SHELL_ROOT_DIRECTORY, ".pulsar-shell").toFile();
        } else {
            return new File(dir);
        }
    }

    /**
     * Compute the default Pulsar shell root directory.
     * If system property "user.home" returns invalid value, the default value will be the current directory.
     * @return
     */
    private static String computeDefaultPulsarShellRootDirectory() {
        final String userHome = System.getProperty("user.home");
        if (!StringUtils.isBlank(userHome) && !"?".equals(userHome)) {
            return userHome;
        }
        return System.getProperty("user.dir");
    }

    public static void main(String[] args) throws Exception {
        new PulsarShell(args).run();
    }

    public void reload(Properties properties) throws Exception {
        this.properties = properties;
        final Map<String, ShellCommandsProvider> providersMap = registerProviders(properties);
        reader = readerBuilder.apply(providersMap);
    }

    public void run() throws Exception {
        final Terminal terminal = TerminalBuilder.builder()
                .nativeSignals(true)
                .signalHandler(this::handleSignal)
                .build();
        run((providersMap) -> {
            String serviceUrl = "";
            String adminUrl = "";
            for (ShellCommandsProvider provider : providersMap.values()) {
                final String providerServiceUrl = provider.getServiceUrl();
                if (providerServiceUrl != null) {
                    serviceUrl = providerServiceUrl;
                }
                final String providerAdminUrl = provider.getAdminUrl();
                if (providerAdminUrl != null) {
                    adminUrl = providerAdminUrl;
                }
            }

            LineReaderBuilder readerBuilder = LineReaderBuilder.builder()
                    .terminal(terminal)
                    .parser(parser)
                    .completer(createCompleter())
                    .variable(LineReader.INDENTATION, 2)
                    .option(LineReader.Option.INSERT_BRACKET, true);

            configureHistory(properties, readerBuilder);
            LineReader reader = readerBuilder.build();

            final String welcomeMessage =
                    String.format("Welcome to Pulsar shell!\n  %s: %s\n  %s: %s\n\n"
                                    + "Type %s to get started or try the autocompletion (TAB button).\n"
                                    + "Type %s or %s to end the shell session.\n"
                                    + "Inside %s or %s mode, type %s to return to all commands.\n",
                            new AttributedStringBuilder().style(AttributedStyle.BOLD).append("Service URL").toAnsi(),
                            serviceUrl,
                            new AttributedStringBuilder().style(AttributedStyle.BOLD).append("Admin URL").toAnsi(),
                            adminUrl,
                            new AttributedStringBuilder().style(AttributedStyle.BOLD).append("help").toAnsi(),
                            new AttributedStringBuilder().style(AttributedStyle.BOLD).append("exit").toAnsi(),
                            new AttributedStringBuilder().style(AttributedStyle.BOLD).append("quit").toAnsi(),
                            new AttributedStringBuilder().style(AttributedStyle.BOLD).append("admin").toAnsi(),
                            new AttributedStringBuilder().style(AttributedStyle.BOLD).append("client").toAnsi(),
                            new AttributedStringBuilder().style(AttributedStyle.BOLD).append("exitmode").toAnsi());
            output(welcomeMessage, terminal);
            String promptMessage;
            if (configShell.getCurrentConfig() != null) {
                promptMessage = String.format("%s(%s)",
                        configShell.getCurrentConfig(), getHostFromUrl(serviceUrl));
            } else {
                promptMessage = getHostFromUrl(serviceUrl);
            }
            this.basePrompt = promptMessage;
            this.prompt = createPrompt(promptMessage, currentMode);
            return new InteractiveLineReader() {
                @Override
                public String readLine() {
                    return reader.readLine(PulsarShell.this.prompt);
                }

                @Override
                public List<String> parseLine(String line) {
                    return reader.getParser().parse(line, 0, Parser.ParseContext.SPLIT_LINE).words();
                }
            };
        }, () -> terminal);
    }

    /**
     * Handles a terminal signal. It is invoked on jline's signal handler thread, so it must not throw: a running
     * command is interrupted instead, and the shell exits when no command is running.
     */
    void handleSignal(Terminal.Signal signal) {
        if (signal != Terminal.Signal.INT && signal != Terminal.Signal.QUIT) {
            return;
        }
        if (execState == ExecState.RUNNING) {
            synchronized (interruptLock) {
                if (interruptTarget != null) {
                    interruptRequested = true;
                    interruptTarget.interrupt();
                }
            }
        } else {
            exit(0);
        }
    }

    private boolean isInterruptRequested() {
        synchronized (interruptLock) {
            return interruptRequested;
        }
    }

    /**
     * Stops the current command from being a target for interrupts. A signal delivered before this point is
     * consumed here, together with the interrupt status it set, so it cannot reach the next command.
     *
     * @return whether a signal interrupted the command
     */
    private boolean retireInterruptTarget() {
        synchronized (interruptLock) {
            interruptTarget = null;
            final boolean requested = interruptRequested;
            interruptRequested = false;
            if (requested) {
                Thread.interrupted();
            }
            return requested;
        }
    }

    private void configureHistory(Properties properties, LineReaderBuilder readerBuilder) {
        final boolean isPersistHistoryEnabled = Boolean.parseBoolean(properties.getProperty(
                PROPERTY_PERSIST_HISTORY_ENABLED, "true"));
        if (isPersistHistoryEnabled) {
            final String historyPath = Paths.get(pulsarShellDir.getAbsolutePath(), "history")
                    .toFile().getAbsolutePath();
            readerBuilder.variable(LineReader.HISTORY_FILE, historyPath);
        }
    }

    private interface CommandReader {
        List<String> readCommand() throws InterruptShellException;
    }

    private static class InterruptShellException extends RuntimeException {
        private static final long serialVersionUID = 1L;
    }

    private static class CommandsInfo {

        @AllArgsConstructor
        static class ExecutedCommandInfo {
            String command;
            boolean ok;
        }
        int totalCommands;
        List<ExecutedCommandInfo> executedCommands = new ArrayList<>();
        String executingCommand;
    }

    interface InteractiveLineReader {

        String readLine();

        List<String> parseLine(String line);
    }

    public void run(Function<Map<String, ShellCommandsProvider>, InteractiveLineReader> readerBuilder,
                    Supplier<Terminal> terminalBuilder) throws Exception {
        this.readerBuilder = readerBuilder;
        this.terminal = terminalBuilder.get();
        final Map<String, ShellCommandsProvider> providersMap = registerProviders(properties);
        reader = readerBuilder.apply(providersMap);

        final Map<String, String> variables = System.getenv();

        CommandReader commandReader;
        CommandsInfo commandsInfo = null;

        boolean isNonInteractiveMode = isNonInteractiveMode();
        if (isNonInteractiveMode) {
            final List<String> lines;
            if (mainOptions.filename != null) {
                lines = Files.readAllLines(Paths.get(mainOptions.filename))
                        .stream()
                        .filter(PulsarShell::filterLine)
                        .collect(Collectors.toList());
            } else if (mainOptions.readFromStdin) {
                try (BufferedReader stdinReader = new BufferedReader(new InputStreamReader(System.in))) {
                    lines = stdinReader.lines().filter(PulsarShell::filterLine).collect(Collectors.toList());
                }
            } else {
                lines = new ArrayList<>();
                try (Scanner scanner = new Scanner(mainOptions.inlineCommand);) {
                    while (scanner.hasNextLine()) {
                        String line = scanner.nextLine().trim();
                        if (filterLine(line)) {
                            lines.add(line);
                        }
                    }
                }
            }
            if (!mainOptions.noProgress) {
                commandsInfo = new CommandsInfo();
                commandsInfo.totalCommands = lines.size();
            }

            final CommandsInfo finalCommandsInfo = commandsInfo;
            commandReader = new CommandReader() {
                private int index = 0;

                @Override
                public List<String> readCommand() {
                    if (index == lines.size()) {
                        throw new InterruptShellException();
                    }
                    String command = lines.get(index++).trim();
                    final List<String> words = substituteVariables(reader.parseLine(command), variables);
                    command = words.stream().collect(Collectors.joining(" "));
                    if (finalCommandsInfo != null) {
                        finalCommandsInfo.executingCommand = command;
                    } else {
                        output(String.format("[%d/%d] Executing %s", new Object[]{index,
                                lines.size(), command}), terminal);
                    }
                    return words;
                }
            };
        } else {
            commandReader = () -> {
                try {
                    final String line = reader.readLine().trim();
                    return substituteVariables(reader.parseLine(line), variables);
                } catch (org.jline.reader.UserInterruptException
                        | org.jline.reader.EndOfFileException userInterruptException) {
                    throw new InterruptShellException();
                }
            };
        }

        Runtime.getRuntime().addShutdownHook(new Thread(() -> quit(terminal)));
        while (true) {
            execState = ExecState.IDLE;
            final List<String> words;
            try {
                words = commandReader.readCommand();
            } catch (InterruptShellException interruptShellException) {
                exit(0);
                return;
            }
            execState = ExecState.RUNNING;
            final String line = words.stream().collect(Collectors.joining(" "));
            if (StringUtils.isBlank(line)) {
                continue;
            }
            if (isCommentLine(line)) {
                // A full-line comment is a no-op. Skip it before the mode prefix is added: with the
                // prefix, jline no longer recognizes the line as a comment, so the line would be
                // executed and an output redirection inside the comment would overwrite the target
                // file with the output of the failing command.
                continue;
            }
            if (isQuitCommand(line)) {
                recordCompletedCommand(commandsInfo, line, true);
                exit(0);
                return;
            }
            if (isHelp(line)) {
                final CommandLine modeCommander = currentMode != null
                        ? shellCommander.getSubcommands().get(currentMode) : null;
                if (modeCommander != null) {
                    modeCommander.usage(System.out);
                    outputModeHint();
                } else {
                    shellCommander.usage(System.out);
                }
                // Do not redraw the progress view after printing help: the redraw clears the
                // terminal screen, which would erase the usage that was just printed. Record the
                // completed step by updating the progress state only, without redrawing.
                recordCompletedCommand(commandsInfo, line, true, false);
                continue;
            }
            if (isModeSwitch(words)) {
                enterMode(words.get(0));
                recordCompletedCommand(commandsInfo, line, true);
                continue;
            }
            if ("exitmode".equalsIgnoreCase(line)) {
                // exitMode() prints the root usage when no mode is active, so this line must not
                // redraw afterwards in that case (the redraw would erase that usage). When a mode
                // was active, exitMode() prints nothing, so the final progress step is redrawn.
                // Outside a mode the line did not do what it asked for, so it is not recorded as a
                // successful step.
                final boolean inMode = currentMode != null;
                exitMode();
                recordCompletedCommand(commandsInfo, line, inMode, inMode);
                continue;
            }
            List<String> dispatchWords = words;
            String dispatchLine = line;
            if (currentMode != null) {
                dispatchWords = new ArrayList<>(words.size() + 1);
                dispatchWords.add(currentMode);
                dispatchWords.addAll(words);
                dispatchLine = String.join(" ", dispatchWords);
            }

            final ShellCommandsProvider pulsarShellCommandsProvider =
                    getProviderFromArgs(shellCommander, dispatchWords);
            if (pulsarShellCommandsProvider == null) {
                shellCommander.usage(System.out);
                continue;
            }
            boolean commandOk = false;
            try {
                printExecutingCommands(terminal, commandsInfo, false);
                synchronized (interruptLock) {
                    interruptTarget = Thread.currentThread();
                }
                systemRegistry.execute(dispatchLine);
            } catch (InterruptShellException t) {
                // no-op
            } catch (Throwable t) {
                if (!isInterruptRequested()) {
                    t.printStackTrace(terminal.writer());
                }
            } finally {
                if (retireInterruptTarget()) {
                    output("Interrupted", terminal);
                }
                final boolean willExitWithError = mainOptions.failOnError && !commandOk;
                if (commandsInfo != null && !willExitWithError) {
                    recordCompletedCommand(commandsInfo, dispatchLine, commandOk);
                }
            }
            if (mainOptions.failOnError && !commandOk) {
                exit(1);
                return;
            }
        }
    }

    private boolean isNonInteractiveMode() {
        boolean commandOk = true;
        if (mainOptions.inlineCommand != null) {
            if (mainOptions.readFromStdin
                    || mainOptions.filename != null) {
                commandOk = false;
            }
        } else if (mainOptions.readFromStdin
                && mainOptions.filename != null) {
            commandOk = false;
        }

        if (!commandOk) {
            throw new IllegalArgumentException("Cannot use stdin, -e/--execute-command "
                    + "and -f/--filename option at the same time");
        }
        return mainOptions.filename != null || mainOptions.readFromStdin || mainOptions.inlineCommand != null;
    }

    private void printExecutingCommands(Terminal terminal,
                                        CommandsInfo commandsInfo,
                                        boolean printExecuted) {
        if (commandsInfo == null) {
            return;
        }
        terminal.puts(InfoCmp.Capability.clear_screen);
        terminal.flush();
        int index = 1;
        if (printExecuted) {
            for (CommandsInfo.ExecutedCommandInfo executedCommand : commandsInfo.executedCommands) {
                String icon = executedCommand.ok ? CHECKMARK : XMARK;
                final String ansiLog = new AttributedStringBuilder()
                        .style(LOG_STYLE)
                        .append(String.format("[%d/%d] %s %s", new Object[]{index++, commandsInfo.totalCommands,
                                icon, executedCommand.command}))
                        .toAnsi();
                output(ansiLog, terminal);
            }
        } else {
            index = commandsInfo.executedCommands.size() + 1;
        }
        if (commandsInfo.executingCommand != null) {
            final String ansiLog = new AttributedStringBuilder()
                    .style(LOG_STYLE)
                    .append(String.format("[%d/%d] Executing %s", new Object[]{index,
                            commandsInfo.totalCommands, commandsInfo.executingCommand}))
                    .toAnsi();
            output(ansiLog, terminal);
        }
    }

    /**
     * Marks a handled line as a completed step of a batch, so the progress display accounts for every
     * line of the input, including the lines the shell handles itself instead of dispatching to a
     * provider.
     *
     * @param commandsInfo the progress of the batch, null in the interactive mode
     * @param line the handled line
     * @param ok whether the line was handled successfully
     */
    private void recordCompletedCommand(CommandsInfo commandsInfo, String line, boolean ok) {
        recordCompletedCommand(commandsInfo, line, ok, true);
    }

    private void recordCompletedCommand(CommandsInfo commandsInfo, String line, boolean ok, boolean redraw) {
        if (commandsInfo == null) {
            return;
        }
        commandsInfo.executingCommand = null;
        commandsInfo.executedCommands.add(new CommandsInfo.ExecutedCommandInfo(line, ok));
        if (redraw) {
            printExecutingCommands(terminal, commandsInfo, true);
        }
    }

    private static ShellCommandsProvider getProviderFromArgs(CommandLine mainCommander, List<String> words) {
        final String providerCmd = words.get(0);
        final CommandLine commander = mainCommander.getSubcommands().get(providerCmd);
        if (commander == null) {
            return null;
        }
        return commander.getCommand();
    }

    static String createPrompt(String hostname) {
        return createPrompt(hostname, null);
    }

    static String createPrompt(String hostname, String mode) {
        final String string = (hostname == null ? "pulsar" : hostname) + (mode == null ? "" : " " + mode) + ">";
        return new AttributedStringBuilder()
                .style(LOG_STYLE)
                .append(string)
                .style(AttributedStyle.DEFAULT)
                .append(" ")
                .toAnsi();
    }

    private boolean isModeSwitch(List<String> words) {
        if (words.size() != 1) {
            return false;
        }
        final String word = words.get(0);
        return "admin".equals(word) || "client".equals(word);
    }

    private void enterMode(String mode) {
        currentMode = mode;
        refreshPrompt();
    }

    private void exitMode() {
        if (currentMode == null) {
            shellCommander.usage(System.out);
            return;
        }
        currentMode = null;
        refreshPrompt();
    }

    private void refreshPrompt() {
        this.prompt = createPrompt(this.basePrompt, this.currentMode);
    }

    /**
     * Tells the user a mode is active and how to leave it, since the usage of a mode doesn't mention
     * the commands the shell handles itself.
     */
    private void outputModeHint() {
        System.out.println();
        System.out.println("You are in the " + currentMode
                + " mode. Type 'exitmode' to leave the mode and get back to all the commands.");
    }

    /**
     * The commands the shell handles itself as standalone lines, which stay available in every mode.
     */
    private static final List<String> SHELL_CONTROL_COMMANDS =
            List.of("exit", "quit", "exitmode", "help", "admin", "client");

    /**
     * Creates the completer of the shell.
     *
     * @return the completer that follows the selected mode
     */
    @VisibleForTesting
    Completer createCompleter() {
        return this::completeForCurrentMode;
    }

    /**
     * Completes the line that is being typed.
     *
     * <p>A mode prefixes every dispatched command with the name of the selected provider, so the
     * completion has to resolve the line against that prefixed command tree to reach the commands
     * of the provider. The candidates are the names the provider knows, without the prefix, so they
     * can be typed as they are. The standalone commands the shell handles itself are offered in
     * command position, so they can be used without leaving the mode.
     *
     * @param reader the reader that asks for the completion
     * @param commandLine the line that is being typed
     * @param candidates the candidates collected so far
     */
    private void completeForCurrentMode(LineReader reader, ParsedLine commandLine, List<Candidate> candidates) {
        if (rootCompleter == null) {
            return;
        }
        if (currentMode == null) {
            rootCompleter.complete(reader, commandLine, candidates);
            return;
        }
        rootCompleter.complete(reader, new PrefixedParsedLine(commandLine, currentMode), candidates);
        addShellControlCandidates(commandLine, candidates);
    }

    /**
     * Adds the standalone commands the shell handles itself to the candidates of a mode.
     *
     * <p>They are only valid as the first word of the line, so they are offered in command position
     * only and never as an argument or an option value of a command.
     *
     * @param commandLine the line that is being typed
     * @param candidates the candidates collected so far
     */
    private static void addShellControlCandidates(ParsedLine commandLine, List<Candidate> candidates) {
        if (commandLine.wordIndex() != 0) {
            return;
        }
        final String word = commandLine.word();
        for (String controlCommand : SHELL_CONTROL_COMMANDS) {
            if (controlCommand.startsWith(word)) {
                candidates.add(new Candidate(controlCommand, controlCommand, null, null, null, null, true));
            }
        }
    }

    /**
     * A parsed line with the mode prefix in front of it, so that it resolves against the command
     * tree the line is dispatched to.
     */
    private static final class PrefixedParsedLine implements ParsedLine {

        private final ParsedLine delegate;
        private final String prefix;

        PrefixedParsedLine(ParsedLine delegate, String prefix) {
            this.delegate = delegate;
            this.prefix = prefix;
        }

        @Override
        public String word() {
            return delegate.word();
        }

        @Override
        public int wordCursor() {
            return delegate.wordCursor();
        }

        @Override
        public int wordIndex() {
            return delegate.wordIndex() + 1;
        }

        @Override
        public List<String> words() {
            final List<String> words = new ArrayList<>(delegate.words().size() + 1);
            words.add(prefix);
            words.addAll(delegate.words());
            return words;
        }

        @Override
        public String line() {
            return prefix + " " + delegate.line();
        }

        @Override
        public int cursor() {
            return delegate.cursor() + prefix.length() + 1;
        }
    }

    static List<String> substituteVariables(List<String> line, Map<String, String> vars) {
        return line.stream().map(s -> PulsarShell.substituteVariables(s, vars)).collect(Collectors.toList());
    }

    private static String substituteVariables(String string, Map<String, String> vars) {
        for (Substitutor stringSubstitutor : SUBSTITUTORS) {
            string = stringSubstitutor.replace(string, vars);
        }
        return string;
    }

    private static void quit(Terminal terminal) {
        output(EXIT_MESSAGE, terminal);
    }

    private static void output(String message, Terminal terminal) {
        terminal.writer().println(message);
        terminal.writer().flush();
    }

    private static boolean isQuitCommand(String line) {
        return line.equalsIgnoreCase("quit") || line.equalsIgnoreCase("exit");
    }

    /**
     * Whether the line is a full-line comment, which the shell skips like jline does.
     */
    private static boolean isCommentLine(String line) {
        return line.startsWith("#");
    }

    private static boolean isHelp(String line) {
        return line.equalsIgnoreCase("help");
    }

    private Map<String, ShellCommandsProvider> registerProviders(Properties properties)
            throws Exception {
        shellCommander = CommanderFactory.createRootCommanderWithHook(this, null);
        final Map<String, ShellCommandsProvider> providerMap = new HashMap<>();
        registerProvider(createAdminShell(properties), shellCommander, providerMap);
        registerProvider(createClientShell(properties), shellCommander, providerMap);
        registerProvider(configShell, shellCommander, providerMap);

        Supplier<Path> workDir = () -> Paths.get(DEFAULT_PULSAR_SHELL_ROOT_DIRECTORY);
        PicocliCommands picocliCommands = new PicocliCommands(shellCommander);
        systemRegistry = new SystemRegistryImpl(parser, terminal, workDir, null);
        systemRegistry.setCommandRegistries(picocliCommands);
        systemRegistry.register("help", picocliCommands);
        rootCompleter = systemRegistry.completer();

        return providerMap;
    }

    protected AdminShell createAdminShell(Properties properties) throws Exception {
        return new AdminShell(properties);
    }

    protected ClientShell createClientShell(Properties properties) {
        return new ClientShell(properties);
    }

    private static void registerProvider(ShellCommandsProvider provider,
                                         CommandLine commander,
                                         Map<String, ShellCommandsProvider> providerMap) {

        final String name = provider.getName();
        commander.addSubcommand(name, provider.getCommander());
        providerMap.put(name, provider);
    }

    protected void exit(int exitCode) {
        System.exit(exitCode);
    }

    private static boolean filterLine(String line) {
        return !StringUtils.isBlank(line) && !line.trim().startsWith("#");
    }

    private static String getHostFromUrl(String url) {
        if (url == null) {
            return null;
        }
        try {
            return URI.create(url).getHost();
        } catch (IllegalArgumentException iea) {
            return null;
        }
    }

}
