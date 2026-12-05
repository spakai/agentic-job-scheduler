package com.example.agenticjobscheduler.demo;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public final class InteractiveDemoService implements AutoCloseable {
    public static final String PROJECT_NAME = "interactive-adaptive-demo";
    public static final int KAFKA_HOST_PORT = 29092;
    public static final int HTTP_HOST_PORT = 28080;
    private static final int MONITOR_INTERVAL_SECONDS = 2;
    private static final int MAX_RECENT_OUTPUT_LINES = 20;
    private static final Pattern ACCEPTED_PROGRESS = Pattern.compile(
            "(?:Load progress accepted=|Load complete accepted=|accepted=)(\\d+)");
    private static final ObjectMapper JSON = new ObjectMapper();

    private final Path projectRoot;
    private final ExecutorService controlExecutor = Executors.newSingleThreadExecutor(
            runnable -> new Thread(runnable, "interactive-demo-control"));
    private final ScheduledExecutorService monitorExecutor =
            Executors.newSingleThreadScheduledExecutor(
                    runnable -> new Thread(runnable, "interactive-demo-monitor"));
    private final HttpClient httpClient = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(3))
            .build();
    private final Set<Process> activeProcesses = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final Object lock = new Object();
    private volatile State status = State.IDLE;
    private String runId = "";
    private InteractiveDemoRequest request;
    private Instant startedAt;
    private String error = "";
    private long directAccepted;
    private long httpAccepted;
    private String lastProducerMessage = "";
    private int activeWorkerContainers;
    private List<InteractiveDemoObservationParser.PodObservation> pods = List.of();
    private InteractiveDemoObservationParser.KafkaLag kafkaLag =
            new InteractiveDemoObservationParser.KafkaLag(
                    false, 0, 0, List.of());
    private InteractiveDemoObservationParser.HttpObservation http =
            new InteractiveDemoObservationParser.HttpObservation(
                    false, 0, 0, 0, 0, false);
    private volatile boolean stopping;
    private final Deque<String> recentOutput = new ArrayDeque<>(MAX_RECENT_OUTPUT_LINES);

    public InteractiveDemoService(Path projectRoot) {
        this.projectRoot = projectRoot.toAbsolutePath().normalize();
        monitorExecutor.scheduleWithFixedDelay(
                this::refreshObservationsSafely,
                1, MONITOR_INTERVAL_SECONDS, TimeUnit.SECONDS);
    }

    public synchronized String start(InteractiveDemoRequest newRequest) {
        if (stateActive(status)) {
            throw new IllegalStateException("A demo run is already active");
        }
        stopping = false;
        runId = "ui-demo-" + UUID.randomUUID().toString().substring(0, 8);
        request = newRequest;
        startedAt = Instant.now();
        status = State.STARTING;
        error = "";
        directAccepted = 0;
        httpAccepted = 0;
        lastProducerMessage = "Preparing isolated Compose project";
        activeWorkerContainers = 0;
        pods = List.of();
        kafkaLag = new InteractiveDemoObservationParser.KafkaLag(
                false, 0, 0, List.of());
        http = new InteractiveDemoObservationParser.HttpObservation(
                false, 0, 0, 0, 0, false);
        recentOutput.clear();
        controlExecutor.submit(this::runDemo);
        return runId;
    }

    public void stop() {
        stopping = true;
        synchronized (lock) {
            if (stateActive(status)) {
                status = State.STOPPING;
                lastProducerMessage = "Stopping demo processes and Compose services";
            }
        }
        activeProcesses.forEach(process -> {
            process.destroy();
            try {
                if (process.waitFor(3, TimeUnit.SECONDS) == false) {
                    process.destroyForcibly();
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        });
    }

    public ObjectNode snapshot() {
        synchronized (lock) {
            ObjectNode root = JSON.createObjectNode();
            root.put("status", status.name());
            root.put("runId", runId);
            root.put("projectName", PROJECT_NAME);
            root.put("partitions", InteractiveDemoRequest.PARTITIONS);
            root.put("workerPods", request == null ? 0 : request.workerPods());
            root.put("activeWorkerContainers", activeWorkerContainers);
            root.put("startedAt", startedAt == null ? "" : startedAt.toString());
            root.put("error", error);
            root.put("message", lastProducerMessage);
            root.put("directAccepted", directAccepted);
            root.put("httpAccepted", httpAccepted);
            if (request != null) {
                ObjectNode requested = root.putObject("requested");
                requested.put("initialKafkaRecords", request.initialKafkaRecords());
                requested.put("httpRequestsPerSecond", request.httpRequestsPerSecond());
                requested.put("durationSeconds", request.durationSeconds());
                requested.put("handlerDelayMillis", request.handlerDelayMillis());
                requested.put("httpRequestCount", request.httpRequestCount());
            }
            ObjectNode kafka = root.putObject("kafka");
            kafka.put("observed", kafkaLag.observed());
            kafka.put("totalLag", kafkaLag.totalLag());
            kafka.put("partitionsWithLag", kafkaLag.partitionsWithLag());
            ArrayNode partitions = kafka.putArray("partitions");
            kafkaLag.partitions().forEach(partition -> {
                ObjectNode row = partitions.addObject();
                row.put("partition", partition.partition());
                row.put("committedOffset", partition.committedOffset());
                row.put("logEndOffset", partition.logEndOffset());
                row.put("lag", partition.lag());
            });
            ObjectNode admission = root.putObject("http");
            admission.put("observed", http.observed());
            admission.put("requests", http.requests());
            admission.put("accepted", http.accepted());
            admission.put("errors", http.errors());
            admission.put("activeInFlight", http.activeInFlight());
            admission.put("ready", http.ready());
            ArrayNode podRows = root.putArray("pods");
            pods.forEach(pod -> {
                ObjectNode row = podRows.addObject();
                row.put("pod", pod.pod());
                row.put("limit", pod.limit());
                row.put("samples", pod.samples());
                row.put("p95HandlerMillis", pod.p95HandlerMillis());
                row.put("activeHandlers", pod.activeHandlers());
                row.put("retainedRecords", pod.retainedRecords());
                row.put("peakActive", pod.peakActive());
                row.put("completed", pod.completed());
                row.put("backlogPresent", pod.backlogPresent());
                row.put("reason", pod.reason());
                row.put("windowEpochMillis", pod.windowEpochMillis());
            });
            return root;
        }
    }

    private void runDemo() {
        try {
            status(State.BUILDING, "Stopping leftovers and building the demo image");
            command(composeCommand("down", "--volumes", "--remove-orphans"),
                    environment(request), ignored -> { });
            command(composeCommand("--profile", "tools", "build"),
                    environment(request), this::recordProgress);
            ensureRunning();

            status(State.STARTING, "Starting Kafka and HTTP admission");
            command(composeCommand("up", "-d", "--wait", "kafka", "http-api"),
                    environment(request), this::recordProgress);
            ensureRunning();

            if (request.initialKafkaRecords() > 0) {
                status(State.SEEDING, "Seeding " + request.initialKafkaRecords()
                        + " direct-Kafka backlog records");
                command(producerCommand(
                                runId + "-direct",
                                "--load-count",
                                Integer.toString(request.initialKafkaRecords()),
                                "--transport", "direct-kafka"),
                        environment(request), line -> producerProgress(line, false));
                ensureRunning();
            }

            status(State.SCALING, "Starting " + request.workerPods()
                    + " main-worker pods");
            command(composeCommand(
                            "up", "-d", "--wait",
                            "--scale", "main-worker=" + request.workerPods(),
                            "main-worker"),
                    environment(request), this::recordProgress);
            ensureRunning();

            if (request.httpRequestsPerSecond() > 0) {
                status(State.RUNNING, "Sending constant HTTP load at "
                        + request.httpRequestsPerSecond() + " requests/sec");
                command(producerCommand(
                                runId + "-http",
                                "--load-count",
                                Long.toString(request.httpRequestCount()),
                                "--transport", "http",
                                "--http-tps",
                                Integer.toString(request.httpRequestsPerSecond())),
                        environment(request), line -> producerProgress(line, true));
                ensureRunning();
            }

            status(State.DRAINING, "Waiting for all 12 partitions to reach zero lag");
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(
                    request.durationSeconds() + 600L);
            while (System.nanoTime() < deadline) {
                ensureRunning();
                refreshObservations();
                synchronized (lock) {
                    if (kafkaLag.observed()
                            && kafkaLag.partitions().size()
                            == InteractiveDemoRequest.PARTITIONS
                            && kafkaLag.totalLag() == 0
                            && activeWorkerContainers == request.workerPods()) {
                        status = stopping ? State.STOPPING : State.COMPLETED;
                        lastProducerMessage = "Run completed; compose remains available for review";
                        return;
                    }
                }
                Thread.sleep(1_000);
            }
            throw new IOException("Timed out waiting for the consumer group to drain");
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            finishStoppedOrFailed("Demo run was interrupted");
        } catch (IOException | RuntimeException failure) {
            finishStoppedOrFailed(failure.getMessage() == null
                    ? failure.getClass().getSimpleName() : failure.getMessage());
        }
    }

    private void finishStoppedOrFailed(String message) {
        synchronized (lock) {
            if (stopping) {
                status = State.STOPPING;
                lastProducerMessage = "Stopping the isolated Compose project";
            } else {
                status = State.FAILED;
                error = message;
                lastProducerMessage = "Demo failed";
            }
        }
        try {
            command(composeCommand("down", "--remove-orphans"),
                    Map.of(), ignored -> { }, true, false);
        } catch (IOException failure) {
            synchronized (lock) {
                if (error.isBlank()) {
                    error = "Compose cleanup failed: " + failure.getMessage();
                }
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
        synchronized (lock) {
            if (stopping) {
                status = State.STOPPED;
                lastProducerMessage = "Demo stopped; Kafka data remains for the next run";
            }
        }
    }

    private void refreshObservationsSafely() {
        if (closed.get() || stateActive(status) == false) {
            return;
        }
        try {
            refreshObservations();
        } catch (IOException | InterruptedException | RuntimeException ignored) {
            // Startup races are represented as unobserved values until the next poll.
        }
    }

    private void refreshObservations() throws IOException, InterruptedException {
        CommandResult running = command(composeCommand("ps", "-q", "main-worker"),
                Map.of(), ignored -> { }, false);
        int runningWorkers = (int) running.output().lines().filter(line -> line.isBlank() == false).count();

        CommandResult workerLogs = command(composeCommand(
                        "logs", "--no-color", "--tail=1000", "main-worker"),
                Map.of(), ignored -> { }, false);
        List<InteractiveDemoObservationParser.PodObservation> parsedPods =
                InteractiveDemoObservationParser.pods(workerLogs.output());

        CommandResult group = command(composeCommand(
                        "exec", "-T", "kafka",
                        "/opt/kafka/bin/kafka-consumer-groups.sh",
                        "--bootstrap-server", "localhost:9092",
                        "--describe", "--group", "job-main-v1"),
                Map.of(), ignored -> { }, false);
        InteractiveDemoObservationParser.KafkaLag lag =
                InteractiveDemoObservationParser.kafkaLag(group.output());

        String metrics = "";
        try {
            HttpResponse<String> response = httpClient.send(
                    HttpRequest.newBuilder()
                            .uri(URI.create("http://127.0.0.1:" + HTTP_HOST_PORT + "/metrics"))
                            .timeout(Duration.ofSeconds(3))
                            .GET()
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() == 200) {
                metrics = response.body();
            }
        } catch (IOException ignored) {
            // The admission service may still be starting.
        } catch (InterruptedException interrupted) {
            throw interrupted;
        }
        InteractiveDemoObservationParser.HttpObservation admission =
                InteractiveDemoObservationParser.httpMetrics(metrics);
        synchronized (lock) {
            activeWorkerContainers = runningWorkers;
            pods = parsedPods;
            kafkaLag = lag;
            http = admission;
        }
    }

    private CommandResult command(List<String> command, Map<String, String> environment,
                                  Consumer<String> output) throws IOException, InterruptedException {
        return command(command, environment, output, true, true);
    }

    private CommandResult command(List<String> command, Map<String, String> environment,
                                  Consumer<String> output, boolean failOnNonZero)
            throws IOException, InterruptedException {
        return command(command, environment, output, failOnNonZero, true);
    }

    private CommandResult command(List<String> command, Map<String, String> environment,
                                  Consumer<String> output, boolean failOnNonZero,
                                  boolean cancellable)
            throws IOException, InterruptedException {
        if (cancellable) {
            ensureRunning();
        }
        ProcessBuilder builder = new ProcessBuilder(command);
        builder.directory(projectRoot.toFile());
        builder.environment().putAll(environment);
        builder.redirectErrorStream(true);
        Process process = builder.start();
        activeProcesses.add(process);
        Deque<String> lines = new ArrayDeque<>(MAX_RECENT_OUTPUT_LINES);
        StringBuilder captured = new StringBuilder();
        try (BufferedReader reader = new BufferedReader(
                new InputStreamReader(process.getInputStream()))) {
            String line;
            while ((line = reader.readLine()) != null) {
                captured.append(line).append('\n');
                lines.addLast(line);
                if (lines.size() > MAX_RECENT_OUTPUT_LINES) {
                    lines.removeFirst();
                }
                output.accept(line);
            }
        }
        int exitCode = process.waitFor();
        activeProcesses.remove(process);
        CommandResult result = new CommandResult(exitCode, captured.toString());
        if (failOnNonZero && exitCode != 0) {
            throw new IOException("Command failed (exit " + exitCode + "): "
                    + String.join(" | ", lines));
        }
        return result;
    }

    private void producerProgress(String line, boolean httpProducer) {
        Matcher matcher = ACCEPTED_PROGRESS.matcher(line);
        if (matcher.find()) {
            long accepted = Long.parseLong(matcher.group(1));
            synchronized (lock) {
                if (httpProducer) {
                    httpAccepted = accepted;
                } else {
                    directAccepted = accepted;
                }
                lastProducerMessage = line;
            }
        }
        if (line.contains("Load complete accepted=")
                || line.contains("HTTP load complete")) {
            synchronized (lock) {
                lastProducerMessage = line;
            }
        }
    }

    private void recordProgress(String line) {
        synchronized (lock) {
            if (recentOutput.size() == MAX_RECENT_OUTPUT_LINES) {
                recentOutput.removeFirst();
            }
            recentOutput.addLast(line);
        }
    }

    private void status(State state, String message) {
        synchronized (lock) {
            status = state;
            lastProducerMessage = message;
        }
    }

    private void ensureRunning() throws IOException {
        if (stopping || closed.get()) {
            throw new IOException("Demo run cancelled");
        }
    }

    private Map<String, String> environment(InteractiveDemoRequest selected) {
        Map<String, String> values = new LinkedHashMap<>();
        values.put("KAFKA_TOPIC_PARTITIONS", "12");
        values.put("KAFKA_HOST_PORT", Integer.toString(KAFKA_HOST_PORT));
        values.put("HTTP_HOST_PORT", Integer.toString(HTTP_HOST_PORT));
        values.put("MAIN_WORKER_CONCURRENCY", "16");
        values.put("WORKER_MAX_RETAINED_RECORDS", "250");
        values.put("WORKER_ADAPTIVE_SLOW_LATENCY_ENABLED", "true");
        values.put("WORKER_ADAPTIVE_EXTERNAL_PRESSURE_ENABLED", "true");
        values.put("DEMO_HANDLER_DELAY_MILLIS",
                Integer.toString(selected.handlerDelayMillis()));
        values.put("DEMO_RANDOM_SEED", "1202");
        values.put("DEMO_RUN_ID", runId);
        return values;
    }

    private List<String> composeCommand(String... arguments) {
        List<String> command = new ArrayList<>();
        command.add("docker");
        command.add("compose");
        command.add("--project-name");
        command.add(PROJECT_NAME);
        command.addAll(List.of(arguments));
        return command;
    }

    private List<String> producerCommand(String producerRunId, String... arguments) {
        List<String> command = new ArrayList<>(composeCommand(
                "--profile", "tools", "run", "--rm",
                "-e", "DEMO_RUN_ID=" + producerRunId,
                "sample-producer"));
        command.addAll(List.of(arguments));
        return command;
    }

    private static boolean stateActive(State state) {
        return switch (state) {
            case STARTING, BUILDING, SEEDING, SCALING, RUNNING, DRAINING, STOPPING -> true;
            default -> false;
        };
    }

    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            stop();
            monitorExecutor.shutdownNow();
            controlExecutor.shutdownNow();
        }
    }

    private record CommandResult(int exitCode, String output) { }

    private enum State {
        IDLE,
        STARTING,
        BUILDING,
        SEEDING,
        SCALING,
        RUNNING,
        DRAINING,
        COMPLETED,
        STOPPING,
        STOPPED,
        FAILED
    }
}
