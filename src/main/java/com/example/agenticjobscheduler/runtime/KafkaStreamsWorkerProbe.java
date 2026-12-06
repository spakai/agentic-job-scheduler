package com.example.agenticjobscheduler.runtime;

import com.example.agenticjobscheduler.execution.JobExecution;
import com.example.agenticjobscheduler.execution.JobHandler;
import com.example.agenticjobscheduler.messaging.EnvelopeValidator;
import com.example.agenticjobscheduler.messaging.JobEnvelope;
import com.example.agenticjobscheduler.messaging.RetryEnvelope;
import com.example.agenticjobscheduler.messaging.SourceRecord;
import io.vertx.core.Future;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Comparator;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;

/**
 * Feasibility-only Kafka Streams worker path. It is not wired into WorkerRuntime.
 * Strategies expose the two central execution boundaries without claiming
 * retry/DLQ or crash-safe asynchronous completion parity.
 */
public final class KafkaStreamsWorkerProbe implements AutoCloseable {
    public enum Strategy { SYNCHRONOUS, ASYNC_UNSAFE }

    private final String applicationId;
    private final KafkaStreams streams;
    private final Path stateDirectory;

    private KafkaStreamsWorkerProbe(
            String applicationId, KafkaStreams streams, Path stateDirectory) {
        this.applicationId = applicationId;
        this.streams = streams;
        this.stateDirectory = stateDirectory;
    }

    public static KafkaStreamsWorkerProbe start(
            WorkerConfig config, JobHandler handler, Strategy strategy, String applicationId) {
        Objects.requireNonNull(config, "config");
        Objects.requireNonNull(handler, "handler");
        Objects.requireNonNull(strategy, "strategy");
        if (applicationId == null || applicationId.isBlank()) {
            throw new IllegalArgumentException("applicationId must be nonblank");
        }
        Path stateDirectory;
        try {
            stateDirectory = Files.createTempDirectory("ks01-streams-");
        } catch (IOException failure) {
            throw new IllegalStateException("Could not create Streams state directory", failure);
        }
        KafkaStreams streams = new KafkaStreams(
                topology(config.role(), handler, strategy), properties(config, applicationId, stateDirectory));
        try {
            streams.start();
            if (!waitForRunning(streams, Duration.ofSeconds(30))) {
                throw new IllegalStateException("Kafka Streams probe did not reach RUNNING");
            }
            return new KafkaStreamsWorkerProbe(applicationId, streams, stateDirectory);
        } catch (RuntimeException failure) {
            streams.close(Duration.ofSeconds(10));
            deleteStateDirectory(stateDirectory);
            throw failure;
        }
    }

    public String applicationId() {
        return applicationId;
    }

    public boolean isRunning() {
        return streams.state() == KafkaStreams.State.RUNNING;
    }

    @Override
    public void close() {
        streams.close(Duration.ofSeconds(10));
        deleteStateDirectory(stateDirectory);
    }

    private static Topology topology(
            WorkerRole role, JobHandler handler, Strategy strategy) {
        StreamsBuilder builder = new StreamsBuilder();
        builder.stream(role.topic(), Consumed.with(Serdes.ByteArray(), Serdes.ByteArray()))
                .process(() -> new JobProcessor(role, handler, strategy),
                        Named.as("ks01-handler-probe"));
        return builder.build();
    }

    private static Properties properties(
            WorkerConfig config, String applicationId, Path stateDirectory) {
        Properties properties = new Properties();
        properties.put(StreamsConfig.APPLICATION_ID_CONFIG, applicationId);
        properties.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers());
        properties.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG,
                Serdes.ByteArray().getClass().getName());
        properties.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG,
                Serdes.ByteArray().getClass().getName());
        properties.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 1);
        properties.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 25);
        properties.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG,
                StreamsConfig.AT_LEAST_ONCE);
        properties.put(StreamsConfig.STATE_DIR_CONFIG, stateDirectory.toString());
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        return properties;
    }

    private static boolean waitForRunning(KafkaStreams streams, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (streams.state() == KafkaStreams.State.RUNNING) {
                return true;
            }
            if (streams.state() == KafkaStreams.State.ERROR
                    || streams.state() == KafkaStreams.State.NOT_RUNNING) {
                return false;
            }
            try {
                Thread.sleep(25);
            } catch (InterruptedException failure) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while starting Streams probe", failure);
            }
        }
        return false;
    }

    private static void deleteStateDirectory(Path stateDirectory) {
        try (var paths = Files.walk(stateDirectory)) {
            paths.sorted(Comparator.reverseOrder()).forEach(path -> {
                try {
                    Files.deleteIfExists(path);
                } catch (IOException failure) {
                    throw new IllegalStateException("Could not delete Streams state directory", failure);
                }
            });
        } catch (IOException failure) {
            throw new IllegalStateException("Could not clean Streams state directory", failure);
        }
    }

    private static final class JobProcessor
            implements Processor<byte[], byte[], Void, Void> {
        private final WorkerRole role;
        private final JobHandler handler;
        private final Strategy strategy;
        private final EnvelopeValidator validator = new EnvelopeValidator(Set.of("demo.echo"));
        private ProcessorContext<Void, Void> context;

        private JobProcessor(WorkerRole role, JobHandler handler, Strategy strategy) {
            this.role = role;
            this.handler = handler;
            this.strategy = strategy;
        }

        @Override
        public void init(ProcessorContext<Void, Void> context) {
            this.context = context;
        }

        @Override
        public void process(Record<byte[], byte[]> record) {
            var metadata = context.recordMetadata()
                    .orElseThrow(() -> new IllegalStateException("Kafka metadata is unavailable"));
            SourceRecord source = new SourceRecord(
                    metadata.topic(), metadata.partition(), metadata.offset());
            JobEnvelope job;
            int attempt;
            if (role == WorkerRole.MAIN) {
                job = validator.validateMain(record.key(), record.value());
                attempt = 1;
            } else {
                RetryEnvelope retry = validator.validateRetry(record.key(), record.value());
                job = retry.job();
                attempt = retry.attempt();
            }
            Future<Void> outcome = handler.execute(
                    new JobExecution(source, job, attempt));
            if (outcome == null) {
                throw new IllegalStateException("Handler returned null");
            }
            if (strategy == Strategy.SYNCHRONOUS) {
                await(outcome);
            }
        }

        private static void await(Future<Void> outcome) {
            try {
                CompletableFuture<?> completion =
                        outcome.toCompletionStage().toCompletableFuture();
                completion.get(30, TimeUnit.SECONDS);
            } catch (InterruptedException failure) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while waiting for handler", failure);
            } catch (Exception failure) {
                throw new CompletionException("Handler did not complete successfully", failure);
            }
        }
    }
}
