package com.example.agenticjobscheduler.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.example.agenticjobscheduler.messaging.JobEnvelope;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

@Testcontainers
class KafkaStreamsWorkerProbeIT {
    @Container
    private static final KafkaContainer KAFKA =
            new KafkaContainer(DockerImageName.parse("apache/kafka-native:3.8.0"));

    @Test
    void synchronousProcessingBlocksDifferentJobOnSamePartition() throws Exception {
        String bootstrap = KAFKA.getBootstrapServers();
        TopicProvisioner.ensureTopics(bootstrap, 1);
        Promise<Void> first = Promise.promise();
        CountDownLatch firstStarted = new CountDownLatch(1);
        CountDownLatch secondStarted = new CountDownLatch(1);
        AtomicInteger starts = new AtomicInteger();
        String applicationId = "ks01-sync-" + UUID.randomUUID();
        try (KafkaStreamsWorkerProbe probe = KafkaStreamsWorkerProbe.start(
                new WorkerConfig(bootstrap, WorkerRole.MAIN, 4, 1),
                execution -> {
                    int start = starts.incrementAndGet();
                    if (start == 1) {
                        firstStarted.countDown();
                        return first.future();
                    }
                    secondStarted.countDown();
                    return Future.succeededFuture();
                },
                KafkaStreamsWorkerProbe.Strategy.SYNCHRONOUS,
                applicationId);
             KafkaProducer<byte[], byte[]> producer = producer(bootstrap)) {
            JobEnvelope firstJob = job();
            JobEnvelope secondJob = job();
            producer.send(record(firstJob)).get(10, TimeUnit.SECONDS);
            producer.send(record(secondJob)).get(10, TimeUnit.SECONDS);

            assertTrue(firstStarted.await(30, TimeUnit.SECONDS));
            assertFalse(secondStarted.await(1, TimeUnit.SECONDS),
                    "B04 fails if a different job in the same partition is head-of-line blocked");
            first.tryComplete();
            assertTrue(secondStarted.await(30, TimeUnit.SECONDS));
            assertEquals(2, starts.get());
        }
    }

    @Test
    void asyncReturnLetsStreamsCommitBeforeHandlerCompletion() throws Exception {
        String bootstrap = KAFKA.getBootstrapServers();
        TopicProvisioner.ensureTopics(bootstrap, 1);
        Promise<Void> handlerCompletion = Promise.promise();
        CountDownLatch started = new CountDownLatch(1);
        String applicationId = "ks01-async-" + UUID.randomUUID();
        try (KafkaStreamsWorkerProbe probe = KafkaStreamsWorkerProbe.start(
                new WorkerConfig(bootstrap, WorkerRole.MAIN, 4, 1),
                execution -> {
                    started.countDown();
                    return handlerCompletion.future();
                },
                KafkaStreamsWorkerProbe.Strategy.ASYNC_UNSAFE,
                applicationId);
             KafkaProducer<byte[], byte[]> producer = producer(bootstrap);
             AdminClient admin = AdminClient.create(Map.of("bootstrap.servers", bootstrap))) {
            long offset = producer.send(record(job())).get(10, TimeUnit.SECONDS).offset();
            assertTrue(started.await(30, TimeUnit.SECONDS));
            TopicPartition source = new TopicPartition(TopicProvisioner.MAIN_TOPIC, 0);
            long committed = awaitCommitted(admin, applicationId, source, offset + 1, 30);

            assertFalse(handlerCompletion.future().isComplete(),
                    "the handler remains incomplete for the full probe");
            assertEquals(offset + 1, committed,
                    "unsafe async processing allows Streams to commit before handler settlement");
        } finally {
            handlerCompletion.tryComplete();
        }
    }

    private static JobEnvelope job() {
        return new JobEnvelope(1, UUID.randomUUID(), UUID.randomUUID(), "demo.echo",
                JsonNodeFactory.instance.objectNode().put("message", "streams probe"), 3);
    }

    private static ProducerRecord<byte[], byte[]> record(JobEnvelope job) {
        return new ProducerRecord<>(TopicProvisioner.MAIN_TOPIC, 0,
                JobRecordEncoder.key(job.jobId()), JobRecordEncoder.main(job));
    }

    private static KafkaProducer<byte[], byte[]> producer(String bootstrap) {
        Properties properties = new Properties();
        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        properties.put(ProducerConfig.ACKS_CONFIG, "all");
        properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                ByteArraySerializer.class.getName());
        properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                ByteArraySerializer.class.getName());
        return new KafkaProducer<>(properties);
    }

    private static long awaitCommitted(
            AdminClient admin, String groupId, TopicPartition partition, long expected, long seconds)
            throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
        while (System.nanoTime() < deadline) {
            var offsets = admin.listConsumerGroupOffsets(groupId)
                    .partitionsToOffsetAndMetadata().get(10, TimeUnit.SECONDS);
            var committed = offsets.get(partition);
            if (committed != null && committed.offset() >= expected) {
                return committed.offset();
            }
            Thread.sleep(25);
        }
        return -1;
    }
}
