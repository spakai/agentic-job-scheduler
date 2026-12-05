package com.example.agenticjobscheduler.runtime;

import io.vertx.core.Vertx;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.Logger;

public final class WorkerMain {
    private static final Logger LOG = Logger.getLogger(WorkerMain.class.getName());

    private WorkerMain() { }

    public static void main(String[] args) throws Exception {
        WorkerConfig config = WorkerConfig.fromEnvironment(System.getenv());
        TopicProvisioner.ensureTopics(config.bootstrapServers(), config.topicPartitions());
        Vertx vertx = Vertx.vertx();
        WorkerRuntime worker;
        try {
            worker = WorkerRuntime.deploy(vertx, config, new DemoJobHandler())
                    .toCompletionStage().toCompletableFuture().get(30, TimeUnit.SECONDS);
        } catch (Exception failure) {
            try {
                vertx.close().toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS);
            } catch (Exception closeFailure) {
                failure.addSuppressed(closeFailure);
            }
            throw failure;
        }
        CountDownLatch stopped = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                worker.close().toCompletionStage().toCompletableFuture()
                        .get(35, TimeUnit.SECONDS);
            } catch (Exception failure) {
                LOG.log(Level.SEVERE, "Worker did not close cleanly", failure);
            } finally {
                vertx.close().toCompletionStage().toCompletableFuture()
                        .orTimeout(10, TimeUnit.SECONDS).exceptionally(failure -> {
                            LOG.log(Level.SEVERE, "Vert.x did not close cleanly", failure);
                            return null;
                        }).join();
                stopped.countDown();
            }
        }, "worker-shutdown"));
        LOG.info(() -> "Started " + config.role() + " worker, group="
                + config.role().groupId() + ", concurrency=" + config.concurrency()
                + " pod=" + System.getenv().getOrDefault("HOSTNAME", "unknown"));
        stopped.await();
    }
}
