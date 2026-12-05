package com.example.agenticjobscheduler.demo;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

class InteractiveDemoRequestTest {
    @Test
    void acceptsFixedTwelvePartitionRun() throws Exception {
        InteractiveDemoRequest request = InteractiveDemoRequest.decode("""
                {
                  "initialKafkaRecords": 1200,
                  "httpRequestsPerSecond": 50,
                  "durationSeconds": 60,
                  "workerPods": 4,
                  "handlerDelayMillis": 1300,
                  "partitions": 12
                }
                """.getBytes(StandardCharsets.UTF_8));

        assertEquals(12, InteractiveDemoRequest.PARTITIONS);
        assertEquals(3_000, request.httpRequestCount());
    }

    @Test
    void rejectsUnsupportedOrAmbiguousDemoShape() {
        assertInvalid("""
                {"initialKafkaRecords":1200,"httpRequestsPerSecond":0,
                 "durationSeconds":60,"workerPods":3,"handlerDelayMillis":100}
                """);
        assertInvalid("""
                {"initialKafkaRecords":1200,"httpRequestsPerSecond":0,
                 "durationSeconds":60,"workerPods":4,"handlerDelayMillis":100,
                 "partitions":6}
                """);
        assertInvalid("""
                {"initialKafkaRecords":0,"httpRequestsPerSecond":0,
                 "durationSeconds":60,"workerPods":4,"handlerDelayMillis":100}
                """);
        assertInvalid("""
                {"initialKafkaRecords":1,"httpRequestsPerSecond":1000,
                 "durationSeconds":600,"workerPods":4,"handlerDelayMillis":100}
                """);
        assertInvalid("""
                {"initialKafkaRecords":1,"httpRequestsPerSecond":1,
                 "durationSeconds":10,"workerPods":4,"handlerDelayMillis":100,
                 "command":"rm"}
                """);
    }

    private static void assertInvalid(String body) {
        IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
                () -> InteractiveDemoRequest.decode(
                        body.getBytes(StandardCharsets.UTF_8)));
        assertTrue(failure.getMessage().isBlank() == false);
    }
}
