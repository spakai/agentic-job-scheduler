package com.example.agenticjobscheduler.demo;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.util.HashSet;
import java.util.Set;

public record InteractiveDemoRequest(
        int initialKafkaRecords,
        int httpRequestsPerSecond,
        int durationSeconds,
        int workerPods,
        int handlerDelayMillis) {
    public static final int PARTITIONS = 12;
    public static final int MAX_INITIAL_RECORDS = 20_000;
    public static final int MAX_HTTP_REQUESTS = 20_000;
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Set<String> FIELDS = Set.of(
            "initialKafkaRecords",
            "httpRequestsPerSecond",
            "durationSeconds",
            "workerPods",
            "handlerDelayMillis",
            "partitions");

    public InteractiveDemoRequest {
        requireRange(initialKafkaRecords, 0, MAX_INITIAL_RECORDS, "initialKafkaRecords");
        requireRange(httpRequestsPerSecond, 0, 1_000, "httpRequestsPerSecond");
        requireRange(durationSeconds, 5, 600, "durationSeconds");
        if (Set.of(2, 4, 8, 12).contains(workerPods) == false) {
            throw new IllegalArgumentException("workerPods must be one of 2, 4, 8, 12");
        }
        requireRange(handlerDelayMillis, 0, 5_000, "handlerDelayMillis");
        if (initialKafkaRecords == 0 && httpRequestsPerSecond == 0) {
            throw new IllegalArgumentException(
                    "At least initialKafkaRecords or httpRequestsPerSecond must be positive");
        }
        long httpRequests = (long) httpRequestsPerSecond * durationSeconds;
        if (httpRequests > MAX_HTTP_REQUESTS) {
            throw new IllegalArgumentException(
                    "httpRequestsPerSecond times durationSeconds must not exceed "
                            + MAX_HTTP_REQUESTS);
        }
    }

    public static InteractiveDemoRequest decode(byte[] body) throws IOException {
        JsonNode root = JSON.readTree(body);
        if (root == null || root.isObject() == false) {
            throw new IllegalArgumentException("Request body must be a JSON object");
        }
        Set<String> unknown = new HashSet<>();
        root.fieldNames().forEachRemaining(name -> {
            if (FIELDS.contains(name) == false) {
                unknown.add(name);
            }
        });
        if (unknown.isEmpty() == false) {
            throw new IllegalArgumentException("Unknown field: " + unknown.iterator().next());
        }
        if (root.has("partitions") && integer(root, "partitions") != PARTITIONS) {
            throw new IllegalArgumentException("partitions is fixed at 12");
        }
        return new InteractiveDemoRequest(
                integer(root, "initialKafkaRecords"),
                integer(root, "httpRequestsPerSecond"),
                integer(root, "durationSeconds"),
                integer(root, "workerPods"),
                integer(root, "handlerDelayMillis"));
    }

    public long httpRequestCount() {
        return (long) httpRequestsPerSecond * durationSeconds;
    }

    private static int integer(JsonNode root, String field) {
        JsonNode value = root.get(field);
        if (value == null || value.isIntegralNumber() == false || value.canConvertToInt() == false) {
            throw new IllegalArgumentException(field + " must be an integer");
        }
        return value.intValue();
    }

    private static void requireRange(int value, int minimum, int maximum, String field) {
        if (value < minimum || value > maximum) {
            throw new IllegalArgumentException(
                    field + " must be between " + minimum + " and " + maximum);
        }
    }
}
