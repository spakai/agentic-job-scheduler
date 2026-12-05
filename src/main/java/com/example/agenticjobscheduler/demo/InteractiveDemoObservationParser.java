package com.example.agenticjobscheduler.demo;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public final class InteractiveDemoObservationParser {
    private static final Pattern FIELD = Pattern.compile(
            "([A-Za-z][A-Za-z0-9]*)=([^\\s]+)");

    private InteractiveDemoObservationParser() { }

    public static List<PodObservation> pods(String logs) {
        Map<String, PodObservationBuilder> pods = new LinkedHashMap<>();
        for (String line : logs.lines().toList()) {
            if (line.contains("Started MAIN worker") == false
                    && line.contains("Adaptive limiter window role=main") == false
                    && line.contains("Pod load progress") == false) {
                continue;
            }
            Map<String, String> fields = fields(line);
            String pod = fields.get("pod");
            if (pod == null || pod.isBlank()) {
                continue;
            }
            PodObservationBuilder builder = pods.computeIfAbsent(
                    pod, ignored -> new PodObservationBuilder(pod));
            String concurrency = fields.get("concurrency");
            if (concurrency != null) {
                builder.limit = integer(concurrency, 0);
            }
            if (line.contains("Adaptive limiter window role=main")) {
                builder.limit = integer(fields.get("limitAfter"), builder.limit);
                builder.samples = integer(fields.get("completedAttempts"), builder.samples);
                builder.p95HandlerMillis = integer(
                        fields.get("p95HandlerMillis"), builder.p95HandlerMillis);
                builder.activeHandlers = integer(
                        fields.get("activeHandlers"), builder.activeHandlers);
                builder.retainedRecords = integer(
                        fields.get("retainedRecords"), builder.retainedRecords);
                builder.backlogPresent = Boolean.parseBoolean(fields.getOrDefault(
                        "backlogPresent", Boolean.toString(builder.backlogPresent)));
                builder.reason = fields.getOrDefault("reason", "");
                builder.windowEpochMillis = longValue(
                        fields.get("windowEpochMillis"), builder.windowEpochMillis);
            }
            if (line.contains("Pod load progress")) {
                builder.completed = integer(fields.get("loadCompleted"), builder.completed);
                builder.peakActive = integer(fields.get("peakActive"), builder.peakActive);
            }
        }
        List<PodObservation> result = new ArrayList<>();
        pods.values().forEach(builder -> result.add(builder.build()));
        return List.copyOf(result);
    }

    public static KafkaLag kafkaLag(String consumerGroups) {
        long total = 0;
        int withLag = 0;
        List<PartitionLag> partitions = new ArrayList<>();
        for (String line : consumerGroups.lines().toList()) {
            String[] columns = line.trim().split("\\s+");
            if (columns.length < 6 || "GROUP".equals(columns[0])
                    || "job-main-v1".equals(columns[0]) == false
                    || "jobs.main.v1".equals(columns[1]) == false) {
                continue;
            }
            try {
                int partition = Integer.parseInt(columns[2]);
                long lag = Math.max(0, Long.parseLong(columns[5]));
                total += lag;
                if (lag > 0) {
                    withLag++;
                }
                partitions.add(new PartitionLag(
                        partition,
                        parseLong(columns[3]),
                        parseLong(columns[4]),
                        lag));
            } catch (NumberFormatException ignored) {
                // The Kafka CLI occasionally emits transient status rows; leave them unobserved.
            }
        }
        return new KafkaLag(partitions.size() > 0, total, withLag,
                partitions.stream().sorted((left, right) ->
                        Integer.compare(left.partition(), right.partition())).toList());
    }

    public static HttpObservation httpMetrics(String metrics) {
        long requests = counter(metrics, "all");
        long accepted = counter(metrics, "accepted");
        long invalid = counter(metrics, "invalid");
        long overloaded = counter(metrics, "overloaded");
        long unavailable = counter(metrics, "kafka_unavailable");
        long unexpected = counter(metrics, "unexpected");
        int active = (int) gauge(metrics, "http_admission_active_in_flight");
        boolean ready = gauge(metrics, "http_admission_ready") == 1;
        return new HttpObservation(
                metrics.isBlank() == false, requests, accepted, invalid + overloaded
                + unavailable + unexpected, active, ready);
    }

    private static Map<String, String> fields(String line) {
        Map<String, String> fields = new LinkedHashMap<>();
        Matcher matcher = FIELD.matcher(line);
        while (matcher.find()) {
            fields.put(matcher.group(1), matcher.group(2));
        }
        return fields;
    }

    private static long counter(String metrics, String outcome) {
        Pattern pattern = Pattern.compile("(?m)^http_admission_requests_total\\{outcome=\""
                + Pattern.quote(outcome) + "\"} (\\d+(?:\\.\\d+)?)$");
        Matcher matcher = pattern.matcher(metrics);
        return matcher.find() ? (long) Double.parseDouble(matcher.group(1)) : 0;
    }

    private static long gauge(String metrics, String name) {
        Pattern pattern = Pattern.compile("(?m)^" + Pattern.quote(name)
                + " (\\d+(?:\\.\\d+)?)$");
        Matcher matcher = pattern.matcher(metrics);
        return matcher.find() ? (long) Double.parseDouble(matcher.group(1)) : 0;
    }

    private static int integer(String value, int fallback) {
        if (value == null) {
            return fallback;
        }
        try {
            return Integer.parseInt(value);
        } catch (NumberFormatException ignored) {
            return fallback;
        }
    }

    private static long longValue(String value, long fallback) {
        if (value == null) {
            return fallback;
        }
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException ignored) {
            return fallback;
        }
    }

    private static long parseLong(String value) {
        return Long.parseLong(value);
    }

    private static final class PodObservationBuilder {
        private final String pod;
        private int limit;
        private int samples;
        private int p95HandlerMillis;
        private int activeHandlers;
        private int retainedRecords;
        private int peakActive;
        private int completed;
        private boolean backlogPresent;
        private String reason = "STARTING";
        private long windowEpochMillis;

        private PodObservationBuilder(String pod) {
            this.pod = pod;
        }

        private PodObservation build() {
            return new PodObservation(
                    pod, limit, samples, p95HandlerMillis, activeHandlers,
                    retainedRecords, peakActive, completed, backlogPresent,
                    reason, windowEpochMillis);
        }
    }

    public record PodObservation(
            String pod,
            int limit,
            int samples,
            int p95HandlerMillis,
            int activeHandlers,
            int retainedRecords,
            int peakActive,
            int completed,
            boolean backlogPresent,
            String reason,
            long windowEpochMillis) { }

    public record PartitionLag(
            int partition, long committedOffset, long logEndOffset, long lag) { }

    public record KafkaLag(
            boolean observed, long totalLag, int partitionsWithLag,
            List<PartitionLag> partitions) { }

    public record HttpObservation(
            boolean observed, long requests, long accepted, long errors,
            int activeInFlight, boolean ready) { }
}
