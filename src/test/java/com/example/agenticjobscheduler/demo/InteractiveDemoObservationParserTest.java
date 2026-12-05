package com.example.agenticjobscheduler.demo;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.Test;

class InteractiveDemoObservationParserTest {
    @Test
    void parsesLatestIndependentPodLimiterWindows() {
        String logs = """
                main-worker-1 | Started MAIN worker, group=job-main-v1, concurrency=16 pod=aaaa
                main-worker-1 | Adaptive limiter window role=main windowEpochMillis=100 pod=aaaa activeHandlers=8 retainedRecords=90 completedAttempts=30 p95HandlerMillis=500 backlogPresent=true reason=INCREASE limitAfter=17
                main-worker-2 | Started MAIN worker, group=job-main-v1, concurrency=16 pod=bbbb
                main-worker-2 | Adaptive limiter window role=main windowEpochMillis=101 pod=bbbb activeHandlers=4 retainedRecords=20 completedAttempts=20 p95HandlerMillis=1400 backlogPresent=true reason=SLOW_LATENCY limitAfter=8
                main-worker-2 | Pod load progress pod=bbbb loadCompleted=300 peakActive=16
                """;

        List<InteractiveDemoObservationParser.PodObservation> pods =
                InteractiveDemoObservationParser.pods(logs);

        assertEquals(2, pods.size());
        assertEquals("aaaa", pods.get(0).pod());
        assertEquals(17, pods.get(0).limit());
        assertEquals(8, pods.get(0).activeHandlers());
        assertEquals("bbbb", pods.get(1).pod());
        assertEquals(8, pods.get(1).limit());
        assertEquals(300, pods.get(1).completed());
        assertEquals(16, pods.get(1).peakActive());
    }

    @Test
    void parsesKafkaLagAndAdmissionMetricsWithoutPayloads() {
        String groups = """
                GROUP         TOPIC         PARTITION CURRENT-OFFSET LOG-END-OFFSET LAG
                job-main-v1   jobs.main.v1  1         10             15             5
                job-main-v1   jobs.main.v1  0         7              7              0
                """;
        InteractiveDemoObservationParser.KafkaLag lag =
                InteractiveDemoObservationParser.kafkaLag(groups);
        assertTrue(lag.observed());
        assertEquals(5, lag.totalLag());
        assertEquals(1, lag.partitionsWithLag());
        assertEquals(List.of(0, 1), lag.partitions().stream()
                .map(InteractiveDemoObservationParser.PartitionLag::partition)
                .toList());

        String metrics = """
                http_admission_requests_total{outcome="all"} 12
                http_admission_requests_total{outcome="accepted"} 10
                http_admission_requests_total{outcome="invalid"} 1
                http_admission_requests_total{outcome="overloaded"} 0
                http_admission_requests_total{outcome="kafka_unavailable"} 1
                http_admission_requests_total{outcome="unexpected"} 0
                http_admission_active_in_flight 4
                http_admission_ready 1
                """;
        InteractiveDemoObservationParser.HttpObservation http =
                InteractiveDemoObservationParser.httpMetrics(metrics);
        assertTrue(http.observed());
        assertTrue(http.ready());
        assertEquals(10, http.accepted());
        assertEquals(2, http.errors());
        assertFalse(InteractiveDemoObservationParser.httpMetrics("")
                .observed());
    }
}
