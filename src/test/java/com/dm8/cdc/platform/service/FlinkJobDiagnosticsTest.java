package com.dm8.cdc.platform.service;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.concurrent.TimeUnit;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;
import org.junit.jupiter.api.Test;

class FlinkJobDiagnosticsTest {
    @Test
    void readsLiveOperatorMetricsAndCompletedCheckpointsFromEmbeddedFlink() throws Exception {
        var config = FlinkRecovery.jobConfiguration();
        config.set(RestOptions.ADDRESS, "127.0.0.1");
        config.set(RestOptions.BIND_ADDRESS, "127.0.0.1");
        var env = StreamExecutionEnvironment.createLocalEnvironment(1, config);
        env.enableCheckpointing(500);
        env.fromSequence(1, Long.MAX_VALUE)
                .map(value -> {
                    Thread.sleep(10);
                    return value;
                })
                .sinkTo(new DiscardingSink<>());
        var run = new TaskRunnerService.RunningTask("test");
        var client = TaskRunnerService.submitObservedLocal(env, "Diagnostics test", run);
        try {
            assertNotNull(run.diagnosticsEndpoint);
            var endpoint = run.diagnosticsEndpoint.get(2, TimeUnit.SECONDS);
            assertEquals("127.0.0.1", endpoint.getHost());
            long deadline = System.nanoTime() + Duration.ofSeconds(18).toNanos();
            FlinkJobDiagnostics.View result;
            do {
                result = FlinkJobDiagnostics.read(endpoint, client.getJobID().toHexString());
                if (result.operators().stream().anyMatch(row -> row.maxBusyMs() != null)
                        && result.checkpoints().stream().anyMatch(row -> "COMPLETED".equals(row.status()))) break;
                Thread.sleep(200);
            } while (System.nanoTime() < deadline);
            assertTrue(result.operatorsAvailable(), result.toString());
            assertTrue(
                    result.operators().stream()
                            .anyMatch(row -> row.outPerSecond() != null || row.inPerSecond() != null),
                    result.toString());
            assertTrue(result.operators().stream().anyMatch(row -> row.maxBusyMs() != null), result.toString());
            assertTrue(result.checkpointsAvailable(), result.toString());
            assertTrue(
                    result.checkpoints().stream().anyMatch(row -> "COMPLETED".equals(row.status())), result.toString());
        } finally {
            client.cancel().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void distinguishesMissingMetricsFromMeasuredZero() throws Exception {
        var json = new com.fasterxml.jackson.databind.ObjectMapper();
        var vertex = FlinkJobDiagnostics.vertex(
                json.readTree("{\"name\":\"Sink\",\"parallelism\":1}"),
                json.readTree("[{\"id\":\"numRecordsInPerSecond\",\"sum\":0},"
                        + "{\"id\":\"busyTimeMsPerSecond\",\"max\":\"NaN\"}]"));
        assertEquals(0.0, vertex.inPerSecond());
        assertNull(vertex.outPerSecond());
        assertNull(vertex.maxBusyMs());
    }
}
