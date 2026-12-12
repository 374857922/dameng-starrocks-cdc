package com.dm8.cdc.platform.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.regex.Pattern;

/** Read-only, bounded views of one Flink execution. Raw REST payloads stay on the server. */
final class FlinkJobDiagnostics {
    private static final Pattern ID = Pattern.compile("[0-9a-f]{32}");
    private static final int MAX_VERTICES = 16;
    private static final String METRICS = "numRecordsInPerSecond,numRecordsOutPerSecond,"
            + "backPressuredTimeMsPerSecond,idleTimeMsPerSecond,busyTimeMsPerSecond";
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final HttpClient HTTP = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(2))
            .followRedirects(HttpClient.Redirect.NEVER)
            .build();

    record Vertex(
            String name,
            int parallelism,
            Double inPerSecond,
            Double outPerSecond,
            Double maxBackpressuredMs,
            Double maxIdleMs,
            Double maxBusyMs) {}

    record Checkpoint(
            long id,
            String status,
            Long triggeredAt,
            Long durationMs,
            Integer acknowledged,
            Integer total,
            String failureReason) {}

    record View(
            boolean operatorsAvailable,
            boolean checkpointsAvailable,
            boolean operatorsTruncated,
            List<Vertex> operators,
            List<Checkpoint> checkpoints) {
        static View unavailable() {
            return new View(false, false, false, List.of(), List.of());
        }
    }

    static View read(URI endpoint, String jobId) throws InterruptedException {
        if (endpoint == null || jobId == null || !ID.matcher(jobId).matches()) return View.unavailable();
        String job = "/jobs/" + jobId;
        var checkpointRequest = get(endpoint, job + "/checkpoints");
        var vertices = await(get(endpoint, job), JSON.missingNode()).path("vertices");
        var reads = new ArrayList<CompletableFuture<Vertex>>();
        for (JsonNode vertex : vertices) {
            if (reads.size() >= MAX_VERTICES) break;
            String id = vertex.path("id").asText();
            if (!ID.matcher(id).matches()) continue;
            reads.add(get(endpoint, job + "/vertices/" + id + "/subtasks/metrics?get=" + METRICS + "&agg=sum,max")
                    .thenApply(metrics -> vertex(vertex, metrics)));
        }

        await(CompletableFuture.allOf(reads.toArray(CompletableFuture[]::new)), null);
        var operators = new ArrayList<Vertex>();
        for (var request : reads) operators.add(request.join());
        var history = await(checkpointRequest, JSON.missingNode()).path("history");
        return new View(
                vertices.isArray(),
                history.isArray(),
                vertices.size() > MAX_VERTICES,
                List.copyOf(operators),
                checkpoints(history));
    }

    static Vertex vertex(JsonNode vertex, JsonNode metrics) {
        String name = vertex.path("name").asText("");
        return new Vertex(
                name.substring(0, Math.min(500, name.length())),
                vertex.path("parallelism").asInt(),
                metric(metrics, "numRecordsInPerSecond", "sum"),
                metric(metrics, "numRecordsOutPerSecond", "sum"),
                metric(metrics, "backPressuredTimeMsPerSecond", "max"),
                metric(metrics, "idleTimeMsPerSecond", "max"),
                metric(metrics, "busyTimeMsPerSecond", "max"));
    }

    static List<Checkpoint> checkpoints(JsonNode history) {
        var result = new ArrayList<Checkpoint>();
        for (var row : history) {
            if (result.size() == 20) break;
            var id = row.path("id");
            String status = row.path("status").asText();
            if (!id.isIntegralNumber()
                    || !List.of("COMPLETED", "FAILED", "IN_PROGRESS").contains(status)) continue;
            result.add(new Checkpoint(
                    id.asLong(),
                    status,
                    nonnegative(row.path("trigger_timestamp")),
                    nonnegative(row.path("end_to_end_duration")),
                    count(row.path("num_acknowledged_subtasks")),
                    count(row.path("num_subtasks")),
                    failureReason(row)));
        }
        return List.copyOf(result);
    }

    private static String failureReason(JsonNode row) {
        if (!"FAILED".equals(row.path("status").asText())) return null;
        String message = row.path("failure_message").asText("");
        if (message.isBlank()) return null;
        for (var reason : org.apache.flink.runtime.checkpoint.CheckpointFailureReason.values()) {
            if (message.startsWith(reason.message())) return reason.name();
        }
        return "OTHER";
    }

    private static Long nonnegative(JsonNode value) {
        return value.isIntegralNumber() && value.canConvertToLong() && value.asLong() >= 0 ? value.asLong() : null;
    }

    private static Integer count(JsonNode value) {
        return value.isIntegralNumber() && value.canConvertToInt() && value.asInt() >= 0 ? value.asInt() : null;
    }

    private static Double metric(JsonNode metrics, String id, String aggregation) {
        for (var metric : metrics) {
            if (!id.equals(metric.path("id").asText())) continue;
            double value = metric.path(aggregation).asDouble(Double.NaN);
            if (Double.isFinite(value) && value >= 0) return value;
        }
        return null;
    }

    private static <T> T await(CompletableFuture<T> request, T fallback) throws InterruptedException {
        try {
            return request.get();
        } catch (java.util.concurrent.ExecutionException ignored) {
            return fallback;
        }
    }

    private static CompletableFuture<JsonNode> get(URI endpoint, String path) {
        var request = HttpRequest.newBuilder(endpoint.resolve(path))
                .timeout(Duration.ofSeconds(2))
                .GET()
                .build();
        var pending = HTTP.sendAsync(request, response -> new WorkerDispatch.BoundedBody());
        return pending.thenApply(response -> {
                    if (response.statusCode() != 200 || response.body().length == 0) return JSON.missingNode();
                    try {
                        return JSON.readTree(response.body());
                    } catch (java.io.IOException ignored) {
                        return JSON.missingNode();
                    }
                })
                .orTimeout(3, java.util.concurrent.TimeUnit.SECONDS)
                .handle((value, error) -> {
                    if (!pending.isDone()) pending.cancel(true);
                    return error == null && value != null ? value : JSON.missingNode();
                });
    }
}
