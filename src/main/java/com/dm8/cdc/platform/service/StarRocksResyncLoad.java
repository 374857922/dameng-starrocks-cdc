package com.dm8.cdc.platform.service;

import com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

final class StarRocksResyncLoad {
    private static final int MAX_RECEIPT_BYTES = 65_536;
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final HttpClient HTTP = HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_1_1)
            .followRedirects(HttpClient.Redirect.NEVER)
            .connectTimeout(Duration.ofSeconds(10))
            .build();
    private final URI endpoint;
    private final String authorization;

    StarRocksResyncLoad(DataSourceConfig config, String table) {
        String[] name = table.split("\\.", -1);
        if (name.length != 2 || !name[0].matches("[A-Za-z0-9_$-]+") || !name[1].matches("[A-Za-z0-9_$-]+"))
            throw new IllegalArgumentException("Stream Load 重同步要求明确的 StarRocks 库名和表名");
        String address =
                config.loadUrl == null || config.loadUrl.isBlank() ? config.host + ":8040" : config.loadUrl.trim();
        DiagnosticService.validateLoadUrl(address);
        var base = URI.create(address.contains("://") ? address : "http://" + address);
        if (base.getHost() == null || base.getPort() < 1 || base.getPort() > 65535)
            throw new IllegalArgumentException("Stream Load 地址或端口无效");
        endpoint = base.resolve("/api/" + name[0] + "/" + name[1] + "/_stream_load");
        authorization = "Basic "
                + Base64.getEncoder()
                        .encodeToString((config.username + ":" + config.password).getBytes(StandardCharsets.UTF_8));
    }

    void write(List<Map<String, Object>> rows) throws LoadFailure {
        String label = "dsp_resync_" + UUID.randomUUID().toString().replace("-", "");
        try {
            byte[] body = JSON.writeValueAsBytes(rows);
            URI target = endpoint;
            for (int attempt = 0; attempt < 2; attempt++) {
                var request = HttpRequest.newBuilder(target)
                        .timeout(Duration.ofSeconds(125))
                        .expectContinue(true)
                        .header("Authorization", authorization)
                        .header("Content-Type", "application/json")
                        .header("format", "json")
                        .header("strip_outer_array", "true")
                        .header("strict_mode", "true")
                        .header("max_filter_ratio", "0")
                        .header("timeout", "120")
                        .header("label", label)
                        .PUT(HttpRequest.BodyPublishers.ofByteArray(body))
                        .build();
                var response = receipt(request);
                int status = response.statusCode();
                if ((status == 307 || status == 308) && attempt == 0) {
                    target = safeRedirect(
                            endpoint, response.headers().firstValue("location").orElse(""));
                    continue;
                }
                if (status < 200 || status >= 300) throw new SQLException("StarRocks Stream Load HTTP 状态 " + status);
                if (!confirmed(JSON.readTree(response.body()), rows.size()))
                    throw new SQLException("StarRocks Stream Load 未确认所有行，保留批次待续跑");
                return;
            }
        } catch (SQLException e) {
            throw new LoadFailure(e.getMessage(), label, e);
        } catch (IOException e) {
            throw new LoadFailure("StarRocks Stream Load 响应未确认", label, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new LoadFailure("StarRocks Stream Load 已中断", label, e);
        }
    }

    static final class LoadFailure extends SQLException {
        private final String label;

        String label() {
            return label;
        }

        LoadFailure(String message, String label, Exception cause) {
            super(message + "。查询导入标签 " + label + " 确认状态后再续跑", cause);
            this.label = label;
        }
    }

    private static HttpResponse<byte[]> receipt(HttpRequest request) throws IOException, InterruptedException {
        var pending = HTTP.sendAsync(request, ignored -> new LimitedReceipt());
        try {
            return pending.get(125, TimeUnit.SECONDS);
        } catch (TimeoutException | InterruptedException e) {
            pending.cancel(true);
            if (e instanceof InterruptedException interrupted) throw interrupted;
            throw new IOException("Stream Load receipt timed out", e);
        } catch (ExecutionException e) {
            throw new IOException("Stream Load receipt failed", e);
        }
    }

    private static final class LimitedReceipt implements HttpResponse.BodySubscriber<byte[]> {
        private final HttpResponse.BodySubscriber<byte[]> body = HttpResponse.BodySubscribers.ofByteArray();
        private Flow.Subscription subscription;
        private long bytes;
        private boolean oversized;

        @Override
        public CompletionStage<byte[]> getBody() {
            return body.getBody();
        }

        @Override
        public void onSubscribe(Flow.Subscription value) {
            subscription = value;
            body.onSubscribe(value);
        }

        @Override
        public void onNext(List<ByteBuffer> buffers) {
            bytes += buffers.stream().mapToLong(ByteBuffer::remaining).sum();
            if (bytes > MAX_RECEIPT_BYTES) {
                oversized = true;
                subscription.cancel();
                body.onError(new IOException("Oversized Stream Load receipt"));
            } else {
                body.onNext(buffers);
            }
        }

        @Override
        public void onError(Throwable failure) {
            if (!oversized) body.onError(failure);
        }

        @Override
        public void onComplete() {
            if (!oversized) body.onComplete();
        }
    }

    static boolean confirmed(JsonNode receipt, int count) {
        return receipt != null
                && "Success".equalsIgnoreCase(receipt.path("Status").asText())
                && receipt.path("NumberTotalRows").asLong(-1) == count
                && receipt.path("NumberLoadedRows").asLong(-1) == count
                && receipt.path("NumberFilteredRows").asLong(-1) == 0
                && receipt.path("NumberUnselectedRows").asLong(-1) == 0;
    }

    static URI safeRedirect(URI base, String location) throws SQLException {
        try {
            var next = base.resolve(location);
            if (base.getScheme().equalsIgnoreCase(next.getScheme())
                    && base.getHost().equalsIgnoreCase(next.getHost())
                    && (base.getPort() == next.getPort() || next.getPort() == 8040)
                    && next.getRawUserInfo() == null
                    && next.getRawQuery() == null
                    && next.getRawFragment() == null
                    && base.getRawPath().equals(next.getRawPath())
                    && !base.equals(next)) return next;
        } catch (IllegalArgumentException ignored) {
        }
        throw new SQLException("Stream Load 重定向地址未受信任，请将数据源的加载地址设为直连 BE");
    }

    static Object value(Object value) {
        if (value == null || value instanceof String || value instanceof Number || value instanceof Boolean)
            return value;
        if (value instanceof Timestamp time) value = time.toLocalDateTime();
        if (value instanceof LocalDateTime time)
            return time.format(DateTimeFormatter.ISO_LOCAL_DATE_TIME).replace('T', ' ');
        if (value instanceof java.sql.Date date) return date.toLocalDate().toString();
        if (value instanceof java.sql.Time time) return time.toLocalTime().toString();
        if (value instanceof java.time.LocalDate || value instanceof java.time.LocalTime || value instanceof UUID)
            return value.toString();
        throw new IllegalArgumentException("Stream Load 暂不支持该字段类型，请选择 JDBC 重同步");
    }
}
