package com.dm8.cdc.tidb;

import com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig;
import com.dm8.cdc.platform.service.DiagnosticService;
import java.math.BigInteger;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.flink.kafka.shaded.org.apache.kafka.clients.admin.Admin;
import org.apache.flink.kafka.shaded.org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.flink.kafka.shaded.org.apache.kafka.common.TopicPartition;
import org.apache.flink.kafka.shaded.org.apache.kafka.common.Uuid;

/** Captures the identity and initial position of a dedicated TiCDC topic. */
public final class TiDbHandoff {
    private TiDbHandoff() {}

    public record Preparation(String tso, String kafkaDataSourceId) {}

    public record Confirmation(String tso) {}

    public record State(
            String tso,
            String kafkaDataSourceId,
            String clusterId,
            String topic,
            String topicId,
            long firstOffset,
            long preparedAt,
            long confirmedAt,
            List<TiDbPipelineSourceFactory.TableSpec> schemas) {
        public State {
            schemas = schemas == null ? List.of() : List.copyOf(schemas);
        }
    }

    public static State prepare(
            Preparation request, DataSourceConfig kafka, List<TiDbPipelineSourceFactory.TableSpec> schemas) {
        String tso = validTso(request.tso());
        TopicState topic = readTopic(kafka);
        if (topic.earliest() != 0 || topic.latest() != 0) {
            throw new IllegalArgumentException("请为 TiCDC 交接准备一个从未写入的独立 Topic");
        }
        return new State(
                tso,
                kafka.id,
                topic.clusterId(),
                topic.topic(),
                topic.topicId(),
                topic.earliest(),
                System.currentTimeMillis(),
                0,
                schemas);
    }

    public static State confirm(State state, Confirmation request, DataSourceConfig kafka) {
        if (!state.tso().equals(validTso(request.tso()))) {
            throw new IllegalArgumentException("导入确认的 TSO 与交接记录不一致");
        }
        var topic = readTopic(kafka);
        verifyRetained(state, topic);
        return new State(
                state.tso(),
                state.kafkaDataSourceId(),
                state.clusterId(),
                state.topic(),
                state.topicId(),
                state.firstOffset(),
                state.preparedAt(),
                System.currentTimeMillis(),
                state.schemas());
    }

    public static void verifyStart(State state, DataSourceConfig kafka) {
        if (state == null || state.confirmedAt() <= 0 || state.schemas().isEmpty()) {
            throw new IllegalStateException("请完成 TiDB 全量交接与导入确认");
        }
        verifyRetained(state, readTopic(kafka));
    }

    static String validTso(String tso) {
        if (tso == null || !tso.matches("[1-9][0-9]{0,19}") || new BigInteger(tso).bitLength() > 64) {
            throw new IllegalArgumentException("TSO 必须是正的 64 位无符号十进制整数");
        }
        return tso;
    }

    record TopicState(String clusterId, String topic, String topicId, long earliest, long latest) {}

    static void verifyRetained(State state, TopicState current) {
        if (!state.clusterId().equals(current.clusterId())
                || !state.topic().equals(current.topic())
                || !state.topicId().equals(current.topicId())
                || current.earliest() > state.firstOffset()
                || current.latest() < state.firstOffset()) {
            throw new IllegalStateException("Kafka Topic 已更换或交接起始位点不再可用，请重新初始化");
        }
    }

    private static TopicState readTopic(DataSourceConfig kafka) {
        if (!"kafka".equalsIgnoreCase(kafka.type)) {
            throw new IllegalArgumentException("请选择 Kafka 数据源作为 TiCDC 交接 Topic");
        }
        DiagnosticService.validateDataSourceConfig(kafka);
        return readTopic(kafka.host.trim() + ":" + kafka.port, kafka.databaseName.trim());
    }

    static void verifyReaderTopic(String brokers, String topic, String handoffId, long nextOffset) {
        String[] identity = handoffId.split("/", -1);
        if (identity.length != 4 || identity[0].isBlank() || identity[1].isBlank()) {
            throw new IllegalArgumentException("Invalid TiDB handoff identity");
        }
        var live = readTopic(brokers, topic);
        if (!identity[0].equals(live.clusterId()) || !identity[1].equals(live.topicId())) {
            throw new IllegalStateException("TiDB Kafka topic identity changed since the handoff");
        }
        if (nextOffset < live.earliest() || nextOffset > live.latest()) {
            throw new IllegalStateException(
                    "TiDB Kafka checkpoint offset is outside the retained range: " + nextOffset);
        }
    }

    private static TopicState readTopic(String brokers, String topic) {
        var partition = new TopicPartition(topic, 0);
        try (var admin = Admin.create(
                Map.of("bootstrap.servers", brokers, "request.timeout.ms", 5000, "default.api.timeout.ms", 5000))) {
            var description = admin.describeTopics(List.of(topic))
                    .allTopicNames()
                    .get(5, TimeUnit.SECONDS)
                    .get(topic);
            if (description.isInternal()
                    || description.partitions().size() != 1
                    || description.partitions().get(0).partition() != 0
                    || Uuid.ZERO_UUID.equals(description.topicId())) {
                throw new IllegalArgumentException("交接需要支持 Topic ID 的独立单分区 Topic");
            }
            String clusterId = admin.describeCluster().clusterId().get(5, TimeUnit.SECONDS);
            if (clusterId == null || clusterId.isBlank()) {
                throw new IllegalStateException("无法读取 Kafka 集群 ID");
            }
            long earliest = admin.listOffsets(Map.of(partition, OffsetSpec.earliest()))
                    .partitionResult(partition)
                    .get(5, TimeUnit.SECONDS)
                    .offset();
            long latest = admin.listOffsets(Map.of(partition, OffsetSpec.latest()))
                    .partitionResult(partition)
                    .get(5, TimeUnit.SECONDS)
                    .offset();
            return new TopicState(clusterId, topic, description.topicId().toString(), earliest, latest);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("TiDB 交接检查被中断", e);
        } catch (ExecutionException | TimeoutException e) {
            throw new IllegalStateException("无法读取交接 Topic 元数据或位点，请检查 Kafka 连接和权限", e);
        }
    }
}
