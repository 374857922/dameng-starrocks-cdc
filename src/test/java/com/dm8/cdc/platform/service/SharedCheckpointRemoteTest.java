package com.dm8.cdc.platform.service;

import static org.junit.jupiter.api.Assertions.*;

import java.util.UUID;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.StateRecoveryOptions;
import org.apache.flink.core.fs.FileSystem;
import org.apache.flink.core.fs.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;

/** Real storage round trip; not a real Flink checkpoint or CDC recovery. */
@EnabledIfEnvironmentVariable(named = "CDC_SHARED_STORAGE_IT", matches = "YES")
class SharedCheckpointRemoteTest {
    @TempDir
    java.nio.file.Path local;

    @Test
    void realRemoteStoreMarkerAndRestoreSelection() throws Exception {
        var storage = SharedCheckpointStorage.fromEnvironment();
        assertNotNull(storage);
        String task = "it-" + UUID.randomUUID();
        var root = new Path(System.getenv("CDC_SHARED_CHECKPOINT_URI"));
        var dir = new Path(new Path(root, System.getenv("CDC_SHARED_CHECKPOINT_ID")), task);
        var fs = dir.getFileSystem();
        try {
            assertTrue(storage.prepare(new Configuration(), task, local, "fixture-fingerprint")
                    .isEmpty());
            var chk = new Path(new Path(dir, "a".repeat(32)), "chk-17");
            fs.mkdirs(chk);
            try (var out = fs.create(new Path(chk, "_metadata"), FileSystem.WriteMode.NO_OVERWRITE)) {
                out.write("synthetic-metadata-only".getBytes(java.nio.charset.StandardCharsets.UTF_8));
            }
            var cfg = new Configuration();
            assertEquals(
                    17,
                    storage.prepare(cfg, task, local, "fixture-fingerprint")
                            .orElseThrow()
                            .id());
            assertTrue(cfg.get(StateRecoveryOptions.SAVEPOINT_PATH).endsWith("chk-17"));
            assertThrows(Exception.class, () -> storage.prepare(new Configuration(), task, local, "changed"));
            assertThrows(Exception.class, () -> SharedCheckpointStorage.requireLocal(local));
        } finally {
            // Only our generated test task under the dedicated CI fixture prefix.
            fs.delete(dir, true);
        }
    }

    @Test
    void realFlinkStateSurvivesCheckpointAndNewJob() throws Exception {
        var storage = SharedCheckpointStorage.fromEnvironment();
        String task = "state-" + UUID.randomUUID();
        var root = new Path(System.getenv("CDC_SHARED_CHECKPOINT_URI"));
        var dir = new Path(new Path(root, System.getenv("CDC_SHARED_CHECKPOINT_ID")), task);
        var fs = dir.getFileSystem();
        var firstOutput = local.resolve("first.txt");
        var secondOutput = local.resolve("second.txt");
        org.apache.flink.core.execution.JobClient first = null, second = null;
        try {
            var cfg = FlinkRecovery.jobConfiguration();
            storage.prepare(cfg, task, local.resolve("binding"), "stateful-fixture-v1");
            cfg.set(
                    org.apache.flink.configuration.CheckpointingOptions.CHECKPOINTING_INTERVAL,
                    java.time.Duration.ofSeconds(1));
            first = launch(cfg, firstOutput);
            long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(90);
            SharedCheckpointStorage.Checkpoint completed = null;
            while (System.nanoTime() < deadline) {
                var status = first.getJobStatus().get(5, java.util.concurrent.TimeUnit.SECONDS);
                if (status.isGloballyTerminalState()) throw new AssertionError("First Flink job ended: " + status);
                try {
                    completed = storage.inspect(task, local.resolve("binding"), "stateful-fixture-v1")
                            .orElse(null);
                } catch (java.io.IOException notYet) {
                    /* Wait for checkpoint completion. */
                }
                if (completed != null) break;
                Thread.sleep(500);
            }
            assertNotNull(completed, "No completed real Flink checkpoint");
            cancelAndWait(first);
            first = null;
            var next = FlinkRecovery.jobConfiguration();
            var resume = storage.prepare(next, task, local.resolve("binding"), "stateful-fixture-v1")
                    .orElseThrow();
            assertNotNull(resume);
            second = launch(next, secondOutput);
            deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(90);
            String result = null;
            while (System.nanoTime() < deadline) {
                if (java.nio.file.Files.isRegularFile(secondOutput)) {
                    result = java.nio.file.Files.readString(secondOutput).trim();
                    if (result.matches("[0-9]+,[0-9]+")) break;
                }
                var status = second.getJobStatus().get(5, java.util.concurrent.TimeUnit.SECONDS);
                if (status.isGloballyTerminalState()) throw new AssertionError("Restored job ended: " + status);
                Thread.sleep(250);
            }
            assertNotNull(result, "Restored job did not emit a state sample");
            String[] fields = result.split(",");
            assertEquals(2, fields.length);
            long prior = Long.parseLong(fields[0]), sequence = Long.parseLong(fields[1]);
            assertTrue(prior > 0, "Keyed state was not restored");
            assertEquals(prior + 1, sequence, "Source position and keyed state diverged");
        } finally {
            if (second != null) cancelAndWait(second);
            if (first != null) cancelAndWait(first);
            fs.delete(dir, true);
        }
    }

    private static org.apache.flink.core.execution.JobClient launch(Configuration cfg, java.nio.file.Path output)
            throws Exception {
        cfg.setString("taskmanager.numberOfTaskSlots", "2");
        var env = org.apache.flink.streaming.api.environment.StreamExecutionEnvironment.createLocalEnvironment(1, cfg);
        env.fromSequence(1, Long.MAX_VALUE)
                .uid("fixture-source")
                .keyBy(v -> 0)
                .map(new StatefulSample(output.toString()))
                .uid("fixture-counter")
                .sinkTo(new org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink<>())
                .uid("fixture-sink");
        return env.executeAsync("shared-checkpoint-stateful-test");
    }

    private static void cancelAndWait(org.apache.flink.core.execution.JobClient client) throws Exception {
        client.cancel().get(30, java.util.concurrent.TimeUnit.SECONDS);
        try {
            client.getJobExecutionResult().get(30, java.util.concurrent.TimeUnit.SECONDS);
        } catch (java.util.concurrent.ExecutionException expectedCancellation) {
            // MiniCluster can close before a subsequent status RPC. Completion future is terminal evidence.
        }
    }

    public static final class StatefulSample extends org.apache.flink.api.common.functions.RichMapFunction<Long, Long> {
        private final String output;
        private transient org.apache.flink.api.common.state.ValueState<Long> counter;
        private transient boolean sampled;

        StatefulSample(String output) {
            this.output = output;
        }

        @Override
        public void open(org.apache.flink.api.common.functions.OpenContext ctx) throws Exception {
            counter = getRuntimeContext()
                    .getState(new org.apache.flink.api.common.state.ValueStateDescriptor<>("counter", Long.class));
        }

        @Override
        public Long map(Long sequence) throws Exception {
            Long saved = counter.value();
            long prior = saved == null ? 0 : saved;
            if (!sampled) {
                java.nio.file.Files.writeString(java.nio.file.Path.of(output), prior + "," + sequence);
                sampled = true;
            }
            if (sequence != prior + 1) throw new IllegalStateException("Source/state inconsistency");
            counter.update(prior + 1);
            // Do not throttle a downstream operator: queued source records can delay aligned barriers for minutes.
            return sequence;
        }
    }
}
