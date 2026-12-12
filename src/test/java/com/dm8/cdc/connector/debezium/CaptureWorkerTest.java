package com.dm8.cdc.connector.debezium;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class CaptureWorkerTest {
    private static final Path VENDOR = Path.of("target/vendor").toAbsolutePath();

    @Test
    void heapLimitsAreValidated() {
        assertEquals(1024, CaptureWorker.heapMb(null));
        assertEquals(512, CaptureWorker.heapMb("512"));
        org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class, () -> CaptureWorker.heapMb("1"));
        org.junit.jupiter.api.Assertions.assertThrows(
                IllegalStateException.class, () -> CaptureWorker.heapMb("unlimited"));
    }

    @Test
    void java17CanSizeRecordsWithPackagedDebezium(@TempDir Path work) throws Exception {
        Path libs = Path.of("target/capture-worker/lib").toAbsolutePath();
        assertTrue(
                Files.isRegularFile(libs.resolve("debezium-core-1.9.7.Final.jar")),
                "The isolated worker must be packaged before this test");
        Path probe = Files.writeString(
                work.resolve("QueueSizeProbe.java"),
                """
                import io.debezium.util.ObjectSizeCalculator;
                import java.util.HashMap;
                import java.math.BigDecimal;
                import java.nio.ByteBuffer;
                import java.time.Instant;
                import java.sql.Timestamp;
                import org.apache.kafka.connect.source.SourceRecord;
                public class QueueSizeProbe {
                    public static void main(String[] args) {
                        var partition = new HashMap<String, Object>();
                        partition.put("server", "kingbase-test");
                        var offset = new HashMap<String, Object>();
                        offset.put("lsn", 123L);
                        var row = new HashMap<String, Object>();
                        row.put("text", "snapshot");
                        row.put("decimal", new BigDecimal("123.45"));
                        row.put("instant", Instant.EPOCH);
                        row.put("timestamp", new Timestamp(0L));
                        row.put("bytes", ByteBuffer.wrap(new byte[]{1, 2, 3}));
                        var record = new SourceRecord(partition, offset, "test", null, row);
                        if (ObjectSizeCalculator.getObjectSize(record) <= 0)
                            throw new AssertionError("Invalid queue size");
                    }
                }
                """);
        var command = new java.util.ArrayList<String>();
        command.add(ProcessHandle.current().info().command().orElseThrow());
        command.addAll(CaptureWorker.queueSizingJvmOptions());
        command.addAll(List.of("-cp", libs + File.separator + "*", probe.toString()));
        Path log = work.resolve("probe.log");
        Process process = new ProcessBuilder(command)
                .redirectErrorStream(true)
                .redirectOutput(log.toFile())
                .start();
        try {
            assertTrue(process.waitFor(60, java.util.concurrent.TimeUnit.SECONDS), "Queue sizing probe timed out");
            assertEquals(0, process.exitValue(), Files.readString(log));
        } finally {
            if (process.isAlive()) process.destroyForcibly();
        }
    }

    @Test
    void locateBuildsWildcardClassPathOnEveryPlatform(@TempDir Path worker) throws Exception {
        assumeTrue(
                Files.isRegularFile(VENDOR.resolve(CaptureWorker.Connector.DAMENG.fileName)),
                "RestCloud DM connector JAR is supplied at deployment time");
        Files.createFile(worker.resolve("capture-worker.jar"));
        Files.createDirectory(worker.resolve("lib"));
        System.setProperty(CaptureWorker.WORKER_DIR_PROPERTY, worker.toString());
        System.setProperty(CaptureWorker.CONNECTOR_DIR_PROPERTY, VENDOR.toString());
        try {
            var located = CaptureWorker.locate(CaptureWorker.Connector.DAMENG);
            List<String> command = located.command(Path.of("connector.properties"));
            assertTrue(command.subList(0, command.indexOf("-cp")).containsAll(CaptureWorker.queueSizingJvmOptions()));
            String classpath = command.get(command.indexOf("-cp") + 1);
            assertEquals(
                    worker.resolve("capture-worker.jar") + File.pathSeparator + worker.resolve("lib") + File.separator
                            + "*",
                    classpath);
            assertTrue(located.connectorJar().endsWith(CaptureWorker.Connector.DAMENG.fileName));
        } finally {
            System.clearProperty(CaptureWorker.WORKER_DIR_PROPERTY);
            System.clearProperty(CaptureWorker.CONNECTOR_DIR_PROPERTY);
        }
    }
}
