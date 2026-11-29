package com.dm8.cdc.connector.debezium;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

class CaptureWorkerTest {
    private static final Path VENDOR = Path.of("target/vendor").toAbsolutePath();

    @Test
    void heapLimitsAreValidated() {
        assertEquals(1024, CaptureWorker.heapMb(null));
        assertEquals(512, CaptureWorker.heapMb("512"));
        org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class, () -> CaptureWorker.heapMb("1"));
        org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class, () -> CaptureWorker.heapMb("unlimited"));
    }

    @Test
    void locateBuildsWildcardClassPathOnEveryPlatform(@TempDir Path worker) throws Exception {
        assumeTrue(Files.isRegularFile(VENDOR.resolve(CaptureWorker.Connector.DAMENG.fileName)),
                "RestCloud DM connector JAR is supplied at deployment time");
        Files.createFile(worker.resolve("capture-worker.jar"));
        Files.createDirectory(worker.resolve("lib"));
        System.setProperty(CaptureWorker.WORKER_DIR_PROPERTY, worker.toString());
        System.setProperty(CaptureWorker.CONNECTOR_DIR_PROPERTY, VENDOR.toString());
        try {
            var located = CaptureWorker.locate(CaptureWorker.Connector.DAMENG);
            List<String> command = located.command(Path.of("connector.properties"));
            String classpath = command.get(command.indexOf("-cp") + 1);
            assertEquals(worker.resolve("capture-worker.jar") + File.pathSeparator
                    + worker.resolve("lib") + File.separator + "*", classpath);
            assertTrue(located.connectorJar().endsWith(CaptureWorker.Connector.DAMENG.fileName));
        } finally {
            System.clearProperty(CaptureWorker.WORKER_DIR_PROPERTY);
            System.clearProperty(CaptureWorker.CONNECTOR_DIR_PROPERTY);
        }
    }
}
