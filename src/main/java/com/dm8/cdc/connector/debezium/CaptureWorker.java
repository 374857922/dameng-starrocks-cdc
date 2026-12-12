package com.dm8.cdc.connector.debezium;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.Serializable;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;

/**
 * The isolated Debezium capture worker of one task: the platform starts it with its own JVM, so no
 * shell, JDK compiler or Maven is needed at run time.
 *
 * <p>{@code mvn package} builds the worker into {@code capture-worker/} next to the platform JAR
 * ({@code target/capture-worker} in a source checkout). The RestCloud connector JARs are supplied at
 * deployment in {@code vendor/} next to the platform JAR; both locations can be overridden. The worker
 * patches the RestCloud task in memory and loads it child-first.
 */
final class CaptureWorker implements Serializable {
    private static final long serialVersionUID = 1L;
    static final String MAIN_CLASS = "com.dm8.cdc.worker.DirectCaptureWorker";
    static final String WORKER_DIR_PROPERTY = "cdc.capture.worker.dir";
    static final String WORKER_DIR_ENV = "CDC_CAPTURE_WORKER_DIR";
    static final String CONNECTOR_DIR_PROPERTY = "cdc.connector.dir";
    static final String CONNECTOR_DIR_ENV = "CDC_CONNECTOR_DIR";

    /** The RestCloud connector JARs this worker was verified with, identified by their Git blob hash. */
    enum Connector {
        DAMENG("debezium-connector-dm-1.9.7.Final.jar", "8badea63fbe9cfd184e03f6b6ec7f83e16501422"),
        KINGBASE("debezium-connector-kingbase-1.9.7.Final.jar", "9d2c1dd7f6b6b86ce25dca926212bca3fa97d801");

        final String fileName;
        final String gitBlob;

        Connector(String fileName, String gitBlob) {
            this.fileName = fileName;
            this.gitBlob = gitBlob;
        }
    }

    private final String java;
    private final String classpath;
    private final String connectorJar;

    private CaptureWorker(String java, String classpath, String connectorJar) {
        this.java = java;
        this.classpath = classpath;
        this.connectorJar = connectorJar;
    }

    /** Resolves the built worker and the verified connector JAR, or fails with an actionable message. */
    static CaptureWorker locate(Connector connector) {
        Path base = applicationDirectory();
        Path workerDir = configured(WORKER_DIR_PROPERTY, WORKER_DIR_ENV, base.resolve("capture-worker"));
        Path workerJar = workerDir.resolve("capture-worker.jar");
        Path libs = workerDir.resolve("lib");
        if (!Files.isRegularFile(workerJar) || !Files.isDirectory(libs)) {
            throw new IllegalStateException("找不到 Debezium 采集进程 " + workerJar + "。请先执行 mvn package，或用 " + WORKER_DIR_ENV
                    + " 指定 capture-worker 目录");
        }
        Path connectorDir = configured(CONNECTOR_DIR_PROPERTY, CONNECTOR_DIR_ENV, base.resolve("vendor"));
        Path jar = connectorDir.resolve(connector.fileName);
        if (!Files.isRegularFile(jar)) {
            throw new IllegalStateException("找不到 RestCloud 连接器 " + jar + "。请把 RestCloud 发行包" + " restcloud-cdc/lib/ 下的 "
                    + connector.fileName + " 放到该目录，或用 " + CONNECTOR_DIR_ENV + " 指定目录");
        }
        String actual = gitBlobHash(jar);
        if (!connector.gitBlob.equals(actual)) {
            throw new IllegalStateException(
                    "RestCloud 连接器 " + jar + " 与已验证的版本不一致（Git blob " + actual + "，应为 " + connector.gitBlob + "）");
        }
        // Java expands a trailing "*" itself, so no shell is involved on any platform. It is not a valid
        // Windows path element, so it is appended as text rather than through Path.resolve.
        String classpath =
                workerJar.toAbsolutePath() + File.pathSeparator + libs.toAbsolutePath() + File.separator + "*";
        return new CaptureWorker(
                javaExecutable(), classpath, jar.toAbsolutePath().toString());
    }

    String connectorJar() {
        return connectorJar;
    }

    List<String> command(Path config) {
        String level = System.getenv().getOrDefault("CDC_DM_DEBEZIUM_LOG_LEVEL", "info");
        if (!level.matches("trace|debug|info|warn|error|off")) {
            throw new IllegalStateException("CDC_DM_DEBEZIUM_LOG_LEVEL 只能是 trace/debug/info/warn/error/off");
        }
        var command = new java.util.ArrayList<String>();
        command.add(java);
        command.add("-Xmx" + heapMb(System.getenv("CDC_CAPTURE_WORKER_HEAP_MB")) + "m");
        command.addAll(queueSizingJvmOptions());
        command.addAll(List.of(
                "-Dorg.slf4j.simpleLogger.log.io.debezium.connector.dm=" + level,
                "-cp",
                classpath,
                MAIN_CLASS,
                config.toString()));
        return List.copyOf(command);
    }

    /**
     * Debezium 1.9.7 ObjectSizeCalculator walks private fields when queue byte accounting is enabled.
     * Java 17 otherwise rejects access to HashMap, strings and common JDBC/Kafka value types.
     * Open only the relevant JDK packages in the isolated worker JVM, never in the Flink parent.
     */
    static List<String> queueSizingJvmOptions() {
        return List.of(
                "--add-opens=java.base/java.util=ALL-UNNAMED",
                "--add-opens=java.base/java.lang=ALL-UNNAMED",
                "--add-opens=java.base/java.math=ALL-UNNAMED",
                "--add-opens=java.base/java.time=ALL-UNNAMED",
                "--add-opens=java.base/java.nio=ALL-UNNAMED",
                "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
                "--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED",
                "--add-opens=java.sql/java.sql=ALL-UNNAMED");
    }

    static int heapMb(String value) {
        if (value == null || value.isBlank()) return 1024;
        try {
            int mb = Integer.parseInt(value.trim());
            if (mb >= 256 && mb <= 32768) return mb;
        } catch (NumberFormatException ignored) {
        }
        throw new IllegalStateException("CDC_CAPTURE_WORKER_HEAP_MB 必须为 256 至 32768 的整数");
    }

    private static Path configured(String property, String env, Path fallback) {
        String value = System.getProperty(property);
        if (value == null || value.isBlank()) value = System.getenv(env);
        return value == null || value.isBlank() ? fallback : Path.of(value.trim());
    }

    /** The directory holding the platform JAR; for {@code target/classes} (IDE, tests) its parent. */
    static Path applicationDirectory() {
        try {
            Path location = Path.of(CaptureWorker.class
                    .getProtectionDomain()
                    .getCodeSource()
                    .getLocation()
                    .toURI());
            return location.getParent();
        } catch (URISyntaxException | NullPointerException e) {
            return Path.of("").toAbsolutePath();
        }
    }

    private static String javaExecutable() {
        return ProcessHandle.current().info().command().orElseGet(() -> Path.of(
                        System.getProperty("java.home"), "bin", File.separatorChar == '\\' ? "java.exe" : "java")
                .toString());
    }

    /** {@code git hash-object}: SHA-1 of "blob <size>\0" followed by the content. */
    static String gitBlobHash(Path file) {
        try (InputStream input = Files.newInputStream(file)) {
            var digest = MessageDigest.getInstance("SHA-1");
            digest.update(("blob " + Files.size(file) + "\0").getBytes(StandardCharsets.US_ASCII));
            byte[] buffer = new byte[64 * 1024];
            int read;
            while ((read = input.read(buffer)) != -1) digest.update(buffer, 0, read);
            return HexFormat.of().formatHex(digest.digest());
        } catch (IOException e) {
            throw new IllegalStateException("无法读取 RestCloud 连接器 " + file, e);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
