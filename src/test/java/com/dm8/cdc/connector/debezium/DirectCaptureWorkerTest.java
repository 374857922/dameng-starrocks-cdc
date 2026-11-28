package com.dm8.cdc.connector.debezium;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.tools.ToolProvider;
import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.StringReader;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/** Compiles the isolated worker sources from tools/dm-debezium and exercises them directly. */
class DirectCaptureWorkerTest {
    private static final Path TOOLS = Path.of("tools/dm-debezium");
    private static final Path VENDOR = Path.of("target/vendor/dm-debezium");

    @TempDir
    Path work;

    private static String record(String table, String type, String previous) {
        String change = type == null ? "" : ",\"tableChanges\":[{\"type\":\"" + type + "\",\"id\":\"\\\"DB\\\".\\\"APP\\\".\\\""
                + table + "\\\"\"" + (previous == null ? "" : ",\"previousId\":\"\\\"DB\\\".\\\"APP\\\".\\\"" + previous + "\\\"\"")
                + ",\"table\":{\"comment\":\"订单 \\\"" + table + "\\\"\"}}]";
        return "{\"source\":{\"server\":\"dm\"},\"position\":{\"scn\":1},\"ddl\":\"" + table + "\"" + change + "}";
    }

    private Method historyMethod(String name, Class<?>... parameters) throws Exception {
        Path classes = compile(List.of(TOOLS.resolve("SchemaHistoryState.java")),
                Stream.of(ObjectMapper.class, JsonParser.class, JsonProperty.class).map(DirectCaptureWorkerTest::location).toList());
        var loader = new URLClassLoader(new URL[]{classes.toUri().toURL()}, getClass().getClassLoader());
        Method method = loader.loadClass("SchemaHistoryState").getDeclaredMethod(name, parameters);
        method.setAccessible(true);
        return method;
    }

    private static Object invoke(Method method, Object... arguments) throws Throwable {
        try {
            return method.invoke(null, arguments);
        } catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }

    @Test
    void historyKeepsOnlyTheLatestStructureRecordPerTable() throws Throwable {
        Method compact = historyMethod("compactLines", String.class, long.class);
        String a1 = record("A", "CREATE", null);
        String b1 = record("B", "CREATE", null);
        String ddlOnly = record("C", null, null);
        String a2 = record("A", "ALTER", null);
        // A re-snapshot after a mid-snapshot restore appends a full duplicate set.
        String a3 = record("A", "CREATE", null);
        String b2 = record("B", "CREATE", null);
        String history = String.join("\n", a1, b1, ddlOnly, a2, a3, b2) + "\n";
        assertEquals(String.join("\n", ddlOnly, a3, b2) + "\n", invoke(compact, history, 1L << 20));
    }

    @Test
    void historyKeepsARenameUntilBothOfItsTablesAreRedefined() throws Throwable {
        Method compact = historyMethod("compactLines", String.class, long.class);
        String created = record("OLD", "CREATE", null);
        String renamed = record("NEW", "ALTER", "OLD");
        String recreated = record("OLD", "CREATE", null);
        assertEquals(renamed + "\n" + recreated + "\n",
                invoke(compact, String.join("\n", created, renamed, recreated), 1L << 20));
        String dropped = record("NEW", "DROP", null);
        assertEquals(recreated + "\n" + dropped + "\n",
                invoke(compact, String.join("\n", created, renamed, recreated, dropped), 1L << 20));
    }

    @Test
    void historyLimitCountsEscapedUtf8BytesAsStoredInTheSplit() throws Throwable {
        Method compact = historyMethod("compactLines", String.class, long.class);
        String history = record("A", "CREATE", null) + "\n" + record("B", "CREATE", null) + "\n";
        long stored = new ObjectMapper().writeValueAsBytes(history).length;
        assertEquals(history, invoke(compact, history, stored));
        var error = assertThrows(IOException.class, () -> invoke(compact, history, stored - 1));
        assertTrue(error.getMessage().contains(String.valueOf(stored - 1)), error.getMessage());
        assertTrue(error.getMessage().contains("CDC_DM_DEBEZIUM_SCHEMA_HISTORY_MAX_BYTES"), error.getMessage());

        Method limit = historyMethod("limit", String.class);
        assertEquals(2L * 1024 * 1024, invoke(limit, (Object) null));
        assertEquals(4096L, invoke(limit, " 4096 "));
        assertThrows(IllegalArgumentException.class, () -> invoke(limit, "0"));
        assertThrows(IllegalArgumentException.class, () -> invoke(limit, "2MiB"));
    }

    @Test
    void controlPipeEndsTheWorkerOnEofAndQueuesOnlyKingbaseReplies() throws Throwable {
        Path classes = compileWorker();
        // Isolated like the real worker: only its own classes and the vendor runtime.
        var urls = new ArrayList<URL>();
        urls.add(classes.toUri().toURL());
        for (String jar : vendorJars()) urls.add(Path.of(jar).toUri().toURL());
        var loader = new URLClassLoader(urls.toArray(URL[]::new), ClassLoader.getPlatformClassLoader());
        Method drain = loader.loadClass("DirectCaptureWorker").getDeclaredMethod("drainControl",
                BufferedReader.class, BlockingQueue.class);
        drain.setAccessible(true);

        assertTrue(((String) invoke(drain, reader(""), null)).contains("closed"));
        assertTrue(((String) invoke(drain, reader("checkpoint 1\n"), null)).contains("unexpected"));

        BlockingQueue<String> replies = new ArrayBlockingQueue<>(16);
        assertTrue(((String) invoke(drain, reader("checkpoint 1\ncheckpoint 2\n"), replies)).contains("closed"));
        assertEquals(List.of("checkpoint 1", "checkpoint 2"), new ArrayList<>(replies));
        assertTrue(((String) invoke(drain, reader("x\n".repeat(17)), new ArrayBlockingQueue<String>(16)))
                .contains("too many"));
    }

    @Test
    void failedWorkerExitsAndDeletesItsCredentials() throws Exception {
        Path classes = compileWorker();
        Path config = Files.writeString(work.resolve("connector.properties"), """
                name=test
                database.password=secret
                database.history.file.filename=%s
                capture.connector=unsupported
                """.formatted(work.resolve("history.jsonl").toString().replace("\\", "/")));
        String java = ProcessHandle.current().info().command().orElseThrow();
        var classpath = new ArrayList<String>();
        classpath.add(classes.toString());
        classpath.addAll(vendorJars());
        Process worker = new ProcessBuilder(java, "-cp", String.join(File.pathSeparator, classpath),
                "DirectCaptureWorker", config.toString()).redirectErrorStream(true).start();
        var output = new ByteArrayOutputStream();
        worker.getInputStream().transferTo(output);
        assertTrue(worker.waitFor(60, TimeUnit.SECONDS), "worker must not linger after a failure");
        assertEquals(1, worker.exitValue(), output.toString(StandardCharsets.UTF_8));
        assertTrue(output.toString(StandardCharsets.UTF_8).contains("Unsupported direct Debezium connector"));
        assertFalse(Files.exists(config), "the password file is deleted once loaded");
    }

    private static BufferedReader reader(String text) {
        return new BufferedReader(new StringReader(text));
    }

    private Path compileWorker() throws IOException {
        assumeTrue(Files.isRegularFile(VENDOR.resolve("debezium-connector-dm-1.9.7.Final.jar")),
                "isolated DM Debezium runtime not prepared");
        return compile(List.of(TOOLS.resolve("DirectCaptureWorker.java"), TOOLS.resolve("DamengLobLookup.java"),
                TOOLS.resolve("SchemaHistoryState.java")), vendorJars());
    }

    private static List<String> vendorJars() throws IOException {
        var jars = new ArrayList<String>();
        jars.add(VENDOR.resolve("debezium-connector-dm-1.9.7.Final.jar").toString());
        try (var files = Files.list(VENDOR.resolve("dependencies"))) {
            files.filter(file -> file.toString().endsWith(".jar")).sorted().forEach(file -> jars.add(file.toString()));
        }
        return jars;
    }

    private Path compile(List<Path> sources, List<String> classpath) throws IOException {
        Path classes = Files.createTempDirectory(work, "classes");
        var compiler = ToolProvider.getSystemJavaCompiler();
        assertNotNull(compiler, "tests require a JDK");
        var arguments = new ArrayList<>(List.of("-proc:none", "-nowarn", "-d", classes.toString(),
                "-cp", String.join(File.pathSeparator, classpath)));
        sources.forEach(source -> arguments.add(source.toString()));
        var errors = new ByteArrayOutputStream();
        int status = compiler.run(null, null, errors, arguments.toArray(String[]::new));
        assertEquals(0, status, errors.toString(StandardCharsets.UTF_8));
        return classes;
    }

    private static String location(Class<?> type) {
        try {
            return Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI()).toString();
        } catch (java.net.URISyntaxException e) {
            throw new IllegalStateException(e);
        }
    }
}
