package com.dm8.cdc.worker;

import java.io.IOException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.jar.JarFile;
import org.objectweb.asm.ClassReader;
import org.objectweb.asm.ClassVisitor;
import org.objectweb.asm.ClassWriter;
import org.objectweb.asm.MethodVisitor;
import org.objectweb.asm.Opcodes;

/**
 * Loads one RestCloud Debezium connector JAR child-first and adapts it to upstream Debezium 1.9.7.
 *
 * <p>The RestCloud task calls {@code ChangeEventSourceCoordinator.setInitCallBack}, which upstream
 * Debezium 1.9.7 does not have. The task class is rewritten in memory to skip that call. For DM8 the
 * value converter is rewritten too, see {@link #patchClobConverter}. Nothing is written to disk. Only
 * the connector's own package is loaded from the JAR: both RestCloud JARs contain nothing else, so
 * Debezium core, Kafka Connect and the JDBC drivers stay shared with the worker.
 */
final class RestCloudConnectorLoader extends URLClassLoader {
    private static final String COORDINATOR = "io/debezium/pipeline/ChangeEventSourceCoordinator";
    private static final String CALLBACK = "Lio/debezium/engine/DebeziumEngine$InitCallback;";
    static final String DM_CONVERTERS = "io/debezium/connector/dm/DMValueConverters";
    private static final String CONVERT_STRING = "(Lio/debezium/relational/Column;Lorg/apache/kafka/connect/data/Field;"
            + "Ljava/lang/Object;)Ljava/lang/Object;";

    static {
        registerAsParallelCapable();
    }

    private final String packagePrefix;
    /** Binary class name to rewritten bytecode. */
    private final Map<String, byte[]> patched;

    private RestCloudConnectorLoader(URL jar, String packagePrefix, Map<String, byte[]> patched, ClassLoader parent) {
        super(new URL[] {jar}, parent);
        this.packagePrefix = packagePrefix;
        this.patched = Map.copyOf(patched);
    }

    /** @param connector {@code dameng} or {@code kingbase} */
    static RestCloudConnectorLoader open(Path jar, String connector, ClassLoader parent) throws IOException {
        String task =
                switch (connector) {
                    case "dameng" -> "io/debezium/connector/dm/DMConnectorTask";
                    case "kingbase" -> "io/debezium/connector/kingbase/KBConnectorTask";
                    default -> throw new IllegalArgumentException("Unsupported RestCloud connector: " + connector);
                };
        var patched = new HashMap<String, byte[]>();
        try (var file = new JarFile(jar.toFile())) {
            patched.put(task.replace('/', '.'), patchTask(read(file, task, jar), task));
            if ("dameng".equals(connector)) {
                patched.put(DM_CONVERTERS.replace('/', '.'), patchClobConverter(read(file, DM_CONVERTERS, jar)));
            }
        }
        String prefix = task.substring(0, task.lastIndexOf('/') + 1).replace('/', '.');
        return new RestCloudConnectorLoader(jar.toUri().toURL(), prefix, patched, parent);
    }

    private static byte[] read(JarFile file, String type, Path jar) throws IOException {
        var entry = file.getJarEntry(type + ".class");
        if (entry == null) throw new IOException("RestCloud connector JAR has no " + type + ": " + jar);
        try (var input = file.getInputStream(entry)) {
            return input.readAllBytes();
        }
    }

    @Override
    protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
        if (!name.startsWith(packagePrefix)) return super.loadClass(name, resolve);
        synchronized (getClassLoadingLock(name)) {
            Class<?> type = findLoadedClass(name);
            if (type == null) {
                byte[] bytes = patched.get(name);
                type = bytes != null ? defineClass(name, bytes, 0, bytes.length) : findClass(name);
            }
            if (resolve) resolveClass(type);
            return type;
        }
    }

    /** Replaces the RestCloud-only init callback with no-ops; fails if the bytecode layout differs. */
    static byte[] patchTask(byte[] original, String task) {
        var writer = new ClassWriter(0);
        int[] matches = new int[2];
        new ClassReader(original)
                .accept(
                        new ClassVisitor(Opcodes.ASM9, writer) {
                            @Override
                            public MethodVisitor visitMethod(
                                    int access, String name, String descriptor, String signature, String[] exceptions) {
                                var method = super.visitMethod(access, name, descriptor, signature, exceptions);
                                if (!"start".equals(name)) return method;
                                return new MethodVisitor(Opcodes.ASM9, method) {
                                    @Override
                                    public void visitFieldInsn(int opcode, String owner, String field, String type) {
                                        if (opcode == Opcodes.GETFIELD
                                                && task.equals(owner)
                                                && "initCallBack".equals(field)
                                                && CALLBACK.equals(type)) {
                                            matches[0]++;
                                            super.visitInsn(Opcodes.POP);
                                            super.visitInsn(Opcodes.ACONST_NULL);
                                            return;
                                        }
                                        super.visitFieldInsn(opcode, owner, field, type);
                                    }

                                    @Override
                                    public void visitMethodInsn(
                                            int opcode,
                                            String owner,
                                            String invoked,
                                            String type,
                                            boolean isInterface) {
                                        if (opcode == Opcodes.INVOKEVIRTUAL
                                                && COORDINATOR.equals(owner)
                                                && "setInitCallBack".equals(invoked)
                                                && ("(" + CALLBACK + ")V").equals(type)) {
                                            matches[1]++;
                                            super.visitInsn(Opcodes.POP2);
                                            return;
                                        }
                                        super.visitMethodInsn(opcode, owner, invoked, type, isInterface);
                                    }
                                };
                            }
                        },
                        0);
        if (matches[0] != 1 || matches[1] != 1) {
            throw new IllegalStateException("Unsupported RestCloud lifecycle callback layout: " + task);
        }
        return writer.toByteArray();
    }

    /**
     * Makes {@code DMValueConverters.convertString} always read a {@link java.sql.Clob} in full.
     *
     * <p>With {@code lob.enabled=false} the RestCloud converter returns the DM driver's internal
     * {@code DmdbNClob.data} field for nullable columns and {@code ""} otherwise. That field is filled
     * only for short in-row values, so the initial snapshot silently wrote out-of-row CLOB text as an
     * empty string. The {@code lob.enabled=true} branch reads {@code getSubString(1, length())}. Only JDBC
     * reads (the snapshot) yield Clob objects; streamed values are SQL_REDO strings and never reach this
     * branch, so streaming keeps {@code lob.enabled=false}. BLOBs go through the upstream converter.
     */
    static byte[] patchClobConverter(byte[] original) {
        var writer = new ClassWriter(0);
        int[] matches = new int[1];
        new ClassReader(original)
                .accept(
                        new ClassVisitor(Opcodes.ASM9, writer) {
                            @Override
                            public MethodVisitor visitMethod(
                                    int access, String name, String descriptor, String signature, String[] exceptions) {
                                var method = super.visitMethod(access, name, descriptor, signature, exceptions);
                                if (!"convertString".equals(name) || !CONVERT_STRING.equals(descriptor)) return method;
                                return new MethodVisitor(Opcodes.ASM9, method) {
                                    @Override
                                    public void visitFieldInsn(int opcode, String owner, String field, String type) {
                                        if (opcode == Opcodes.GETFIELD
                                                && DM_CONVERTERS.equals(owner)
                                                && "lobEnabled".equals(field)
                                                && "Z".equals(type)) {
                                            matches[0]++;
                                            super.visitInsn(Opcodes.POP);
                                            super.visitInsn(Opcodes.ICONST_1);
                                            return;
                                        }
                                        super.visitFieldInsn(opcode, owner, field, type);
                                    }
                                };
                            }
                        },
                        0);
        if (matches[0] != 1) throw new IllegalStateException("Unsupported RestCloud DM CLOB converter layout");
        return writer.toByteArray();
    }
}
