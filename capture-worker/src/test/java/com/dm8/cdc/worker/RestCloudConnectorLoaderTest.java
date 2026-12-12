package com.dm8.cdc.worker;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.objectweb.asm.ClassReader;
import org.objectweb.asm.ClassVisitor;
import org.objectweb.asm.ClassWriter;
import org.objectweb.asm.MethodVisitor;
import org.objectweb.asm.Opcodes;

class RestCloudConnectorLoaderTest {
    private static final String TASK = "io/debezium/connector/dm/DMConnectorTask";
    private static final String COORDINATOR = "io/debezium/pipeline/ChangeEventSourceCoordinator";
    private static final String CALLBACK = "Lio/debezium/engine/DebeziumEngine$InitCallback;";
    /** Next to the main build's output; absent on machines without the RestCloud JAR. */
    private static final Path DM_JAR = Path.of("../target/vendor/debezium-connector-dm-1.9.7.Final.jar");

    @Test
    void patchRemovesTheRestCloudInitCallback() {
        byte[] patched = RestCloudConnectorLoader.patchTask(task(true), TASK);
        assertFalse(calls(patched, "setInitCallBack"), "the RestCloud-only coordinator call must be gone");
        assertTrue(calls(patched, "keep"), "unrelated calls in start() stay");
    }

    @Test
    void patchRejectsAnUnknownBytecodeLayout() {
        var error =
                assertThrows(IllegalStateException.class, () -> RestCloudConnectorLoader.patchTask(task(false), TASK));
        assertTrue(error.getMessage().contains("callback layout"), error.getMessage());
    }

    @Test
    void clobPatchReadsTheFullValueWithLobDisabled() throws Exception {
        byte[] patched = RestCloudConnectorLoader.patchClobConverter(converter(true));
        var loader = new ClassLoader(getClass().getClassLoader()) {
            Class<?> define() {
                return defineClass(
                        RestCloudConnectorLoader.DM_CONVERTERS.replace('/', '.'), patched, 0, patched.length);
            }
        };
        Class<?> type = loader.define();
        Object converter = type.getConstructor().newInstance();
        var convert = type.getDeclaredMethod(
                "convertString",
                io.debezium.relational.Column.class,
                org.apache.kafka.connect.data.Field.class,
                Object.class);
        assertEquals(
                "full", convert.invoke(converter, null, null, null), "lobEnabled=false must still read the whole CLOB");
    }

    @Test
    void clobPatchRejectsAnUnknownConverterLayout() {
        var error = assertThrows(
                IllegalStateException.class, () -> RestCloudConnectorLoader.patchClobConverter(converter(false)));
        assertTrue(error.getMessage().contains("CLOB converter layout"), error.getMessage());
    }

    @Test
    void loadsTheRealConnectorChildFirstWithThePatchedTask() throws Exception {
        assumeTrue(Files.isRegularFile(DM_JAR), "RestCloud DM connector JAR not installed");
        try (var loader =
                RestCloudConnectorLoader.open(DM_JAR, "dameng", getClass().getClassLoader())) {
            Class<?> task = loader.loadClass("io.debezium.connector.dm.DMConnectorTask");
            assertSame(loader, task.getClassLoader());
            Class<?> connector = loader.loadClass("io.debezium.connector.dm.DMConnector");
            assertSame(loader, connector.getClassLoader());
            // Debezium core stays shared with the worker, so the connector's types match the engine's.
            assertSame(
                    getClass().getClassLoader(),
                    loader.loadClass("io.debezium.connector.common.BaseSourceTask")
                            .getClassLoader());
            Object instance = connector.getConstructor().newInstance();
            assertSame(task, connector.getMethod("taskClass").invoke(instance));
            assertSame(
                    loader,
                    loader.loadClass("io.debezium.connector.dm.DMValueConverters")
                            .getClassLoader());
        }
    }

    /** A minimal class shaped like the RestCloud task: start() reads initCallBack and hands it to the coordinator. */
    private static byte[] task(boolean withCallback) {
        var writer = new ClassWriter(ClassWriter.COMPUTE_MAXS);
        writer.visit(Opcodes.V11, Opcodes.ACC_PUBLIC, TASK, null, "java/lang/Object", null);
        writer.visitField(Opcodes.ACC_PRIVATE, "initCallBack", CALLBACK, null, null)
                .visitEnd();
        MethodVisitor start = writer.visitMethod(Opcodes.ACC_PUBLIC, "start", "(L" + COORDINATOR + ";)V", null, null);
        start.visitCode();
        if (withCallback) {
            start.visitVarInsn(Opcodes.ALOAD, 1);
            start.visitVarInsn(Opcodes.ALOAD, 0);
            start.visitFieldInsn(Opcodes.GETFIELD, TASK, "initCallBack", CALLBACK);
            start.visitMethodInsn(Opcodes.INVOKEVIRTUAL, COORDINATOR, "setInitCallBack", "(" + CALLBACK + ")V", false);
        }
        start.visitVarInsn(Opcodes.ALOAD, 1);
        start.visitMethodInsn(Opcodes.INVOKEVIRTUAL, COORDINATOR, "keep", "()V", false);
        start.visitInsn(Opcodes.RETURN);
        start.visitMaxs(0, 0);
        start.visitEnd();
        writer.visitEnd();
        return writer.toByteArray();
    }

    /** Shaped like the RestCloud converter: convertString reads lobEnabled (false) to pick the full-read branch. */
    private static byte[] converter(boolean readsLobEnabled) {
        String owner = RestCloudConnectorLoader.DM_CONVERTERS;
        var writer = new ClassWriter(ClassWriter.COMPUTE_MAXS | ClassWriter.COMPUTE_FRAMES);
        writer.visit(Opcodes.V11, Opcodes.ACC_PUBLIC, owner, null, "java/lang/Object", null);
        writer.visitField(Opcodes.ACC_PRIVATE | Opcodes.ACC_FINAL, "lobEnabled", "Z", null, null)
                .visitEnd();
        MethodVisitor init = writer.visitMethod(Opcodes.ACC_PUBLIC, "<init>", "()V", null, null);
        init.visitCode();
        init.visitVarInsn(Opcodes.ALOAD, 0);
        init.visitMethodInsn(Opcodes.INVOKESPECIAL, "java/lang/Object", "<init>", "()V", false);
        init.visitVarInsn(Opcodes.ALOAD, 0);
        init.visitInsn(Opcodes.ICONST_0);
        init.visitFieldInsn(Opcodes.PUTFIELD, owner, "lobEnabled", "Z");
        init.visitInsn(Opcodes.RETURN);
        init.visitMaxs(0, 0);
        init.visitEnd();
        MethodVisitor convert = writer.visitMethod(
                Opcodes.ACC_PUBLIC,
                "convertString",
                "(Lio/debezium/relational/Column;Lorg/apache/kafka/connect/data/Field;Ljava/lang/Object;)Ljava/lang/Object;",
                null,
                null);
        convert.visitCode();
        if (readsLobEnabled) {
            var full = new org.objectweb.asm.Label();
            convert.visitVarInsn(Opcodes.ALOAD, 0);
            convert.visitFieldInsn(Opcodes.GETFIELD, owner, "lobEnabled", "Z");
            convert.visitJumpInsn(Opcodes.IFNE, full);
            convert.visitLdcInsn("");
            convert.visitInsn(Opcodes.ARETURN);
            convert.visitLabel(full);
            convert.visitLdcInsn("full");
        } else {
            convert.visitLdcInsn("");
        }
        convert.visitInsn(Opcodes.ARETURN);
        convert.visitMaxs(0, 0);
        convert.visitEnd();
        writer.visitEnd();
        return writer.toByteArray();
    }

    private static boolean calls(byte[] type, String method) {
        boolean[] found = {false};
        new ClassReader(type)
                .accept(
                        new ClassVisitor(Opcodes.ASM9) {
                            @Override
                            public MethodVisitor visitMethod(
                                    int access, String name, String descriptor, String signature, String[] exceptions) {
                                return new MethodVisitor(Opcodes.ASM9) {
                                    @Override
                                    public void visitMethodInsn(
                                            int opcode, String owner, String invoked, String descriptor, boolean itf) {
                                        if (invoked.equals(method)) found[0] = true;
                                    }
                                };
                            }
                        },
                        0);
        return found[0];
    }
}
