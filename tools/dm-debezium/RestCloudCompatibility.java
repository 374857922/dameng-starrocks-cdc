import org.objectweb.asm.ClassReader;
import org.objectweb.asm.ClassVisitor;
import org.objectweb.asm.ClassWriter;
import org.objectweb.asm.MethodVisitor;
import org.objectweb.asm.Opcodes;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Locale;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;
import java.util.jar.JarFile;

/** Adapts one RestCloud lifecycle notification to upstream Debezium 1.9.7. */
class RestCloudCompatibility {
    private static final String COORDINATOR = "io/debezium/pipeline/ChangeEventSourceCoordinator";
    private static final String CALLBACK = "Lio/debezium/engine/DebeziumEngine$InitCallback;";

    public static void main(String[] args) throws Exception {
        if (args.length < 2 || args.length > 4 || (args.length == 4 && !"--jar".equals(args[3]))) {
            throw new IllegalArgumentException("Usage: RestCloudCompatibility <source.jar> <output> [connector [--jar]]");
        }
        String task = switch (args.length == 2 ? "dameng" : args[2]) {
            case "dameng" -> "io/debezium/connector/dm/DMConnectorTask";
            case "kingbase" -> "io/debezium/connector/kingbase/KBConnectorTask";
            default -> throw new IllegalArgumentException("Unsupported RestCloud connector");
        };
        byte[] original;
        try (var jar = new JarFile(args[0]);
             var entry = jar.getInputStream(jar.getJarEntry(task + ".class"))) {
            original = entry.readAllBytes();
        }
        var writer = new ClassWriter(0);
        int[] matches = new int[2];
        new ClassReader(original).accept(new ClassVisitor(Opcodes.ASM9, writer) {
            @Override
            public MethodVisitor visitMethod(int access, String name, String descriptor, String signature, String[] exceptions) {
                var method = super.visitMethod(access, name, descriptor, signature, exceptions);
                if (!"start".equals(name)) return method;
                return new MethodVisitor(Opcodes.ASM9, method) {
                    @Override
                    public void visitFieldInsn(int opcode, String owner, String field, String type) {
                        if (opcode == Opcodes.GETFIELD && task.equals(owner) && "initCallBack".equals(field) && CALLBACK.equals(type)) {
                            matches[0]++;
                            super.visitInsn(Opcodes.POP);
                            super.visitInsn(Opcodes.ACONST_NULL);
                            return;
                        }
                        super.visitFieldInsn(opcode, owner, field, type);
                    }

                    @Override
                    public void visitMethodInsn(int opcode, String owner, String invoked, String type, boolean isInterface) {
                        if (opcode == Opcodes.INVOKEVIRTUAL && COORDINATOR.equals(owner)
                                && "setInitCallBack".equals(invoked) && ("(" + CALLBACK + ")V").equals(type)) {
                            matches[1]++;
                            super.visitInsn(Opcodes.POP2);
                            return;
                        }
                        super.visitMethodInsn(opcode, owner, invoked, type, isInterface);
                    }
                };
            }
        }, 0);
        if (matches[0] != 1 || matches[1] != 1) {
            throw new IllegalStateException("Unsupported RestCloud lifecycle callback layout: " + task);
        }
        byte[] patched = writer.toByteArray();
        Path output = Path.of(args[1]);
        if (args.length == 4) {
            writeJar(Path.of(args[0]), output, task + ".class", patched);
        } else {
            output = output.resolve(task + ".class");
            Files.createDirectories(output.getParent());
            // A concurrent reader must see either no class or the complete patched class.
            Path temporary = Files.createTempFile(output.getParent(), ".restcloud-", ".class");
            try {
                Files.write(temporary, patched);
                Files.move(temporary, output, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } finally {
                Files.deleteIfExists(temporary);
            }
        }
    }

    private static void writeJar(Path source, Path output, String taskEntry, byte[] patched) throws Exception {
        output = output.toAbsolutePath().normalize();
        if (Files.exists(output) && Files.isSameFile(source, output)) {
            throw new IllegalArgumentException("The output JAR must differ from the original");
        }
        Path temporary = Files.createTempFile(output.getParent(), ".restcloud-", ".jar");
        try {
            try (var input = new JarFile(source.toFile());
                 var result = new JarOutputStream(Files.newOutputStream(temporary))) {
                for (var entries = input.entries(); entries.hasMoreElements();) {
                    var entry = entries.nextElement();
                    String name = entry.getName().toUpperCase(Locale.ROOT);
                    if (name.matches("META-INF/([^/]+\\.(SF|RSA|DSA|EC)|SIG-[^/]+)")) {
                        throw new IllegalArgumentException("Cannot rewrite a signed RestCloud JAR");
                    }
                    var copy = new JarEntry(entry.getName());
                    copy.setTime(entry.getTime());
                    result.putNextEntry(copy);
                    if (entry.getName().equals(taskEntry)) {
                        result.write(patched);
                    } else {
                        try (var contents = input.getInputStream(entry)) {
                            contents.transferTo(result);
                        }
                    }
                    result.closeEntry();
                }
            }
            Files.move(temporary, output, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } finally {
            Files.deleteIfExists(temporary);
        }
    }
}
