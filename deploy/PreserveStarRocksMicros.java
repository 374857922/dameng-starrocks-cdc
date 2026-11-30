import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Locale;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import java.util.jar.JarOutputStream;

/** Patches the packaged Flink CDC StarRocks connector until its timestamp formatter preserves microseconds. */
class PreserveStarRocksMicros {
    private static final String CLASS = "org/apache/flink/cdc/connectors/starrocks/sink/StarRocksUtils.class";
    private static final String SECONDS = "yyyy-MM-dd HH:mm:ss";
    private static final String MICROS = SECONDS + ".SSSSSS";

    public static void main(String[] args) throws IOException {
        Path jar = Path.of(args[0]).toAbsolutePath();
        Path temporary = Files.createTempFile(jar.getParent(), "starrocks-micros-", ".jar");
        try {
            try (JarFile source = new JarFile(jar.toFile());
                 var output = new JarOutputStream(Files.newOutputStream(temporary))) {
                if (source.getJarEntry(CLASS) == null) {
                    throw new IOException("StarRocksUtils moved, review the microsecond patch");
                }
                for (var entries = source.entries(); entries.hasMoreElements(); ) {
                    var entry = entries.nextElement();
                    String name = entry.getName();
                    if (name.toUpperCase(Locale.ROOT).matches("META-INF/[^/]+\\.(SF|RSA|DSA|EC)")) {
                        throw new IOException("Cannot patch a signed StarRocks connector");
                    }
                    var copy = new JarEntry(name);
                    copy.setTime(entry.getTime());
                    output.putNextEntry(copy);
                    try (InputStream input = source.getInputStream(entry)) {
                        if (name.equals(CLASS)) patchClass(input, output);
                        else input.transferTo(output);
                    }
                    output.closeEntry();
                }
            }
            if (Files.getFileStore(jar).supportsFileAttributeView("posix")) {
                Files.setPosixFilePermissions(temporary, Files.getPosixFilePermissions(jar));
            }
            Files.move(temporary, jar, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } finally {
            Files.deleteIfExists(temporary);
        }
    }

    private static void patchClass(InputStream input, OutputStream output) throws IOException {
        var in = new DataInputStream(input);
        var out = new DataOutputStream(output);
        int magic = in.readInt();
        if (magic != 0xcafebabe) throw new IOException("Invalid StarRocks connector class");
        out.writeInt(magic);
        out.writeInt(in.readInt()); // Minor and major class-file versions
        int count = in.readUnsignedShort();
        out.writeShort(count);
        int formats = 0;
        for (int i = 1; i < count; i++) {
            int tag = in.readUnsignedByte();
            out.writeByte(tag);
            if (tag == 1) {
                String value = in.readUTF();
                if (SECONDS.equals(value) || MICROS.equals(value)) {
                    value = MICROS;
                    formats++;
                }
                out.writeUTF(value);
                continue;
            }
            int length = switch (tag) {
                case 3, 4, 9, 10, 11, 12, 17, 18 -> 4;
                case 5, 6 -> 8;
                case 7, 8, 16, 19, 20 -> 2;
                case 15 -> 3;
                default -> throw new IOException("Unknown class-file constant tag: " + tag);
            };
            byte[] bytes = new byte[length];
            in.readFully(bytes);
            out.write(bytes);
            if (tag == 5 || tag == 6) i++; // Long/double occupy a second constant-pool slot.
        }
        if (formats != 1) throw new IOException("StarRocks timestamp formatter changed, review the microsecond patch");
        in.transferTo(out);
    }
}
