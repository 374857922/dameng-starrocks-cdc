package com.dm8.cdc.platform.store;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ConcurrentModificationException;
import java.util.Optional;

/** 本地 JSON 文件存储实现：先写并 fsync {@code .tmp} 文件再 {@code ATOMIC_MOVE} 替换，绝不退化为直接覆盖。 */
public final class FilePlatformStateRepository implements PlatformStateRepository {

    private final File storeFile;
    private long version;

    public FilePlatformStateRepository(File storeFile) {
        this.storeFile = storeFile;
    }

    @Override
    public synchronized Optional<StoredState> load() throws IOException {
        if (!storeFile.exists()) {
            this.version = 0L;
            return Optional.empty();
        }
        byte[] bytes = Files.readAllBytes(storeFile.toPath());
        if (this.version == 0L) {
            this.version = 1L;
        }
        return Optional.of(new StoredState(this.version, bytes));
    }

    @Override
    public synchronized long save(byte[] payload, long expectedVersion) throws IOException {
        if (expectedVersion != this.version) {
            throw new ConcurrentModificationException("本地平台配置版本冲突：期望版本 " + expectedVersion + "，当前版本 " + this.version);
        }
        Path tmp = new File(storeFile.getParentFile(), storeFile.getName() + ".tmp").toPath();
        try {
            ByteBuffer json = ByteBuffer.wrap(payload);
            try (FileChannel channel = FileChannel.open(
                    tmp, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
                while (json.hasRemaining()) {
                    channel.write(json);
                }
                channel.force(true);
            }
            Files.move(tmp, storeFile.toPath(), StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            this.version++;
            return this.version;
        } catch (IOException e) {
            try {
                Files.deleteIfExists(tmp);
            } catch (IOException cleanup) {
                e.addSuppressed(cleanup);
            }
            throw e;
        }
    }

    @Override
    public String describe() {
        return storeFile.getAbsolutePath();
    }
}
