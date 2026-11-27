package com.dm8.cdc.connector.source;

import org.apache.flink.core.io.SimpleVersionedSerializer;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.LinkedHashSet;
import java.util.Set;

/** {@link DamengSplit} 版本化序列化器（v2 支持大表分片断点续传，同时向前兼容 v1 历史 Checkpoint）。 */
public class DamengSplitSerializer implements SimpleVersionedSerializer<DamengSplit> {

    private static final int VERSION = 2;

    @Override
    public int getVersion() {
        return VERSION;
    }

    @Override
    public byte[] serialize(DamengSplit split) throws IOException {
        try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
                DataOutputStream out = new DataOutputStream(baos)) {
            out.writeUTF(split.splitId());
            out.writeBoolean(split.isSnapshotCompleted());
            out.writeLong(split.getLastCommittedScn());

            Set<String> completed = split.getCompletedSnapshotTables();
            out.writeInt(completed.size());
            for (String tbl : completed) {
                out.writeUTF(tbl);
            }
            out.writeBoolean(split.getInProgressTable() != null);
            if (split.getInProgressTable() != null) {
                out.writeUTF(split.getInProgressTable());
            }
            out.writeBoolean(split.getLastChunkPkValue() != null);
            if (split.getLastChunkPkValue() != null) {
                out.writeUTF(split.getLastChunkPkValue());
            }
            out.flush();
            return baos.toByteArray();
        }
    }

    @Override
    public DamengSplit deserialize(int version, byte[] serialized) throws IOException {
        if (version != 1 && version != VERSION) {
            throw new IOException("Unsupported DamengSplit serialization version: " + version);
        }
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(serialized))) {
            String splitId = in.readUTF();
            boolean snapshotCompleted = in.readBoolean();
            long lastCommittedScn = in.readLong();
            if (version == 1) {
                return new DamengSplit(splitId, snapshotCompleted, lastCommittedScn);
            }
            int completedCount = in.readInt();
            Set<String> completed = new LinkedHashSet<>();
            for (int i = 0; i < completedCount; i++) {
                completed.add(in.readUTF());
            }
            String inProgressTable = in.readBoolean() ? in.readUTF() : null;
            String lastChunkPkValue = in.readBoolean() ? in.readUTF() : null;
            return new DamengSplit(
                    splitId,
                    snapshotCompleted,
                    lastCommittedScn,
                    completed,
                    inProgressTable,
                    lastChunkPkValue);
        }
    }
}
