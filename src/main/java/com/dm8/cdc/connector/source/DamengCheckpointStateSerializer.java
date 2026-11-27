package com.dm8.cdc.connector.source;

import org.apache.flink.core.io.SimpleVersionedSerializer;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;

/** Versioned serializer for {@link DamengCheckpointState}. */
public class DamengCheckpointStateSerializer
        implements SimpleVersionedSerializer<DamengCheckpointState> {

    private static final int VERSION = 1;
    private final DamengSplitSerializer splitSerializer = new DamengSplitSerializer();

    @Override
    public int getVersion() {
        return VERSION;
    }

    @Override
    public byte[] serialize(DamengCheckpointState state) throws IOException {
        try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
                DataOutputStream out = new DataOutputStream(baos)) {
            out.writeBoolean(state.isSplitAssigned());
            DamengSplit split = state.getPendingSplit();
            out.writeBoolean(split != null);
            if (split != null) {
                byte[] bytes = splitSerializer.serialize(split);
                out.writeInt(bytes.length);
                out.write(bytes);
            }
            out.flush();
            return baos.toByteArray();
        }
    }

    @Override
    public DamengCheckpointState deserialize(int version, byte[] serialized) throws IOException {
        if (version != VERSION) {
            throw new IOException(
                    "Unsupported DamengCheckpointState serialization version: " + version);
        }
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(serialized))) {
            boolean splitAssigned = in.readBoolean();
            boolean hasSplit = in.readBoolean();
            DamengSplit split = null;
            if (hasSplit) {
                int len = in.readInt();
                byte[] bytes = new byte[len];
                in.readFully(bytes);
                split = splitSerializer.deserialize(splitSerializer.getVersion(), bytes);
            }
            return new DamengCheckpointState(splitAssigned, split);
        }
    }
}
