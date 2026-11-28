package com.dm8.cdc.tidb;

import org.apache.flink.api.connector.source.SourceSplit;
import org.apache.flink.core.io.SimpleVersionedSerializer;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Objects;

/** State of the single Kafka partition, bound to the immutable handoff identity. */
record TiDbSourceSplit(String handoffId, TiDbReadProgress.Snapshot progress) implements SourceSplit {
    TiDbSourceSplit {
        Objects.requireNonNull(handoffId);
        Objects.requireNonNull(progress);
    }

    @Override
    public String splitId() {
        return handoffId;
    }

    static final class Serializer implements SimpleVersionedSerializer<TiDbSourceSplit> {
        private static final int VERSION = 1;
        private static final int MIN_ENTRY_BYTES = 3 * Integer.BYTES + Long.BYTES;

        @Override
        public int getVersion() {
            return VERSION;
        }

        @Override
        public byte[] serialize(TiDbSourceSplit split) throws IOException {
            var buffer = new ByteArrayOutputStream();
            try (var out = new DataOutputStream(buffer)) {
                writeString(out, split.handoffId());
                var progress = split.progress();
                out.writeLong(progress.nextOffset());
                out.writeLong(unsignedBits(progress.resolved()));
                out.writeInt(progress.latest().size());
                for (var entry : progress.latest().entrySet()) {
                    var key = entry.getKey();
                    writeString(out, key.table().schema());
                    writeString(out, key.table().name());
                    writeString(out, key.canonicalPrimaryKey());
                    out.writeLong(unsignedBits(entry.getValue()));
                }
            }
            return buffer.toByteArray();
        }

        @Override
        public TiDbSourceSplit deserialize(int version, byte[] bytes) throws IOException {
            if (version != VERSION) throw new IOException("Unsupported TiDB split version: " + version);
            try (var in = new DataInputStream(new ByteArrayInputStream(bytes))) {
                String handoff = readString(in);
                long offset = in.readLong();
                BigInteger resolved = readUnsigned(in);
                int count = in.readInt();
                if (handoff.isBlank() || offset < 0 || count < 0 || count > in.available() / MIN_ENTRY_BYTES) {
                    throw new IOException("Invalid TiDB split state");
                }
                var latest = new HashMap<TiDbReadProgress.RowKey, BigInteger>();
                for (int i = 0; i < count; i++) {
                    var table = new TiDbReadProgress.Table(readString(in), readString(in));
                    var key = new TiDbReadProgress.RowKey(table, readString(in));
                    BigInteger tso = readUnsigned(in);
                    if (latest.putIfAbsent(key, tso) != null || tso.compareTo(resolved) < 0) {
                        throw new IOException("Invalid TiDB deduplication state");
                    }
                }
                if (in.available() != 0) throw new IOException("Unexpected trailing TiDB split data");
                return new TiDbSourceSplit(handoff, new TiDbReadProgress.Snapshot(offset, resolved, latest));
            }
        }

        private static void writeString(DataOutputStream out, String value) throws IOException {
            byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
            out.writeInt(bytes.length);
            out.write(bytes);
        }

        private static String readString(DataInputStream in) throws IOException {
            int size = in.readInt();
            if (size < 0 || size > in.available()) throw new IOException("Invalid TiDB split string length");
            return new String(in.readNBytes(size), StandardCharsets.UTF_8);
        }

        private static long unsignedBits(BigInteger value) throws IOException {
            if (value.signum() < 0 || value.bitLength() > Long.SIZE) {
                throw new IOException("TiDB timestamp outside unsigned 64-bit range");
            }
            return value.longValue();
        }

        private static BigInteger readUnsigned(DataInputStream in) throws IOException {
            return new BigInteger(Long.toUnsignedString(in.readLong()));
        }
    }
}
