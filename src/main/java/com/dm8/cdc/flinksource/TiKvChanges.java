package com.dm8.cdc.flinksource;

import java.util.Comparator;
import java.util.HashMap;
import java.util.TreeMap;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.util.Collector;
import org.tikv.kvproto.Cdcpb.Event.LogType;
import org.tikv.kvproto.Cdcpb.Event.Row;
import org.tikv.shade.com.google.protobuf.ByteString;

/** Pending changes above the checkpoint are replayed by TiKV. A transaction can touch many keys. */
final class TiKvChanges {
    private record Version(long ts, ByteString key) {}

    private final HashMap<Version, Row> writes = new HashMap<>();
    private final TreeMap<Version, Row> commits = new TreeMap<>(Comparator.comparingLong(Version::ts)
            .thenComparing(Version::key, ByteString.unsignedLexicographicalComparator()));

    void accept(Row row, long resolvedTs) {
        switch (row.getType()) {
            case PREWRITE -> writes.put(new Version(row.getStartTs(), row.getKey()), row);
            case ROLLBACK -> writes.remove(new Version(row.getStartTs(), row.getKey()));
            case COMMITTED, COMMIT -> {
                if (row.getCommitTs() > resolvedTs) {
                    commits.put(new Version(row.getCommitTs(), row.getKey()), row);
                } else {
                    writes.remove(new Version(row.getStartTs(), row.getKey()));
                }
            }
            default -> throw new IllegalStateException("Unexpected TiKV row type: " + row.getType());
        }
    }

    long emitThrough(long resolvedTs, TiDbEventDeserializer decoder, Collector<Event> out) throws Exception {
        long lastCommit = 0;
        while (!commits.isEmpty() && commits.firstKey().ts() <= resolvedTs) {
            var commit = commits.pollFirstEntry().getValue();
            var write = writes.remove(new Version(commit.getStartTs(), commit.getKey()));
            if (commit.getType() == LogType.COMMITTED) write = commit;
            if (write == null) throw new IllegalStateException("Missing TiKV prewrite at " + commit.getStartTs());
            decoder.deserialize(write, out);
            lastCommit = commit.getCommitTs();
        }
        return lastCommit;
    }
}
