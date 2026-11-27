package com.dm8.cdc.connector.source;

import org.apache.flink.api.connector.source.SourceSplit;

import java.io.Serializable;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Set;

/**
 * 达梦 8 FLIP-27 分片状态对象，支持全量快照「表级 + 大表主键分片级」Checkpoint 断点续传及增量 SCN 位点恢复。
 */
public class DamengSplit implements SourceSplit, Serializable {
    private static final long serialVersionUID = 2L;

    private final String splitId;
    private final boolean snapshotCompleted;
    private final long lastCommittedScn;
    /** 已完成全量快照的表集合（格式：SCHEMA.TABLE），故障重启时自动跳过 */
    private final Set<String> completedSnapshotTables;
    /** 正在进行主键分片扫描的大表标识（格式：SCHEMA.TABLE） */
    private final String inProgressTable;
    /** 正在扫描的大表已完成分片的最后一个主键值（字符串形式，重启后从 WHERE PK > ? 续传） */
    private final String lastChunkPkValue;

    public DamengSplit(String splitId, boolean snapshotCompleted, long lastCommittedScn) {
        this(splitId, snapshotCompleted, lastCommittedScn, Collections.emptySet(), null, null);
    }

    public DamengSplit(
            String splitId,
            boolean snapshotCompleted,
            long lastCommittedScn,
            Set<String> completedSnapshotTables,
            String inProgressTable,
            String lastChunkPkValue) {
        this.splitId = splitId;
        this.snapshotCompleted = snapshotCompleted;
        this.lastCommittedScn = lastCommittedScn;
        this.completedSnapshotTables = completedSnapshotTables == null
                ? Collections.emptySet()
                : Collections.unmodifiableSet(new LinkedHashSet<>(completedSnapshotTables));
        this.inProgressTable = inProgressTable;
        this.lastChunkPkValue = lastChunkPkValue;
    }

    @Override
    public String splitId() {
        return splitId;
    }

    public boolean isSnapshotCompleted() {
        return snapshotCompleted;
    }

    public long getLastCommittedScn() {
        return lastCommittedScn;
    }

    public Set<String> getCompletedSnapshotTables() {
        return completedSnapshotTables;
    }

    public String getInProgressTable() {
        return inProgressTable;
    }

    public String getLastChunkPkValue() {
        return lastChunkPkValue;
    }

    @Override
    public String toString() {
        return "DamengSplit{"
                + "splitId='"
                + splitId
                + '\''
                + ", snapshotCompleted="
                + snapshotCompleted
                + ", lastCommittedScn="
                + lastCommittedScn
                + ", completedTables="
                + completedSnapshotTables.size()
                + (inProgressTable != null
                        ? ", inProgress=" + inProgressTable + "@" + lastChunkPkValue
                        : "")
                + '}';
    }
}
