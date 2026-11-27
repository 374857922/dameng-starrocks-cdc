package com.dm8.cdc.connector.source;

import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

/**
 * 达梦 8 单分片（Single-Split）枚举器。
 *
 * <p>
 * 设计原因：采用单分片顺序下发所有表的 SchemaChangeEvent 与 DataChangeEvent，
 * 保证全局事件有序性，与 Flink CDC 3.x 默认
 * SchemaOperator（{@code isParallelMetadataSource=false}）完全兼容。
 */
public class DamengSplitEnumerator
        implements SplitEnumerator<DamengSplit, DamengCheckpointState> {

    private static final Logger LOG = LoggerFactory.getLogger(DamengSplitEnumerator.class);
    private static final String DEFAULT_SPLIT_ID = "dm8-logminer-split-0";

    private final SplitEnumeratorContext<DamengSplit> context;
    private boolean splitAssigned;
    private DamengSplit pendingSplit;

    public DamengSplitEnumerator(
            SplitEnumeratorContext<DamengSplit> context, DamengCheckpointState restoredState) {
        this.context = context;
        if (restoredState != null) {
            this.splitAssigned = restoredState.isSplitAssigned();
            this.pendingSplit = restoredState.getPendingSplit();
        } else {
            this.splitAssigned = false;
            this.pendingSplit = new DamengSplit(DEFAULT_SPLIT_ID, false, -1L);
        }
    }

    @Override
    public void start() {
        LOG.info(
                "Started DamengSplitEnumerator (splitAssigned={}, pendingSplit={})",
                splitAssigned,
                pendingSplit);
    }

    @Override
    public void handleSplitRequest(int subtaskId, String requesterHostname) {
        assignIfReady(subtaskId);
    }

    @Override
    public void addSplitsBack(List<DamengSplit> splits, int subtaskId) {
        if (!splits.isEmpty()) {
            this.pendingSplit = splits.get(0);
            this.splitAssigned = false;
            LOG.info("Received split back from subtask {}: {}", subtaskId, pendingSplit);
        }
    }

    @Override
    public void addReader(int subtaskId) {
        assignIfReady(subtaskId);
    }

    private void assignIfReady(int subtaskId) {
        if (!splitAssigned && pendingSplit != null && subtaskId == 0) {
            LOG.info("Assigning {} to subtask {}", pendingSplit, subtaskId);
            context.assignSplit(pendingSplit, subtaskId);
            this.splitAssigned = true;
            this.pendingSplit = null;
        }
    }

    @Override
    public DamengCheckpointState snapshotState(long checkpointId) {
        return new DamengCheckpointState(splitAssigned, pendingSplit);
    }

    @Override
    public void close() {
        // No external resources held by enumerator
    }
}
