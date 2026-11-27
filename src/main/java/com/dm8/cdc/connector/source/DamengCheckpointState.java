package com.dm8.cdc.connector.source;

import java.io.Serializable;

/** Checkpoint state for {@link DamengSplitEnumerator}. */
public class DamengCheckpointState implements Serializable {
    private static final long serialVersionUID = 1L;

    private final boolean splitAssigned;
    private final DamengSplit pendingSplit;

    public DamengCheckpointState(boolean splitAssigned, DamengSplit pendingSplit) {
        this.splitAssigned = splitAssigned;
        this.pendingSplit = pendingSplit;
    }

    public boolean isSplitAssigned() {
        return splitAssigned;
    }

    public DamengSplit getPendingSplit() {
        return pendingSplit;
    }
}
