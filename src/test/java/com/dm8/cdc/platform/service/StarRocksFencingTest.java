package com.dm8.cdc.platform.service;

import static org.junit.jupiter.api.Assertions.*;

import java.util.UUID;
import org.junit.jupiter.api.Test;

class StarRocksFencingTest {

    @Test
    void labelPrefixAndBatchLabelAreDeterministicAndBounded() {
        String taskId = "task-dm8-to-starrocks-001";
        String prefix = StarRocksFencing.labelPrefix(taskId, 7L, "a1b2c3d4");
        assertTrue(prefix.startsWith("dsp_"));
        assertTrue(prefix.contains("_e7_a1b2c3d4"));

        var parsed = StarRocksFencing.parseLabel(prefix).orElseThrow();
        assertEquals(StarRocksFencing.taskHash(taskId), parsed.taskHash());
        assertEquals(7L, parsed.epoch());
        assertEquals("a1b2c3d4", parsed.runId());

        var fence = new StarRocksFencing.Fence(StarRocksFencing.leaseKey(taskId), UUID.randomUUID(), 7L, prefix);
        String batchLabel = fence.batchLabel(42L);
        assertEquals(prefix + "_42", batchLabel);
        assertTrue(batchLabel.length() <= 128);
        assertEquals(7L, StarRocksFencing.parseLabel(batchLabel).orElseThrow().epoch());
    }

    @Test
    void identifiesStaleLabelsOnlyForSameTaskAndOlderEpoch() {
        String taskA = "task-A";
        String taskB = "task-B";
        String oldA = StarRocksFencing.labelPrefix(taskA, 2L, "00000001") + "_99";
        String curA = StarRocksFencing.labelPrefix(taskA, 3L, "00000002") + "_1";
        String oldB = StarRocksFencing.labelPrefix(taskB, 1L, "00000003") + "_5";

        assertTrue(StarRocksFencing.isStaleLabel(taskA, 3L, oldA));
        assertFalse(StarRocksFencing.isStaleLabel(taskA, 3L, curA));
        assertFalse(StarRocksFencing.isStaleLabel(taskA, 3L, oldB));
        assertFalse(StarRocksFencing.isStaleLabel(taskA, 3L, "unrelated_label"));
    }

    @Test
    void buildsSafeCancelAndInspectSqlAndRejectsInjection() {
        String taskId = "task-orders";
        String hash = StarRocksFencing.taskHash(taskId);
        assertEquals(
                "CANCEL LOAD FROM `ods_prod` WHERE LABEL LIKE 'dsp_" + hash + "_e4_%'",
                StarRocksFencing.buildCancelStaleLoadSql("ods_prod", taskId, 4L));

        String prefix = StarRocksFencing.labelPrefix(taskId, 5L, "deadbeef");
        assertEquals(
                "SHOW LOAD FROM `ods_prod` WHERE LABEL LIKE '" + prefix + "%'",
                StarRocksFencing.buildInspectLoadSql("ods_prod", prefix));

        assertThrows(
                IllegalArgumentException.class,
                () -> StarRocksFencing.buildCancelStaleLoadSql("ods; DROP TABLE t", taskId, 4L));
        assertThrows(
                IllegalArgumentException.class,
                () -> StarRocksFencing.buildInspectLoadSql("ods_prod", "dsp_bad' OR 1=1--"));
        assertThrows(IllegalArgumentException.class, () -> StarRocksFencing.labelPrefix(taskId, 0L, "deadbeef"));
        assertThrows(IllegalArgumentException.class, () -> StarRocksFencing.labelPrefix(taskId, 1L, "INVALID!"));
    }
}
