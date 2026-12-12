package com.dm8.cdc.platform.service;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import org.junit.jupiter.api.Test;

class EmbeddedAdmissionTest {
    @Test
    void admissionAccountsForExistingJobsAndParallelism() {
        long gib = 1024L * 1024 * 1024;
        assertDoesNotThrow(() -> EmbeddedAdmission.require(1, List.of(), gib, 4, 512));
        assertThrows(IllegalStateException.class, () -> EmbeddedAdmission.require(1, List.of(1), gib, 4, 512));
        assertDoesNotThrow(() -> EmbeddedAdmission.require(1, List.of(1), 2 * gib, 4, 512));
        assertThrows(IllegalStateException.class, () -> EmbeddedAdmission.require(4, List.of(1, 1), 2 * gib, 4, 512));
        assertThrows(IllegalStateException.class, () -> EmbeddedAdmission.require(1, List.of(1), 4 * gib, 1, 512));
        assertThrows(IllegalArgumentException.class, () -> EmbeddedAdmission.require(33, List.of(), 4 * gib, 4, 512));
    }
}
