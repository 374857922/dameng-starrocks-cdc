package com.dm8.cdc.platform.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.sql.SQLException;
import java.sql.Timestamp;

import static org.junit.jupiter.api.Assertions.*;

class StarRocksResyncLoadTest {
    @Test
    void confirmsOnlyCompleteSuccessfulReceiptAndPreservesMicroseconds() throws Exception {
        var mapper = new ObjectMapper();
        var receipt = mapper.createObjectNode().put("Status", "Success")
                .put("NumberTotalRows", 7).put("NumberLoadedRows", 7)
                .put("NumberFilteredRows", 0).put("NumberUnselectedRows", 0);
        assertTrue(StarRocksResyncLoad.confirmed(receipt, 7));
        assertFalse(StarRocksResyncLoad.confirmed(receipt, 8));
        receipt.put("NumberFilteredRows", 1);
        assertFalse(StarRocksResyncLoad.confirmed(receipt, 7));
        receipt.put("NumberFilteredRows", 0).put("Status", "Publish Timeout");
        assertFalse(StarRocksResyncLoad.confirmed(receipt, 7));
        assertEquals("2026-11-30 12:00:00.123456",
                StarRocksResyncLoad.value(Timestamp.valueOf("2026-11-30 12:00:00.123456")));
        assertThrows(IllegalArgumentException.class, () -> StarRocksResyncLoad.value(new byte[]{1}));
    }

    @Test
    void neverForwardsCredentialsToDifferentHostSchemeOrApiPath() throws Exception {
        var endpoint = URI.create("https://fe.example:8030/api/db/orders/_stream_load");
        var redirect = "https://fe.example:8040/api/db/orders/_stream_load";
        assertEquals(URI.create(redirect), StarRocksResyncLoad.safeRedirect(endpoint, redirect));
        assertThrows(SQLException.class, () -> StarRocksResyncLoad.safeRedirect(endpoint, redirect.replace("fe.example", "other.example")));
        assertThrows(SQLException.class, () -> StarRocksResyncLoad.safeRedirect(endpoint, redirect.replace("https", "http")));
        assertThrows(SQLException.class, () -> StarRocksResyncLoad.safeRedirect(endpoint, redirect.replace("/orders/", "/products/")));
    }
}
