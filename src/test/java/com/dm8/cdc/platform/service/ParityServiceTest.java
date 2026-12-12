package com.dm8.cdc.platform.service;

import static org.junit.jupiter.api.Assertions.*;

import java.math.BigDecimal;
import java.util.List;
import javax.sql.rowset.serial.SerialBlob;
import javax.sql.rowset.serial.SerialClob;
import org.junit.jupiter.api.Test;

class ParityServiceTest {
    @Test
    void typedFieldHashNormalizesLobsAndDecimals() throws Exception {
        String value = "中文🌍".repeat(5000);
        byte[] bytes = {0, -1, 12};
        assertArrayEquals(ParityService.fieldHash(value), ParityService.fieldHash(new SerialClob(value.toCharArray())));
        assertArrayEquals(ParityService.fieldHash(bytes), ParityService.fieldHash(new SerialBlob(bytes)));
        assertArrayEquals(ParityService.fieldHash(new BigDecimal("1.000")), ParityService.fieldHash(1));
        assertFalse(java.util.Arrays.equals(ParityService.fieldHash(null), ParityService.fieldHash("")));
        assertFalse(java.util.Arrays.equals(ParityService.fieldHash("a"), ParityService.fieldHash(new byte[] {97})));
    }

    @Test
    void keysRoundTripWithExactNumericAndStringOrdering() {
        var kinds = List.of(ParityService.KeyKind.TEXT, ParityService.KeyKind.NUMBER);
        var key = ParityService.Key.parse("[\"中文\",\"1.20\"]", kinds);
        assertEquals("[\"中文\",\"1.2\"]", key.token());
        assertEquals(0, key.compareTo(ParityService.Key.parse(key.token(), kinds)));
        var number = ParityService.Key.parse("-123.40", List.of(ParityService.KeyKind.NUMBER));
        assertEquals("-123.4", number.token());
        assertTrue(ParityService.Key.parse("[\"A\",\"10\"]", kinds)
                        .compareTo(ParityService.Key.parse("[\"z\",\"2\"]", kinds))
                < 0);
        assertThrows(IllegalArgumentException.class, () -> ParityService.Key.parse("[\"A\",1]", kinds));
        assertThrows(
                IllegalArgumentException.class,
                () -> ParityService.Key.parse("1 OR 1=1", List.of(ParityService.KeyKind.NUMBER)));
    }
}
