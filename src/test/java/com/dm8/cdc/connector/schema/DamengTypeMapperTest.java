package com.dm8.cdc.connector.schema;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Instant;
import org.apache.flink.cdc.common.data.LocalZonedTimestampData;
import org.apache.flink.cdc.common.types.DataTypes;
import org.junit.jupiter.api.Test;

class DamengTypeMapperTest {
    @Test
    void mapsZonedTemporalTypesWithoutDroppingTheOffset() {
        assertEquals(DataTypes.TIME(3), DamengTypeMapper.toFlinkDataType("TIME", null, null, 3, true));
        assertEquals(DataTypes.STRING(), DamengTypeMapper.toFlinkDataType("TIME WITH TIME ZONE", null, null, 3, true));
        assertEquals(DataTypes.TIMESTAMP(6), DamengTypeMapper.toFlinkDataType("DATETIME", null, null, 6, true));
        assertEquals(
                DataTypes.TIMESTAMP_LTZ(6).notNull(),
                DamengTypeMapper.toFlinkDataType("TIMESTAMP WITH TIME ZONE", null, null, 6, false));
        assertEquals(
                DataTypes.TIMESTAMP_LTZ(3),
                DamengTypeMapper.toFlinkDataType("TIMESTAMP WITH LOCAL TIME ZONE", null, null, 3, true));
        var value = assertInstanceOf(
                LocalZonedTimestampData.class,
                DamengTypeMapper.convertValue("2024-01-02T03:04:05+08:00", DataTypes.TIMESTAMP_LTZ(6)));
        assertEquals(Instant.parse("2024-01-01T19:04:05Z"), value.toInstant());
    }

    @Test
    void listsOnlyTypesTheDebeziumProjectionConverts() {
        assertTrue(DamengTypeMapper.isDebeziumSupported("timestamp(6)"));
        assertTrue(DamengTypeMapper.isDebeziumSupported("CLOB"));
        assertTrue(DamengTypeMapper.isDebeziumSupported("TIME WITH TIME ZONE"));
        assertFalse(DamengTypeMapper.isDebeziumSupported("INTERVAL DAY TO SECOND"));
        assertFalse(DamengTypeMapper.isDebeziumSupported("BFILE"));
        assertFalse(DamengTypeMapper.isDebeziumSupported("ROWID"));
        assertFalse(DamengTypeMapper.isDebeziumSupported("TIMESTAMP WITH TIME ZONE"));
        assertFalse(DamengTypeMapper.isDebeziumSupported("TIMESTAMP(6) WITH TIME ZONE"));
        assertFalse(DamengTypeMapper.isDebeziumSupported("DATETIME WITH TIME ZONE"));
        assertFalse(DamengTypeMapper.isDebeziumSupported("TIMESTAMP(6) WITH LOCAL TIME ZONE"));
        assertFalse(DamengTypeMapper.isDebeziumSupported(null));
    }
}
