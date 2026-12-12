package com.dm8.cdc.tidb;

import static org.junit.jupiter.api.Assertions.*;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import org.apache.flink.cdc.common.event.DataChangeEvent;
import org.apache.flink.cdc.common.event.OperationType;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.types.DataTypes;
import org.junit.jupiter.api.Test;

/** Row images shaped like https://docs.pingcap.com/tidb/stable/ticdc-open-protocol/#column-type-code. */
class TiDbRowProjectionTest {
    private static final TableId NOTES = TableId.tableId("app", "notes");
    private static final TiDbRowProjection PROJECTION = new TiDbRowProjection(Map.of(
            NOTES,
            Schema.newBuilder()
                    .physicalColumn("code", DataTypes.STRING().notNull())
                    .physicalColumn("title", DataTypes.STRING())
                    .physicalColumn("body", DataTypes.STRING())
                    .physicalColumn("amount", DataTypes.DECIMAL(10, 2))
                    .primaryKey("code")
                    .build()));

    @Test
    void textColumnsAreBase64DecodedAsUtf8AndVarcharIsTakenVerbatim() throws IOException {
        // Values from the official example: "5rWL6K+VdGV4dA==" is Base64 of UTF-8 "测试text".
        var row = row("{\"u\":{"
                + "\"code\":{\"t\":252,\"h\":true,\"f\":10,\"v\":\"5rWL6K+VdGV4dA==\"},"
                + "\"title\":{\"t\":15,\"f\":64,\"v\":\"标题\"},"
                + "\"body\":{\"t\":251,\"f\":64,\"v\":\"" + base64("长文本 longtext") + "\"},"
                + "\"amount\":{\"t\":246,\"f\":65,\"v\":\"129012.12\"}}}");

        var event = (DataChangeEvent) PROJECTION.convert(row).get(0);

        assertEquals(OperationType.INSERT, event.op());
        assertEquals("测试text", event.after().getString(0).toString());
        assertEquals("标题", event.after().getString(1).toString());
        assertEquals("长文本 longtext", event.after().getString(2).toString());
        assertEquals(
                "129012.12", event.after().getDecimal(3, 10, 2).toBigDecimal().toPlainString());
        assertEquals(
                List.of(new TiDbReadProgress.RowKey(new TiDbReadProgress.Table("app", "notes"), "6:测试text")),
                PROJECTION.keys(row));
    }

    @Test
    void textPrimaryKeyIsDecodedForDeleteKeysAndPkChangeDetection() throws IOException {
        var update = row("{\"u\":{\"code\":{\"t\":249,\"h\":true,\"f\":10,\"v\":\"" + base64("b") + "\"},"
                + "\"title\":{\"t\":15,\"f\":64,\"v\":\"x\"},\"body\":{\"t\":252,\"f\":64,\"v\":null},"
                + "\"amount\":{\"t\":246,\"f\":65,\"v\":null}},"
                + "\"p\":{\"code\":{\"t\":249,\"h\":true,\"f\":10,\"v\":\"" + base64("a") + "\"}}}");

        var events = PROJECTION.convert(update).stream()
                .map(DataChangeEvent.class::cast)
                .toList();

        assertEquals(
                List.of(OperationType.DELETE, OperationType.INSERT),
                events.stream().map(DataChangeEvent::op).toList());
        assertEquals("a", events.get(0).before().getString(0).toString());
        assertEquals("b", events.get(1).after().getString(0).toString());
        var table = new TiDbReadProgress.Table("app", "notes");
        assertEquals(
                List.of(new TiDbReadProgress.RowKey(table, "1:a"), new TiDbReadProgress.RowKey(table, "1:b")),
                PROJECTION.keys(update));
    }

    @Test
    void binaryFlaggedOrMalformedTextValuesAreRejected() throws IOException {
        var binary = row("{\"u\":{\"code\":{\"t\":252,\"h\":true,\"f\":11,\"v\":\"" + base64("k") + "\"}}}");
        assertThrows(IllegalArgumentException.class, () -> PROJECTION.keys(binary));

        var notBase64 = row("{\"u\":{\"code\":{\"t\":15,\"h\":true,\"f\":10,\"v\":\"k\"},"
                + "\"title\":{\"t\":15,\"f\":64,\"v\":\"x\"},\"body\":{\"t\":252,\"f\":64,\"v\":\"%%%\"},"
                + "\"amount\":{\"t\":246,\"f\":65,\"v\":null}}}");
        assertThrows(IllegalArgumentException.class, () -> PROJECTION.convert(notBase64));

        var invalidUtf8 = row("{\"u\":{\"code\":{\"t\":15,\"h\":true,\"f\":10,\"v\":\"k\"},"
                + "\"title\":{\"t\":15,\"f\":64,\"v\":\"x\"},\"body\":{\"t\":252,\"f\":64,\"v\":\""
                + Base64.getEncoder().encodeToString(new byte[] {(byte) 0xC3, 0x28}) + "\"},"
                + "\"amount\":{\"t\":246,\"f\":65,\"v\":null}}}");
        assertThrows(IllegalArgumentException.class, () -> PROJECTION.convert(invalidUtf8));
    }

    private static String base64(String text) {
        return Base64.getEncoder().encodeToString(text.getBytes(StandardCharsets.UTF_8));
    }

    private static TiCdcOpenProtocol.Row row(String value) throws IOException {
        var events = TiCdcOpenProtocol.decode(
                framed(true, "{\"ts\":415508881418485761,\"scm\":\"app\",\"tbl\":\"notes\",\"t\":1}"),
                framed(false, value));
        var row = assertInstanceOf(TiCdcOpenProtocol.Row.class, events.get(0));
        assertEquals(new BigInteger("415508881418485761"), row.tso());
        return row;
    }

    private static byte[] framed(boolean key, String... frames) throws IOException {
        var bytes = new ByteArrayOutputStream();
        try (var writer = new DataOutputStream(bytes)) {
            if (key) writer.writeLong(1);
            for (String frame : frames) {
                byte[] body = frame.getBytes(StandardCharsets.UTF_8);
                writer.writeLong(body.length);
                writer.write(body);
            }
        }
        return bytes.toByteArray();
    }
}
