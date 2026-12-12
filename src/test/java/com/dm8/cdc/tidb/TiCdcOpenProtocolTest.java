package com.dm8.cdc.tidb;

import static org.junit.jupiter.api.Assertions.*;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import org.junit.jupiter.api.Test;

class TiCdcOpenProtocolTest {
    @Test
    void decodesMixedBatchWithoutLosingPrecision() throws IOException {
        byte[] key = framed(true, rowKey(), rowKey(), "{\"ts\":18446744073709551615,\"t\":3}");
        byte[] value = framed(
                false,
                "{\"u\":{\"id\":{\"t\":8,\"h\":true,\"v\":18446744073709551615}}}",
                "{\"d\":{\"id\":{\"t\":8,\"h\":true,\"v\":18446744073709551615}}}",
                "");
        var events = TiCdcOpenProtocol.decode(key, value);
        var insert = assertInstanceOf(TiCdcOpenProtocol.Row.class, events.get(0));
        assertEquals(
                "18446744073709551615",
                insert.after().get("id").value().bigIntegerValue().toString());
        assertEquals(TiCdcOpenProtocol.Operation.DELETE, ((TiCdcOpenProtocol.Row) events.get(1)).operation());
        assertEquals(
                "18446744073709551615",
                assertInstanceOf(TiCdcOpenProtocol.Resolved.class, events.get(2))
                        .tso()
                        .toString());
    }

    @Test
    void rejectsTruncationAndUnsupportedVersion() throws IOException {
        byte[] key = framed(true, rowKey());
        byte[] value = framed(false, "{\"u\":{\"id\":{\"t\":3,\"v\":null}}}");
        assertThrows(IOException.class, () -> TiCdcOpenProtocol.decode(key, Arrays.copyOf(value, value.length - 1)));
        key[7] = 2;
        assertThrows(IOException.class, () -> TiCdcOpenProtocol.decode(key, value));
    }

    private static String rowKey() {
        return "{\"ts\":123,\"scm\":\"app\",\"tbl\":\"orders\",\"t\":1}";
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
