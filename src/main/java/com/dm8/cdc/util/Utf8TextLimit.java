package com.dm8.cdc.util;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.Reader;
import java.io.StringReader;
import java.io.UncheckedIOException;

/** Shared text projection for synchronization and reconciliation. */
public final class Utf8TextLimit {
    public static final int STARROCKS_MAX_BYTES = 1_048_576;

    private Utf8TextLimit() {}

    public record Prefix(String text, boolean truncated) {}

    public static Prefix prefix(String value, long maxBytes) {
        try {
            return prefix(new StringReader(value), maxBytes);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Reads only the retained prefix and at most one additional Unicode code point. */
    public static Prefix prefix(Reader reader, long maxBytes) throws IOException {
        var input = new BufferedReader(reader);
        var result = new StringBuilder();
        long bytes = 0;
        for (int first; (first = input.read()) != -1; ) {
            int codePoint = first;
            if (Character.isHighSurrogate((char) first)) {
                input.mark(1);
                int second = input.read();
                if (second != -1 && Character.isLowSurrogate((char) second)) {
                    codePoint = Character.toCodePoint((char) first, (char) second);
                } else if (second != -1) {
                    input.reset();
                }
            }
            int width = codePoint < 0x80 ? 1 : codePoint < 0x800 ? 2 : codePoint < 0x10000 ? 3 : 4;
            if (width > maxBytes - bytes) return new Prefix(result.toString(), true);
            bytes += width;
            result.appendCodePoint(codePoint);
        }
        return new Prefix(result.toString(), false);
    }
}
