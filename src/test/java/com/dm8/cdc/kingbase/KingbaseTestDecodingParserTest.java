package com.dm8.cdc.kingbase;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class KingbaseTestDecodingParserTest {

    @Test
    void testParseInsertUpdateDelete() {
        KingbaseTestDecodingParser.DecodedChange ins =
                KingbaseTestDecodingParser.parseLine(
                        "table public.t_user: INSERT: id[bigint]:101 name[character varying]:'张三''s 测试' note[text]:null");
        assertNotNull(ins);
        assertEquals("public", ins.schema);
        assertEquals("t_user", ins.table);
        assertEquals("INSERT", ins.op);
        assertEquals("101", ins.after.get("id"));
        assertEquals("张三's 测试", ins.after.get("name"));
        assertNull(ins.after.get("note"));

        KingbaseTestDecodingParser.DecodedChange upd =
                KingbaseTestDecodingParser.parseLine(
                        "table public.t_user: UPDATE: old-key: id[bigint]:101 new-tuple: id[bigint]:101 name[character varying]:'李四'");
        assertNotNull(upd);
        assertEquals("UPDATE", upd.op);
        assertEquals("101", upd.before.get("id"));
        assertEquals("李四", upd.after.get("name"));

        KingbaseTestDecodingParser.DecodedChange del =
                KingbaseTestDecodingParser.parseLine("table \"MySchema\".\"T_ORDER\": DELETE: id[bigint]:101");
        assertNotNull(del);
        assertEquals("MySchema", del.schema);
        assertEquals("T_ORDER", del.table);
        assertEquals("DELETE", del.op);
        assertEquals("101", del.before.get("id"));
    }
}
