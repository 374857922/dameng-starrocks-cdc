package com.dm8.cdc.platform.service;

import static org.junit.jupiter.api.Assertions.*;

import com.dm8.cdc.platform.model.PlatformModels.DataSourceConfig;
import com.dm8.cdc.platform.store.PlatformStore;
import com.fasterxml.jackson.databind.JsonNode;
import java.io.*;
import java.nio.file.Path;
import java.sql.*;
import java.util.*;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;

class TiDbMirrorTest {
    @TempDir
    Path root;

    @Test
    void safeBoundaries() {
        assertThrows(IllegalArgumentException.class, () -> TiDbMirrorSql.table("db.table;drop"));
        var args = new ArrayList<Object>();
        assertEquals(
                "((`a`<?) OR (`a`=? AND `b`<=?))",
                TiDbMirrorSql.bound(List.of("a", "b"), List.of("x", "y"), true, args));
        assertEquals(List.of("x", "x", "y"), args);
    }

    static JsonNode run(TiDbMirrorService s, String id, String op) throws Exception {
        s.action(id, op);
        for (int i = 0; i < 300; i++) {
            JsonNode job = ((JsonNode) s.list()).get(0);
            if (!job.get("status").asText().equals("RUNNING")) {
                assertEquals("SUCCESS", job.get("status").asText(), job.toString());
                return job;
            }
            Thread.sleep(50);
        }
        throw new AssertionError("timeout");
    }

    static String value(Statement s, String q) throws Exception {
        try (var r = s.executeQuery(q)) {
            assertTrue(r.next());
            return r.getString(1);
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "DSP_TEST_TIDB_PORT", matches = "[0-9]+")
    void dockerMirror() throws Exception {
        var ds = new DataSourceConfig();
        ds.host = "127.0.0.1";
        ds.port = Integer.parseInt(System.getenv("DSP_TEST_TIDB_PORT"));
        ds.type = "tidb";
        ds.username = "root";
        ds.databaseName = "test";
        ds.password = "";
        String suffix = UUID.randomUUID().toString().replace("-", "").substring(0, 10);
        String a = "src_" + suffix, b = "dst_" + suffix;
        try (var c = TiDbMirrorService.connect(ds);
                var s = c.createStatement()) {
            s.execute("create database " + a);
            s.execute("create database " + b);
            try {
                ds.databaseName = a;
                var store = new PlatformStore(root.toFile(), "Test-Password-12345!", null);
                store.saveDataSource(ds);
                String src = a + ".orders", dst = b + ".renamed";
                s.execute(
                        "create table " + src + "(region varchar(10),id int,note varchar(30),primary key(region,id))");
                s.execute("create table " + dst
                        + "(region varchar(10),id int,memo varchar(40),tag varchar(10),primary key(region,id))");
                String task;
                try (var svc = new TiDbMirrorService(root, store)) {
                    var input =
                            new TiDbMirrorService.Input(ds.id, b, List.of("orders"), 30, 2, 0, 120, "REPORT", "", null);
                    assertThrows(IllegalArgumentException.class, () -> svc.configure("preview", input));
                    String ddl = (String) ((Map<?, ?>) svc.configure("ddl", input)).get("sql");
                    for (String sql : ddl.split(";")) s.execute(sql);
                    String xlsx = (String) ((Map<?, ?>) svc.configure("export", input)).get("workbook");
                    try (var book = new XSSFWorkbook(
                                    new ByteArrayInputStream(Base64.getDecoder().decode(xlsx)));
                            var out = new ByteArrayOutputStream()) {
                        book.getSheetAt(0).getRow(1).getCell(1).setCellValue(dst);
                        for (var row : book.getSheetAt(1))
                            if (row.getCell(1).getStringCellValue().equals("note"))
                                row.getCell(4).setCellValue("memo");
                        book.write(out);
                        xlsx = Base64.getEncoder().encodeToString(out.toByteArray());
                    }
                    var mapped = new TiDbMirrorService.Input(
                            ds.id,
                            b,
                            List.of("orders"),
                            30,
                            2,
                            0,
                            120,
                            "REPORT",
                            xlsx,
                            Map.of("orders", Map.of("tag", "test")));
                    svc.configure("preview", mapped);
                    svc.configure("tasks", mapped);
                    assertThrows(IllegalArgumentException.class, () -> svc.configure("tasks", mapped));
                    task = ((JsonNode) svc.list()).get(0).get("id").asText();
                    s.execute("insert into " + src + "(region,id,note) values "
                            + java.util.stream.IntStream.range(0, 12)
                                    .mapToObj(i -> "('cn'," + i + ",'a')")
                                    .collect(java.util.stream.Collectors.joining(",")));
                    run(svc, task, "run");
                    assertEquals("12", value(s, "select count(*) from " + dst));
                }
                try (var svc = new TiDbMirrorService(root, store)) {
                    String old = value(s, "select sync_update_time from " + src + " where id=1");
                    s.execute("update " + src + " set note='updated' where id=1");
                    assertNotEquals(old, value(s, "select sync_update_time from " + src + " where id=1"));
                    s.execute("delete from " + src + " where id=2");
                    s.execute("insert into " + src + "(region,id,note) values ('us',1,NULL)");
                    var job = run(svc, task, "run");
                    assertFalse(job.get("watermark").isNull());
                    assertEquals("test", value(s, "select tag from " + dst + " where region='cn' and id=1"));
                    s.execute("update " + dst + " set memo='wrong' where id=0");
                    assertEquals(1, run(svc, task, "audit").get("drift").asInt());
                    assertEquals("wrong", value(s, "select memo from " + dst + " where id=0"));
                    run(svc, task, "repair");
                    assertEquals("a", value(s, "select memo from " + dst + " where id=0"));
                    assertEquals("updated", value(s, "select memo from " + dst + " where region='cn' and id=1"));
                    assertEquals("13", value(s, "select count(*) from " + dst));
                    assertEquals(1, run(svc, task, "audit").get("missing").asInt());
                    var row = new TiDbMapping.Row(
                            src,
                            dst,
                            List.of("region", "id"),
                            Map.of("region", "region", "id", "id", "note", "memo"),
                            List.of());
                    var engine = new TiDbMirrorSql(c, row);
                    var first = engine.reconcile(c, List.of(), true);
                    assertEquals(0, first.deleted());
                    assertEquals(
                            1, engine.reconcile(c, first.candidates(), true).deleted());
                    assertEquals(0, engine.drift(c));
                    s.execute("update " + src + " set note='scheduled' where id=0");
                    svc.start();
                    svc.action(task, "resume");
                    assertThrows(IllegalStateException.class, () -> svc.requireIdle(ds.id));
                    for (int i = 0; i < 100; i++) {
                        if ("SUCCESS"
                                .equals(((JsonNode) svc.list())
                                        .get(0)
                                        .get("status")
                                        .asText())) break;
                        Thread.sleep(50);
                    }
                    svc.action(task, "pause");
                    svc.requireIdle(ds.id);
                    assertEquals("scheduled", value(s, "select memo from " + dst + " where id=0"));
                    String mark =
                            ((JsonNode) svc.list()).get(0).get("watermark").asText();
                    s.execute("alter table " + src + " drop index idx_dsp_sync_time");
                    svc.action(task, "run");
                    for (int i = 0; i < 100; i++) {
                        if ("FAILED"
                                .equals(((JsonNode) svc.list())
                                        .get(0)
                                        .get("status")
                                        .asText())) break;
                        Thread.sleep(50);
                    }
                    JsonNode failed = ((JsonNode) svc.list()).get(0);
                    assertEquals("FAILED", failed.get("status").asText());
                    assertEquals(mark, failed.get("watermark").asText());
                    assertFalse(failed.get("enabled").asBoolean());
                    s.execute("delete from " + src);
                    assertTrue(engine.reconcile(c, List.of(), true).blocked());
                    assertEquals("12", value(s, "select count(*) from " + dst));
                }
            } finally {
                s.execute("drop database " + b);
                s.execute("drop database " + a);
            }
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "DSP_MIRROR_SCALE", matches = "true")
    void millionRows() throws Exception {
        var ds = new DataSourceConfig();
        ds.host = "127.0.0.1";
        ds.port = Integer.parseInt(System.getenv("DSP_TEST_TIDB_PORT"));
        ds.type = "tidb";
        ds.username = "root";
        ds.databaseName = "test";
        ds.password = "";
        String suffix = UUID.randomUUID().toString().replace("-", "").substring(0, 10);
        String a = "scale_" + suffix, b = "replica_" + suffix;
        try (var c = TiDbMirrorService.connect(ds);
                var s = c.createStatement()) {
            s.execute("create database " + a);
            s.execute("create database " + b);
            try {
                String src = a + ".orders", dst = b + ".renamed";
                s.execute("create table " + src + "(id int primary key,note varchar(30))");
                s.execute("create table " + dst + "(key_id int primary key,memo varchar(40))");
                for (String sql : TiDbMirrorSql.meta(c, src).ddl().split(";")) s.execute(sql);
                s.execute("create table " + a + ".digits(n int primary key)");
                s.execute("insert into " + a + ".digits values (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)");
                String digits = a + ".digits ";
                for (int i = 0; i < 100; i++)
                    s.execute("insert into " + src + "(id,note,sync_update_time) select " + (i * 10000)
                            + "+u.n+10*v.n+100*w.n+1000*x.n,'original','2025-01-01' from " + digits + " u," + digits
                            + " v," + digits + " w," + digits + " x");
                var row =
                        new TiDbMapping.Row(src, dst, List.of("id"), Map.of("id", "key_id", "note", "memo"), List.of());
                var engine = new TiDbMirrorSql(c, row);
                long start = System.nanoTime();
                List<String> cursor = null;
                int n = 0;
                while (true) {
                    var page = engine.page(c, null, null, cursor, 2000);
                    n += page.count();
                    if (page.count() < 2000) break;
                    cursor = page.end();
                }
                assertEquals(1000000, n);
                long full = (System.nanoTime() - start) / 1000000;
                s.execute("update " + src + " set note='new' where id in (0,500000,999999)");
                start = System.nanoTime();
                var delta = engine.page(c, "2025-01-02 00:00:00", "2099-01-01 00:00:00", null, 2000);
                long deltaMs = (System.nanoTime() - start) / 1000000;
                assertEquals(3, delta.count());
                assertEquals("3", value(s, "select count(*) from " + dst + " where memo='new'"));
                assertEquals("1000000", value(s, "select count(*) from " + dst));
                assertEquals(0, engine.drift(c));
                assertEquals(0, engine.reconcile(c, List.of(), false).missing());
                System.out.println("Mirror benchmark fullMs=" + full + " threeUpdatesMs=" + deltaMs);
            } finally {
                s.execute("drop database " + b);
                s.execute("drop database " + a);
            }
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "DSP_MIRROR_SCALE", matches = "true")
    void hundredSchedules() throws Exception {
        var ds = new DataSourceConfig();
        ds.host = "127.0.0.1";
        ds.port = Integer.parseInt(System.getenv("DSP_TEST_TIDB_PORT"));
        ds.type = "tidb";
        ds.username = "root";
        ds.databaseName = "test";
        ds.password = "";
        String suffix = UUID.randomUUID().toString().replace("-", "").substring(0, 10);
        String a = "multi_" + suffix, b = "center_" + suffix;
        try (var c = TiDbMirrorService.connect(ds);
                var s = c.createStatement()) {
            s.execute("create database " + a);
            s.execute("create database " + b);
            try {
                ds.databaseName = a;
                var store = new PlatformStore(root.toFile(), "Test-Password-12345!", null);
                store.saveDataSource(ds);
                var tables = new ArrayList<String>();
                for (int i = 0; i < 100; i++) {
                    String t = "sample_" + i;
                    tables.add(t);
                    s.execute(
                            "create table " + a + "." + t
                                    + "(id bigint primary key,note varchar(16), sync_update_time datetime(6) not null default current_timestamp(6) on update current_timestamp(6),index idx_sync(sync_update_time,id))");
                    s.execute("create table " + b + "." + t + "(id bigint primary key,note varchar(16))");
                    s.execute("insert into " + a + "." + t
                            + "(id,note) values (9223372036854775806,'hi'),(9223372036854775807,'end')");
                }
                try (var svc = new TiDbMirrorService(root, store)) {
                    svc.configure(
                            "tasks",
                            new TiDbMirrorService.Input(ds.id, b, tables, 120, 1, 10, 120, "REPORT", "", null));
                    var jobs = (JsonNode) svc.list();
                    assertEquals(100, jobs.size());
                    for (var j : jobs) svc.action(j.get("id").asText(), "resume");
                    long start = System.nanoTime();
                    svc.start();
                    int successes = 0;
                    for (int i = 0; i < 240; i++) {
                        Thread.sleep(250);
                        successes = 0;
                        for (var j : (JsonNode) svc.list()) {
                            assertNotEquals("FAILED", j.get("status").asText(), j.toString());
                            if ("SUCCESS".equals(j.get("status").asText())) successes++;
                        }
                        if (successes == 100) break;
                    }
                    assertEquals(100, successes);
                    System.out.println("Mirror 100 tables scheduledMs=" + (System.nanoTime() - start) / 1000000);
                    for (String t : tables) assertEquals("2", value(s, "select count(*) from " + b + "." + t));
                }
            } finally {
                s.execute("drop database " + b);
                s.execute("drop database " + a);
            }
        }
    }
}
