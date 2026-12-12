package com.dm8.cdc.platform.service;

import static org.junit.jupiter.api.Assertions.*;

import com.dm8.cdc.platform.model.PlatformModels;
import com.dm8.cdc.platform.store.PlatformStore;
import java.io.File;
import java.nio.file.Files;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class SecurityHardeningTest {

    @Test
    void bootstrapRequiresExplicitStrongPasswordAndNeverResetsExistingAdmin(@TempDir File tmpDir) {
        assertThrows(IllegalStateException.class, () -> new PlatformStore(tmpDir, null));
        assertThrows(IllegalStateException.class, () -> new PlatformStore(tmpDir, "Admin@2026"));
        var first = new PlatformStore(tmpDir, "FirstBootstrap@2026");
        assertNotNull(new AuthService(first).login("admin", "FirstBootstrap@2026", "local"));
        var reopened = new PlatformStore(tmpDir, "DifferentBootstrap@2026");
        var auth = new AuthService(reopened);
        assertNotNull(auth.login("admin", "FirstBootstrap@2026", "local"));
        assertNull(auth.login("admin", "DifferentBootstrap@2026", "local"));
        assertThrows(IllegalArgumentException.class, () -> auth.createUser("tester", "Tester", "OPERATOR", "short"));
    }

    @Test
    void testAesGcmEncryptDecryptAndUniqueIv(@TempDir File tmpDir) {
        CryptoUtils crypto = new CryptoUtils(tmpDir);
        String c1 = crypto.encrypt("Secret@12345");
        String c2 = crypto.encrypt("Secret@12345");
        assertTrue(CryptoUtils.isEncrypted(c1));
        assertNotEquals(c1, c2, "GCM must use unique random IV per encryption");
        assertEquals("Secret@12345", crypto.decrypt(c1));
        assertEquals("Secret@12345", crypto.decrypt(c2));
    }

    @Test
    void testJdbcUrlInjectionBlocked() {
        PlatformModels.DataSourceConfig badHost = new PlatformModels.DataSourceConfig();
        badHost.type = "mysql";
        badHost.host = "127.0.0.1?autoDeserialize=true";
        badHost.port = 3306;
        assertThrows(IllegalArgumentException.class, () -> DiagnosticService.buildJdbcUrl(badHost));

        PlatformModels.DataSourceConfig badDb = new PlatformModels.DataSourceConfig();
        badDb.type = "mysql";
        badDb.host = "127.0.0.1";
        badDb.port = 3306;
        badDb.databaseName = "test?allowLoadLocalInfile=true";
        assertThrows(IllegalArgumentException.class, () -> DiagnosticService.buildJdbcUrl(badDb));

        PlatformModels.DataSourceConfig badLoadUrl = new PlatformModels.DataSourceConfig();
        badLoadUrl.type = "starrocks";
        badLoadUrl.host = "127.0.0.1";
        badLoadUrl.port = 9030;
        badLoadUrl.loadUrl = "file:///etc/passwd";
        assertThrows(IllegalArgumentException.class, () -> DiagnosticService.validateDataSourceConfig(badLoadUrl));

        PlatformModels.DataSourceConfig okMysql = new PlatformModels.DataSourceConfig();
        okMysql.type = "mysql";
        okMysql.host = "127.0.0.1";
        okMysql.port = 3306;
        okMysql.databaseName = "app_db";
        String url = DiagnosticService.buildJdbcUrl(okMysql);
        assertTrue(url.contains("allowLoadLocalInfile=false"));
        assertTrue(url.contains("autoDeserialize=false"));
    }

    @Test
    void testYamlMasksSecretsByDefault() {
        PlatformModels.DataSourceConfig src = new PlatformModels.DataSourceConfig();
        src.type = "dameng";
        src.captureEngine = "debezium";
        src.host = "127.0.0.1";
        src.port = 5236;
        src.username = "SYSDBA";
        src.password = "SuperSecretSourcePwd!";

        PlatformModels.DataSourceConfig sink = new PlatformModels.DataSourceConfig();
        sink.type = "starrocks";
        sink.host = "127.0.0.1";
        sink.port = 9030;
        sink.loadUrl = "127.0.0.1:8040";
        sink.username = "root";
        sink.password = "SuperSecretSinkPwd!";

        PlatformModels.SyncTaskConfig task = new PlatformModels.SyncTaskConfig();
        task.name = "test";
        task.tables = List.of("SYSDBA.T_DEMO");
        task.targetDatabase = "ods_test";

        String masked = PipelineYamlBuilder.buildYaml(src, sink, task);
        assertFalse(masked.contains("SuperSecretSourcePwd!"));
        assertFalse(masked.contains("SuperSecretSinkPwd!"));
        assertTrue(masked.contains("${SOURCE_PASSWORD}"));
        assertTrue(masked.contains("${SINK_PASSWORD}"));

        String execYaml = PipelineYamlBuilder.buildYaml(src, sink, task, false);
        assertTrue(execYaml.contains("SuperSecretSourcePwd!"));
        assertTrue(execYaml.contains("SuperSecretSinkPwd!"));
    }

    @Test
    void testAuthBruteForceLockoutAndSessionRevocation(@TempDir File tmpDir) throws Exception {
        PlatformStore store = new PlatformStore(tmpDir);
        // Verify platform-store.json does NOT contain plaintext datasource password
        String rawJson = Files.readString(new File(tmpDir, "platform-store.json").toPath());
        assertFalse(rawJson.contains("CHANGE_ME"), "Stored JSON must not contain plaintext passwords");
        assertTrue(rawJson.contains("ENC(v1:"), "Stored JSON must encrypt datasource passwords");

        AuthService auth = new AuthService(store);
        AuthService.SessionInfo s1 = auth.login("admin", "DataSyncPilotTest@2026", "10.0.0.1");
        AuthService.SessionInfo s2 = auth.login("admin", "DataSyncPilotTest@2026", "10.0.0.1");
        assertNotNull(s1);
        assertNotNull(s2);

        // Changing password with s2 must revoke s1
        assertTrue(auth.changePassword("admin", "DataSyncPilotTest@2026", "NewStrong@2026", s2.token));
        assertNull(auth.validateToken(s1.token), "Old session must be revoked after password change");
        assertNotNull(auth.validateToken(s2.token));

        // 5 consecutive failed logins from one IP lock that (account, IP) only
        for (int i = 0; i < 5; i++) {
            assertNull(auth.login("admin", "wrong-password", "10.0.0.66"));
        }
        assertThrows(AuthService.ThrottledException.class, () -> auth.login("admin", "NewStrong@2026", "10.0.0.66"));
        assertNotNull(
                auth.login("admin", "NewStrong@2026", "10.0.0.1"),
                "A remote attacker must not lock the account out for other addresses");
    }

    @Test
    void perIpThrottleCoversEveryAccountAndKeepsAfterOwnSuccessfulLogin(@TempDir File tmpDir) {
        AuthService auth = new AuthService(new PlatformStore(tmpDir));
        for (int i = 0; i < AuthService.MAX_IP_LOGIN_FAILURES - 1; i++) {
            assertNull(auth.login("guess" + i, "wrong", "10.0.0.7"));
        }
        assertNotNull(auth.login("admin", "DataSyncPilotTest@2026", "10.0.0.7"));
        assertNull(auth.login("guess-last", "wrong", "10.0.0.7"));
        var blocked = assertThrows(
                AuthService.ThrottledException.class, () -> auth.login("admin", "DataSyncPilotTest@2026", "10.0.0.7"));
        assertTrue(blocked.getMessage().contains("该地址"));
        assertNotNull(auth.login("admin", "DataSyncPilotTest@2026", "10.0.0.8"));
    }

    @Test
    void loginTrackingIsBoundedAndFailsClosedWhenFull(@TempDir File tmpDir) {
        AuthService auth = new AuthService(new PlatformStore(tmpDir));
        for (int i = 0; i < AuthService.MAX_TRACKED_KEYS; i++) {
            assertNull(auth.login("nobody", "wrong", "ip-" + i));
        }
        // An attempt that cannot be counted is refused before the password is checked.
        assertThrows(
                AuthService.ThrottledException.class, () -> auth.login("admin", "DataSyncPilotTest@2026", "fresh-ip"));
        assertNull(auth.login("nobody", "wrong", "ip-0"), "Tracked keys keep working");
    }

    @Test
    void captchaIsAPathImageAndIssuanceIsBoundedWithoutClearingOthers(@TempDir File tmpDir) {
        AuthService auth = new AuthService(new PlatformStore(tmpDir));
        var captcha = auth.generateCaptcha("10.0.0.1");
        String image = captcha.get("image");
        assertTrue(image.startsWith("data:image/svg+xml;base64,"));
        String svg = new String(
                java.util.Base64.getDecoder().decode(image.substring(image.indexOf(',') + 1)),
                java.nio.charset.StandardCharsets.UTF_8);
        assertTrue(svg.startsWith("<svg") && svg.contains("<path"));
        assertFalse(svg.contains("<text"), "The expression must not be a parseable text node");
        assertFalse(svg.matches("(?s).*>[^<]*[0-9+=?-][^<]*<.*"), "No character data between tags");

        // One client displaces only its own oldest challenges.
        for (int i = 0; i < AuthService.MAX_ACTIVE_CAPTCHAS_PER_IP + 3; i++) {
            auth.generateCaptcha("10.0.0.2");
        }
        assertEquals(1 + AuthService.MAX_ACTIVE_CAPTCHAS_PER_IP, auth.activeCaptchaCount());

        // Per-IP issuance rate.
        for (int i = 1; i < AuthService.MAX_CAPTCHAS_PER_IP_PER_MINUTE; i++) {
            auth.generateCaptcha("10.0.0.1");
        }
        assertThrows(AuthService.ThrottledException.class, () -> auth.generateCaptcha("10.0.0.1"));

        // Global capacity: new challenges are refused instead of invalidating everyone's.
        int active = auth.activeCaptchaCount();
        for (int ip = 0; active < AuthService.MAX_ACTIVE_CAPTCHAS; ip++) {
            for (int i = 0;
                    i < AuthService.MAX_ACTIVE_CAPTCHAS_PER_IP && active < AuthService.MAX_ACTIVE_CAPTCHAS;
                    i++) {
                auth.generateCaptcha("172.16.0." + ip);
                active++;
            }
        }
        assertEquals(AuthService.MAX_ACTIVE_CAPTCHAS, auth.activeCaptchaCount());
        assertThrows(AuthService.ThrottledException.class, () -> auth.generateCaptcha("192.168.1.1"));
        assertEquals(AuthService.MAX_ACTIVE_CAPTCHAS, auth.activeCaptchaCount());
    }

    @Test
    void invalidMasterKeyFailsWithoutBeingReplaced(@TempDir File tmpDir) throws Exception {
        var keyFile = new File(tmpDir, ".master.key").toPath();
        Files.writeString(keyFile, java.util.Base64.getEncoder().encodeToString(new byte[16]));
        String original = Files.readString(keyFile);
        assertThrows(IllegalStateException.class, () -> new CryptoUtils(tmpDir));
        assertEquals(original, Files.readString(keyFile), "A 16-byte key must not be replaced");
        Files.writeString(keyFile, "not base64 !!");
        assertThrows(IllegalStateException.class, () -> new CryptoUtils(tmpDir));
        assertEquals("not base64 !!", Files.readString(keyFile));

        File fresh = new File(tmpDir, "fresh");
        assertTrue(fresh.mkdirs());
        String secret = new CryptoUtils(fresh).encrypt("pw");
        assertEquals("pw", new CryptoUtils(fresh).decrypt(secret), "A created key is reused, never regenerated");
        try (var files = Files.list(fresh.toPath())) {
            assertEquals(
                    List.of(".master.key"),
                    files.map(p -> p.getFileName().toString()).toList(),
                    "No temporary key file is left behind");
        }
    }

    @Test
    void unreadableStoreFailsStartupAndIsNotOverwritten(@TempDir File tmpDir) throws Exception {
        var storeFile = new File(tmpDir, "platform-store.json").toPath();
        Files.writeString(storeFile, "{\"users\": [ {\"username\": \"ops\"");
        var error = assertThrows(IllegalStateException.class, () -> new PlatformStore(tmpDir));
        assertTrue(error.getMessage().contains("platform-store.json"));
        assertEquals("{\"users\": [ {\"username\": \"ops\"", Files.readString(storeFile));

        Files.writeString(storeFile, "null");
        assertThrows(IllegalStateException.class, () -> new PlatformStore(tmpDir));
        assertEquals("null", Files.readString(storeFile));
    }
}
