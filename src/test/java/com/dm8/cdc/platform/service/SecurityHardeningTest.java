package com.dm8.cdc.platform.service;

import com.dm8.cdc.platform.model.PlatformModels;
import com.dm8.cdc.platform.store.PlatformStore;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.file.Files;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class SecurityHardeningTest {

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
        AuthService.SessionInfo s1 = auth.login("admin", "Admin@2026");
        AuthService.SessionInfo s2 = auth.login("admin", "Admin@2026");
        assertNotNull(s1);
        assertNotNull(s2);

        // Changing password with s2 must revoke s1
        assertTrue(auth.changePassword("admin", "Admin@2026", "NewStrong@2026", s2.token));
        assertNull(auth.validateToken(s1.token), "Old session must be revoked after password change");
        assertNotNull(auth.validateToken(s2.token));

        // 5 consecutive failed logins trigger temporary lockout
        for (int i = 0; i < 5; i++) {
            assertNull(auth.login("admin", "wrong-password"));
        }
        assertThrows(IllegalStateException.class, () -> auth.login("admin", "NewStrong@2026"));
    }
}
