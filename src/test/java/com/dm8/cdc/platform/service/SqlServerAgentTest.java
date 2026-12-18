package com.dm8.cdc.platform.service;

import static org.junit.jupiter.api.Assertions.*;

import org.apache.flink.cdc.connectors.sqlserver.utils.SqlServerSchemaUtils;
import org.junit.jupiter.api.Test;

class SqlServerAgentTest {
    @Test
    void recognizesLocalizedDefaultAndNamedInstances() {
        assertTrue(DiagnosticService.isSqlServerAgent("SQL Server 代理 (SQL2012)", null));
        assertTrue(DiagnosticService.isSqlServerAgent("SQL Server 代理程式（SQL2012）", ""));
        assertTrue(DiagnosticService.isSqlServerAgent("SQL Server Agent (MSSQLSERVER)", null));
        assertTrue(DiagnosticService.isSqlServerAgent("sql server agent", null));
        assertTrue(DiagnosticService.isSqlServerAgent("Agente SQL", "\"C:\\SQL Server\\Binn\\SQLAGENT.EXE\""));
        assertTrue(DiagnosticService.isSqlServerAgent(
                "Agente SQL",
                "\"C:\\Program Files\\Microsoft SQL Server\\MSSQL11.SQL2012\\MSSQL\\Binn\\SQLAGENT.EXE\" -i SQL2012"));
        assertTrue(SqlServerSchemaUtils.isSqlServerAgentService("SQL Server 代理 (SQL2012)", null));
        assertTrue(SqlServerSchemaUtils.isSqlServerAgentService(
                "SQL Server 代理 (SQL2012)",
                "\"C:\\Program Files\\Microsoft SQL Server\\MSSQL11.SQL2012\\MSSQL\\Binn\\SQLAGENT.EXE\" -i SQL2012"));
    }

    @Test
    void ignoresEngineAndOtherServices() {
        assertFalse(DiagnosticService.isSqlServerAgent("SQL Server (SQL2012)", "sqlservr.exe"));
        assertFalse(DiagnosticService.isSqlServerAgent("SQL Full-text Filter Daemon Launcher (SQL2012)", null));
        assertFalse(DiagnosticService.isSqlServerAgent("SQL Server Agent Helper", "notSQLAGENT.EXE"));
        assertFalse(DiagnosticService.isSqlServerAgent(null, null));
        assertFalse(SqlServerSchemaUtils.isSqlServerAgentService("SQL Server (SQL2012)", "sqlservr.exe"));
        assertFalse(
                SqlServerSchemaUtils.isSqlServerAgentService("SQL Full-text Filter Daemon Launcher (SQL2012)", null));
    }

    @Test
    void onlyRunningStatusPassesRegardlessOfDisplayLanguage() {
        for (int status = 0; status <= 7; status++) {
            assertEquals(status == 4, DiagnosticService.isAgentRunning(status));
            assertEquals(status == 4, SqlServerSchemaUtils.isSqlServerAgentRunningStatus(status, "Running"));
            assertEquals(status == 4, SqlServerSchemaUtils.isSqlServerAgentRunningStatus(status, "正在运行"));
        }
        assertTrue(SqlServerSchemaUtils.isSqlServerAgentRunningStatus(null, "Running"));
        assertTrue(SqlServerSchemaUtils.isSqlServerAgentRunningStatus(null, "正在运行"));
        assertFalse(SqlServerSchemaUtils.isSqlServerAgentRunningStatus(null, "Stopped"));
    }
}
