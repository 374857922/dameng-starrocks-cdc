package com.dm8.cdc.platform.service;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class SqlServerAgentTest {
    @Test
    void recognizesLocalizedDefaultAndNamedInstances() {
        assertTrue(DiagnosticService.isSqlServerAgent("SQL Server 代理 (SQL2012)", null));
        assertTrue(DiagnosticService.isSqlServerAgent("SQL Server 代理程式（SQL2012）", ""));
        assertTrue(DiagnosticService.isSqlServerAgent("SQL Server Agent (MSSQLSERVER)", null));
        assertTrue(DiagnosticService.isSqlServerAgent("sql server agent", null));
        assertTrue(DiagnosticService.isSqlServerAgent("Agente SQL", "\"C:\\SQL Server\\Binn\\SQLAGENT.EXE\""));
    }

    @Test
    void ignoresEngineAndOtherServices() {
        assertFalse(DiagnosticService.isSqlServerAgent("SQL Server (SQL2012)", "sqlservr.exe"));
        assertFalse(DiagnosticService.isSqlServerAgent("SQL Full-text Filter Daemon Launcher (SQL2012)", null));
        assertFalse(DiagnosticService.isSqlServerAgent("SQL Server Agent Helper", "notSQLAGENT.EXE"));
        assertFalse(DiagnosticService.isSqlServerAgent(null, null));
    }

    @Test
    void onlyRunningStatusPassesRegardlessOfDisplayLanguage() {
        for (int status = 0; status <= 7; status++) {
            assertEquals(status == 4, DiagnosticService.isAgentRunning(status));
        }
    }
}
