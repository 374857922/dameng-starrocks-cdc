package com.dm8.cdc.worker;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.util.List;
import org.junit.jupiter.api.Test;

class DamengLobLookupTest {
    private final ObjectMapper json = new ObjectMapper();

    @Test
    void defaultsToStrictAndExplicitPolicyOverridesLegacyFlag() {
        assertEquals(DamengLobLookup.Policy.STRICT, DamengLobLookup.policy(null, null));
        assertEquals(DamengLobLookup.Policy.LATEST_LOOKUP, DamengLobLookup.policy(null, "true"));
        assertEquals(DamengLobLookup.Policy.STRICT, DamengLobLookup.policy("strict", "true"));
        assertEquals(DamengLobLookup.Policy.SCN_LOOKUP, DamengLobLookup.policy("SCN_LOOKUP", null));
        assertThrows(IllegalArgumentException.class, () -> DamengLobLookup.policy("typo", null));
    }

    @Test
    void requiresValidCommitScnNeverFallsBackToProgressScn() throws Exception {
        assertEquals("123", DamengLobLookup.commitScn(json.readTree("{\"commit_scn\":\"000123\",\"scn\":1}")));
        assertEquals("123", DamengLobLookup.commitScn(json.readTree("{\"commit_scn\":123}")));
        for (String input : List.of(
                "{\"scn\":123}",
                "{\"commit_scn\":null}",
                "{\"commit_scn\":0}",
                "{\"commit_scn\":\"123 OR 1=1\"}",
                "{\"commit_scn\":\"9999999999999999999\"}",
                "{\"commit_scn\":1.5}",
                "{\"commit_scn\":true}")) {
            assertThrows(IOException.class, () -> DamengLobLookup.commitScn(json.readTree(input)), input);
        }
    }

    @Test
    void flashbackUsesCanonicalLiteralAndBoundPrimaryKeys() {
        assertEquals(
                "SELECT \"BODY\" FROM \"APP\".\"T\" AS OF SCN 123 WHERE \"ID\" = ? AND \"K\" = ?",
                DamengLobLookup.lookupSql("APP", "T", List.of("ID", "K"), List.of("BODY"), "123"));
        assertEquals(
                "SELECT \"BODY\" FROM \"APP\".\"T\" WHERE \"ID\" = ?",
                DamengLobLookup.lookupSql("APP", "T", List.of("ID"), List.of("BODY"), null));
        assertThrows(
                IllegalArgumentException.class,
                () -> DamengLobLookup.lookupSql("APP", "T", List.of("ID"), List.of("BODY"), "1 OR 1=1"));
    }
}
