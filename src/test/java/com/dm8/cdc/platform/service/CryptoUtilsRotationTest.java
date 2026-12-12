package com.dm8.cdc.platform.service;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import org.junit.jupiter.api.Test;

class CryptoUtilsRotationTest {

    private static byte[] key(String seed) throws Exception {
        return MessageDigest.getInstance("SHA-256").digest(seed.getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void decryptsWithPreviousKeyAndFlagsReencryption() throws Exception {
        byte[] oldKey = key("gov-master-key-2025");
        byte[] newKey = key("gov-master-key-2026");

        CryptoUtils oldCrypto = new CryptoUtils(oldKey, null);
        String ciphertext = oldCrypto.encrypt("Dm8Secret@2026");
        assertTrue(CryptoUtils.isEncrypted(ciphertext));

        // During rotation: newKey primary + oldKey previous
        CryptoUtils rotating = new CryptoUtils(newKey, oldKey);
        CryptoUtils.DecryptResult rotated = rotating.decryptWithMetadata(ciphertext);
        assertEquals("Dm8Secret@2026", rotated.plaintext());
        assertTrue(rotated.rotatedFromPreviousKey());

        // Re-encrypt under newKey and drop oldKey
        String reencrypted = rotating.encrypt(rotated.plaintext());
        CryptoUtils newOnly = new CryptoUtils(newKey, null);
        CryptoUtils.DecryptResult fresh = newOnly.decryptWithMetadata(reencrypted);
        assertEquals("Dm8Secret@2026", fresh.plaintext());
        assertFalse(fresh.rotatedFromPreviousKey());

        // Old ciphertext can no longer be decrypted once oldKey is retired
        assertThrows(IllegalStateException.class, () -> newOnly.decrypt(ciphertext));
    }
}
