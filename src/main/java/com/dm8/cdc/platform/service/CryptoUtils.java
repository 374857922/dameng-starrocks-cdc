package com.dm8.cdc.platform.service;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.Base64;
import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;

/**
 * 本地敏感凭据加解密工具（AES-256-GCM 认证加密）。
 *
 * <p>密钥管理策略：
 * <ol>
 *   <li>优先读取环境变量 {@code CDC_MASTER_KEY}（通过 SHA-256 派生为 256-bit 密钥），适合生产环境由 KMS/容器 Secret 注入。
 *   <li>若未设置环境变量，则在数据目录自动生成随机 256-bit 密钥文件 {@code .master.key} 并持久化复用。
 *   <li>密文统一使用 {@code ENC(v1:...)} 前缀标识，兼容历史明文配置的平滑自动升级。
 * </ol>
 */
public class CryptoUtils {

    private static final String PREFIX = "ENC(v1:";
    private static final String SUFFIX = ")";
    private static final int GCM_IV_BYTES = 12;
    private static final int GCM_TAG_BITS = 128;

    private final SecretKeySpec secretKey;
    private final SecretKeySpec previousKey;
    private final SecureRandom random = new SecureRandom();

    public CryptoUtils(File dataDir) {
        this(loadOrCreateKeyBytes(dataDir), loadPreviousKeyBytes());
    }

    /** 显式传入当前主密钥与可选旧主密钥（用于密钥轮换与单元测试）。 */
    public CryptoUtils(byte[] currentKeyBytes, byte[] previousKeyBytes) {
        if (currentKeyBytes == null || currentKeyBytes.length != 32) {
            throw new IllegalArgumentException("AES-256 主密钥必须为 32 字节");
        }
        this.secretKey = new SecretKeySpec(currentKeyBytes.clone(), "AES");
        this.previousKey = (previousKeyBytes != null && previousKeyBytes.length == 32)
                ? new SecretKeySpec(previousKeyBytes.clone(), "AES")
                : null;
    }

    private static byte[] loadPreviousKeyBytes() {
        String prev = System.getenv("CDC_MASTER_KEY_PREVIOUS");
        if (prev != null && !prev.isBlank()) {
            return sha256(prev.getBytes(StandardCharsets.UTF_8));
        }
        return null;
    }

    private static byte[] loadOrCreateKeyBytes(File dataDir) {
        String envKey = System.getenv("CDC_MASTER_KEY");
        if (envKey != null && !envKey.isBlank()) {
            return sha256(envKey.getBytes(StandardCharsets.UTF_8));
        }
        File keyFile = new File(dataDir, ".master.key");
        try {
            if (keyFile.exists()) {
                return readKeyFile(keyFile.toPath());
            }
            byte[] key = new byte[32];
            new SecureRandom().nextBytes(key);
            Path tmp = Files.createTempFile(dataDir.toPath(), ".master.key", ".tmp");
            try {
                Files.writeString(tmp, Base64.getEncoder().encodeToString(key), StandardCharsets.UTF_8);
                // 尽量收紧本地密钥文件权限
                File tmpFile = tmp.toFile();
                tmpFile.setReadable(false, false);
                tmpFile.setReadable(true, true);
                tmpFile.setWritable(false, false);
                tmpFile.setWritable(true, true);
                // 先写临时文件再原子改名，进程中断不会留下半截密钥文件
                Files.move(tmp, keyFile.toPath(), StandardCopyOption.ATOMIC_MOVE);
            } finally {
                Files.deleteIfExists(tmp);
            }
            return key;
        } catch (IOException e) {
            throw new IllegalStateException("无法初始化本地加密主密钥文件: " + keyFile, e);
        }
    }

    /** 已存在但无法解析的密钥文件绝不替换：替换会让全部 ENC(v1:…) 凭据永久无法解密。 */
    private static byte[] readKeyFile(Path keyFile) throws IOException {
        String b64 = Files.readString(keyFile, StandardCharsets.UTF_8).trim();
        byte[] decoded;
        try {
            decoded = Base64.getDecoder().decode(b64);
        } catch (IllegalArgumentException e) {
            throw new IllegalStateException(
                    "本地加密主密钥文件不是有效的 Base64，已拒绝启动且未修改该文件: " + keyFile + "（请恢复原密钥文件或设置 CDC_MASTER_KEY）", e);
        }
        if (decoded.length != 32) {
            throw new IllegalStateException("本地加密主密钥文件长度为 " + decoded.length + " 字节（应为 32），已拒绝启动且未修改该文件: " + keyFile
                    + "（请恢复原密钥文件或设置 CDC_MASTER_KEY）");
        }
        return decoded;
    }

    public String encrypt(String plaintext) {
        if (plaintext == null || plaintext.isEmpty()) {
            return plaintext;
        }
        if (isEncrypted(plaintext)) {
            return plaintext;
        }
        try {
            byte[] iv = new byte[GCM_IV_BYTES];
            random.nextBytes(iv);
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.ENCRYPT_MODE, secretKey, new GCMParameterSpec(GCM_TAG_BITS, iv));
            byte[] ct = cipher.doFinal(plaintext.getBytes(StandardCharsets.UTF_8));

            byte[] combined = new byte[iv.length + ct.length];
            System.arraycopy(iv, 0, combined, 0, iv.length);
            System.arraycopy(ct, 0, combined, iv.length, ct.length);
            return PREFIX + Base64.getEncoder().encodeToString(combined) + SUFFIX;
        } catch (Exception e) {
            throw new IllegalStateException("凭据加密失败", e);
        }
    }

    /** 解密结果，标记该密文是否使用了旧主密钥（需用新主密钥重加密落盘）。 */
    public record DecryptResult(String plaintext, boolean rotatedFromPreviousKey) {}

    public String decrypt(String value) {
        return decryptWithMetadata(value).plaintext();
    }

    public DecryptResult decryptWithMetadata(String value) {
        if (value == null || value.isEmpty() || !isEncrypted(value)) {
            return new DecryptResult(value, false);
        }
        String b64 = value.substring(PREFIX.length(), value.length() - SUFFIX.length());
        byte[] combined;
        try {
            combined = Base64.getDecoder().decode(b64);
            if (combined.length <= GCM_IV_BYTES) {
                throw new IllegalArgumentException("密文长度不足");
            }
        } catch (Exception e) {
            throw new IllegalStateException("凭据解密失败（请确认 CDC_MASTER_KEY 或 .master.key 一致）", e);
        }
        try {
            return new DecryptResult(decryptBytes(combined, secretKey), false);
        } catch (Exception primaryFailure) {
            if (previousKey != null) {
                try {
                    return new DecryptResult(decryptBytes(combined, previousKey), true);
                } catch (Exception ignored) {
                    // fall through to unified error
                }
            }
            throw new IllegalStateException(
                    "凭据解密失败（请确认 CDC_MASTER_KEY / CDC_MASTER_KEY_PREVIOUS 或 .master.key 一致）", primaryFailure);
        }
    }

    private static String decryptBytes(byte[] combined, SecretKeySpec key) throws Exception {
        byte[] iv = new byte[GCM_IV_BYTES];
        byte[] ct = new byte[combined.length - GCM_IV_BYTES];
        System.arraycopy(combined, 0, iv, 0, GCM_IV_BYTES);
        System.arraycopy(combined, GCM_IV_BYTES, ct, 0, ct.length);

        Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
        cipher.init(Cipher.DECRYPT_MODE, key, new GCMParameterSpec(GCM_TAG_BITS, iv));
        return new String(cipher.doFinal(ct), StandardCharsets.UTF_8);
    }

    public static boolean isEncrypted(String value) {
        return value != null && value.startsWith(PREFIX) && value.endsWith(SUFFIX);
    }

    private static byte[] sha256(byte[] input) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(input);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }
}
