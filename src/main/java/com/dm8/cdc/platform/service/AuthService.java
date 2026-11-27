package com.dm8.cdc.platform.service;

import com.dm8.cdc.platform.model.PlatformModels;
import com.dm8.cdc.platform.store.PlatformStore;

import javax.crypto.SecretKeyFactory;
import javax.crypto.spec.PBEKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

/**
 * 平台用户认证与权限管理服务（已加固）。
 *
 * <p>安全机制说明：
 * <ul>
 *   <li>密码存储采用随机 16 字节盐值 + {@code PBKDF2WithHmacSHA256}（65536 次迭代），UTF-8 编码常量时间比对。
 *   <li>防暴力破解：同一账号连续失败 5 次自动锁定 5 分钟，登录成功后清零计数。
 *   <li>会话安全：签发 32 字节强随机 URL-Safe Bearer Token（默认有效期 24 小时），自动清理过期会话；
 *       修改密码后立即吊销该用户所有历史 Token，强制重新认证。
 * </ul>
 */
public class AuthService {

    private static final int PBKDF2_ITERATIONS = 65536;
    private static final int KEY_LENGTH = 256;
    private static final long TOKEN_TTL_MS = 24L * 60 * 60 * 1000;
    private static final int MAX_LOGIN_FAILURES = 5;
    private static final long LOCKOUT_DURATION_MS = 5L * 60 * 1000;
    private static final long CAPTCHA_TTL_MS = 3L * 60 * 1000;
    private static final int MAX_ACTIVE_CAPTCHAS = 2000;

    private final SecureRandom random = new SecureRandom();
    private final PlatformStore store;
    private final Map<String, SessionInfo> sessions = new ConcurrentHashMap<>();
    private final Map<String, LoginAttempt> loginAttempts = new ConcurrentHashMap<>();
    private final Map<String, CaptchaChallenge> captchas = new ConcurrentHashMap<>();

    private static final class LoginAttempt {
        int failures;
        long lockedUntil;
    }

    private static final class CaptchaChallenge {
        final String answer;
        final long expiresAt;

        CaptchaChallenge(String answer, long expiresAt) {
            this.answer = answer;
            this.expiresAt = expiresAt;
        }
    }

    public static class SessionInfo {
        public final String token;
        public final String username;
        public final String displayName;
        public final String role;
        public final long expiresAt;

        public SessionInfo(
                String token, String username, String displayName, String role, long expiresAt) {
            this.token = token;
            this.username = username;
            this.displayName = displayName;
            this.role = role;
            this.expiresAt = expiresAt;
        }
    }

    public AuthService(PlatformStore store) {
        this.store = store;
    }

    public SessionInfo login(String username, String password) {
        if (username == null || password == null) {
            return null;
        }
        String key = username.trim().toLowerCase(Locale.ROOT);
        long now = System.currentTimeMillis();

        // 防爆破锁定检查
        LoginAttempt attempt = loginAttempts.get(key);
        if (attempt != null && attempt.lockedUntil > now) {
            long remainSec = Math.max(1, (attempt.lockedUntil - now) / 1000);
            throw new IllegalStateException("登录失败次数过多，账号已临时锁定，请 " + remainSec + " 秒后再试");
        }

        PlatformModels.UserAccount account = store.findUser(username.trim());
        if (account == null) {
            recordFailure(key, now);
            return null;
        }
        String computed = hashPassword(password, account.salt);
        if (!MessageDigest.isEqual(
                computed.getBytes(StandardCharsets.UTF_8),
                account.passwordHash.getBytes(StandardCharsets.UTF_8))) {
            recordFailure(key, now);
            return null;
        }

        loginAttempts.remove(key);
        purgeExpiredSessions(now);

        byte[] tokenBytes = new byte[32];
        random.nextBytes(tokenBytes);
        String token = Base64.getUrlEncoder().withoutPadding().encodeToString(tokenBytes);
        SessionInfo session =
                new SessionInfo(
                        token,
                        account.username,
                        account.displayName,
                        account.role,
                        now + TOKEN_TTL_MS);
        sessions.put(token, session);
        return session;
    }

    private void recordFailure(String key, long now) {
        loginAttempts.compute(
                key,
                (k, cur) -> {
                    LoginAttempt a = cur == null ? new LoginAttempt() : cur;
                    if (a.lockedUntil > 0 && a.lockedUntil <= now) {
                        a.failures = 0;
                        a.lockedUntil = 0;
                    }
                    a.failures++;
                    if (a.failures >= MAX_LOGIN_FAILURES) {
                        a.lockedUntil = now + LOCKOUT_DURATION_MS;
                    }
                    return a;
                });
    }

    private void purgeExpiredSessions(long now) {
        sessions.entrySet().removeIf(e -> e.getValue().expiresAt <= now);
    }

    public SessionInfo validateToken(String token) {
        if (token == null || token.isBlank()) {
            return null;
        }
        SessionInfo session = sessions.get(token);
        if (session == null) {
            return null;
        }
        if (System.currentTimeMillis() > session.expiresAt) {
            sessions.remove(token);
            return null;
        }
        return session;
    }

    public void logout(String token) {
        if (token != null) {
            sessions.remove(token);
        }
    }

    public boolean changePassword(
            String username, String oldPassword, String newPassword, String currentToken) {
        if (newPassword == null || newPassword.length() < 6) {
            throw new IllegalArgumentException("新密码长度不能少于 6 位");
        }
        PlatformModels.UserAccount account = store.findUser(username);
        if (account == null) {
            return false;
        }
        String oldHash = hashPassword(oldPassword == null ? "" : oldPassword, account.salt);
        if (!MessageDigest.isEqual(
                oldHash.getBytes(StandardCharsets.UTF_8),
                account.passwordHash.getBytes(StandardCharsets.UTF_8))) {
            return false;
        }
        String newSalt = generateSalt();
        account.salt = newSalt;
        account.passwordHash = hashPassword(newPassword, newSalt);
        store.saveUser(account);
        // 吊销该用户的全部历史会话（保留当前正在操作的会话或全部踢下线）
        sessions.entrySet()
                .removeIf(
                        e ->
                                e.getValue().username.equalsIgnoreCase(username)
                                        && !e.getKey().equals(currentToken));
        return true;
    }

    public PlatformModels.UserAccount createUser(
            String username, String displayName, String role, String password) {
        if (username == null || !username.matches("[A-Za-z0-9_.-]{3,32}")) {
            throw new IllegalArgumentException("用户名需为 3-32 位字母、数字或下划线");
        }
        if (password == null || password.length() < 6) {
            throw new IllegalArgumentException("密码长度不能少于 6 位");
        }
        if (store.findUser(username) != null) {
            throw new IllegalArgumentException("用户已存在: " + username);
        }
        PlatformModels.UserAccount acc = new PlatformModels.UserAccount();
        acc.username = username;
        acc.displayName =
                (displayName == null || displayName.isBlank()) ? username : displayName.trim();
        acc.role = "ADMIN".equalsIgnoreCase(role) ? "ADMIN" : "OPERATOR";
        acc.salt = generateSalt();
        acc.passwordHash = hashPassword(password, acc.salt);
        acc.createdAt = System.currentTimeMillis();
        store.saveUser(acc);
        return acc;
    }

    public boolean deleteUser(String username, String currentUsername) {
        if ("admin".equalsIgnoreCase(username)) {
            throw new IllegalArgumentException("内置管理员账号 admin 不可删除");
        }
        if (username.equalsIgnoreCase(currentUsername)) {
            throw new IllegalArgumentException("不能删除当前登录账号");
        }
        boolean deleted = store.deleteUser(username);
        if (deleted) {
            sessions.entrySet().removeIf(e -> e.getValue().username.equalsIgnoreCase(username));
        }
        return deleted;
    }

    public List<Map<String, Object>> listSafeUsers() {
        return store.listUsers().stream()
                .map(
                        u ->
                                Map.<String, Object>of(
                                        "username", u.username,
                                        "displayName",
                                                u.displayName == null ? u.username : u.displayName,
                                        "role", u.role == null ? "OPERATOR" : u.role,
                                        "createdAt", u.createdAt))
                .collect(Collectors.toList());
    }

    /**
     * 生成一次性算术图形验证码（带随机干扰线与轻微旋转的 SVG，有效期 3 分钟，防脚本爆破）。
     */
    public Map<String, String> generateCaptcha() {
        long now = System.currentTimeMillis();
        captchas.entrySet().removeIf(e -> e.getValue().expiresAt < now);
        if (captchas.size() >= MAX_ACTIVE_CAPTCHAS) {
            captchas.clear();
        }
        boolean isAdd = random.nextBoolean();
        int a;
        int b;
        int ans;
        String expr;
        if (isAdd) {
            a = 1 + random.nextInt(19);
            b = 1 + random.nextInt(19);
            ans = a + b;
            expr = a + " + " + b + " = ?";
        } else {
            a = 10 + random.nextInt(20);
            b = 1 + random.nextInt(9);
            ans = a - b;
            expr = a + " - " + b + " = ?";
        }
        byte[] idBytes = new byte[12];
        random.nextBytes(idBytes);
        String captchaId = Base64.getUrlEncoder().withoutPadding().encodeToString(idBytes);
        captchas.put(captchaId, new CaptchaChallenge(String.valueOf(ans), now + CAPTCHA_TTL_MS));

        int angle = random.nextInt(9) - 4;
        int y1 = 8 + random.nextInt(26);
        int y2 = 8 + random.nextInt(26);
        int y3 = 6 + random.nextInt(28);
        int y4 = 6 + random.nextInt(28);
        String svg = "<svg xmlns='http://www.w3.org/2000/svg' width='136' height='40' viewBox='0 0 136 40'>"
                + "<defs><linearGradient id='g' x1='0' y1='0' x2='1' y2='1'>"
                + "<stop offset='0%' stop-color='#0f172a'/><stop offset='100%' stop-color='#1e293b'/>"
                + "</linearGradient></defs>"
                + "<rect width='136' height='40' rx='8' fill='url(#g)'/>"
                + "<line x1='6' y1='" + y1 + "' x2='130' y2='" + y2 + "' stroke='rgba(56,189,248,0.35)' stroke-width='1.5'/>"
                + "<line x1='10' y1='" + y3 + "' x2='126' y2='" + y4 + "' stroke='rgba(129,140,248,0.32)' stroke-width='1.2'/>"
                + "<text x='68' y='26' text-anchor='middle' font-family='Consolas,monospace' font-size='18' font-weight='700' "
                + "fill='#e0f2fe' letter-spacing='1.5' transform='rotate(" + angle + " 68 20)'>" + expr + "</text>"
                + "</svg>";
        String dataUri = "data:image/svg+xml;base64,"
                + Base64.getEncoder().encodeToString(svg.getBytes(StandardCharsets.UTF_8));
        return Map.of("captchaId", captchaId, "image", dataUri);
    }

    /** 校验并立即销毁一次性验证码（防止重放攻击）。 */
    public boolean verifyCaptcha(String captchaId, String answer) {
        if (captchaId == null || captchaId.isBlank() || answer == null || answer.isBlank()) {
            return false;
        }
        CaptchaChallenge ch = captchas.remove(captchaId.trim());
        if (ch == null || System.currentTimeMillis() > ch.expiresAt) {
            return false;
        }
        return ch.answer.equals(answer.trim());
    }

    public static String generateSalt() {
        byte[] salt = new byte[16];
        new SecureRandom().nextBytes(salt);
        return Base64.getEncoder().encodeToString(salt);
    }

    public static String hashPassword(String password, String saltBase64) {
        try {
            byte[] salt = Base64.getDecoder().decode(saltBase64);
            PBEKeySpec spec =
                    new PBEKeySpec(password.toCharArray(), salt, PBKDF2_ITERATIONS, KEY_LENGTH);
            SecretKeyFactory skf = SecretKeyFactory.getInstance("PBKDF2WithHmacSHA256");
            byte[] hash = skf.generateSecret(spec).getEncoded();
            return Base64.getEncoder().encodeToString(hash);
        } catch (Exception e) {
            throw new IllegalStateException("Password hashing failed", e);
        }
    }
}
