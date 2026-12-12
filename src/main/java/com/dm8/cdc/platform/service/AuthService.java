package com.dm8.cdc.platform.service;

import com.dm8.cdc.platform.model.PlatformModels;
import com.dm8.cdc.platform.store.PlatformStore;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.stream.Collectors;
import javax.crypto.SecretKeyFactory;
import javax.crypto.spec.PBEKeySpec;

/**
 * 平台用户认证与权限管理服务（已加固）。
 *
 * <p>安全机制说明：
 * <ul>
 *   <li>密码存储采用随机 16 字节盐值 + {@code PBKDF2WithHmacSHA256}（65536 次迭代），UTF-8 编码常量时间比对。
 *   <li>防暴力破解：同一账号在同一来源 IP 5 分钟内连续失败 5 次锁定该（账号, IP）5 分钟，其他 IP 不受影响；
 *       同一 IP 5 分钟内累计失败 20 次（不区分账号）锁定该 IP 5 分钟。登录成功只清零该（账号, IP）计数。
 *   <li>验证码：每个 IP 每分钟最多签发 30 个、同时最多 5 个有效（超出时只淘汰该 IP 自己最旧的验证码），
 *       全局有效验证码达到上限时拒绝新签发而不是清空他人的验证码；图形以随机抖动的笔画路径绘制，SVG 中不含算式文本。
 *   <li>所有限流表均有容量上限；表满且无过期记录可回收时，未被跟踪的来源直接被限流（失败即关闭）。
 *   <li>会话安全：签发 32 字节强随机 URL-Safe Bearer Token（默认有效期 24 小时），自动清理过期会话；
 *       修改密码后立即吊销该用户所有历史 Token，强制重新认证。
 * </ul>
 */
public class AuthService {

    private static final int PBKDF2_ITERATIONS = 65536;
    private static final int KEY_LENGTH = 256;
    private static final long TOKEN_TTL_MS = 24L * 60 * 60 * 1000;
    static final int MAX_LOGIN_FAILURES = 5;
    static final int MAX_IP_LOGIN_FAILURES = 20;
    private static final long FAILURE_WINDOW_MS = 5L * 60 * 1000;
    private static final long LOCKOUT_DURATION_MS = 5L * 60 * 1000;
    private static final long CAPTCHA_TTL_MS = 3L * 60 * 1000;
    static final int MAX_ACTIVE_CAPTCHAS = 2000;
    static final int MAX_ACTIVE_CAPTCHAS_PER_IP = 5;
    static final int MAX_CAPTCHAS_PER_IP_PER_MINUTE = 30;
    private static final long CAPTCHA_RATE_WINDOW_MS = 60_000L;
    static final int MAX_TRACKED_KEYS = 50_000;

    private final SecureRandom random = new SecureRandom();
    private final PlatformStore store;
    private final SessionStore sessions;

    /** Guards every throttling map below; password hashing and SVG rendering run outside it. */
    private final Object throttleLock = new Object();

    private final Map<String, CountingWindow> accountFailures = new HashMap<>();
    private final Map<String, CountingWindow> ipFailures = new HashMap<>();
    private final Map<String, CountingWindow> captchaIssuance = new HashMap<>();
    private final Map<String, CaptchaChallenge> captchas = new HashMap<>();

    /** Thrown when a client is temporarily refused; the web layer answers HTTP 429. */
    public static final class ThrottledException extends IllegalStateException {
        private static final long serialVersionUID = 1L;

        public ThrottledException(String message) {
            super(message);
        }
    }

    /** Counts events inside a fixed window; reaching the limit blocks the key until {@code blockedUntil}. */
    private static final class CountingWindow {
        int count;
        long windowEnd;
        long blockedUntil;

        boolean expired(long now) {
            return windowEnd <= now && blockedUntil <= now;
        }
    }

    private static final class CaptchaChallenge {
        final String answer;
        final String clientKey;
        final long expiresAt;

        CaptchaChallenge(String answer, String clientKey, long expiresAt) {
            this.answer = answer;
            this.clientKey = clientKey;
            this.expiresAt = expiresAt;
        }
    }

    public static class SessionInfo {
        public final String token;
        public final String username;
        public final String displayName;
        public final String role;
        public final long expiresAt;

        public SessionInfo(String token, String username, String displayName, String role, long expiresAt) {
            this.token = token;
            this.username = username;
            this.displayName = displayName;
            this.role = role;
            this.expiresAt = expiresAt;
        }
    }

    public AuthService(PlatformStore store) {
        this(store, SessionStore.fromEnvironment());
    }

    public AuthService(PlatformStore store, SessionStore sessions) {
        this.store = store;
        this.sessions = sessions == null ? new SessionStore.InMemory() : sessions;
    }

    /**
     * 校验用户名密码并签发会话。{@code clientIp} 为连接的对端地址（不信任代理头），用于按 IP 与（账号, IP）限流。
     *
     * @throws ThrottledException 来源 IP 或该（账号, IP）处于锁定期，或限流表已满
     */
    public SessionInfo login(String username, String password, String clientIp) {
        if (username == null || password == null) {
            return null;
        }
        String ip = clientKey(clientIp);
        String accountKey = username.trim().toLowerCase(Locale.ROOT) + '\n' + ip;
        long now = System.currentTimeMillis();

        synchronized (throttleLock) {
            long ipWait = blockedSeconds(ipFailures, ip, now);
            if (ipWait > 0) {
                throw new ThrottledException("该地址登录失败次数过多，请 " + ipWait + " 秒后再试");
            }
            long accountWait = blockedSeconds(accountFailures, accountKey, now);
            if (accountWait > 0) {
                throw new ThrottledException("登录失败次数过多，账号已临时锁定，请 " + accountWait + " 秒后再试");
            }
            // Refuse before checking the password: an attempt that could not be counted must not be answered.
            if (!hasCapacity(ipFailures, ip, now) || !hasCapacity(accountFailures, accountKey, now)) {
                throw new ThrottledException("登录请求过多，请稍后再试");
            }
        }

        PlatformModels.UserAccount account = store.findUser(username.trim());
        if (account == null
                || !MessageDigest.isEqual(
                        hashPassword(password, account.salt).getBytes(StandardCharsets.UTF_8),
                        account.passwordHash.getBytes(StandardCharsets.UTF_8))) {
            synchronized (throttleLock) {
                count(ipFailures, ip, now, MAX_IP_LOGIN_FAILURES, FAILURE_WINDOW_MS, LOCKOUT_DURATION_MS);
                count(accountFailures, accountKey, now, MAX_LOGIN_FAILURES, FAILURE_WINDOW_MS, LOCKOUT_DURATION_MS);
            }
            return null;
        }

        synchronized (throttleLock) {
            // The per-IP counter stays: a valid own account must not reset an IP's guessing budget.
            accountFailures.remove(accountKey);
        }
        purgeExpiredSessions(now);

        byte[] tokenBytes = new byte[32];
        random.nextBytes(tokenBytes);
        String token = Base64.getUrlEncoder().withoutPadding().encodeToString(tokenBytes);
        SessionInfo session =
                new SessionInfo(token, account.username, account.displayName, account.role, now + TOKEN_TTL_MS);
        sessions.put(session);
        return session;
    }

    private static String clientKey(String clientIp) {
        if (clientIp == null || clientIp.isBlank()) {
            return "unknown";
        }
        String trimmed = clientIp.trim();
        return trimmed.length() <= 64 ? trimmed : trimmed.substring(0, 64);
    }

    private static long blockedSeconds(Map<String, CountingWindow> map, String key, long now) {
        CountingWindow window = map.get(key);
        if (window == null || window.blockedUntil <= now) {
            return 0;
        }
        return Math.max(1, (window.blockedUntil - now + 999) / 1000);
    }

    /** Whether {@code key} is tracked or can be after reclaiming expired entries. */
    private static boolean hasCapacity(Map<String, CountingWindow> map, String key, long now) {
        if (map.containsKey(key) || map.size() < MAX_TRACKED_KEYS) {
            return true;
        }
        map.values().removeIf(window -> window.expired(now));
        return map.size() < MAX_TRACKED_KEYS;
    }

    private static void count(
            Map<String, CountingWindow> map, String key, long now, int limit, long windowMs, long blockMs) {
        CountingWindow window = map.get(key);
        if (window == null || window.expired(now)) {
            if (window == null && map.size() >= MAX_TRACKED_KEYS) {
                map.values().removeIf(existing -> existing.expired(now));
            }
            window = new CountingWindow();
            window.windowEnd = now + windowMs;
            map.put(key, window);
        }
        window.count++;
        if (window.count >= limit) {
            window.blockedUntil = Math.max(window.blockedUntil, now + blockMs);
        }
    }

    private void purgeExpiredSessions(long now) {
        sessions.purgeExpired(now);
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

    public boolean changePassword(String username, String oldPassword, String newPassword, String currentToken) {
        if (newPassword == null || newPassword.length() < 12) {
            throw new IllegalArgumentException("新密码长度不能少于 12 位");
        }
        PlatformModels.UserAccount account = store.findUser(username);
        if (account == null) {
            return false;
        }
        String oldHash = hashPassword(oldPassword == null ? "" : oldPassword, account.salt);
        if (!MessageDigest.isEqual(
                oldHash.getBytes(StandardCharsets.UTF_8), account.passwordHash.getBytes(StandardCharsets.UTF_8))) {
            return false;
        }
        String newSalt = generateSalt();
        account.salt = newSalt;
        account.passwordHash = hashPassword(newPassword, newSalt);
        store.saveUser(account);
        // 吊销该用户的全部历史会话（保留当前正在操作的会话或全部踢下线）
        sessions.revokeUserExcept(username, currentToken);
        return true;
    }

    public PlatformModels.UserAccount createUser(String username, String displayName, String role, String password) {
        if (username == null || !username.matches("[A-Za-z0-9_.-]{3,32}")) {
            throw new IllegalArgumentException("用户名需为 3-32 位字母、数字或下划线");
        }
        if (password == null || password.length() < 12) {
            throw new IllegalArgumentException("密码长度不能少于 12 位");
        }
        if (store.findUser(username) != null) {
            throw new IllegalArgumentException("用户已存在: " + username);
        }
        PlatformModels.UserAccount acc = new PlatformModels.UserAccount();
        acc.username = username;
        acc.displayName = (displayName == null || displayName.isBlank()) ? username : displayName.trim();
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
            sessions.revokeUserExcept(username, null);
        }
        return deleted;
    }

    public List<Map<String, Object>> listSafeUsers() {
        return store.listUsers().stream()
                .map(u -> Map.<String, Object>of(
                        "username",
                        u.username,
                        "displayName",
                        u.displayName == null ? u.username : u.displayName,
                        "role",
                        u.role == null ? "OPERATOR" : u.role,
                        "createdAt",
                        u.createdAt))
                .collect(Collectors.toList());
    }

    /**
     * 生成一次性算术图形验证码（有效期 3 分钟）。算式以带随机旋转、顶点抖动的笔画路径绘制并叠加干扰曲线与噪点，
     * SVG 中不含可直接解析的文本节点。
     *
     * @throws ThrottledException 该 IP 签发过于频繁，或全局有效验证码已达上限
     */
    public Map<String, String> generateCaptcha(String clientIp) {
        String ip = clientKey(clientIp);
        long now = System.currentTimeMillis();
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

        synchronized (throttleLock) {
            long wait = blockedSeconds(captchaIssuance, ip, now);
            if (wait > 0) {
                throw new ThrottledException("验证码请求过于频繁，请 " + wait + " 秒后再试");
            }
            captchas.values().removeIf(challenge -> challenge.expiresAt < now);
            evictOldestOwnCaptchaIfFull(ip);
            if (captchas.size() >= MAX_ACTIVE_CAPTCHAS) {
                throw new ThrottledException("验证码请求过多，请稍后再试");
            }
            if (!hasCapacity(captchaIssuance, ip, now)) {
                throw new ThrottledException("验证码请求过多，请稍后再试");
            }
            count(
                    captchaIssuance,
                    ip,
                    now,
                    MAX_CAPTCHAS_PER_IP_PER_MINUTE,
                    CAPTCHA_RATE_WINDOW_MS,
                    CAPTCHA_RATE_WINDOW_MS);
            captchas.put(captchaId, new CaptchaChallenge(String.valueOf(ans), ip, now + CAPTCHA_TTL_MS));
        }

        String dataUri = "data:image/svg+xml;base64,"
                + Base64.getEncoder().encodeToString(renderCaptchaSvg(expr).getBytes(StandardCharsets.UTF_8));
        return Map.of("captchaId", captchaId, "image", dataUri);
    }

    /** A client only ever displaces its own oldest challenge, never another client's. */
    private void evictOldestOwnCaptchaIfFull(String ip) {
        String oldestId = null;
        long oldestExpiry = Long.MAX_VALUE;
        int own = 0;
        for (Map.Entry<String, CaptchaChallenge> entry : captchas.entrySet()) {
            CaptchaChallenge challenge = entry.getValue();
            if (challenge.clientKey.equals(ip)) {
                own++;
                if (challenge.expiresAt < oldestExpiry) {
                    oldestExpiry = challenge.expiresAt;
                    oldestId = entry.getKey();
                }
            }
        }
        if (own >= MAX_ACTIVE_CAPTCHAS_PER_IP) {
            captchas.remove(oldestId);
        }
    }

    int activeCaptchaCount() {
        synchronized (throttleLock) {
            return captchas.size();
        }
    }

    /** Stroke glyphs on an 8x16 grid; every inner array is one polyline of x,y pairs. */
    private static final Map<Character, int[][]> CAPTCHA_GLYPHS = Map.ofEntries(
            Map.entry('0', new int[][] {{0, 0, 8, 0, 8, 16, 0, 16, 0, 0}}),
            Map.entry('1', new int[][] {{2, 3, 5, 0, 5, 16}}),
            Map.entry('2', new int[][] {{0, 0, 8, 0, 8, 8, 0, 8, 0, 16, 8, 16}}),
            Map.entry('3', new int[][] {{0, 0, 8, 0, 8, 16, 0, 16}, {1, 8, 8, 8}}),
            Map.entry('4', new int[][] {{0, 0, 0, 9, 8, 9}, {6, 3, 6, 16}}),
            Map.entry('5', new int[][] {{8, 0, 0, 0, 0, 8, 8, 8, 8, 16, 0, 16}}),
            Map.entry('6', new int[][] {{8, 0, 0, 0, 0, 16, 8, 16, 8, 8, 0, 8}}),
            Map.entry('7', new int[][] {{0, 0, 8, 0, 3, 16}}),
            Map.entry('8', new int[][] {{0, 0, 8, 0, 8, 16, 0, 16, 0, 0}, {0, 8, 8, 8}}),
            Map.entry('9', new int[][] {{8, 8, 0, 8, 0, 0, 8, 0, 8, 16, 0, 16}}),
            Map.entry('+', new int[][] {{0, 8, 8, 8}, {4, 4, 4, 12}}),
            Map.entry('-', new int[][] {{0, 8, 8, 8}}),
            Map.entry('=', new int[][] {{0, 5, 8, 5}, {0, 11, 8, 11}}),
            Map.entry('?', new int[][] {{0, 3, 1, 0, 7, 0, 8, 3, 4, 8, 4, 11}, {4, 15, 4, 16}}));

    private static final String[] CAPTCHA_INK = {"#e0f2fe", "#bae6fd", "#c7d2fe", "#fde68a"};

    private String renderCaptchaSvg(String expr) {
        StringBuilder svg = new StringBuilder(4096)
                .append("<svg xmlns='http://www.w3.org/2000/svg' width='136' height='40' viewBox='0 0 136 40'>")
                .append("<defs><linearGradient id='g' x1='0' y1='0' x2='1' y2='1'>")
                .append("<stop offset='0%' stop-color='#0f172a'/><stop offset='100%' stop-color='#1e293b'/>")
                .append("</linearGradient></defs>")
                .append("<rect width='136' height='40' rx='8' fill='url(#g)'/>");
        for (int i = 0; i < 3; i++) {
            svg.append("<path d='M")
                    .append(num(random.nextDouble() * 10))
                    .append(' ')
                    .append(num(4 + random.nextDouble() * 32))
                    .append(" C")
                    .append(num(30 + random.nextDouble() * 20))
                    .append(' ')
                    .append(num(random.nextDouble() * 40))
                    .append(' ')
                    .append(num(80 + random.nextDouble() * 20))
                    .append(' ')
                    .append(num(random.nextDouble() * 40))
                    .append(' ')
                    .append(num(126 + random.nextDouble() * 10))
                    .append(' ')
                    .append(num(4 + random.nextDouble() * 32))
                    .append("' fill='none' stroke='rgba(56,189,248,0.4)' stroke-width='")
                    .append(num(1 + random.nextDouble()))
                    .append("' stroke-linecap='round'/>");
        }
        double x = 7 + random.nextDouble() * 3;
        boolean first = true;
        for (char c : expr.toCharArray()) {
            if (c == ' ') {
                x += 4;
                continue;
            }
            if (!first) {
                x += 15;
            }
            appendGlyph(svg, CAPTCHA_GLYPHS.get(c), x, 6 + random.nextDouble() * 4);
            first = false;
        }
        for (int i = 0; i < 24; i++) {
            svg.append("<circle cx='")
                    .append(num(random.nextDouble() * 136))
                    .append("' cy='")
                    .append(num(random.nextDouble() * 40))
                    .append("' r='")
                    .append(num(0.6 + random.nextDouble()))
                    .append("' fill='rgba(226,232,240,0.45)'/>");
        }
        return svg.append("</svg>").toString();
    }

    private void appendGlyph(StringBuilder svg, int[][] strokes, double originX, double originY) {
        double scale = 1.5;
        double angle = (random.nextDouble() - 0.5) * 0.4;
        double cos = Math.cos(angle);
        double sin = Math.sin(angle);
        StringBuilder d = new StringBuilder();
        for (int[] stroke : strokes) {
            for (int p = 0; p < stroke.length; p += 2) {
                double gx = (stroke[p] - 4) * scale + (random.nextDouble() - 0.5) * 1.2;
                double gy = (stroke[p + 1] - 8) * scale + (random.nextDouble() - 0.5) * 1.2;
                double px = originX + 6 + gx * cos - gy * sin;
                double py = originY + 12 + gx * sin + gy * cos;
                d.append(p == 0 ? 'M' : 'L')
                        .append(num(px))
                        .append(' ')
                        .append(num(py))
                        .append(' ');
            }
        }
        svg.append("<path d='")
                .append(d.toString().trim())
                .append("' fill='none' stroke='")
                .append(CAPTCHA_INK[random.nextInt(CAPTCHA_INK.length)])
                .append("' stroke-width='2.2' stroke-linecap='round' stroke-linejoin='round'/>");
    }

    private static String num(double value) {
        return String.format(Locale.ROOT, "%.1f", value);
    }

    /** 校验并立即销毁一次性验证码（防止重放攻击）。 */
    public boolean verifyCaptcha(String captchaId, String answer) {
        if (captchaId == null || captchaId.isBlank() || answer == null || answer.isBlank()) {
            return false;
        }
        CaptchaChallenge ch;
        synchronized (throttleLock) {
            ch = captchas.remove(captchaId.trim());
        }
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
            PBEKeySpec spec = new PBEKeySpec(password.toCharArray(), salt, PBKDF2_ITERATIONS, KEY_LENGTH);
            SecretKeyFactory skf = SecretKeyFactory.getInstance("PBKDF2WithHmacSHA256");
            byte[] hash = skf.generateSecret(spec).getEncoded();
            return Base64.getEncoder().encodeToString(hash);
        } catch (Exception e) {
            throw new IllegalStateException("Password hashing failed", e);
        }
    }
}
