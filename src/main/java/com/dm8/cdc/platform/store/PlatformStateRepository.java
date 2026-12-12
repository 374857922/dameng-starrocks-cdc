package com.dm8.cdc.platform.store;

import java.io.IOException;
import java.util.Optional;

/**
 * 平台元数据持久化存储抽象（支持本地原子文件存储与外置 PostgreSQL 存储）。
 *
 * <p>采用乐观版本号 CAS（{@code expectedVersion}）语义，防止多控制器并发覆盖配置。
 */
public interface PlatformStateRepository {

    record StoredState(long version, byte[] payload) {}

    /** 加载当前持久化的加密 JSON 字节流及其版本号；首次启动不存在时返回 {@link Optional#empty()}。 */
    Optional<StoredState> load() throws IOException;

    /**
     * 原子保存新状态并返回递增后的版本号。
     *
     * @param payload 已完成凭据加密的 JSON 字节流
     * @param expectedVersion 调用方期望的当前版本号（首次写入为 0）
     * @return 保存后的新版本号
     * @throws java.util.ConcurrentModificationException 当底层存储版本号与 {@code expectedVersion} 不一致时抛出
     */
    long save(byte[] payload, long expectedVersion) throws IOException;

    /** 返回面向运维日志与错误提示的存储位置描述（不含密码）。 */
    String describe();
}
