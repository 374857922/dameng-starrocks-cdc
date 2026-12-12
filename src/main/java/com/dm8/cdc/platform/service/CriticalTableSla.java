package com.dm8.cdc.platform.service;

import com.dm8.cdc.platform.store.PlatformStore;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;

public final class CriticalTableSla {
    private static final ObjectMapper JSON = new ObjectMapper();
    private final Path directory;
    private final PlatformStore store;
    private final TaskRunnerService runner;
    private final QualityCenter quality;
    private final SyncProbe probes;

    public record Policy(
            String table, boolean enabled, int freshnessMinutes, int parityAgeMinutes, long groupProbeLimitMs) {}

    public record Row(
            Policy policy,
            String state,
            Long committedAt,
            String parityState,
            Long parityAt,
            String groupProbeState,
            Long groupProbeLatencyMs,
            String parityFrom,
            String parityTo,
            List<String> reasons) {}

    public CriticalTableSla(
            Path directory, PlatformStore store, TaskRunnerService runner, QualityCenter quality, SyncProbe probes) {
        this.directory = directory;
        this.store = store;
        this.runner = runner;
        this.quality = quality;
        this.probes = probes;
    }

    public synchronized void save(String id, Policy policy) throws IOException {
        var task = store.findTask(id);
        if (task == null || policy == null || task.tables == null || !task.tables.contains(policy.table()))
            throw new IllegalArgumentException("请选择任务中的源表");
        if (policy.enabled()
                && (policy.freshnessMinutes() < 0
                        || policy.freshnessMinutes() > 10080
                        || policy.parityAgeMinutes() < 0
                        || policy.parityAgeMinutes() > 43200
                        || policy.groupProbeLimitMs() < 0
                        || policy.groupProbeLimitMs() > 1_800_000
                        || policy.freshnessMinutes() == 0
                                && policy.parityAgeMinutes() == 0
                                && policy.groupProbeLimitMs() == 0))
            throw new IllegalArgumentException("请至少配置一个有效 SLA 阈值");
        var next = new ArrayList<>(policies(id));
        next.removeIf(row -> row.table().equals(policy.table()));
        if (policy.enabled()) {
            if (next.size() >= 100) throw new IllegalArgumentException("每个任务最多配置 100 张关键表");
            next.add(policy);
        }
        Files.createDirectories(directory);
        Path temporary = Files.createTempFile(directory, "sla-", ".tmp");
        try {
            JSON.writeValue(temporary.toFile(), next);
            Files.move(temporary, path(id), StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } finally {
            Files.deleteIfExists(temporary);
        }
    }

    public List<Row> read(String id) throws IOException {
        var task = store.findTask(id);
        if (task == null) throw new IllegalArgumentException("任务不存在");
        var policies = policies(id);
        if (policies.isEmpty()) return List.of();
        var progress = new LinkedHashMap<String, Long>();
        try {
            for (var row : runner.tableProgress(id)) progress.put(row.sourceTable(), row.lastCommitAt());
        } catch (IOException ignored) {
        }
        var reports = quality.reports(id);
        var probe = probes.view(id);
        var result = new ArrayList<Row>();
        long now = System.currentTimeMillis();
        for (var policy : policies) {
            if (!task.tables.contains(policy.table())) continue;
            var commit = progress.get(policy.table());
            var parity = reports.stream()
                    .filter(row -> policy.table().equals(row.table())
                            && ("MATCH".equals(row.status()) || "DIFFERENCES".equals(row.status())))
                    .findFirst()
                    .orElse(null);
            var missing = new ArrayList<String>();
            var risks = new ArrayList<String>();
            if (policy.freshnessMinutes() > 0) {
                if (commit == null) missing.add("暂无该表的目标提交信号");
                else if (now - commit > policy.freshnessMinutes() * 60_000L) risks.add("最近提交超过新鲜度阈值");
            }
            if (policy.parityAgeMinutes() > 0) {
                if (parity == null) missing.add("暂无成功对账");
                else {
                    if (now - parity.finishedAt() > policy.parityAgeMinutes() * 60_000L) risks.add("最近对账已超过有效期");
                    if ("DIFFERENCES".equals(parity.status())) risks.add("最近对账范围有差异");
                }
            }
            if (policy.groupProbeLimitMs() > 0) {
                boolean current = probe.settings() != null
                        && probe.latencyMs() != null
                        && now - probe.targetObservedAt() <= probe.settings().intervalSeconds() * 2000L
                        && java.util.Set.of("DELIVERED", "AWAITING_TARGET").contains(probe.state());
                if ("DELAYED".equals(probe.state()) || current && probe.latencyMs() > policy.groupProbeLimitMs())
                    risks.add("组探针超过阈值");
                else if (!current) missing.add("暂无近期可用的组探针");
            }
            var state = risks.isEmpty() ? missing.isEmpty() ? "WITHIN" : "UNKNOWN" : "RISK";
            risks.addAll(missing);
            result.add(new Row(
                    policy,
                    state,
                    commit,
                    parity == null ? null : parity.status(),
                    parity == null ? null : parity.finishedAt(),
                    probe.state(),
                    probe.latencyMs(),
                    parity == null ? null : parity.from(),
                    parity == null ? null : parity.to(),
                    List.copyOf(risks)));
        }
        return List.copyOf(result);
    }

    private List<Policy> policies(String id) throws IOException {
        var file = path(id);
        if (!Files.isRegularFile(file)) return List.of();
        if (Files.size(file) > 65536) throw new IOException("SLA settings exceed size limit");
        return JSON.readValue(file.toFile(), new com.fasterxml.jackson.core.type.TypeReference<>() {});
    }

    private Path path(String id) {
        if (id == null || !id.matches("task-[A-Za-z0-9_-]{1,120}")) throw new IllegalArgumentException("任务编号无效");
        return directory.resolve(id + ".json");
    }
}
