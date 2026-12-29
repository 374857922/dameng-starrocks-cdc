package com.dm8.cdc.platform.service;

import com.dm8.cdc.platform.model.PlatformModels;
import com.dm8.cdc.platform.store.PlatformStore;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * AI 智能助理核心编排服务：
 * <ul>
 *   <li>严格脱敏的平台元数据上下文收集（绝不向外部/内网 LLM 发送密码、Secret 或业务行数据）；</li>
 *   <li>支持标准 JSON 响应与 SSE 流式响应；</li>
 *   <li>从回复中提取结构化 {@code dsp-action} 方案卡片并用真实后端校验器预检。</li>
 * </ul>
 */
public final class AiAssistantService {
    private static final Pattern ACTION_BLOCK =
            Pattern.compile("```(?:dsp-action|json)\\s*(\\{[\\s\\S]*?\\})\\s*```", Pattern.CASE_INSENSITIVE);
    private static final Set<String> ALLOWED_PROPOSAL_TYPES = Set.of(
            "CREATE_CDC_TASK",
            "CREATE_JDBC_BATCH",
            "CREATE_TIDB_MIRROR",
            "RUN_PARITY_CHECK",
            "DIAGNOSE_TROUBLESHOOT");

    public record Message(String role, String content) {}

    public record ChatRequest(
            List<Message> messages,
            String contextSourceId,
            String contextTaskId,
            String currentRoute) {}

    public record ValidationInfo(boolean ok, List<String> warnings, List<String> errors) {}

    public record Proposal(
            String type,
            String title,
            String summary,
            Map<String, Object> draft,
            ValidationInfo validation) {}

    public record ChatResponse(
            String reply,
            Proposal proposal,
            long latencyMs,
            int promptTokens,
            int completionTokens,
            String model) {}

    private final AiConfigService configService;
    private final OpenAiCompatibleClient client;
    private final PlatformStore store;
    private final DiagnosticService diagnostics;
    private final TaskRunnerService taskRunner;
    private final ObjectMapper mapper;

    public AiAssistantService(
            AiConfigService configService,
            PlatformStore store,
            DiagnosticService diagnostics,
            TaskRunnerService taskRunner) {
        this(configService, new OpenAiCompatibleClient(), store, diagnostics, taskRunner);
    }

    AiAssistantService(
            AiConfigService configService,
            OpenAiCompatibleClient client,
            PlatformStore store,
            DiagnosticService diagnostics,
            TaskRunnerService taskRunner) {
        this.configService = configService;
        this.client = client;
        this.store = store;
        this.diagnostics = diagnostics;
        this.taskRunner = taskRunner;
        this.mapper = new ObjectMapper().configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
    }

    public Map<String, Object> testConnection(AiConfigService.Config draft) throws IOException, InterruptedException {
        AiConfigService.Config cfg = configService.resolveForProbe(draft);
        List<Map<String, String>> msgs = List.of(
                Map.of("role", "system", "content", "You are a connectivity test assistant. Reply briefly with OK."),
                Map.of("role", "user", "content", "ping"));
        OpenAiCompatibleClient.ChatResult res = client.chat(cfg, msgs);
        return Map.of(
                "ok", true,
                "model", cfg.model(),
                "latencyMs", res.latencyMs(),
                "reply", truncate(res.content(), 160));
    }

    public List<String> listModels(AiConfigService.Config draft) throws IOException, InterruptedException {
        AiConfigService.Config cfg = configService.resolveForProbe(draft);
        return client.listModels(cfg);
    }

    public ChatResponse chat(ChatRequest req) throws IOException, InterruptedException {
        AiConfigService.Config cfg = requireEnabledConfig();
        List<Map<String, String>> messages = assembleMessages(cfg, req);
        OpenAiCompatibleClient.ChatResult res = client.chat(cfg, messages);
        return buildResponse(res, cfg.model());
    }

    public ChatResponse chatStream(ChatRequest req, Consumer<String> onDelta) throws IOException, InterruptedException {
        AiConfigService.Config cfg = requireEnabledConfig();
        List<Map<String, String>> messages = assembleMessages(cfg, req);
        OpenAiCompatibleClient.ChatResult res = client.chatStream(cfg, messages, onDelta);
        return buildResponse(res, cfg.model());
    }

    private AiConfigService.Config requireEnabledConfig() {
        AiConfigService.Config cfg = configService.rawConfig();
        if (!cfg.enabled()) {
            throw new IllegalStateException("AI 智能助理尚未启用，请管理员前往「账号与安全审计 → AI 助理设置」配置模型并开启");
        }
        return cfg;
    }

    List<Map<String, String>> assembleMessages(AiConfigService.Config cfg, ChatRequest req) {
        if (req == null || req.messages() == null || req.messages().isEmpty()) {
            throw new IllegalArgumentException("请输入对话内容");
        }
        String systemPrompt = buildSystemPrompt(cfg, req);
        List<Map<String, String>> out = new ArrayList<>();
        out.add(Map.of("role", "system", "content", systemPrompt));

        int maxMsgs = Math.max(2, cfg.maxHistoryTurns() * 2);
        List<Message> hist = req.messages();
        int start = Math.max(0, hist.size() - maxMsgs);
        for (int i = start; i < hist.size(); i++) {
            Message m = hist.get(i);
            if (m == null || m.content() == null || m.content().isBlank()) continue;
            String role = "assistant".equalsIgnoreCase(m.role()) ? "assistant" : "user";
            out.add(Map.of("role", role, "content", truncate(m.content().trim(), 4000)));
        }
        if (out.size() <= 1) {
            throw new IllegalArgumentException("请输入有效的对话内容");
        }
        return out;
    }

    /** 构造脱敏系统提示词（严格过滤密码/Secret，不传任何业务行数据）。 */
    String buildSystemPrompt(AiConfigService.Config cfg, ChatRequest req) {
        StringBuilder sb = new StringBuilder();
        sb.append("你是 DataSyncPilot 多源异构数据同步平台的企业级 AI 智能助理，擅长帮助不懂开发的用户用自然语言快速配置同步任务和排查同步异常。\n");
        sb.append("请用简洁清晰的中文回答，面向非研发运维人员解释关键决策。\n\n");

        sb.append("【平台选型与硬约束】\n");
        sb.append("1. 实时秒级同步：使用 CREATE_CDC_TASK（支持达梦 DM8 / 金仓 Kingbase / MySQL / PostgreSQL / SQL Server / Oracle / TiDB / MongoDB → StarRocks / Doris / PG / MySQL / TiDB / 达梦 / Kafka）。\n");
        sb.append("2. 无日志定时批同步（源库没开 binlog 或只需每天/每小时定时同步）：使用 CREATE_JDBC_BATCH（mode 仅支持 FULL / ID / TIME，batchSize 必须 1–1000，intervalMinutes 0–1440，使用 5 段 cron 时 intervalMinutes 必须为 0；MySQL 源表不要带库名前缀）。\n");
        sb.append("3. 同集群 TiDB 跨库增量镜像（带 sync_update_time 与两轮复核对账）：使用 CREATE_TIDB_MIRROR（tables 填写不带库名前缀的表名数组，deleteMode 为 REPORT 或 DELETE）。\n");
        sb.append("4. 数据对账：使用 RUN_PARITY_CHECK；故障排查：使用 DIAGNOSE_TROUBLESHOOT。\n");
        sb.append("5. 只能使用下方上下文中真实存在的 sourceId / sinkId / taskId 与表名；若缺少数据源，请先提示用户去「数据源与体检」创建。\n");
        sb.append("6. 常见故障知识：SQL Server 2012 TLS 握手失败需配 encrypt=false & trustServerCertificate=true 并开启容器 CDC_ALLOW_LEGACY_TLS=true；MySQL 8 免 SSL 用 sslMode=DISABLED & allowPublicKeyRetrieval=true（禁止 useSSL）；MySQL 时区报 0s offset 需 SET GLOBAL time_zone='+08:00'；StarRocks Connection refused 8040 需检查 BE HTTP 节点是否宕机。\n\n");

        if (cfg.customSystemPrompt() != null && !cfg.customSystemPrompt().isBlank()) {
            sb.append("【企业自定义规范（务必遵守）】\n").append(cfg.customSystemPrompt()).append("\n\n");
        }

        sb.append("【当前平台脱敏上下文】\n");
        if (req.currentRoute() != null && !req.currentRoute().isBlank()) {
            sb.append("当前所在页面: ").append(req.currentRoute()).append("\n");
        }
        appendSafeDataSources(sb);
        appendSafeTasks(sb, cfg, req.contextTaskId());
        appendSafeSourceTables(sb, cfg, req.contextSourceId());

        sb.append("\n【结构化方案卡片协议】\n");
        sb.append("当你可以给出可直接落地的任务配置、对账方案或排障建议时，请在回复末尾附带唯一一个 ```dsp-action 代码块（合法 JSON，无注释）：\n");
        sb.append("```dsp-action\n");
        sb.append("{\n");
        sb.append("  \"type\": \"CREATE_CDC_TASK | CREATE_JDBC_BATCH | CREATE_TIDB_MIRROR | RUN_PARITY_CHECK | DIAGNOSE_TROUBLESHOOT\",\n");
        sb.append("  \"title\": \"简短方案标题\",\n");
        sb.append("  \"summary\": \"一句话说明该方案会做什么\",\n");
        sb.append("  \"draft\": {\n");
        sb.append("    // CREATE_CDC_TASK: name, sourceId, sinkId, tables(string[]), targetDatabase, tablePrefix, lowerCaseTableName(bool), startupMode(initial|latest-offset), parallelism(int), rowFilter, autoCreateTable(bool)\n");
        sb.append("    // CREATE_JDBC_BATCH: name, sourceId, targetId, sourceTable, targetTable, targetNamespace, mode(FULL|ID|TIME), timeColumn, intervalMinutes(int), cron(string|null), batchSize(<=1000), autoCreate(bool)\n");
        sb.append("    // CREATE_TIDB_MIRROR: sourceId, targetDatabase, tables(string[]), intervalSeconds, pageSize, deleteMode(REPORT|DELETE)\n");
        sb.append("    // RUN_PARITY_CHECK: taskId, table, timeColumn, from, to\n");
        sb.append("    // DIAGNOSE_TROUBLESHOOT: rootCause, fixSteps(string[]), suggestedSql(string)\n");
        sb.append("  }\n");
        sb.append("}\n");
        sb.append("```\n");
        sb.append("若用户只是普通问答或信息不足，请直接追问所需信息，无需输出代码块。");
        return sb.toString();
    }

    private void appendSafeDataSources(StringBuilder sb) {
        if (store == null) return;
        List<PlatformModels.DataSourceConfig> dss = store.listDataSources();
        sb.append("已有数据源(").append(dss.size()).append("):\n");
        for (PlatformModels.DataSourceConfig d : dss) {
            sb.append("- id=").append(d.id)
                    .append(", name=").append(d.name)
                    .append(", type=").append(d.type)
                    .append(", db=").append(Objects.toString(d.databaseName, ""))
                    .append(", engine=").append(Objects.toString(d.captureEngine, ""))
                    .append("\n");
        }
    }

    private void appendSafeTasks(StringBuilder sb, AiConfigService.Config cfg, String focusTaskId) {
        if (store == null) return;
        List<PlatformModels.SyncTaskConfig> tasks = store.listTasks();
        sb.append("已有实时同步任务(").append(tasks.size()).append("):\n");
        int shown = 0;
        for (PlatformModels.SyncTaskConfig t : tasks) {
            if (shown++ >= 25 && !Objects.equals(t.id, focusTaskId)) continue;
            String st = "UNKNOWN";
            String err = "";
            if (taskRunner != null) {
                try {
                    Map<String, Object> rt = taskRunner.getRuntimeStatus(t.id);
                    st = String.valueOf(rt.getOrDefault("status", "STOPPED"));
                    err = Objects.toString(rt.get("errorMessage"), "");
                } catch (Exception ignored) {
                }
            }
            sb.append("- id=").append(t.id)
                    .append(", name=").append(t.name)
                    .append(", sourceId=").append(t.sourceId)
                    .append(", sinkId=").append(t.sinkId)
                    .append(", tables=").append(t.tables)
                    .append(", status=").append(st);
            if (!err.isBlank()) sb.append(", error=").append(truncate(sanitizeSecrets(err), 240));
            sb.append("\n");
        }

        if (cfg.includeRecentLogs() && focusTaskId != null && !focusTaskId.isBlank() && taskRunner != null) {
            try {
                Map<String, Object> rt = taskRunner.getRuntimeStatus(focusTaskId);
                Object logsObj = rt.get("logs");
                if (logsObj instanceof List<?> list && !list.isEmpty()) {
                    sb.append("选中任务(").append(focusTaskId).append(")最近日志摘录:\n");
                    int from = Math.max(0, list.size() - 20);
                    for (int i = from; i < list.size(); i++) {
                        sb.append("  ").append(truncate(sanitizeSecrets(String.valueOf(list.get(i))), 220)).append("\n");
                    }
                }
            } catch (Exception ignored) {
            }
        }
    }

    private void appendSafeSourceTables(StringBuilder sb, AiConfigService.Config cfg, String contextSourceId) {
        if (contextSourceId == null || contextSourceId.isBlank() || store == null || diagnostics == null) return;
        PlatformModels.DataSourceConfig ds = store.findDataSource(contextSourceId);
        if (ds == null) return;
        try {
            List<Map<String, Object>> tables = diagnostics.listTables(ds);
            int limit = Math.min(cfg.maxContextTables(), tables.size());
            sb.append("选中源库(").append(ds.name).append(")真实表清单(前 ").append(limit).append(" / ").append(tables.size()).append(" 张):\n");
            for (int i = 0; i < limit; i++) {
                Map<String, Object> row = tables.get(i);
                sb.append("  - ").append(row.getOrDefault("fullName", row.get("tableName")))
                        .append(" (pk=").append(row.getOrDefault("primaryKeys", List.of())).append(")\n");
            }
        } catch (Exception e) {
            sb.append("选中源库表清单读取失败: ").append(truncate(e.getMessage(), 120)).append("\n");
        }
    }

    ChatResponse buildResponse(OpenAiCompatibleClient.ChatResult res, String model) {
        String raw = res.content() == null ? "" : res.content();
        Proposal proposal = null;
        String cleanReply = raw;
        Matcher m = ACTION_BLOCK.matcher(raw);
        if (m.find()) {
            String jsonText = m.group(1);
            proposal = parseAndValidateProposal(jsonText);
            if (proposal != null) {
                cleanReply = (raw.substring(0, m.start()) + raw.substring(m.end())).trim();
            }
        }
        return new ChatResponse(
                cleanReply,
                proposal,
                res.latencyMs(),
                res.promptTokens(),
                res.completionTokens(),
                model);
    }

    @SuppressWarnings("unchecked")
    private Proposal parseAndValidateProposal(String jsonText) {
        try {
            JsonNode root = mapper.readTree(jsonText);
            String type = root.path("type").asText("").trim().toUpperCase(Locale.ROOT);
            if (!ALLOWED_PROPOSAL_TYPES.contains(type)) return null;
            String title = root.path("title").asText(type);
            String summary = root.path("summary").asText("");
            Map<String, Object> draft = root.has("draft") && root.get("draft").isObject()
                    ? mapper.convertValue(root.get("draft"), LinkedHashMap.class)
                    : new LinkedHashMap<>();
            ValidationInfo validation = validateProposal(type, draft);
            return new Proposal(type, title, summary, draft, validation);
        } catch (Exception e) {
            return null;
        }
    }

    private ValidationInfo validateProposal(String type, Map<String, Object> draft) {
        List<String> warnings = new ArrayList<>();
        List<String> errors = new ArrayList<>();
        if (store == null) return new ValidationInfo(true, warnings, errors);

        try {
            switch (type) {
                case "CREATE_CDC_TASK" -> {
                    String srcId = Objects.toString(draft.get("sourceId"), "");
                    String sinkId = Objects.toString(draft.get("sinkId"), "");
                    if (store.findDataSource(srcId) == null) errors.add("源数据源不存在: " + srcId);
                    if (store.findDataSource(sinkId) == null) errors.add("目标数据源不存在: " + sinkId);
                    Object tbls = draft.get("tables");
                    if (!(tbls instanceof List<?> list) || list.isEmpty()) {
                        warnings.add("草稿尚未指定具体源表，导入向导后请勾选源表");
                    } else if (errors.isEmpty()) {
                        PlatformModels.SyncTaskConfig cfg =
                                mapper.convertValue(draft, PlatformModels.SyncTaskConfig.class);
                        var conflicts = TargetRouteConflicts.check(store, cfg);
                        if (!conflicts.isEmpty()) {
                            warnings.add("检测到 " + conflicts.size() + " 处目标表路由冲突，建议调整目标库或表前缀");
                        }
                    }
                }
                case "CREATE_JDBC_BATCH" -> {
                    String srcId = Objects.toString(draft.get("sourceId"), "");
                    String tgtId = Objects.toString(draft.get("targetId"), "");
                    if (store.findDataSource(srcId) == null) errors.add("源数据源不存在: " + srcId);
                    if (store.findDataSource(tgtId) == null) errors.add("目标数据源不存在: " + tgtId);
                    int batch = draft.get("batchSize") instanceof Number n ? n.intValue() : 500;
                    if (batch < 1 || batch > 1000) {
                        draft.put("batchSize", Math.max(1, Math.min(1000, batch)));
                        warnings.add("批大小已自动修正为后端允许范围 (1–1000)");
                    }
                    String mode = Objects.toString(draft.get("mode"), "FULL").toUpperCase(Locale.ROOT);
                    if ("TIMESTAMP".equals(mode)) {
                        draft.put("mode", "TIME");
                    }
                    String cron = draft.get("cron") == null ? "" : String.valueOf(draft.get("cron")).trim();
                    int interval = draft.get("intervalMinutes") instanceof Number n ? n.intValue() : 0;
                    if (!cron.isEmpty() && interval > 0) {
                        draft.put("intervalMinutes", 0);
                        warnings.add("已指定 Cron 表达式，定时间隔已自动置 0（与 Cron 互斥）");
                    } else if (interval < 0 || interval > 1440) {
                        draft.put("intervalMinutes", Math.max(0, Math.min(1440, interval)));
                        warnings.add("定时间隔已自动修正为后端允许范围 (0–1440 分钟)");
                    }
                }
                case "CREATE_TIDB_MIRROR" -> {
                    String srcId = Objects.toString(draft.get("sourceId"), "");
                    var ds = store.findDataSource(srcId);
                    if (ds == null || !"tidb".equalsIgnoreCase(ds.type)) {
                        errors.add("请选择类型为 TiDB 的源数据源");
                    }
                }
                default -> {
                    // RUN_PARITY_CHECK / DIAGNOSE_TROUBLESHOOT
                }
            }
        } catch (Exception e) {
            warnings.add("自动预检提示：" + e.getMessage());
        }
        return new ValidationInfo(errors.isEmpty(), warnings, errors);
    }

    static String sanitizeSecrets(String text) {
        if (text == null) return "";
        return text.replaceAll("(?i)(password|passwd|secret|token|apikey|api_key)\\s*[:=]\\s*[^\\s,;\"'&]+", "$1=******");
    }

    private static String truncate(String s, int max) {
        if (s == null) return "";
        return s.length() <= max ? s : s.substring(0, max) + "...";
    }
}
