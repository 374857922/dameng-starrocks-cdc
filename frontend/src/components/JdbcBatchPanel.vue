<template>
  <div>
    <!-- Toolbar -->
    <div class="dsp-toolbar">
      <div class="dsp-toolbar-left">
        <el-input
          v-model="keyword"
          size="small"
          clearable
          placeholder="搜索任务名 / 源表 / 目标表 / 报错..."
          style="width: 240px"
          :prefix-icon="Search"
        />
        <el-select v-model="statusFilter" size="small" style="width: 130px">
          <el-option label="全部状态" value="ALL" />
          <el-option label="定时启用" value="ENABLED" />
          <el-option label="已暂停" value="PAUSED" />
          <el-option label="执行中" value="RUNNING" />
          <el-option label="失败 / 中断" value="FAILED" />
        </el-select>
        <template v-if="selectedIds.length > 0">
          <span class="muted-meta tabular-nums">已选 {{ selectedIds.length }} 项</span>
          <el-button size="small" plain :loading="bulkBusy" :disabled="auth.isStandby" @click="runBulk('resume')">
            批量启动
          </el-button>
          <el-button size="small" plain :loading="bulkBusy" :disabled="auth.isStandby" @click="runBulk('pause')">
            批量暂停
          </el-button>
          <el-button size="small" plain :loading="bulkBusy" :disabled="auth.isStandby" @click="runBulk('run')">
            批量执行
          </el-button>
        </template>
      </div>
      <div class="dsp-toolbar-right">
        <el-button size="small" :disabled="auth.isStandby" @click="openBatchCreate">
          批量创建多表
        </el-button>
        <el-button type="primary" size="small" :disabled="auth.isStandby" @click="openCreate">
          <el-icon style="margin-right: 4px"><Plus /></el-icon>
          新建 JDBC 批同步
        </el-button>
      </div>
    </div>

    <!-- Task Table -->
    <el-table
      :data="pagedTasks"
      stripe
      style="width: 100%"
      empty-text="暂无无日志 JDBC 批同步任务，点击右上角「新建 JDBC 批同步」创建"
      @selection-change="onSelectionChange"
    >
      <el-table-column type="selection" width="42" />
      <el-table-column label="任务与链路" min-width="200" show-overflow-tooltip>
        <template #default="{ row }">
          <div class="cell-stack">
            <strong class="cell-title">{{ row.config?.name || row.name }}</strong>
            <span class="muted-meta">
              {{ dsLabel(row.config?.sourceId) }} → {{ dsLabel(row.config?.targetId) }}
            </span>
          </div>
        </template>
      </el-table-column>

      <el-table-column label="源表 → 目标表" min-width="200" show-overflow-tooltip>
        <template #default="{ row }">
          <span class="mono">{{ row.config?.sourceTable || '-' }}</span>
          <span class="route-arrow">→</span>
          <span class="mono">
            {{ row.config?.targetNamespace ? `${row.config.targetNamespace}.` : '' }}{{ row.config?.targetTable || '-' }}
          </span>
        </template>
      </el-table-column>

      <el-table-column label="模式与调度" min-width="145">
        <template #default="{ row }">
          <div class="cell-stack">
            <div>
              <el-tag size="small" effect="plain">{{ modeLabel(row.config?.mode) }}</el-tag>
              <el-tag v-if="row.config?.starStreamLoad" size="small" type="info" effect="plain" style="margin-left: 4px">
                StreamLoad
              </el-tag>
            </div>
            <span class="muted-meta mono">{{ scheduleSummary(row.config) }}</span>
          </div>
        </template>
      </el-table-column>

      <el-table-column label="状态" width="130">
        <template #default="{ row }">
          <div class="cell-stack">
            <div>
              <el-tag size="small" :type="statusTagType(row)" effect="plain">
                {{ statusLabel(row) }}
              </el-tag>
            </div>
            <span v-if="row.enabled && row.nextAt" class="muted-meta mono tabular-nums">
              下次 {{ fmtShortTime(row.nextAt) }}
            </span>
          </div>
        </template>
      </el-table-column>

      <el-table-column label="最近同步 / 水位 / 报错" min-width="210" show-overflow-tooltip>
        <template #default="{ row }">
          <div class="cell-stack">
            <span class="tabular-nums mono">
              {{ fmtNum(row.lastRows) }} 行
              <template v-if="row.lastStarted && row.lastFinished && row.lastFinished >= row.lastStarted">
                · {{ fmtDuration(row.lastFinished - row.lastStarted) }}
              </template>
              <template v-if="row.watermark"> · 水位 {{ row.watermark }}</template>
            </span>
            <span v-if="row.error" class="err-hint" :title="row.error">{{ row.error }}</span>
          </div>
        </template>
      </el-table-column>

      <el-table-column label="操作" width="260" fixed="right">
        <template #default="{ row }">
          <div class="dsp-action-row">
            <el-button
              link
              size="small"
              class="dsp-action-btn-secondary"
              :disabled="auth.isStandby || row.status === 'RUNNING'"
              @click="runAction(row, 'run')"
            >
              执行
            </el-button>
            <el-button
              link
              size="small"
              :class="row.enabled ? 'dsp-action-btn-stop' : 'dsp-action-btn-start'"
              :disabled="auth.isStandby || row.status === 'RUNNING' || (!row.enabled && !hasSchedule(row.config))"
              @click="runAction(row, row.enabled ? 'pause' : 'resume')"
            >
              {{ row.enabled ? '暂停' : '启用' }}
            </el-button>
            <el-button
              link
              size="small"
              class="dsp-action-btn-secondary"
              :disabled="auth.isStandby || row.status === 'RUNNING'"
              @click="openEdit(row)"
            >
              编辑
            </el-button>
            <el-button
              link
              size="small"
              class="dsp-action-btn-secondary"
              @click="openHistory(row)"
            >
              历史
            </el-button>
            <el-dropdown trigger="click" @command="handleMore(row, $event)">
              <el-button link size="small" class="dsp-action-btn-secondary">
                更多<el-icon style="margin-left: 2px; font-size: 11px"><ArrowDown /></el-icon>
              </el-button>
              <template #dropdown>
                <el-dropdown-menu>
                  <el-dropdown-item command="watermark" :disabled="auth.isStandby || row.status === 'RUNNING'">
                    重置 / 回退水位
                  </el-dropdown-item>
                  <el-dropdown-item v-if="row.error" command="ai">
                    AI 诊断报错原因
                  </el-dropdown-item>
                  <el-dropdown-item
                    divided
                    command="delete"
                    class="dsp-dropdown-danger"
                    :disabled="auth.isStandby || row.status === 'RUNNING'"
                  >
                    删除任务
                  </el-dropdown-item>
                </el-dropdown-menu>
              </template>
            </el-dropdown>
          </div>
        </template>
      </el-table-column>
    </el-table>

    <div class="dsp-pagination-bar">
      <span class="muted-meta tabular-nums">共 {{ filteredTasks.length }} 个 JDBC 批同步任务</span>
      <el-pagination
        v-model:current-page="page"
        v-model:page-size="pageSize"
        :page-sizes="[10, 20, 50]"
        :total="filteredTasks.length"
        layout="sizes, prev, pager, next"
        small
        background
      />
    </div>

    <!-- Create / Online Edit Drawer -->
    <el-drawer
      v-model="drawerOpen"
      :title="editingId ? `编辑 JDBC 批同步 · ${form.name}` : '新建无日志 JDBC 定时批同步'"
      size="720px"
      destroy-on-close
    >
      <el-form :model="form" label-position="top">
        <el-form-item label="任务名称" required>
          <el-input v-model="form.name" placeholder="例如：DM8-字典表每日定时同步" />
        </el-form-item>

        <div class="grid-2">
          <el-form-item label="源数据源（支持 MySQL/TiDB/PG/金仓/DM8/SQLServer/Oracle）" required>
            <el-select
              v-model="form.sourceId"
              filterable
              style="width: 100%"
              placeholder="选择源库"
              @change="onSourceChange"
            >
              <el-option
                v-for="d in supportedSources"
                :key="d.id"
                :label="`[${(d.type || '').toUpperCase()}] ${d.name}`"
                :value="d.id!"
              />
            </el-select>
          </el-form-item>

          <el-form-item label="目标数据源（MySQL/TiDB/PG/金仓/DM8/StarRocks）" required>
            <el-select
              v-model="form.targetId"
              filterable
              style="width: 100%"
              placeholder="选择目标库"
              @change="onTargetChange"
            >
              <el-option
                v-for="d in supportedTargets"
                :key="d.id"
                :label="`[${(d.type || '').toUpperCase()}] ${d.name}`"
                :value="d.id!"
              />
            </el-select>
          </el-form-item>
        </div>

        <div class="grid-2">
          <el-form-item required>
            <template #label>
              <div class="label-with-action">
                <span>源表（{{ isMysqlLikeSource ? '不带库名前缀' : 'SCHEMA.TABLE' }}）</span>
                <el-button
                  link
                  type="primary"
                  size="small"
                  :loading="loadingSrcTables"
                  :disabled="!form.sourceId"
                  @click="loadSourceTables(form.sourceId)"
                >
                  拉取源表 ({{ srcTables.length }})
                </el-button>
              </div>
            </template>
            <el-select
              v-model="form.sourceTable"
              filterable
              allow-create
              default-first-option
              style="width: 100%"
              :placeholder="isMysqlLikeSource ? '选择或输入表名，如 orders' : '选择或输入 SCHEMA.TABLE'"
              @change="onSourceTablePicked"
            >
              <el-option
                v-for="t in srcTables"
                :key="t.value"
                :label="t.label"
                :value="t.value"
              />
            </el-select>
          </el-form-item>

          <el-form-item label="目标表名" required>
            <el-input v-model="form.targetTable" placeholder="例如：ods_orders" />
          </el-form-item>
        </div>

        <div class="grid-3">
          <el-form-item label="同步模式">
            <el-select v-model="form.mode" style="width: 100%" @change="onModeChange">
              <el-option label="全量 Upsert (FULL)" value="FULL" />
              <el-option label="自增主键增量 (ID)" value="ID" />
              <el-option label="时间戳增量 (TIME)" value="TIME" />
            </el-select>
          </el-form-item>

          <el-form-item label="目标库 / Schema">
            <el-select
              v-if="targetDbs.length > 0 && !targetLockedNamespace"
              v-model="form.targetNamespace"
              filterable
              allow-create
              default-first-option
              style="width: 100%"
              placeholder="选择或输入 Schema"
            >
              <el-option v-for="db in targetDbs" :key="db" :label="db" :value="db" />
            </el-select>
            <el-input
              v-else
              v-model="form.targetNamespace"
              :disabled="Boolean(targetLockedNamespace)"
              :placeholder="targetLockedNamespace || '如 public / ods / SYSDBA'"
            />
          </el-form-item>

          <el-form-item :label="`批大小 (1–${maxBatchSize})`">
            <el-input-number
              v-model="form.batchSize"
              :min="1"
              :max="maxBatchSize"
              :step="100"
              style="width: 100%"
              controls-position="right"
            />
          </el-form-item>
        </div>

        <!-- TIME Mode Column Picker -->
        <div v-if="form.mode === 'TIME'" class="grid-2">
          <el-form-item required>
            <template #label>
              <div class="label-with-action">
                <span>增量时间列（非空 DATETIME/TIMESTAMP）</span>
                <el-button
                  link
                  type="primary"
                  size="small"
                  :loading="loadingSrcCols"
                  :disabled="!form.sourceId || !form.sourceTable"
                  @click="loadSourceColumns"
                >
                  读取源列
                </el-button>
              </div>
            </template>
            <el-select
              v-model="form.timeColumn"
              filterable
              allow-create
              default-first-option
              style="width: 100%"
              placeholder="选择或输入时间列，如 updated_at"
            >
              <el-option
                v-for="c in srcColumns"
                :key="c.name"
                :label="`${c.name} (${c.type}${c.nullable === false ? ', NOT NULL' : ''})`"
                :value="c.name"
              />
            </el-select>
          </el-form-item>

          <el-form-item label="回看防漏窗口（分钟，≥ 1）" required>
            <el-input-number
              v-model="form.lookbackMinutes"
              :min="1"
              :max="1440"
              style="width: 100%"
              controls-position="right"
            />
          </el-form-item>
        </div>

        <!-- Schedule Mode Segmented Selector (Eliminates Cron vs Interval conflict) -->
        <el-form-item label="定时调度方式">
          <div class="sched-box">
            <el-segmented
              v-model="scheduleMode"
              :options="scheduleModeOptions"
              size="small"
              @change="onScheduleModeChange"
            />

            <div v-if="scheduleMode === 'interval'" class="sched-detail">
              <span>每隔</span>
              <el-input-number v-model="form.intervalMinutes" :min="1" :max="1440" size="small" style="width: 110px" />
              <span>分钟自动执行一次（1–1440 分钟）</span>
            </div>

            <div v-else-if="scheduleMode === 'cron'" class="sched-cron-wrap">
              <div class="sched-detail">
                <el-input
                  v-model="form.cron"
                  size="small"
                  placeholder="5 段 Cron，如 0 2 * * *"
                  style="width: 220px"
                  class="mono"
                />
                <el-button size="small" plain :loading="cronChecking" @click="previewDrawerCron">
                  预览下次触发
                </el-button>
              </div>
              <div class="cron-presets">
                <button
                  v-for="p in CRON_PRESETS"
                  :key="p.expr"
                  type="button"
                  class="preset-chip"
                  @click="form.cron = p.expr"
                >
                  {{ p.label }} ({{ p.expr }})
                </button>
              </div>
              <div v-if="drawerCronRuns.length > 0" class="cron-runs">
                <span class="muted-meta">未来触发：</span>
                <el-tag v-for="r in drawerCronRuns" :key="r" size="small" effect="plain" class="mono">
                  {{ r }}
                </el-tag>
              </div>
            </div>

            <div v-else class="muted-meta" style="margin-top: 6px">
              仅在您点击「执行」时手动触发，不加入后台定时轮询。
            </div>
          </div>
        </el-form-item>

        <div class="check-row" style="margin-bottom: 12px">
          <el-checkbox v-model="form.autoCreate">目标表不存在时自动建表</el-checkbox>
          <el-checkbox v-if="isStarRocksTarget" v-model="form.starStreamLoad" @change="onStreamLoadToggle">
            StarRocks 走高速 Stream Load（批大小最高支持 10,000）
          </el-checkbox>
        </div>

        <!-- Progressive Disclosure: Advanced Parameters -->
        <el-collapse v-model="advancedPanels">
          <el-collapse-item title="高级参数：重试、限流、字段映射与过滤 SQL" name="adv">
            <div class="grid-2">
              <el-form-item label="死锁/锁超时自动重试次数 (0–5)">
                <el-input-number v-model="form.maxRetries" :min="0" :max="5" style="width: 100%" controls-position="right" />
              </el-form-item>
              <el-form-item label="分页限流停顿（毫秒，保护源库 IO）">
                <el-input-number v-model="form.pageDelayMs" :min="0" :max="60000" :step="50" style="width: 100%" controls-position="right" />
              </el-form-item>
            </div>

            <el-form-item label="字段改名映射（可选，每行 源列名=目标列名）">
              <el-input
                v-model="columnMappingText"
                type="textarea"
                :rows="3"
                class="mono"
                placeholder="例如：&#10;CREATE_TIME=created_at&#10;USER_NAME=username"
              />
            </el-form-item>

            <el-form-item
              v-if="isMysqlLikeSource && form.mode === 'FULL'"
              label="自定义源表过滤 SQL（可选，仅 MySQL/TiDB FULL 模式支持）"
            >
              <el-input
                v-model="form.sourceQuery"
                type="textarea"
                :rows="3"
                class="mono"
                placeholder="例如：SELECT * FROM orders WHERE status = 'PAID'"
              />
            </el-form-item>
          </el-collapse-item>
        </el-collapse>
      </el-form>

      <!-- Structured Dry-Run Preview Card -->
      <div v-if="previewResult" class="preview-panel">
        <div class="preview-head">
          <div>
            <strong>Dry-Run 预检通过</strong>
            <span class="muted-meta mono" style="margin-left: 8px">
              {{ previewResult.sourceTable }} → {{ previewResult.targetTable }}
            </span>
          </div>
          <div style="display: flex; gap: 6px; align-items: center">
            <el-tag size="small" type="success" effect="plain">
              主键：{{ (previewResult.primaryKeys || []).join(', ') || '-' }}
            </el-tag>
            <el-tag size="small" effect="plain">{{ (previewResult.columns || []).length }} 列</el-tag>
          </div>
        </div>

        <el-alert
          v-for="(w, idx) in previewResult.warnings || []"
          :key="idx"
          type="warning"
          :title="w"
          :closable="false"
          show-icon
          style="margin-top: 8px"
        />

        <el-table
          v-if="Array.isArray(previewResult.columns) && previewResult.columns.length > 0"
          :data="previewResult.columns"
          size="small"
          border
          max-height="210"
          style="width: 100%; margin-top: 10px"
        >
          <el-table-column prop="sourceName" label="源列" min-width="120">
            <template #default="{ row }"><span class="mono">{{ row.sourceName }}</span></template>
          </el-table-column>
          <el-table-column prop="targetName" label="目标列" min-width="120">
            <template #default="{ row }"><span class="mono">{{ row.targetName }}</span></template>
          </el-table-column>
          <el-table-column prop="definition" label="源定义" min-width="130">
            <template #default="{ row }"><span class="mono muted-meta">{{ row.definition || row.normalizedType }}</span></template>
          </el-table-column>
          <el-table-column label="属性" width="110">
            <template #default="{ row }">
              <el-tag v-if="row.primaryKey" size="small" type="primary" effect="plain">PK</el-tag>
              <span class="muted-meta" style="margin-left: 4px">{{ row.nullable ? 'NULL' : 'NOT NULL' }}</span>
            </template>
          </el-table-column>
        </el-table>

        <div v-if="previewResult.autoCreateDdl" class="ddl-box">
          <div class="ddl-head">
            <span class="muted-meta">目标自动建表 DDL 预览</span>
            <el-button link type="primary" size="small" @click="copyText(previewResult.autoCreateDdl)">
              复制 DDL
            </el-button>
          </div>
          <pre class="preview-code mono">{{ previewResult.autoCreateDdl }}</pre>
        </div>
      </div>

      <template #footer>
        <div class="drawer-footer-bar">
          <el-button :loading="previewing" @click="runPreview">Dry-Run 预检与 DDL 预览</el-button>
          <div>
            <el-button @click="drawerOpen = false">取消</el-button>
            <el-button type="primary" :loading="saving" @click="saveTask">
              {{ editingId ? '保存修改' : '创建任务' }}
            </el-button>
          </div>
        </div>
      </template>
    </el-drawer>

    <!-- Batch Create Multi-Table Dialog with Source Table Picker -->
    <el-dialog v-model="batchOpen" title="批量创建多表 JDBC 定时批同步" width="660px" destroy-on-close>
      <el-form :model="batchForm" label-position="top">
        <div class="grid-2">
          <el-form-item label="任务名前缀" required>
            <el-input v-model="batchForm.namePrefix" placeholder="例如：ods-batch-" />
          </el-form-item>
          <el-form-item label="目标表前缀（可选）">
            <el-input v-model="batchForm.targetPrefix" placeholder="例如：ods_" />
          </el-form-item>
        </div>

        <div class="grid-2">
          <el-form-item label="源库" required>
            <el-select v-model="batchForm.sourceId" filterable style="width: 100%" @change="onBatchSourceChange">
              <el-option
                v-for="d in supportedSources"
                :key="d.id"
                :label="`[${(d.type || '').toUpperCase()}] ${d.name}`"
                :value="d.id!"
              />
            </el-select>
          </el-form-item>
          <el-form-item label="目标库" required>
            <el-select v-model="batchForm.targetId" filterable style="width: 100%" @change="onBatchTargetChange">
              <el-option
                v-for="d in supportedTargets"
                :key="d.id"
                :label="`[${(d.type || '').toUpperCase()}] ${d.name}`"
                :value="d.id!"
              />
            </el-select>
          </el-form-item>
        </div>

        <!-- Source table multi-picker -->
        <el-form-item required>
          <template #label>
            <div class="label-with-action">
              <span>选择或输入源表（每行一张）</span>
              <el-button
                link
                type="primary"
                size="small"
                :loading="batchLoadingTables"
                :disabled="!batchForm.sourceId"
                @click="loadBatchSourceTables"
              >
                拉取源库表清单
              </el-button>
            </div>
          </template>
          <div v-if="batchSrcTables.length > 0" class="batch-picker-box">
            <div class="batch-picker-head">
              <el-input v-model="batchTableFilter" size="small" clearable placeholder="筛选源表..." style="width: 220px" />
              <div>
                <el-button link size="small" type="primary" @click="selectAllBatchFiltered">全选筛选结果</el-button>
                <el-button link size="small" @click="batchTablesText = ''">清空</el-button>
              </div>
            </div>
            <div class="batch-picker-chips">
              <button
                v-for="t in filteredBatchTables"
                :key="t.value"
                type="button"
                class="table-chip mono"
                :class="{ active: isBatchTableSelected(t.value) }"
                @click="toggleBatchTable(t.value)"
              >
                {{ t.value }}
              </button>
            </div>
          </div>
          <el-input
            v-model="batchTablesText"
            type="textarea"
            :rows="3"
            class="mono"
            placeholder="点击上方「拉取源库表清单」勾选，或每行手工输入一张表名"
          />
        </el-form-item>

        <div class="grid-3">
          <el-form-item label="目标库 / Schema">
            <el-select
              v-if="batchTargetDbs.length > 0 && !batchTargetLockedNs"
              v-model="batchForm.targetNamespace"
              filterable
              allow-create
              style="width: 100%"
            >
              <el-option v-for="db in batchTargetDbs" :key="db" :label="db" :value="db" />
            </el-select>
            <el-input v-else v-model="batchForm.targetNamespace" :disabled="Boolean(batchTargetLockedNs)" placeholder="ods / public" />
          </el-form-item>
          <el-form-item label="同步模式">
            <el-select v-model="batchForm.mode" style="width: 100%">
              <el-option label="全量 (FULL)" value="FULL" />
              <el-option label="ID 增量 (ID)" value="ID" />
              <el-option label="时间戳增量 (TIME)" value="TIME" />
            </el-select>
          </el-form-item>
          <el-form-item label="批大小">
            <el-input-number v-model="batchForm.batchSize" :min="1" :max="batchForm.starStreamLoad ? 10000 : 1000" style="width: 100%" controls-position="right" />
          </el-form-item>
        </div>

        <div class="grid-2">
          <el-form-item label="调度方式">
            <el-segmented v-model="batchScheduleMode" :options="scheduleModeOptions" size="small" />
          </el-form-item>
          <el-form-item v-if="batchScheduleMode === 'interval'" label="间隔（分钟）">
            <el-input-number v-model="batchForm.intervalMinutes" :min="1" :max="1440" style="width: 100%" controls-position="right" />
          </el-form-item>
          <el-form-item v-else-if="batchScheduleMode === 'cron'" label="5 段 Cron">
            <el-input v-model="batchForm.cron" placeholder="0 2 * * *" class="mono" />
          </el-form-item>
          <el-form-item v-else-if="batchForm.mode === 'TIME'" label="统一时间列名">
            <el-input v-model="batchForm.timeColumn" placeholder="updated_at" />
          </el-form-item>
        </div>

        <div class="check-row">
          <el-checkbox v-model="batchForm.lowerCaseTableName">目标表名小写</el-checkbox>
          <el-checkbox v-model="batchForm.autoCreate">自动建表</el-checkbox>
          <el-checkbox v-model="batchForm.starStreamLoad">StarRocks StreamLoad</el-checkbox>
          <el-checkbox v-model="batchForm.startEnabled">创建后立即启用</el-checkbox>
        </div>
      </el-form>
      <template #footer>
        <el-button @click="batchOpen = false">取消</el-button>
        <el-button type="primary" :loading="batchSaving" @click="submitBatchCreate">确认批量创建</el-button>
      </template>
    </el-dialog>

    <!-- Execution History & Watermark Management Drawer -->
    <el-drawer
      v-model="historyOpen"
      :title="activeHistoryJob ? `批同步执行历史 · ${activeHistoryJob.config?.name}` : '执行历史'"
      size="720px"
      destroy-on-close
    >
      <template v-if="activeHistoryJob">
        <el-descriptions :column="2" size="small" border style="margin-bottom: 14px">
          <el-descriptions-item label="同步表">
            <span class="mono">{{ activeHistoryJob.config?.sourceTable }} → {{ activeHistoryJob.config?.targetTable }}</span>
          </el-descriptions-item>
          <el-descriptions-item label="模式 / 批大小">
            {{ modeLabel(activeHistoryJob.config?.mode) }} · {{ activeHistoryJob.config?.batchSize }} 行/批
          </el-descriptions-item>
          <el-descriptions-item label="当前水位">
            <span class="mono">{{ activeHistoryJob.watermark || '无（将从头拉取）' }}</span>
          </el-descriptions-item>
          <el-descriptions-item label="调度规则">
            <span class="mono">{{ scheduleSummary(activeHistoryJob.config) }}</span>
          </el-descriptions-item>
        </el-descriptions>

        <div v-if="activeHistoryJob.error" class="err-diag-bar">
          <el-alert type="error" :title="activeHistoryJob.error" :closable="false" show-icon style="flex: 1" />
          <el-button type="primary" plain size="small" @click="askAiDiagnose(activeHistoryJob)">
            AI 诊断异常
          </el-button>
        </div>

        <!-- Watermark Reset Box -->
        <div class="wm-box">
          <div class="wm-title">水位重置 / 回退（仅停止态可用）</div>
          <div class="wm-controls">
            <el-input
              v-model="watermarkInput"
              size="small"
              class="mono"
              :placeholder="activeHistoryJob.config?.mode === 'TIME' ? '留空清空，或填 YYYY-MM-DD HH:mm:ss' : '留空清空，或填新 ID 水位'"
              style="flex: 1"
            />
            <el-button
              size="small"
              type="warning"
              plain
              :loading="watermarkSaving"
              :disabled="auth.isStandby || activeHistoryJob.status === 'RUNNING'"
              @click="submitResetWatermark(false)"
            >
              应用新水位
            </el-button>
            <el-button
              size="small"
              type="danger"
              plain
              :loading="watermarkSaving"
              :disabled="auth.isStandby || activeHistoryJob.status === 'RUNNING'"
              @click="submitResetWatermark(true)"
            >
              清空重跑
            </el-button>
          </div>
        </div>

        <h4 class="hist-title">最近执行记录（最多保留 32 次）</h4>
        <el-table
          :data="[...(activeHistoryJob.history || [])].reverse()"
          size="small"
          border
          stripe
          style="width: 100%"
          empty-text="暂无执行记录，可点击「执行」立即运行一轮"
        >
          <el-table-column label="开始时间" width="150">
            <template #default="{ row }"><span class="mono tabular-nums">{{ fmtShortTime(row.started) }}</span></template>
          </el-table-column>
          <el-table-column label="耗时" width="85" align="right">
            <template #default="{ row }">
              <span class="tabular-nums">{{ row.finished >= row.started ? fmtDuration(row.finished - row.started) : '-' }}</span>
            </template>
          </el-table-column>
          <el-table-column label="状态" width="95">
            <template #default="{ row }">
              <el-tag
                size="small"
                :type="row.status === 'SUCCESS' ? 'success' : row.status === 'RETRY_WAIT' ? 'warning' : 'danger'"
                effect="plain"
              >
                {{ row.status }}
              </el-tag>
            </template>
          </el-table-column>
          <el-table-column label="写入行数" width="95" align="right">
            <template #default="{ row }"><span class="tabular-nums">{{ fmtNum(row.committedRows) }}</span></template>
          </el-table-column>
          <el-table-column label="水位 / 报错" min-width="180" show-overflow-tooltip>
            <template #default="{ row }">
              <span v-if="row.error" class="err-hint">{{ row.error }}</span>
              <span v-else class="mono muted-meta">{{ row.watermark || '-' }}</span>
            </template>
          </el-table-column>
        </el-table>
      </template>
    </el-drawer>
  </div>
</template>

<script setup lang="ts">
import { computed, reactive, ref, watch } from 'vue';
import { ElMessage, ElMessageBox } from 'element-plus';
import { ArrowDown, Plus, Search } from '@element-plus/icons-vue';
import { DataSourceItem, platformApi } from '@/api/platform';
import { useAuthStore } from '@/stores/auth';
import { useAiCopilotStore } from '@/stores/aiCopilot';

const props = defineProps<{
  tasks: any[];
  dataSources: DataSourceItem[];
}>();

const emit = defineEmits<{
  (e: 'reload'): void;
}>();

const auth = useAuthStore();
const copilot = useAiCopilotStore();

const SOURCE_TYPES = new Set(['mysql', 'tidb', 'postgres', 'kingbase', 'dameng', 'sqlserver', 'oracle']);
const TARGET_TYPES = new Set(['mysql', 'tidb', 'postgres', 'kingbase', 'dameng', 'starrocks']);

const supportedSources = computed(() =>
  props.dataSources.filter((d) => SOURCE_TYPES.has((d.type || '').toLowerCase()))
);
const supportedTargets = computed(() =>
  props.dataSources.filter((d) => TARGET_TYPES.has((d.type || '').toLowerCase()))
);

// List filtering & bulk selection
const keyword = ref('');
const statusFilter = ref<'ALL' | 'ENABLED' | 'PAUSED' | 'RUNNING' | 'FAILED'>('ALL');
const page = ref(1);
const pageSize = ref(10);
const selectedIds = ref<string[]>([]);
const bulkBusy = ref(false);

const filteredTasks = computed(() => {
  const kw = keyword.value.trim().toLowerCase();
  return props.tasks.filter((t) => {
    if (statusFilter.value === 'ENABLED' && !t.enabled) return false;
    if (statusFilter.value === 'PAUSED' && t.enabled) return false;
    if (statusFilter.value === 'RUNNING' && t.status !== 'RUNNING') return false;
    if (statusFilter.value === 'FAILED' && t.status !== 'FAILED' && t.status !== 'INTERRUPTED' && !t.error) {
      return false;
    }
    if (kw) {
      const hay = `${t.config?.name || ''} ${t.config?.sourceTable || ''} ${t.config?.targetTable || ''} ${t.error || ''}`.toLowerCase();
      return hay.includes(kw);
    }
    return true;
  });
});

const pagedTasks = computed(() => {
  const start = (page.value - 1) * pageSize.value;
  return filteredTasks.value.slice(start, start + pageSize.value);
});

watch([keyword, statusFilter], () => {
  page.value = 1;
});

function onSelectionChange(rows: any[]) {
  selectedIds.value = rows.map((r) => r.id);
}

// Create / Edit drawer
const drawerOpen = ref(false);
const editingId = ref<string | null>(null);
const previewing = ref(false);
const saving = ref(false);
const previewResult = ref<Record<string, any> | null>(null);
const advancedPanels = ref<string[]>([]);
const columnMappingText = ref('');

const scheduleMode = ref<'interval' | 'cron' | 'manual'>('interval');
const scheduleModeOptions = [
  { label: '固定间隔', value: 'interval' },
  { label: 'Cron 表达式', value: 'cron' },
  { label: '仅手动执行', value: 'manual' },
];
const CRON_PRESETS = [
  { label: '每 30 分钟', expr: '*/30 * * * *' },
  { label: '每小时整点', expr: '0 * * * *' },
  { label: '每天凌晨 2 点', expr: '0 2 * * *' },
  { label: '每周日凌晨 3 点', expr: '0 3 * * 0' },
];
const cronChecking = ref(false);
const drawerCronRuns = ref<string[]>([]);

const form = reactive({
  name: '',
  sourceId: '',
  targetId: '',
  sourceTable: '',
  targetTable: '',
  mode: 'FULL',
  timeColumn: '',
  intervalMinutes: 60,
  batchSize: 500,
  lookbackMinutes: 5,
  targetNamespace: '',
  cron: '',
  autoCreate: true,
  sourceQuery: '',
  starStreamLoad: false,
  maxRetries: 2,
  pageDelayMs: 0,
});

const selectedSourceDs = computed(() => props.dataSources.find((d) => d.id === form.sourceId) || null);
const selectedTargetDs = computed(() => props.dataSources.find((d) => d.id === form.targetId) || null);
const isMysqlLikeSource = computed(() => {
  const t = (selectedSourceDs.value?.type || '').toLowerCase();
  return t === 'mysql' || t === 'tidb';
});
const isStarRocksTarget = computed(() => (selectedTargetDs.value?.type || '').toLowerCase() === 'starrocks');
const targetLockedNamespace = computed(() => {
  const t = (selectedTargetDs.value?.type || '').toLowerCase();
  if (t === 'mysql' || t === 'tidb' || t === 'starrocks') {
    return selectedTargetDs.value?.databaseName || '';
  }
  return '';
});
const maxBatchSize = computed(() => (form.starStreamLoad && isStarRocksTarget.value ? 10000 : 1000));

// Source table & column pickers
const loadingSrcTables = ref(false);
const srcTables = ref<{ label: string; value: string; rawFull: string }[]>([]);
const loadingSrcCols = ref(false);
const srcColumns = ref<{ name: string; type: string; nullable?: boolean }[]>([]);
const targetDbs = ref<string[]>([]);

function formatSourceTableForDialect(ds: DataSourceItem | null, item: any): { label: string; value: string; rawFull: string } {
  const rawFull = item.fullName || (item.schema && item.tableName ? `${item.schema}.${item.tableName}` : item.tableName || item.name || '');
  const t = (ds?.type || '').toLowerCase();
  const value = (t === 'mysql' || t === 'tidb') && rawFull.includes('.') ? rawFull.split('.').pop()! : rawFull;
  const pkHint = Array.isArray(item.primaryKeys) && item.primaryKeys.length > 0 ? ` [PK: ${item.primaryKeys.join(',')}]` : '';
  return { label: `${value}${pkHint}`, value, rawFull };
}

async function loadSourceTables(dsId: string) {
  if (!dsId) return;
  loadingSrcTables.value = true;
  try {
    const ds = props.dataSources.find((d) => d.id === dsId) || null;
    const rows = await platformApi.listSourceTables(dsId);
    srcTables.value = (Array.isArray(rows) ? rows : []).map((r) => formatSourceTableForDialect(ds, r));
  } catch (e: any) {
    ElMessage.error(e.message || '拉取源表清单失败');
  } finally {
    loadingSrcTables.value = false;
  }
}

async function loadSourceColumns() {
  if (!form.sourceId || !form.sourceTable) return;
  loadingSrcCols.value = true;
  try {
    const match = srcTables.value.find((t) => t.value === form.sourceTable);
    const ds = selectedSourceDs.value;
    const tableRef =
      match?.rawFull ||
      (isMysqlLikeSource.value && ds?.databaseName && !form.sourceTable.includes('.')
        ? `${ds.databaseName}.${form.sourceTable}`
        : form.sourceTable);
    const cols = await platformApi.listSourceColumns(form.sourceId, tableRef);
    srcColumns.value = (Array.isArray(cols) ? cols : []).map((c: any) => ({
      name: c.name || c.columnName || String(c),
      type: c.type || c.dataType || '',
      nullable: c.nullable,
    }));
    if (form.mode === 'TIME' && !form.timeColumn) {
      const timeCandidate = srcColumns.value.find((c) => /date|time/i.test(c.type) || /update|modify|mtime/i.test(c.name));
      if (timeCandidate) form.timeColumn = timeCandidate.name;
    }
  } catch (e: any) {
    ElMessage.error(e.message || '读取源表列清单失败');
  } finally {
    loadingSrcCols.value = false;
  }
}

async function onSourceChange() {
  srcTables.value = [];
  srcColumns.value = [];
  previewResult.value = null;
  if (form.sourceId) await loadSourceTables(form.sourceId);
}

async function onTargetChange() {
  targetDbs.value = [];
  previewResult.value = null;
  if (!isStarRocksTarget.value) {
    form.starStreamLoad = false;
    if (form.batchSize > 1000) form.batchSize = 1000;
  }
  if (targetLockedNamespace.value) {
    form.targetNamespace = targetLockedNamespace.value;
    return;
  }
  if (form.targetId) {
    try {
      targetDbs.value = await platformApi.listTargetDatabases(form.targetId);
      if (!form.targetNamespace && targetDbs.value.length > 0) {
        form.targetNamespace = targetDbs.value.includes('public') ? 'public' : targetDbs.value[0];
      }
    } catch {
      // allow manual entry
    }
  }
}

function onSourceTablePicked() {
  previewResult.value = null;
  const bare = form.sourceTable.includes('.') ? form.sourceTable.split('.').pop()! : form.sourceTable;
  if (!editingId.value && bare) {
    if (!form.targetTable) form.targetTable = bare.toLowerCase();
    if (!form.name) form.name = `${selectedSourceDs.value?.name || 'JDBC'}-${bare}`;
  }
  if (form.mode === 'TIME') loadSourceColumns();
}

function onModeChange() {
  if (form.mode === 'TIME') {
    if (form.lookbackMinutes < 1) form.lookbackMinutes = 5;
    if (form.sourceId && form.sourceTable) loadSourceColumns();
  }
}

function onStreamLoadToggle() {
  if (!form.starStreamLoad && form.batchSize > 1000) {
    form.batchSize = 1000;
  }
}

function onScheduleModeChange() {
  drawerCronRuns.value = [];
  if (scheduleMode.value === 'interval') {
    form.cron = '';
    if (form.intervalMinutes < 1) form.intervalMinutes = 60;
  } else if (scheduleMode.value === 'cron') {
    form.intervalMinutes = 0;
    if (!form.cron) form.cron = '0 2 * * *';
  } else {
    form.intervalMinutes = 0;
    form.cron = '';
  }
}

async function previewDrawerCron() {
  if (!form.cron.trim()) return;
  cronChecking.value = true;
  try {
    const res = await platformApi.previewCron(form.cron.trim(), 5);
    drawerCronRuns.value = Array.isArray(res?.nextRuns) ? res.nextRuns : [];
  } catch (e: any) {
    drawerCronRuns.value = [];
    ElMessage.error(e.message || 'Cron 表达式无效');
  } finally {
    cronChecking.value = false;
  }
}

function parseColumnMapping(raw: string): Record<string, string> {
  const out: Record<string, string> = {};
  for (const line of raw.split(/\r?\n/)) {
    const s = line.trim();
    if (!s) continue;
    const eq = s.indexOf('=');
    if (eq <= 0 || eq === s.length - 1) throw new Error(`字段映射格式错误：${s}（请使用 源列=目标列）`);
    out[s.slice(0, eq).trim()] = s.slice(eq + 1).trim();
  }
  return out;
}

function buildPayload() {
  const cron = scheduleMode.value === 'cron' ? form.cron.trim() || null : null;
  const intervalMinutes = scheduleMode.value === 'interval' ? Math.max(1, Number(form.intervalMinutes) || 60) : 0;
  return {
    name: form.name.trim(),
    sourceId: form.sourceId,
    targetId: form.targetId,
    sourceTable: form.sourceTable.trim(),
    targetTable: form.targetTable.trim(),
    mode: form.mode,
    timeColumn: form.mode === 'TIME' ? form.timeColumn.trim() : null,
    intervalMinutes,
    batchSize: Math.min(maxBatchSize.value, Math.max(1, Number(form.batchSize) || 500)),
    lookbackMinutes: form.mode === 'TIME' ? Math.max(1, Number(form.lookbackMinutes) || 5) : 0,
    targetNamespace: form.targetNamespace.trim() || null,
    columnMapping: parseColumnMapping(columnMappingText.value),
    cron,
    autoCreate: Boolean(form.autoCreate),
    sourceQuery: isMysqlLikeSource.value && form.mode === 'FULL' && form.sourceQuery.trim() ? form.sourceQuery.trim() : null,
    starStreamLoad: Boolean(isStarRocksTarget.value && form.starStreamLoad),
    maxRetries: Number(form.maxRetries) || 0,
    pageDelayMs: Number(form.pageDelayMs) || 0,
  };
}

function openCreate() {
  editingId.value = null;
  previewResult.value = null;
  drawerCronRuns.value = [];
  srcTables.value = [];
  srcColumns.value = [];
  targetDbs.value = [];
  columnMappingText.value = '';
  advancedPanels.value = [];
  scheduleMode.value = 'interval';
  Object.assign(form, {
    name: '',
    sourceId: '',
    targetId: '',
    sourceTable: '',
    targetTable: '',
    mode: 'FULL',
    timeColumn: '',
    intervalMinutes: 60,
    batchSize: 500,
    lookbackMinutes: 5,
    targetNamespace: '',
    cron: '',
    autoCreate: true,
    sourceQuery: '',
    starStreamLoad: false,
    maxRetries: 2,
    pageDelayMs: 0,
  });
  drawerOpen.value = true;
}

function openEdit(row: any) {
  const c = row.config || {};
  editingId.value = row.id;
  previewResult.value = null;
  drawerCronRuns.value = [];
  srcTables.value = [];
  srcColumns.value = [];
  Object.assign(form, {
    name: c.name || '',
    sourceId: c.sourceId || '',
    targetId: c.targetId || '',
    sourceTable: c.sourceTable || '',
    targetTable: c.targetTable || '',
    mode: c.mode || 'FULL',
    timeColumn: c.timeColumn || '',
    intervalMinutes: c.intervalMinutes || 0,
    batchSize: c.batchSize || 500,
    lookbackMinutes: c.lookbackMinutes || 5,
    targetNamespace: c.targetNamespace || '',
    cron: c.cron || '',
    autoCreate: Boolean(c.autoCreate),
    sourceQuery: c.sourceQuery || '',
    starStreamLoad: Boolean(c.starStreamLoad),
    maxRetries: c.maxRetries ?? 2,
    pageDelayMs: c.pageDelayMs ?? 0,
  });
  scheduleMode.value = c.cron ? 'cron' : c.intervalMinutes > 0 ? 'interval' : 'manual';
  columnMappingText.value = Object.entries(c.columnMapping || {})
    .map(([k, v]) => `${k}=${v}`)
    .join('\n');
  advancedPanels.value = columnMappingText.value || c.sourceQuery || c.pageDelayMs ? ['adv'] : [];
  drawerOpen.value = true;
  if (form.targetId && !targetLockedNamespace.value) onTargetChange();
}

async function runPreview() {
  previewing.value = true;
  try {
    const payload = buildPayload();
    previewResult.value = await platformApi.previewJdbcBatch(payload);
    ElMessage.success('Dry-Run 预检通过');
  } catch (e: any) {
    previewResult.value = null;
    ElMessage.error(e.message || '预检失败');
  } finally {
    previewing.value = false;
  }
}

async function saveTask() {
  saving.value = true;
  try {
    const payload = buildPayload();
    if (editingId.value) {
      await platformApi.updateJdbcBatchTask(editingId.value, payload);
      ElMessage.success('JDBC 批同步任务已更新');
    } else {
      await platformApi.createJdbcBatchTask(payload);
      ElMessage.success('JDBC 批同步任务已创建（默认暂停，可先点「执行」验证）');
    }
    drawerOpen.value = false;
    emit('reload');
  } catch (e: any) {
    ElMessage.error(e.message || '保存失败');
  } finally {
    saving.value = false;
  }
}

// Single & Bulk Actions
async function runAction(row: any, action: 'run' | 'pause' | 'resume' | 'delete') {
  if (action === 'delete') {
    try {
      await ElMessageBox.confirm(`确认删除批同步任务「${row.config?.name || row.id}」？目标表数据将保留。`, '删除确认', {
        type: 'warning',
        confirmButtonText: '删除',
        cancelButtonText: '取消',
      });
    } catch {
      return;
    }
  }
  try {
    await platformApi.jdbcBatchAction(row.id, action);
    const map: Record<string, string> = {
      run: '已加入执行队列',
      pause: '已暂停定时调度',
      resume: '已启用定时调度',
      delete: '任务已删除',
    };
    ElMessage.success(map[action]);
    emit('reload');
  } catch (e: any) {
    ElMessage.error(e.message || '操作失败');
  }
}

async function runBulk(action: 'resume' | 'pause' | 'run') {
  if (selectedIds.value.length === 0) return;
  bulkBusy.value = true;
  let ok = 0;
  let fail = 0;
  try {
    for (const id of selectedIds.value) {
      try {
        await platformApi.jdbcBatchAction(id, action);
        ok++;
      } catch {
        fail++;
      }
    }
    if (fail === 0) ElMessage.success(`批量操作完成：成功 ${ok} 项`);
    else ElMessage.warning(`批量操作完成：成功 ${ok} 项，跳过/失败 ${fail} 项`);
    emit('reload');
  } finally {
    bulkBusy.value = false;
  }
}

function handleMore(row: any, cmd: string) {
  if (cmd === 'watermark') {
    openHistory(row);
    return;
  }
  if (cmd === 'ai') {
    askAiDiagnose(row);
    return;
  }
  if (cmd === 'delete') {
    runAction(row, 'delete');
  }
}

function askAiDiagnose(row: any) {
  copilot.openDrawer({
    sourceId: row.config?.sourceId,
    prompt: `无日志 JDBC 批同步任务「${row.config?.name}」（${row.config?.sourceTable} → ${row.config?.targetTable}，模式 ${row.config?.mode}）执行报错：${row.error || '未知错误'}。请帮我分析可能原因并给出具体修改建议。`,
  });
}

// Execution History & Watermark Drawer
const historyOpen = ref(false);
const historyJobId = ref<string | null>(null);
const watermarkInput = ref('');
const watermarkSaving = ref(false);
const activeHistoryJob = computed(() => props.tasks.find((t) => t.id === historyJobId.value) || null);

function openHistory(row: any) {
  historyJobId.value = row.id;
  watermarkInput.value = row.watermark || '';
  historyOpen.value = true;
}

async function submitResetWatermark(clearAll: boolean) {
  if (!activeHistoryJob.value) return;
  if (clearAll) {
    try {
      await ElMessageBox.confirm('确认清空当前增量水位？下次执行将从头开始拉取并 Upsert 目标表。', '重置水位确认', {
        type: 'warning',
        confirmButtonText: '确认清空',
        cancelButtonText: '取消',
      });
    } catch {
      return;
    }
  }
  watermarkSaving.value = true;
  try {
    await platformApi.resetJdbcBatchWatermark(activeHistoryJob.value.id, clearAll ? '' : watermarkInput.value.trim());
    ElMessage.success(clearAll ? '增量水位已清空' : '水位已更新');
    if (clearAll) watermarkInput.value = '';
    emit('reload');
  } catch (e: any) {
    ElMessage.error(e.message || '重置水位失败');
  } finally {
    watermarkSaving.value = false;
  }
}

// Batch Multi-Table Create
const batchOpen = ref(false);
const batchSaving = ref(false);
const batchLoadingTables = ref(false);
const batchSrcTables = ref<{ label: string; value: string; rawFull: string }[]>([]);
const batchTableFilter = ref('');
const batchTablesText = ref('');
const batchTargetDbs = ref<string[]>([]);
const batchScheduleMode = ref<'interval' | 'cron' | 'manual'>('interval');

const batchForm = reactive({
  namePrefix: '',
  sourceId: '',
  targetId: '',
  targetPrefix: '',
  lowerCaseTableName: true,
  targetNamespace: '',
  mode: 'FULL',
  timeColumn: '',
  intervalMinutes: 60,
  cron: '',
  batchSize: 500,
  lookbackMinutes: 5,
  autoCreate: true,
  starStreamLoad: false,
  maxRetries: 2,
  pageDelayMs: 0,
  startEnabled: false,
});

const batchTargetLockedNs = computed(() => {
  const ds = props.dataSources.find((d) => d.id === batchForm.targetId);
  const t = (ds?.type || '').toLowerCase();
  return t === 'mysql' || t === 'tidb' || t === 'starrocks' ? ds?.databaseName || '' : '';
});

const filteredBatchTables = computed(() => {
  const kw = batchTableFilter.value.trim().toLowerCase();
  const list = kw ? batchSrcTables.value.filter((t) => t.value.toLowerCase().includes(kw)) : batchSrcTables.value;
  return list.slice(0, 80);
});

function parseBatchTableList(): string[] {
  return Array.from(
    new Set(
      batchTablesText.value
        .split(/[\r\n,]+/)
        .map((s) => s.trim())
        .filter(Boolean)
    )
  );
}

function isBatchTableSelected(v: string): boolean {
  return parseBatchTableList().includes(v);
}

function toggleBatchTable(v: string) {
  const set = new Set(parseBatchTableList());
  if (set.has(v)) set.delete(v);
  else set.add(v);
  batchTablesText.value = Array.from(set).join('\n');
}

function selectAllBatchFiltered() {
  const set = new Set(parseBatchTableList());
  for (const t of filteredBatchTables.value) set.add(t.value);
  batchTablesText.value = Array.from(set).join('\n');
}

function openBatchCreate() {
  batchSrcTables.value = [];
  batchTableFilter.value = '';
  batchTargetDbs.value = [];
  batchScheduleMode.value = 'interval';
  batchOpen.value = true;
}

async function onBatchSourceChange() {
  batchSrcTables.value = [];
  if (batchForm.sourceId) await loadBatchSourceTables();
}

async function loadBatchSourceTables() {
  if (!batchForm.sourceId) return;
  batchLoadingTables.value = true;
  try {
    const ds = props.dataSources.find((d) => d.id === batchForm.sourceId) || null;
    const rows = await platformApi.listSourceTables(batchForm.sourceId);
    batchSrcTables.value = (Array.isArray(rows) ? rows : []).map((r) => formatSourceTableForDialect(ds, r));
  } catch (e: any) {
    ElMessage.error(e.message || '拉取源库表失败');
  } finally {
    batchLoadingTables.value = false;
  }
}

async function onBatchTargetChange() {
  batchTargetDbs.value = [];
  if (batchTargetLockedNs.value) {
    batchForm.targetNamespace = batchTargetLockedNs.value;
    return;
  }
  if (batchForm.targetId) {
    try {
      batchTargetDbs.value = await platformApi.listTargetDatabases(batchForm.targetId);
      if (!batchForm.targetNamespace && batchTargetDbs.value.length > 0) {
        batchForm.targetNamespace = batchTargetDbs.value.includes('public') ? 'public' : batchTargetDbs.value[0];
      }
    } catch {
      // allow manual entry
    }
  }
}

async function submitBatchCreate() {
  const tables = parseBatchTableList();
  if (!batchForm.sourceId || !batchForm.targetId || tables.length === 0) {
    ElMessage.warning('请选择源库、目标库并选择至少一张源表');
    return;
  }
  batchSaving.value = true;
  try {
    const cron = batchScheduleMode.value === 'cron' ? batchForm.cron.trim() || null : null;
    const intervalMinutes = batchScheduleMode.value === 'interval' ? Math.max(1, Number(batchForm.intervalMinutes) || 60) : 0;
    const res = await platformApi.batchCreateNonCdcSchedules({
      ...batchForm,
      sourceTables: tables,
      cron,
      intervalMinutes,
      timeColumn: batchForm.mode === 'TIME' ? batchForm.timeColumn.trim() || null : null,
    });
    ElMessage.success(`批量创建成功：共 ${res?.created ?? tables.length} 个定时任务`);
    batchOpen.value = false;
    batchTablesText.value = '';
    emit('reload');
  } catch (e: any) {
    ElMessage.error(e.message || '批量创建失败');
  } finally {
    batchSaving.value = false;
  }
}

// Helper formatters
function dsLabel(id?: string): string {
  const ds = props.dataSources.find((d) => d.id === id);
  return ds ? ds.name : id || '-';
}

function modeLabel(mode?: string): string {
  if (mode === 'ID') return 'ID 增量';
  if (mode === 'TIME') return '时间增量';
  return '全量 FULL';
}

function hasSchedule(c?: any): boolean {
  return Boolean(c && (c.cron || (c.intervalMinutes && c.intervalMinutes > 0)));
}

function scheduleSummary(c?: any): string {
  if (!c) return '-';
  if (c.cron) return `Cron ${c.cron}`;
  if (c.intervalMinutes > 0) return `每 ${c.intervalMinutes} 分钟`;
  return '仅手动触发';
}

function statusTagType(row: any): 'success' | 'warning' | 'danger' | 'info' {
  if (row.status === 'RUNNING' || row.status === 'QUEUED') return 'warning';
  if (row.status === 'FAILED' || row.status === 'INTERRUPTED') return 'danger';
  if (row.enabled) return 'success';
  return 'info';
}

function statusLabel(row: any): string {
  if (row.status === 'RUNNING') return '执行中';
  if (row.status === 'QUEUED') return '排队中';
  if (row.status === 'RETRY_WAIT') return `退避重试 #${row.retryAttempt || 1}`;
  if (row.status === 'FAILED') return '执行失败';
  if (row.status === 'INTERRUPTED') return '上次中断';
  return row.enabled ? '定时开启' : '已暂停';
}

function fmtNum(v: any): string {
  const n = Number(v ?? 0);
  return Number.isFinite(n) ? n.toLocaleString() : '0';
}

function fmtDuration(ms: number): string {
  if (ms < 1000) return `${ms}ms`;
  const s = Math.round(ms / 100) / 10;
  return s < 60 ? `${s}s` : `${Math.floor(s / 60)}m${Math.round(s % 60)}s`;
}

function fmtShortTime(ts?: number): string {
  if (!ts) return '-';
  const d = new Date(ts);
  const pad = (n: number) => String(n).padStart(2, '0');
  return `${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}`;
}

async function copyText(text: string) {
  try {
    await navigator.clipboard.writeText(text);
    ElMessage.success('已复制到剪贴板');
  } catch {
    ElMessage.warning('复制失败，请手动复制');
  }
}

// Expose AI draft loader to parent NonCdcView
function openWithAiDraft(d: Record<string, any>) {
  openCreate();
  const cronStr = typeof d.cron === 'string' ? d.cron.trim() : '';
  const intervalRaw = Number(d.intervalMinutes ?? 60);
  scheduleMode.value = cronStr ? 'cron' : intervalRaw > 0 ? 'interval' : 'manual';
  Object.assign(form, {
    name: String(d.name || ''),
    sourceId: String(d.sourceId || ''),
    targetId: String(d.targetId || ''),
    sourceTable: String(d.sourceTable || ''),
    targetTable: String(d.targetTable || ''),
    mode: ['FULL', 'ID', 'TIME'].includes(String(d.mode || '').toUpperCase())
      ? String(d.mode).toUpperCase()
      : 'FULL',
    timeColumn: String(d.timeColumn || ''),
    intervalMinutes: scheduleMode.value === 'interval' ? Math.min(1440, Math.max(1, intervalRaw)) : 0,
    batchSize: Math.min(d.starStreamLoad ? 10000 : 1000, Math.max(1, Number(d.batchSize ?? 500) || 500)),
    lookbackMinutes: Math.max(1, Number(d.lookbackMinutes ?? 5) || 5),
    targetNamespace: String(d.targetNamespace || ''),
    cron: cronStr,
    autoCreate: d.autoCreate !== false,
    starStreamLoad: Boolean(d.starStreamLoad),
  });
  ElMessage.success('已将 AI 生成的 JDBC 批同步配置填入向导，建议先点 Dry-Run 预检');
}

defineExpose({ openWithAiDraft });
</script>

<style scoped>
.cell-stack {
  display: flex;
  flex-direction: column;
  gap: 2px;
}

.cell-title {
  font-weight: 600;
  color: var(--dsp-text);
}

.route-arrow {
  margin: 0 5px;
  color: var(--dsp-text-muted);
}

.muted-meta {
  font-size: 12px;
  color: var(--dsp-text-muted);
}

.err-hint {
  font-size: 12px;
  color: var(--dsp-danger);
}

.grid-2 {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 12px;
}

.grid-3 {
  display: grid;
  grid-template-columns: repeat(3, minmax(0, 1fr));
  gap: 12px;
}

.label-with-action {
  display: flex;
  align-items: center;
  justify-content: space-between;
  width: 100%;
  gap: 8px;
}

.sched-box {
  width: 100%;
  padding: 12px 14px;
  border-radius: 10px;
  border: 1px solid var(--dsp-border);
  background: var(--dsp-surface-2);
}

.sched-detail {
  margin-top: 10px;
  display: flex;
  align-items: center;
  gap: 8px;
  flex-wrap: wrap;
  font-size: 12.5px;
  color: var(--dsp-text-secondary);
}

.sched-cron-wrap {
  display: flex;
  flex-direction: column;
  gap: 8px;
}

.cron-presets {
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
}

.preset-chip {
  padding: 3px 9px;
  border-radius: 7px;
  border: 1px solid var(--dsp-border);
  background: var(--dsp-surface);
  color: var(--dsp-text-secondary);
  font-size: 11.5px;
  cursor: pointer;
  transition: border-color 0.14s var(--dsp-ease-fast), color 0.14s var(--dsp-ease-fast);
}

.preset-chip:hover {
  border-color: var(--dsp-accent);
  color: var(--dsp-accent-text);
}

.cron-runs {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 6px;
}

.check-row {
  display: flex;
  flex-wrap: wrap;
  gap: 16px;
}

.preview-panel {
  margin-top: 16px;
  padding: 14px 16px;
  border-radius: 12px;
  border: 1px solid var(--dsp-border);
  background: var(--dsp-surface-2);
}

.preview-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  flex-wrap: wrap;
  gap: 8px;
}

.ddl-box {
  margin-top: 12px;
}

.ddl-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  margin-bottom: 6px;
}

.preview-code {
  margin: 0;
  padding: 10px 12px;
  border-radius: 8px;
  background: var(--dsp-code-bg);
  border: 1px solid var(--dsp-border);
  font-size: 12px;
  max-height: 220px;
  overflow: auto;
  white-space: pre-wrap;
  word-break: break-word;
  color: var(--dsp-text);
}

.drawer-footer-bar {
  display: flex;
  align-items: center;
  justify-content: space-between;
}

.batch-picker-box {
  width: 100%;
  padding: 10px 12px;
  margin-bottom: 8px;
  border-radius: 10px;
  border: 1px solid var(--dsp-border);
  background: var(--dsp-surface-2);
}

.batch-picker-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  margin-bottom: 8px;
}

.batch-picker-chips {
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
  max-height: 150px;
  overflow-y: auto;
}

.table-chip {
  padding: 3px 9px;
  border-radius: 7px;
  border: 1px solid var(--dsp-border);
  background: var(--dsp-surface);
  color: var(--dsp-text-secondary);
  font-size: 11.5px;
  cursor: pointer;
  transition: all 0.14s var(--dsp-ease-fast);
}

.table-chip.active {
  border-color: var(--dsp-accent);
  background: var(--dsp-accent-soft);
  color: var(--dsp-accent-text);
  font-weight: 600;
}

.err-diag-bar {
  display: flex;
  align-items: center;
  gap: 10px;
  margin-bottom: 14px;
}

.wm-box {
  padding: 12px 14px;
  border-radius: 10px;
  border: 1px solid var(--dsp-border);
  background: var(--dsp-surface-2);
  margin-bottom: 16px;
}

.wm-title {
  font-size: 12.5px;
  font-weight: 600;
  color: var(--dsp-text);
  margin-bottom: 8px;
}

.wm-controls {
  display: flex;
  align-items: center;
  gap: 8px;
}

.hist-title {
  margin: 0 0 8px;
  font-size: 13px;
  font-weight: 600;
  color: var(--dsp-text);
}
</style>
