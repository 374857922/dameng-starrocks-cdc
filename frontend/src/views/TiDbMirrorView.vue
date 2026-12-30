<template>
  <div>
    <!-- Page Header -->
    <div class="dsp-page-header">
      <div>
        <h1 class="dsp-page-title">TiDB 跨库增量同步</h1>
        <p class="dsp-page-subtitle tabular-nums">
          同集群 SQL 增量镜像 · 时间列 <code class="mono">sync_update_time</code> · {{ jobs.length }} 个任务
        </p>
      </div>
      <div class="dsp-toolbar-right">
        <el-switch v-model="autoPoll" active-text="自动轮询" size="small" />
        <el-button :loading="listLoading" @click="loadTasks(true)">
          <el-icon style="margin-right: 4px"><Refresh /></el-icon>
          刷新
        </el-button>
        <el-button
          type="primary"
          :disabled="auth.isStandby || Boolean(auth.health?.haEnabled)"
          @click="openCreateDrawer"
        >
          <el-icon style="margin-right: 4px"><Plus /></el-icon>
          新建跨库同步
        </el-button>
      </div>
    </div>

    <el-alert
      v-if="auth.health?.haEnabled"
      type="warning"
      :closable="false"
      show-icon
      title="TiDB 同集群 SQL 跨库同步当前仅支持单控制器模式。"
      style="margin-bottom: 16px"
    />

    <!-- Unified macOS Telemetry Strip -->
    <section class="dsp-telemetry-strip" aria-label="TiDB 跨库同步指标">
      <div class="dsp-telemetry-cell">
        <span class="dsp-telemetry-label"><span class="dsp-dot" aria-hidden="true" />镜像任务</span>
        <strong class="dsp-telemetry-value tabular-nums">{{ jobs.length }}</strong>
        <span class="dsp-telemetry-meta">定时启用 {{ enabledCount }} 项</span>
      </div>
      <div class="dsp-telemetry-cell">
        <span class="dsp-telemetry-label"><span class="dsp-dot dsp-dot-ok" aria-hidden="true" />正在执行</span>
        <strong class="dsp-telemetry-value tabular-nums">{{ runningCount }}</strong>
        <span class="dsp-telemetry-meta">单表独占写入游标</span>
      </div>
      <div class="dsp-telemetry-cell">
        <span class="dsp-telemetry-label"><span class="dsp-dot" :class="driftCount > 0 ? 'dsp-dot-warn' : ''" aria-hidden="true" />对账差异</span>
        <strong class="dsp-telemetry-value tabular-nums" :class="{ 'val-warn': driftCount > 0 }">{{ driftCount }}</strong>
        <span class="dsp-telemetry-meta">缺行 / 值差异 / 多余行</span>
      </div>
      <div class="dsp-telemetry-cell">
        <span class="dsp-telemetry-label"><span class="dsp-dot" :class="failedCount > 0 ? 'dsp-dot-err' : ''" aria-hidden="true" />异常 / 中断</span>
        <strong class="dsp-telemetry-value tabular-nums" :class="{ 'val-err': failedCount > 0 }">{{ failedCount }}</strong>
        <span class="dsp-telemetry-meta">最近执行报错任务</span>
      </div>
    </section>

    <!-- Task List Workspace (single-layer in Cards view, card surface in Table view) -->
    <div :class="viewMode === 'table' ? 'dsp-card tm-panel' : 'tm-flat-panel'">
      <div class="dsp-toolbar">
        <div class="dsp-toolbar-left">
          <el-input
            v-model="taskKeyword"
            clearable
            placeholder="搜索源表 / 目标表 / 任务 ID..."
            style="width: 240px"
            :prefix-icon="Search"
          />
          <el-select v-model="statusFilter" style="width: 140px">
            <el-option label="全部状态" value="ALL" />
            <el-option label="定时已启用" value="ENABLED" />
            <el-option label="定时已暂停" value="PAUSED" />
            <el-option label="存在差异" value="DRIFT" />
            <el-option label="异常 / 中断" value="ERROR" />
          </el-select>
        </div>
        <div class="dsp-toolbar-right">
          <template v-if="selectedJobIds.length > 0">
            <span class="muted-meta tabular-nums">已选 {{ selectedJobIds.length }} 项</span>
            <el-button size="small" plain :loading="bulkBusy" :disabled="auth.isStandby" @click="runBulk('resume')">
              批量启动
            </el-button>
            <el-button size="small" plain :loading="bulkBusy" :disabled="auth.isStandby" @click="runBulk('pause')">
              批量暂停
            </el-button>
            <el-button size="small" plain :loading="bulkBusy" :disabled="auth.isStandby" @click="runBulk('audit')">
              批量对账
            </el-button>
          </template>
          <el-segmented v-model="viewMode" :options="viewOptions" size="small" />
        </div>
      </div>

      <el-empty
        v-if="pagedJobs.length === 0"
        description="暂无符合条件的 TiDB 跨库同步任务，点击右上角「新建跨库同步」配置"
      />

      <!-- Card Grid View -->
      <div v-else-if="viewMode === 'cards'" class="tm-card-grid">
        <div v-for="job in pagedJobs" :key="job.id" class="tm-job-card dsp-card-interactive">
          <div class="tm-job-top">
            <div class="tm-job-title-block">
              <div class="tm-job-route mono" :title="`${job.row?.table || '-'} → ${job.row?.target || '-'}`">
                <el-checkbox
                  :model-value="selectedJobIds.includes(job.id)"
                  style="margin-right: 6px; vertical-align: middle"
                  @change="toggleJobSelect(job.id, Boolean($event))"
                />
                <span>{{ job.row?.table || '-' }}</span>
                <span class="route-arrow">→</span>
                <span>{{ job.row?.target || '-' }}</span>
              </div>
              <div class="tm-job-sub">
                <span class="mono">#{{ job.id.slice(0, 8) }}</span>
                <span>·</span>
                <span>{{ findSourceLabel(job.config?.sourceId) }}</span>
              </div>
            </div>
            <div class="tm-job-badges">
              <el-tag size="small" :type="statusTagType(job.status)" effect="plain">{{ job.status || '-' }}</el-tag>
              <el-tag size="small" :type="job.enabled ? 'success' : 'warning'" effect="plain">
                {{ job.enabled ? '定时开启' : '已暂停' }}
              </el-tag>
              <el-tag
                v-if="job.config?.deleteMode === 'DELETE'"
                size="small"
                type="danger"
                effect="plain"
              >
                DELETE
              </el-tag>
            </div>
          </div>

          <div class="tm-mini-metrics">
            <div class="tm-mini-stat">
              <span>水位</span>
              <strong class="mono tabular-nums">{{ job.watermark || '-' }}</strong>
            </div>
            <div class="tm-mini-stat">
              <span>扫描 / 写入</span>
              <strong class="tabular-nums">{{ fmtNum(job.scanned) }} / {{ fmtNum(job.affected) }}</strong>
            </div>
            <div class="tm-mini-stat">
              <span>多余 / 对账差异</span>
              <strong
                class="tabular-nums"
                :class="{ 'val-warn': (job.missing || 0) > 0 || (job.drift ?? -1) > 0 }"
              >
                {{ fmtNum(job.missing) }} / {{ job.drift >= 0 ? fmtNum(job.drift) : '未对账' }}
              </strong>
            </div>
            <div class="tm-mini-stat">
              <span>下次调度</span>
              <strong class="mono tabular-nums">{{ fmtShortTime(job.nextRun) }}</strong>
            </div>
          </div>

          <div class="tm-job-meta">
            <span>间隔 {{ job.config?.intervalSeconds ?? '-' }}s · 分页 {{ job.config?.pageSize ?? '-' }} · 延迟 {{ job.config?.delaySeconds ?? '-' }}s</span>
            <span>{{ formatPairs(job.row?.columns).length }} 列映射</span>
          </div>

          <div v-if="job.error" class="tm-job-err" :title="job.error">
            最近异常：{{ job.error }}
          </div>

          <div class="tm-job-footer">
            <div class="dsp-action-row">
              <el-button
                v-if="!job.enabled"
                link
                size="small"
                class="dsp-action-btn-start"
                :disabled="isJobActionDisabled(job, 'resume')"
                @click="runJobAction(job, 'resume')"
              >
                启动定时
              </el-button>
              <el-button
                v-else
                link
                size="small"
                class="dsp-action-btn-stop"
                :disabled="isJobActionDisabled(job, 'pause')"
                @click="runJobAction(job, 'pause')"
              >
                暂停定时
              </el-button>
              <el-button
                link
                size="small"
                class="dsp-action-btn-secondary"
                :disabled="isJobActionDisabled(job, 'run')"
                @click="runJobAction(job, 'run')"
              >
                执行一次
              </el-button>
              <el-button
                link
                size="small"
                class="dsp-action-btn-secondary"
                :disabled="isJobActionDisabled(job, 'audit')"
                @click="runJobAction(job, 'audit')"
              >
                只对账
              </el-button>
              <el-button
                link
                size="small"
                class="dsp-action-btn-secondary"
                @click="openJobDetail(job)"
              >
                详情
              </el-button>
              <el-dropdown trigger="click" @command="handleJobDropdown(job, $event)">
                <el-button link size="small" class="dsp-action-btn-secondary">
                  更多<el-icon style="margin-left: 2px; font-size: 11px"><ArrowDown /></el-icon>
                </el-button>
                <template #dropdown>
                  <el-dropdown-menu>
                    <el-dropdown-item command="edit" :disabled="auth.isStandby || job.status === 'RUNNING'">
                      在线编辑参数
                    </el-dropdown-item>
                    <el-dropdown-item
                      command="repair"
                      :disabled="isJobActionDisabled(job, 'repair')"
                    >
                      全量修复写入
                    </el-dropdown-item>
                    <el-dropdown-item
                      divided
                      command="delete"
                      class="dsp-dropdown-danger"
                      :disabled="isJobActionDisabled(job, 'delete')"
                    >
                      删除任务配置
                    </el-dropdown-item>
                  </el-dropdown-menu>
                </template>
              </el-dropdown>
            </div>
          </div>
        </div>
      </div>

      <!-- High-Density Table View -->
      <el-table v-else :data="pagedJobs" stripe style="width: 100%" @selection-change="onTableSelect">
        <el-table-column type="selection" width="44" />
        <el-table-column label="源表 → 目标表" min-width="240" show-overflow-tooltip>
          <template #default="{ row }">
            <div class="tbl-route-cell">
              <strong class="mono">{{ row.row?.table || '-' }} → {{ row.row?.target || '-' }}</strong>
              <span class="muted-meta">{{ findSourceLabel(row.config?.sourceId) }}</span>
            </div>
          </template>
        </el-table-column>
        <el-table-column label="状态 / 调度" width="165">
          <template #default="{ row }">
            <div style="display: flex; gap: 5px; flex-wrap: wrap">
              <el-tag size="small" :type="statusTagType(row.status)" effect="plain">{{ row.status || '-' }}</el-tag>
              <el-tag size="small" :type="row.enabled ? 'success' : 'warning'" effect="plain">
                {{ row.enabled ? '定时中' : '暂停' }}
              </el-tag>
            </div>
          </template>
        </el-table-column>
        <el-table-column label="水位 (watermark)" min-width="155" show-overflow-tooltip>
          <template #default="{ row }">
            <span class="mono tabular-nums">{{ row.watermark || '-' }}</span>
          </template>
        </el-table-column>
        <el-table-column label="扫描 / 写入" width="130" align="right">
          <template #default="{ row }">
            <span class="tabular-nums">{{ fmtNum(row.scanned) }} / {{ fmtNum(row.affected) }}</span>
          </template>
        </el-table-column>
        <el-table-column label="多余 / 对账差异" width="135" align="right">
          <template #default="{ row }">
            <span
              class="tabular-nums"
              :class="{ 'val-warn': (row.missing || 0) > 0 || (row.drift ?? -1) > 0 }"
            >
              {{ fmtNum(row.missing) }} / {{ row.drift >= 0 ? fmtNum(row.drift) : '未对账' }}
            </span>
          </template>
        </el-table-column>
        <el-table-column label="下次调度" width="145">
          <template #default="{ row }">
            <span class="mono tabular-nums">{{ fmtShortTime(row.nextRun) }}</span>
          </template>
        </el-table-column>
        <el-table-column label="操作" width="295" fixed="right">
          <template #default="{ row }">
            <div class="dsp-action-row">
              <el-button
                v-if="!row.enabled"
                link
                size="small"
                class="dsp-action-btn-start"
                :disabled="isJobActionDisabled(row, 'resume')"
                @click="runJobAction(row, 'resume')"
              >
                启动
              </el-button>
              <el-button
                v-else
                link
                size="small"
                class="dsp-action-btn-stop"
                :disabled="isJobActionDisabled(row, 'pause')"
                @click="runJobAction(row, 'pause')"
              >
                暂停
              </el-button>
              <el-button
                link
                size="small"
                class="dsp-action-btn-secondary"
                :disabled="isJobActionDisabled(row, 'run')"
                @click="runJobAction(row, 'run')"
              >
                执行
              </el-button>
              <el-button
                link
                size="small"
                class="dsp-action-btn-secondary"
                :disabled="isJobActionDisabled(row, 'audit')"
                @click="runJobAction(row, 'audit')"
              >
                对账
              </el-button>
              <el-button
                link
                size="small"
                class="dsp-action-btn-secondary"
                @click="openJobDetail(row)"
              >
                详情
              </el-button>
              <el-dropdown trigger="click" @command="handleJobDropdown(row, $event)">
                <el-button link size="small" class="dsp-action-btn-secondary">
                  更多<el-icon style="margin-left: 2px; font-size: 11px"><ArrowDown /></el-icon>
                </el-button>
                <template #dropdown>
                  <el-dropdown-menu>
                    <el-dropdown-item command="edit" :disabled="auth.isStandby || row.status === 'RUNNING'">
                      在线编辑参数
                    </el-dropdown-item>
                    <el-dropdown-item command="repair" :disabled="isJobActionDisabled(row, 'repair')">
                      全量修复写入
                    </el-dropdown-item>
                    <el-dropdown-item
                      divided
                      command="delete"
                      class="dsp-dropdown-danger"
                      :disabled="isJobActionDisabled(row, 'delete')"
                    >
                      删除任务配置
                    </el-dropdown-item>
                  </el-dropdown-menu>
                </template>
              </el-dropdown>
            </div>
          </template>
        </el-table-column>
      </el-table>

      <!-- Always-visible Pagination Bar -->
      <div class="dsp-pagination-bar">
        <span class="muted-meta tabular-nums">
          共 {{ filteredJobs.length }} 个任务（当前第 {{ page }} / {{ Math.max(1, Math.ceil(filteredJobs.length / pageSize)) }} 页）
        </span>
        <el-pagination
          v-model:current-page="page"
          v-model:page-size="pageSize"
          :page-sizes="[6, 10, 20, 50]"
          :total="filteredJobs.length"
          layout="sizes, prev, pager, next"
          small
          background
        />
      </div>
    </div>

    <!-- 3-Step Creation Drawer -->
    <el-drawer
      v-model="createDrawerOpen"
      title="新建 TiDB 跨库增量同步任务"
      size="780px"
      destroy-on-close
    >
      <el-steps :active="wizardStep" finish-status="success" simple style="margin-bottom: 18px">
        <el-step title="1. 库表与映射" />
        <el-step title="2. 调度与 DDL 复核" />
        <el-step title="3. 预检与创建" />
      </el-steps>

      <!-- Step 0: Source, Target, Tables, Workbook, Constants -->
      <div v-show="wizardStep === 0">
        <el-form :model="form" label-position="top">
          <div class="grid-2">
            <el-form-item label="TiDB 源数据源" required>
              <el-select
                v-model="form.sourceId"
                filterable
                placeholder="选择类型为 TiDB 的数据源"
                style="width: 100%"
                @change="invalidatePreview"
              >
                <el-option
                  v-for="ds in tidbSources"
                  :key="ds.id"
                  :label="formatDsLabel(ds)"
                  :value="ds.id!"
                />
              </el-select>
            </el-form-item>

            <el-form-item label="目标库名 (targetDatabase)" required>
              <el-input
                v-model="form.targetDatabase"
                placeholder="同集群目标库名，如 ods_target"
                @input="invalidatePreview"
              />
            </el-form-item>
          </div>

          <el-alert
            v-if="selectedSource"
            type="info"
            :closable="false"
            style="margin-bottom: 14px"
            :title="`当前源库：${selectedSource.databaseName || '(未设置)'} ｜ 固定增量时间列：sync_update_time ｜ 仅用于独占的目标物理表`"
          />

          <el-form-item label="源表列表（可拉取源库表勾选，或每行/逗号手工填写 1–100 张，不带库名前缀）" required>
            <div class="dsp-toolbar" style="width: 100%; margin-bottom: 8px">
              <div class="dsp-toolbar-left">
                <el-button
                  size="small"
                  type="primary"
                  plain
                  :loading="loadingSrcTables"
                  :disabled="!form.sourceId"
                  @click="loadTiDbSourceTables"
                >
                  从源 TiDB 拉取表清单
                </el-button>
                <el-input
                  v-if="srcTables.length > 0"
                  v-model="srcTableSearch"
                  size="small"
                  clearable
                  placeholder="过滤源表名..."
                  style="width: 180px"
                />
              </div>
              <span class="muted-meta tabular-nums">已选 {{ parsedTables.length }} / 100 张表</span>
            </div>

            <div v-if="filteredSrcTables.length > 0" class="src-table-picker">
              <label v-for="tbl in filteredSrcTables" :key="tbl" class="src-table-chip mono">
                <el-checkbox
                  :model-value="parsedTables.includes(tbl)"
                  size="small"
                  @change="toggleSrcTable(tbl, Boolean($event))"
                >
                  {{ tbl }}
                </el-checkbox>
              </label>
            </div>

            <el-input
              v-model="form.tablesText"
              type="textarea"
              :rows="3"
              placeholder="orders&#10;order_items"
              @input="invalidatePreview"
            />
          </el-form-item>

          <el-form-item label="字段映射工作簿（.xlsx，可选；支持直接上传已有映射 Excel 自动识别全部源表与目标库，一次批量创建多任务）">
            <div class="wb-bar">
              <input ref="wbFileRef" type="file" accept=".xlsx" style="display: none" @change="onWorkbookSelected" />
              <el-button size="small" type="primary" plain :loading="wbReading" @click="wbFileRef?.click()">
                上传映射 Excel（自动填表）
              </el-button>
              <el-button size="small" :loading="busyOp === 'export'" :disabled="isFormBusy" @click="submitAction('export')">
                导出映射模板 (.xlsx)
              </el-button>
              <span class="wb-filename">
                {{ workbookFileName ? `已加载：${workbookFileName}` : '不上传则默认同名映射' }}
              </span>
              <el-button v-if="workbookBase64 || wbReading" link size="small" type="warning" @click="clearWorkbook">
                清除
              </el-button>
            </div>
          </el-form-item>

          <el-form-item label="固定值常量（可选，每行 源表.目标列=字符串，仅限 VARCHAR）">
            <el-input
              v-model="form.constantsText"
              type="textarea"
              :rows="2"
              placeholder="orders.SJLY=PUNISH"
              @input="invalidatePreview"
            />
          </el-form-item>
        </el-form>
      </div>

      <!-- Step 1: Schedule, Delete Policy, DDL Preview -->
      <div v-show="wizardStep === 1">
        <el-form :model="form" label-position="top">
          <div class="grid-2">
            <el-form-item label="轮询间隔（5–86400 秒）">
              <el-input-number
                v-model="form.intervalSeconds"
                :min="5"
                :max="86400"
                style="width: 100%"
                controls-position="right"
                @change="invalidatePreview"
              />
            </el-form-item>
            <el-form-item label="分页大小（1–10000 行/批）">
              <el-input-number
                v-model="form.pageSize"
                :min="1"
                :max="10000"
                style="width: 100%"
                controls-position="right"
                @change="invalidatePreview"
              />
            </el-form-item>
          </div>

          <div class="grid-2">
            <el-form-item label="安全延迟（0–3600 秒，避开未提交事务）">
              <el-input-number
                v-model="form.delaySeconds"
                :min="0"
                :max="3600"
                style="width: 100%"
                controls-position="right"
                @change="invalidatePreview"
              />
            </el-form-item>
            <el-form-item label="回看窗口（1–86400 秒，防时间边界漏数）">
              <el-input-number
                v-model="form.lookbackSeconds"
                :min="1"
                :max="86400"
                style="width: 100%"
                controls-position="right"
                @change="invalidatePreview"
              />
            </el-form-item>
          </div>

          <el-form-item label="源端已删除记录的处理策略（每 5 分钟检查删除差异）">
            <el-select v-model="form.deleteMode" style="width: 100%" @change="onDeleteModeChange">
              <el-option label="REPORT（仅上报多余行差异，不执行物理删除 · 推荐）" value="REPORT" />
              <el-option label="DELETE（两轮复核并受阈值保护后删除目标多余行）" value="DELETE" />
            </el-select>
          </el-form-item>

          <el-alert
            v-if="form.deleteMode === 'DELETE'"
            type="warning"
            :closable="false"
            show-icon
            style="margin-bottom: 14px"
          >
            <template #title>
              <el-checkbox v-model="deleteConfirmed">
                我已确认：目标表由本任务独占写入；删除将经两轮复核；且受删除阈值保护（单轮不超过 10% 且最多 1000 行）。
              </el-checkbox>
            </template>
          </el-alert>

          <div class="sub-panel">
            <div class="sub-panel-head">
              <div>
                <strong>加列与建索引 DDL 预览（固定列 sync_update_time）</strong>
                <div class="muted-meta">仅供 DBA 复核后在集群执行，平台不会自动修改源表结构</div>
              </div>
              <div style="display: flex; gap: 8px">
                <el-button size="small" :loading="busyOp === 'ddl'" :disabled="isFormBusy" @click="submitAction('ddl')">
                  生成 DDL
                </el-button>
                <el-button v-if="ddlSql" size="small" @click="copyText(ddlSql)">复制 SQL</el-button>
              </div>
            </div>
            <pre v-if="ddlSql" class="code-box mono">{{ ddlSql }}</pre>
          </div>
        </el-form>
      </div>

      <!-- Step 2: Pre-check & SQL Preview -->
      <div v-show="wizardStep === 2">
        <div class="dsp-toolbar">
          <div class="dsp-toolbar-left">
            <span class="muted-meta">首次运行将全量写入，之后按时间窗口增量 UPSERT。创建前必须完成预检。</span>
          </div>
          <div class="dsp-toolbar-right">
            <el-button type="primary" plain :loading="busyOp === 'preview'" :disabled="isFormBusy" @click="submitAction('preview')">
              执行预检与 SQL 预览
            </el-button>
          </div>
        </div>

        <el-alert
          v-if="statusBanner.text"
          :type="statusBanner.isError ? 'error' : 'info'"
          :title="statusBanner.text"
          :closable="false"
          show-icon
          style="margin-bottom: 12px"
        />

        <div v-if="previewRows.length > 0" class="preview-list">
          <div v-for="(item, idx) in previewRows" :key="idx" class="preview-row-card">
            <div class="preview-row-head">
              <strong class="mono">{{ idx + 1 }}. {{ item.table }} → {{ item.target }}</strong>
              <el-tag size="small" type="success" effect="plain">{{ formatPairs(item.columns).length }} 列</el-tag>
            </div>
            <div class="muted-meta mono" style="margin-top: 4px; word-break: break-all">
              列映射：{{ formatPairs(item.columns).join(', ') || '-' }}
            </div>
            <el-collapse v-if="item.sql" style="margin-top: 8px">
              <el-collapse-item title="查看生成 SQL" name="sql">
                <pre class="code-box mono">{{ item.sql }}</pre>
              </el-collapse-item>
            </el-collapse>
          </div>
        </div>
        <el-empty v-else description="点击右上角「执行预检与 SQL 预览」校验目标表、主键与字段映射" :image-size="72" />
      </div>

      <template #footer>
        <div class="drawer-footer-bar">
          <div>
            <el-button v-if="wizardStep > 0" @click="wizardStep--">上一步</el-button>
          </div>
          <div style="display: flex; gap: 8px">
            <el-button @click="createDrawerOpen = false">取消</el-button>
            <el-button v-if="wizardStep < 2" type="primary" @click="nextWizardStep">下一步</el-button>
            <el-button
              v-else
              type="primary"
              :loading="busyOp === 'tasks'"
              :disabled="!canCreate || auth.isStandby || Boolean(auth.health?.haEnabled)"
              @click="submitAction('tasks')"
            >
              创建任务（默认暂停）
            </el-button>
          </div>
        </div>
      </template>
    </el-drawer>

    <!-- Job Detail Drawer (History, Column Mappings, Full Config) -->
    <el-drawer
      v-model="detailDrawerOpen"
      :title="activeJob ? `任务详情 · ${activeJob.row?.table || ''} → ${activeJob.row?.target || ''}` : '任务详情'"
      size="680px"
    >
      <template v-if="activeJob">
        <el-descriptions :column="2" size="small" border style="margin-bottom: 14px">
          <el-descriptions-item label="任务 ID">
            <span class="mono">{{ activeJob.id }}</span>
          </el-descriptions-item>
          <el-descriptions-item label="数据源">
            {{ findSourceLabel(activeJob.config?.sourceId) }}
          </el-descriptions-item>
          <el-descriptions-item label="当前状态">
            <el-tag size="small" :type="statusTagType(activeJob.status)" effect="plain">{{ activeJob.status }}</el-tag>
          </el-descriptions-item>
          <el-descriptions-item label="删除策略">
            {{ activeJob.config?.deleteMode || 'REPORT' }}
          </el-descriptions-item>
          <el-descriptions-item label="水位 (watermark)">
            <span class="mono tabular-nums">{{ activeJob.watermark || '-' }}</span>
          </el-descriptions-item>
          <el-descriptions-item label="上次完成 / 下次调度">
            <span class="mono tabular-nums">{{ fmtShortTime(activeJob.finished) }} / {{ fmtShortTime(activeJob.nextRun) }}</span>
          </el-descriptions-item>
          <el-descriptions-item label="主键 / 唯一键" :span="2">
            <span class="mono">{{ (activeJob.row?.keys || []).join(', ') || '-' }}</span>
          </el-descriptions-item>
          <el-descriptions-item label="调度参数" :span="2">
            间隔 {{ activeJob.config?.intervalSeconds }}s · 分页 {{ activeJob.config?.pageSize }} · 延迟 {{ activeJob.config?.delaySeconds }}s · 回看 {{ activeJob.config?.lookbackSeconds }}s
          </el-descriptions-item>
          <el-descriptions-item v-if="activeJob.constants && Object.keys(activeJob.constants).length" label="固定值常量" :span="2">
            <span class="mono">{{ JSON.stringify(activeJob.constants) }}</span>
          </el-descriptions-item>
        </el-descriptions>

        <el-alert
          v-if="activeJob.error"
          type="error"
          :title="activeJob.error"
          :closable="false"
          show-icon
          style="margin-bottom: 14px"
        />

        <div v-if="activeJobTrendPoints.length > 0" style="margin-bottom: 14px">
          <TrendLineChart
            title="最近执行写入影响行数趋势"
            :points="activeJobTrendPoints"
            unit=" 行"
            color="var(--el-color-success)"
            :height="125"
          />
        </div>

        <div class="detail-section">
          <h4>最近执行记录（{{ activeJob.history?.length || 0 }}）</h4>
          <el-table
            :data="activeJob.history || []"
            size="small"
            stripe
            max-height="240"
            empty-text="暂无执行历史"
          >
            <el-table-column label="完成时间" width="145">
              <template #default="{ row }"><span class="mono tabular-nums">{{ fmtShortTime(row.finished) }}</span></template>
            </el-table-column>
            <el-table-column prop="operation" label="操作" width="90" />
            <el-table-column prop="status" label="状态" width="95" />
            <el-table-column label="扫描/影响/删除" width="130" align="right">
              <template #default="{ row }">
                <span class="tabular-nums">{{ row.scanned }} / {{ row.affected }} / {{ row.deleted }}</span>
              </template>
            </el-table-column>
            <el-table-column prop="error" label="异常" min-width="140" show-overflow-tooltip />
          </el-table>
        </div>

        <div class="detail-section" style="margin-top: 16px">
          <h4>字段映射明细（{{ formatPairs(activeJob.row?.columns).length }} 列）</h4>
          <div class="cols-grid mono">
            <span v-for="(pair, pi) in formatPairs(activeJob.row?.columns)" :key="pi" class="col-chip">
              {{ pair }}
            </span>
          </div>
        </div>
      </template>
    </el-drawer>

    <!-- Online Edit Parameters Dialog -->
    <el-dialog v-model="editDialogOpen" title="在线编辑 TiDB 跨库任务参数" width="520px" destroy-on-close>
      <el-form :model="editForm" label-position="top">
        <div class="grid-2">
          <el-form-item label="轮询间隔 (5–86400 秒)">
            <el-input-number v-model="editForm.intervalSeconds" :min="5" :max="86400" style="width: 100%" controls-position="right" />
          </el-form-item>
          <el-form-item label="分页大小 (1–10000)">
            <el-input-number v-model="editForm.pageSize" :min="1" :max="10000" style="width: 100%" controls-position="right" />
          </el-form-item>
        </div>
        <div class="grid-2">
          <el-form-item label="安全延迟 (0–3600 秒)">
            <el-input-number v-model="editForm.delaySeconds" :min="0" :max="3600" style="width: 100%" controls-position="right" />
          </el-form-item>
          <el-form-item label="回看窗口 (1–86400 秒)">
            <el-input-number v-model="editForm.lookbackSeconds" :min="1" :max="86400" style="width: 100%" controls-position="right" />
          </el-form-item>
        </div>
        <el-form-item label="源端已删除记录策略">
          <el-select v-model="editForm.deleteMode" style="width: 100%">
            <el-option label="REPORT（仅上报差异）" value="REPORT" />
            <el-option label="DELETE（复核后删除）" value="DELETE" />
          </el-select>
        </el-form-item>
        <el-form-item label="固定值常量（每行 目标列=字符串，可选）">
          <el-input v-model="editForm.constantsText" type="textarea" :rows="2" placeholder="SJLY=PUNISH" />
        </el-form-item>
      </el-form>
      <template #footer>
        <el-button @click="editDialogOpen = false">取消</el-button>
        <el-button type="primary" :loading="editSaving" @click="submitEditJob">保存参数</el-button>
      </template>
    </el-dialog>
  </div>
</template>

<script setup lang="ts">
import { computed, onMounted, onUnmounted, reactive, ref, watch } from 'vue';
import { ElMessage, ElMessageBox } from 'element-plus';
import { ArrowDown, Plus, Refresh, Search } from '@element-plus/icons-vue';
import { DataSourceItem, platformApi } from '@/api/platform';
import { useAuthStore } from '@/stores/auth';
import { useAiCopilotStore } from '@/stores/aiCopilot';
import TrendLineChart, { TrendPoint } from '@/components/TrendLineChart.vue';

const auth = useAuthStore();
const copilot = useAiCopilotStore();

const dataSources = ref<DataSourceItem[]>([]);
const jobs = ref<any[]>([]);
const listLoading = ref(false);
const autoPoll = ref(true);

const taskKeyword = ref('');
const statusFilter = ref<'ALL' | 'ENABLED' | 'PAUSED' | 'DRIFT' | 'ERROR'>('ALL');
const viewMode = ref<'cards' | 'table'>('cards');
const viewOptions = [
  { label: '卡片视图', value: 'cards' },
  { label: '表格视图', value: 'table' },
];
const page = ref(1);
const pageSize = ref(6);
const selectedJobIds = ref<string[]>([]);
const bulkBusy = ref(false);

// Source TiDB table picker in Wizard Step 1
const loadingSrcTables = ref(false);
const srcTables = ref<string[]>([]);
const srcTableSearch = ref('');
const filteredSrcTables = computed(() => {
  const kw = srcTableSearch.value.trim().toLowerCase();
  if (!kw) return srcTables.value;
  return srcTables.value.filter((t) => t.toLowerCase().includes(kw));
});

// Online Edit Parameters Dialog
const editDialogOpen = ref(false);
const editSaving = ref(false);
const editingJobId = ref('');
const editForm = reactive({
  intervalSeconds: 30,
  pageSize: 2000,
  delaySeconds: 10,
  lookbackSeconds: 120,
  deleteMode: 'REPORT' as 'REPORT' | 'DELETE',
  constantsText: '',
});

const activeJobTrendPoints = computed<TrendPoint[]>(() => {
  const hist: any[] = activeJob.value?.history || [];
  return [...hist]
    .reverse()
    .map((h: any, idx: number) => ({
      label: fmtShortTime(h.finished) || `#${idx + 1}`,
      value: Number(h.affected ?? h.scanned ?? 0),
    }));
});

// Creation Wizard Drawer
const createDrawerOpen = ref(false);
const wizardStep = ref(0);

// Detail Drawer
const detailDrawerOpen = ref(false);
const activeJobId = ref<string | null>(null);
const activeJob = computed(() => jobs.value.find((j) => j.id === activeJobId.value) || null);

const tidbSources = computed(() =>
  dataSources.value.filter((d) => String(d.type || '').toLowerCase() === 'tidb')
);

const form = reactive({
  sourceId: '',
  targetDatabase: '',
  tablesText: '',
  intervalSeconds: 30,
  pageSize: 2000,
  delaySeconds: 10,
  lookbackSeconds: 120,
  deleteMode: 'REPORT' as 'REPORT' | 'DELETE',
  constantsText: '',
});

const deleteConfirmed = ref(false);
const wbFileRef = ref<HTMLInputElement | null>(null);
const wbReading = ref(false);
const workbookBase64 = ref('');
const workbookFileName = ref('');
let wbReadToken = 0;

const busyOp = ref<'' | 'ddl' | 'export' | 'preview' | 'tasks'>('');
const revision = ref(0);
const previewFingerprint = ref('');
const ddlSql = ref('');
const previewRows = ref<any[]>([]);
const statusBanner = reactive({ text: '', isError: false });

const busyJobIds = reactive(new Set<string>());

const selectedSource = computed(() =>
  tidbSources.value.find((d) => d.id === form.sourceId) || null
);

const parsedTables = computed(() => parseTables(form.tablesText));
const isFormBusy = computed(() => Boolean(busyOp.value) || wbReading.value);

// KPI Counters
const enabledCount = computed(() => jobs.value.filter((j) => Boolean(j.enabled)).length);
const runningCount = computed(() => jobs.value.filter((j) => j.status === 'RUNNING').length);
const driftCount = computed(
  () => jobs.value.filter((j) => (j.missing || 0) > 0 || (j.drift ?? -1) > 0).length
);
const failedCount = computed(
  () =>
    jobs.value.filter((j) => {
      const s = String(j.status || '').toUpperCase();
      return Boolean(j.error) || s.includes('FAIL') || s.includes('ERR') || s.includes('INTERRUPT');
    }).length
);

function openCreateDrawer() {
  wizardStep.value = 0;
  statusBanner.text = '';
  statusBanner.isError = false;
  if (!form.sourceId && tidbSources.value.length > 0) {
    form.sourceId = tidbSources.value[0].id!;
  }
  createDrawerOpen.value = true;
}

function nextWizardStep() {
  if (wizardStep.value === 0) {
    if (!form.sourceId) {
      ElMessage.warning('请先选择 TiDB 源数据源');
      return;
    }
    if (!form.targetDatabase.trim()) {
      ElMessage.warning('请填写目标库名');
      return;
    }
    if (parsedTables.value.length === 0) {
      ElMessage.warning('请至少填写一张源表名');
      return;
    }
    const dotted = parsedTables.value.find((t) => t.includes('.'));
    if (dotted) {
      ElMessage.warning(`表名请不要带库名前缀：${dotted}`);
      return;
    }
  }
  wizardStep.value++;
}

function openJobDetail(job: any) {
  activeJobId.value = job.id;
  detailDrawerOpen.value = true;
}

function formatDsLabel(ds: DataSourceItem): string {
  const dbPart = ds.databaseName ? ` | 源库: ${ds.databaseName}` : '';
  const addr = ds.host ? ` (${ds.host}${ds.port ? ':' + ds.port : ''})` : '';
  return `${ds.name}${dbPart}${addr}`;
}

function findSourceLabel(sourceId: string): string {
  const ds = dataSources.value.find((d) => d.id === sourceId);
  if (!ds) return sourceId || '-';
  return ds.databaseName ? `${ds.name} (${ds.databaseName})` : ds.name;
}

function parseTables(raw: string): string[] {
  const tokens = raw
    .split(/[\r\n,，;；\s]+/)
    .map((s) => s.trim())
    .filter(Boolean);
  return Array.from(new Set(tokens));
}

function parseConstants(raw: string): Record<string, Record<string, string>> {
  const result: Record<string, Record<string, string>> = {};
  for (const line of raw.split(/\r?\n/)) {
    const trimmed = line.trim();
    if (!trimmed) continue;
    const m = trimmed.match(/^([A-Za-z_]\w*)\.([A-Za-z_]\w*)=(.*)$/);
    if (!m) throw new Error('固定值请按 源表.目标列=字符串 填写');
    const [, tbl, col, val] = m;
    if (!result[tbl]) result[tbl] = {};
    if (col in result[tbl]) throw new Error(`固定值目标列重复：${tbl}.${col}`);
    result[tbl][col] = val;
  }
  return result;
}

function buildInput() {
  return {
    sourceId: form.sourceId,
    targetDatabase: form.targetDatabase.trim(),
    tables: parsedTables.value,
    intervalSeconds: Number(form.intervalSeconds),
    pageSize: Number(form.pageSize),
    delaySeconds: Number(form.delaySeconds),
    lookbackSeconds: Number(form.lookbackSeconds),
    deleteMode: form.deleteMode,
    workbook: workbookBase64.value,
    constants: parseConstants(form.constantsText),
  };
}

function currentFingerprint(): string {
  const src = selectedSource.value;
  return JSON.stringify({
    sourceId: form.sourceId,
    srcHost: src?.host,
    srcPort: src?.port,
    srcDb: src?.databaseName,
    targetDatabase: form.targetDatabase.trim(),
    tables: parsedTables.value,
    intervalSeconds: form.intervalSeconds,
    pageSize: form.pageSize,
    delaySeconds: form.delaySeconds,
    lookbackSeconds: form.lookbackSeconds,
    deleteMode: form.deleteMode,
    constantsText: form.constantsText,
    wbRev: revision.value,
  });
}

const canCreate = computed(() => {
  if (isFormBusy.value) return false;
  if (!previewFingerprint.value) return false;
  if (previewFingerprint.value !== currentFingerprint()) return false;
  if (form.deleteMode === 'DELETE' && !deleteConfirmed.value) return false;
  return true;
});

function invalidatePreview() {
  revision.value++;
  previewFingerprint.value = '';
  previewRows.value = [];
}

function onDeleteModeChange() {
  if (form.deleteMode !== 'DELETE') deleteConfirmed.value = false;
  invalidatePreview();
}

async function onWorkbookSelected(ev: Event) {
  const input = ev.target as HTMLInputElement;
  const file = input.files?.[0];
  const token = ++wbReadToken;
  workbookBase64.value = '';
  workbookFileName.value = '';
  invalidatePreview();
  if (!file) return;
  if (file.size > 10 * 1024 * 1024) {
    ElMessage.error('映射工作簿大小不能超过 10 MB');
    input.value = '';
    return;
  }
  wbReading.value = true;
  try {
    const buf = new Uint8Array(await file.arrayBuffer());
    if (token !== wbReadToken) return;
    let binary = '';
    for (let i = 0; i < buf.length; i++) binary += String.fromCharCode(buf[i]);
    const b64 = btoa(binary);
    workbookBase64.value = b64;
    workbookFileName.value = file.name;
    try {
      const info = await platformApi.inspectTiDbMirrorWorkbook(b64);
      if (token !== wbReadToken) return;
      if (Array.isArray(info.tables) && info.tables.length > 0) {
        form.tablesText = info.tables.join('\n');
      }
      if (info.targetDatabase) {
        form.targetDatabase = info.targetDatabase;
      }
      if (info.sourceDatabase) {
        const matchedDs = tidbSources.value.find(
          (d) => (d.databaseName || '').toLowerCase() === info.sourceDatabase.toLowerCase()
        );
        if (matchedDs?.id) form.sourceId = matchedDs.id;
      }
      const routeHint =
        info.sourceDatabase && info.targetDatabase
          ? `（${info.sourceDatabase} → ${info.targetDatabase}）`
          : info.targetDatabase
            ? `（目标库 ${info.targetDatabase}）`
            : '';
      ElMessage.success(
        `已自动识别 Excel 中的 ${info.tables.length} 张表${routeHint}，可直接进入下一步预检并批量创建 ${info.tables.length} 个任务`
      );
    } catch (inspectErr: any) {
      ElMessage.warning(inspectErr.message || `已加载工作簿 ${file.name}，但自动识别表清单失败，请手动核对源表`);
    }
  } catch (e: any) {
    if (token !== wbReadToken) return;
    input.value = '';
    ElMessage.error(e.message || '读取工作簿失败');
  } finally {
    if (token === wbReadToken) wbReading.value = false;
  }
}

function clearWorkbook() {
  wbReadToken++;
  wbReading.value = false;
  workbookBase64.value = '';
  workbookFileName.value = '';
  if (wbFileRef.value) wbFileRef.value.value = '';
  invalidatePreview();
}

function validateInput(payload: ReturnType<typeof buildInput>, op: 'ddl' | 'export' | 'preview' | 'tasks') {
  if (!payload.sourceId) throw new Error('请先选择 TiDB 源数据源');
  if (op !== 'ddl' && !payload.targetDatabase) throw new Error('请填写目标库名');
  if (!payload.tables.length) throw new Error('请至少填写一张源表名（不带库名前缀）');
  if (payload.tables.length > 100) throw new Error('单次最多填写 100 张表');
  const dotted = payload.tables.find((t) => t.includes('.'));
  if (dotted) throw new Error(`表名请不要带库名前缀：${dotted}`);
  if (op === 'tasks' && payload.deleteMode === 'DELETE' && !deleteConfirmed.value) {
    throw new Error('启用 DELETE 删除模式前，请先勾选风险确认框');
  }
}

async function submitAction(op: 'ddl' | 'export' | 'preview' | 'tasks') {
  if (isFormBusy.value) return;
  const startRev = revision.value;
  try {
    const payload = buildInput();
    validateInput(payload, op);
    if (op === 'tasks' && previewFingerprint.value !== currentFingerprint()) {
      throw new Error('配置已变更，请先重新执行预检');
    }
    busyOp.value = op;
    statusBanner.isError = false;
    statusBanner.text = {
      ddl: '正在生成加列 DDL...',
      export: '正在导出 Excel 映射工作簿...',
      preview: '正在执行预检与 SQL 生成...',
      tasks: '正在创建 TiDB 跨库同步任务...',
    }[op];

    const res = await platformApi.configureTiDbMirror(op, payload);
    if (op !== 'tasks' && revision.value !== startRev) return;

    if (op === 'ddl') {
      ddlSql.value = String(res?.sql || '').trim();
      ElMessage.success(ddlSql.value ? '加列 DDL 已生成，请 DBA 复核' : '源表与目标表均已就绪，无需新增列');
    } else if (op === 'export') {
      if (res?.workbook) {
        downloadBase64Xlsx(res.workbook, `tidb-mirror-${payload.targetDatabase.replace(/[^a-zA-Z0-9_-]/g, '_')}.xlsx`);
        ElMessage.success('映射 Excel 模板已导出');
      }
    } else if (op === 'preview') {
      if (!Array.isArray(res) || res.length === 0) {
        throw new Error('未返回表映射结果，请检查表名或工作簿');
      }
      previewRows.value = res;
      previewFingerprint.value = currentFingerprint();
      statusBanner.text = `预检通过，共 ${res.length} 张表。核对无误后点击底部「创建任务（默认暂停）」。`;
      ElMessage.success(`预检通过（${res.length} 张表）`);
    } else if (op === 'tasks') {
      invalidatePreview();
      const count = Array.isArray(res) ? res.length : 1;
      ElMessage.success(`已创建 ${count} 个默认暂停的跨库同步任务`);
      createDrawerOpen.value = false;
      await loadTasks(true);
    }
  } catch (e: any) {
    if (op === 'preview') invalidatePreview();
    statusBanner.text = e.message || '请求失败';
    statusBanner.isError = true;
    ElMessage.error(e.message || '操作失败');
  } finally {
    busyOp.value = '';
  }
}

function downloadBase64Xlsx(b64: string, filename: string) {
  const bin = atob(b64);
  const bytes = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) bytes[i] = bin.charCodeAt(i);
  const blob = new Blob([bytes], {
    type: 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
  });
  const url = URL.createObjectURL(blob);
  const a = document.createElement('a');
  a.href = url;
  a.download = filename;
  a.click();
  URL.revokeObjectURL(url);
}

async function copyText(text: string) {
  try {
    await navigator.clipboard.writeText(text);
    ElMessage.success('已复制到剪贴板');
  } catch {
    ElMessage.warning('请手动复制');
  }
}

function formatPairs(value: any): string[] {
  if (!value) return [];
  if (Array.isArray(value)) {
    return value.map((item) => {
      if (item && typeof item === 'object') {
        const src = item.source ?? item.sourceColumn ?? item.from ?? item.name ?? '';
        const dst = item.target ?? item.targetColumn ?? item.to ?? '';
        return src && dst ? `${src} -> ${dst}` : JSON.stringify(item);
      }
      return String(item);
    });
  }
  if (typeof value === 'object') {
    return Object.entries(value).map(([k, v]) => `${k} -> ${v}`);
  }
  return [String(value)];
}

function isJobActionDisabled(job: any, action: 'run' | 'resume' | 'pause' | 'delete' | 'audit' | 'repair'): boolean {
  if (auth.isStandby || busyJobIds.has(job.id)) return true;
  if (job.status === 'RUNNING' && action !== 'pause') return true;
  if (action === 'delete' && job.enabled) return true;
  return false;
}

function handleJobDropdown(job: any, cmd: string) {
  if (cmd === 'edit') {
    editingJobId.value = job.id;
    Object.assign(editForm, {
      intervalSeconds: job.config?.intervalSeconds ?? 30,
      pageSize: job.config?.pageSize ?? 2000,
      delaySeconds: job.config?.delaySeconds ?? 10,
      lookbackSeconds: job.config?.lookbackSeconds ?? 120,
      deleteMode: job.config?.deleteMode === 'DELETE' ? 'DELETE' : 'REPORT',
      constantsText: Object.entries(job.constants || {})
        .map(([k, v]) => `${k}=${v}`)
        .join('\n'),
    });
    editDialogOpen.value = true;
    return;
  }
  if (cmd === 'repair' || cmd === 'delete') {
    runJobAction(job, cmd);
  }
}

async function loadTiDbSourceTables() {
  if (!form.sourceId) return;
  loadingSrcTables.value = true;
  try {
    const raw = await platformApi.listSourceTables(form.sourceId);
    const db = (selectedSource.value?.databaseName || '').toLowerCase();
    const names = (Array.isArray(raw) ? raw : [])
      .map((t: any) => {
        const full = t.fullName || (t.schema && t.tableName ? `${t.schema}.${t.tableName}` : t.tableName || t.name || '');
        if (!full) return '';
        if (full.includes('.')) {
          const [s, tbl] = full.split('.', 2);
          if (db && s.toLowerCase() !== db) return '';
          return tbl;
        }
        return full;
      })
      .filter(Boolean);
    srcTables.value = Array.from(new Set(names));
    ElMessage.success(`已拉取 ${srcTables.value.length} 张源库表`);
  } catch (e: any) {
    ElMessage.error(e.message || '拉取 TiDB 源表失败');
  } finally {
    loadingSrcTables.value = false;
  }
}

function toggleSrcTable(tbl: string, checked: boolean) {
  const set = new Set(parsedTables.value);
  if (checked) set.add(tbl);
  else set.delete(tbl);
  form.tablesText = Array.from(set).join('\n');
  invalidatePreview();
}

function toggleJobSelect(id: string, checked: boolean) {
  if (checked && !selectedJobIds.value.includes(id)) selectedJobIds.value.push(id);
  if (!checked) selectedJobIds.value = selectedJobIds.value.filter((x) => x !== id);
}

function onTableSelect(rows: any[]) {
  selectedJobIds.value = rows.map((r) => r.id);
}

async function runBulk(action: 'resume' | 'pause' | 'audit') {
  if (selectedJobIds.value.length === 0) return;
  bulkBusy.value = true;
  try {
    const res = await platformApi.bulkTiDbMirrorAction(selectedJobIds.value, action);
    ElMessage.success(`批量操作完成：成功 ${res?.succeeded ?? 0} / ${res?.total ?? selectedJobIds.value.length}`);
    selectedJobIds.value = [];
    await loadTasks(true);
  } catch (e: any) {
    ElMessage.error(e.message || '批量操作失败');
  } finally {
    bulkBusy.value = false;
  }
}

async function submitEditJob() {
  editSaving.value = true;
  try {
    const constants: Record<string, string> = {};
    for (const line of editForm.constantsText.split(/\r?\n/)) {
      const idx = line.indexOf('=');
      if (idx > 0) {
        const k = line.slice(0, idx).trim();
        const v = line.slice(idx + 1).trim();
        if (k) constants[k] = v;
      }
    }
    await platformApi.updateTiDbMirrorTask(editingJobId.value, {
      intervalSeconds: editForm.intervalSeconds,
      pageSize: editForm.pageSize,
      delaySeconds: editForm.delaySeconds,
      lookbackSeconds: editForm.lookbackSeconds,
      deleteMode: editForm.deleteMode,
      constants,
    });
    ElMessage.success('TiDB 跨库任务参数已更新');
    editDialogOpen.value = false;
    await loadTasks(true);
  } catch (e: any) {
    ElMessage.error(e.message || '更新参数失败');
  } finally {
    editSaving.value = false;
  }
}

async function runJobAction(job: any, action: 'run' | 'resume' | 'pause' | 'delete' | 'audit' | 'repair') {
  const name = `${job.row?.table || '-'} → ${job.row?.target || '-'}`;
  if (action === 'repair' || action === 'delete') {
    const prompt =
      action === 'repair'
        ? `确认对「${name}」执行全量修复写入吗？`
        : `确认删除「${name}」的任务配置吗？目标表数据将保留。`;
    try {
      await ElMessageBox.confirm(prompt, '高危操作确认', {
        type: 'warning',
        confirmButtonText: '确认',
        cancelButtonText: '取消',
      });
    } catch {
      return;
    }
  }
  busyJobIds.add(job.id);
  try {
    await platformApi.tiDbMirrorAction(job.id, action);
    const labels: Record<string, string> = {
      run: '已触发手动执行一次',
      pause: '已暂停定时调度',
      resume: '已启动定时调度',
      delete: '已删除任务（目标表数据保留）',
      audit: '已触发对账检查',
      repair: '已触发全量修复写入',
    };
    ElMessage.success(labels[action] || '操作成功');
    await loadTasks(true);
  } catch (e: any) {
    ElMessage.error(e.message || '操作失败');
  } finally {
    busyJobIds.delete(job.id);
  }
}

const filteredJobs = computed(() => {
  const kw = taskKeyword.value.trim().toLowerCase();
  return jobs.value.filter((j) => {
    if (statusFilter.value === 'ENABLED' && !j.enabled) return false;
    if (statusFilter.value === 'PAUSED' && j.enabled) return false;
    if (statusFilter.value === 'DRIFT' && !((j.missing || 0) > 0 || (j.drift ?? -1) > 0)) return false;
    if (statusFilter.value === 'ERROR') {
      const s = String(j.status || '').toUpperCase();
      if (!j.error && !s.includes('FAIL') && !s.includes('ERR') && !s.includes('INTERRUPT')) return false;
    }
    if (kw) {
      return `${j.id} ${j.row?.table || ''} ${j.row?.target || ''} ${j.status || ''}`.toLowerCase().includes(kw);
    }
    return true;
  });
});

const pagedJobs = computed(() => {
  const start = (page.value - 1) * pageSize.value;
  return filteredJobs.value.slice(start, start + pageSize.value);
});

watch([taskKeyword, statusFilter], () => {
  page.value = 1;
});

function statusTagType(status?: string): 'success' | 'warning' | 'danger' | 'info' {
  const s = String(status || '').toUpperCase();
  if (s.includes('FAIL') || s.includes('ERR')) return 'danger';
  if (s.includes('PAUSE') || s.includes('INTERRUPT') || s.includes('STOP')) return 'warning';
  if (s.includes('RUN') || s.includes('OK') || s.includes('SUCCESS') || s.includes('DONE')) return 'success';
  return 'info';
}

function fmtNum(v: any): string {
  if (v === null || v === undefined || v === '') return '-';
  const n = Number(v);
  return Number.isFinite(n) ? n.toLocaleString() : String(v);
}

function fmtShortTime(v: any): string {
  const n = Number(v);
  if (!Number.isFinite(n) || n <= 0) return '-';
  const d = new Date(n);
  const pad = (x: number) => String(x).padStart(2, '0');
  return `${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`;
}

let inFlight = false;
async function loadTasks(force = false) {
  if (inFlight && !force) return;
  inFlight = true;
  if (force) listLoading.value = true;
  try {
    const res = await platformApi.listTiDbMirrorTasks();
    jobs.value = Array.isArray(res) ? res : [];
  } catch (e: any) {
    if (force) ElMessage.error(e.message || '加载 TiDB 跨库任务失败');
  } finally {
    inFlight = false;
    listLoading.value = false;
  }
}

function applyAiDraft() {
  const d = copilot.consumeDraft('CREATE_TIDB_MIRROR');
  if (!d) return;
  if (d.sourceId) form.sourceId = String(d.sourceId);
  if (d.targetDatabase) form.targetDatabase = String(d.targetDatabase);
  if (Array.isArray(d.tables)) {
    form.tablesText = d.tables.map((t: any) => String(t).trim()).filter(Boolean).join('\n');
  } else if (typeof d.tablesText === 'string') {
    form.tablesText = d.tablesText;
  }
  if (d.intervalSeconds != null) {
    const v = Number(d.intervalSeconds);
    if (Number.isFinite(v) && v >= 5) form.intervalSeconds = v;
  }
  if (d.pageSize != null) {
    const v = Number(d.pageSize);
    if (Number.isFinite(v) && v >= 100) form.pageSize = v;
  }
  if (d.delaySeconds != null) {
    const v = Number(d.delaySeconds);
    if (Number.isFinite(v) && v >= 0) form.delaySeconds = v;
  }
  if (d.lookbackSeconds != null) {
    const v = Number(d.lookbackSeconds);
    if (Number.isFinite(v) && v >= 0) form.lookbackSeconds = v;
  }
  form.deleteMode = String(d.deleteMode || '').toUpperCase() === 'DELETE' ? 'DELETE' : 'REPORT';
  deleteConfirmed.value = false;
  invalidatePreview();
  wizardStep.value = 0;
  statusBanner.text = '';
  statusBanner.isError = false;
  createDrawerOpen.value = true;
  ElMessage.success('已将 AI 生成的 TiDB 跨库同步草稿填入向导，请执行预检确认后创建');
}

watch(
  () => copilot.pendingDraft,
  () => {
    if (copilot.pendingDraft) applyAiDraft();
  }
);

let timer: number | undefined;

onMounted(async () => {
  try {
    dataSources.value = await platformApi.listDataSources();
    if (!form.sourceId && tidbSources.value.length > 0) {
      form.sourceId = tidbSources.value[0].id!;
    }
  } catch {
    // ignore
  }
  await loadTasks(true);
  applyAiDraft();
  timer = window.setInterval(() => {
    if (autoPoll.value && !createDrawerOpen.value) loadTasks(false);
  }, 5000);
});

onUnmounted(() => {
  if (timer) window.clearInterval(timer);
});
</script>

<style scoped>
.tm-kpi-grid {
  display: grid;
  grid-template-columns: repeat(4, minmax(0, 1fr));
  gap: 14px;
  margin-bottom: 18px;
}

@media (max-width: 1080px) {
  .tm-kpi-grid {
    grid-template-columns: repeat(2, minmax(0, 1fr));
  }
}

.tm-kpi {
  padding: 16px 20px;
  display: flex;
  flex-direction: column;
  gap: 5px;
}

.tm-kpi-label {
  font-size: 12.5px;
  font-weight: 500;
  color: var(--dsp-text-secondary);
}

.tm-kpi-val {
  font-size: 28px;
  font-weight: 600;
  letter-spacing: -0.03em;
  line-height: 1.15;
  color: var(--dsp-text);
}

.tm-kpi-sub {
  font-size: 12px;
  color: var(--dsp-text-muted);
}

.val-ok {
  color: var(--el-color-success);
}

.val-warn {
  color: var(--el-color-warning);
}

.val-err {
  color: var(--el-color-danger);
}

.tm-panel {
  padding: 18px 20px;
}

.tm-card-grid {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 14px;
}

@media (max-width: 1080px) {
  .tm-card-grid {
    grid-template-columns: 1fr;
  }
}

.tm-flat-panel {
  padding: 2px 0;
}

.tm-job-card {
  padding: 18px 20px;
  border-radius: var(--dsp-radius);
  border: 0.5px solid var(--dsp-border);
  background: var(--dsp-surface);
  display: flex;
  flex-direction: column;
  gap: 12px;
  box-shadow: var(--dsp-shadow-sm);
}

.tm-job-top {
  display: flex;
  align-items: flex-start;
  justify-content: space-between;
  gap: 10px;
}

.tm-job-title-block {
  min-width: 0;
  flex: 1;
}

.tm-job-route {
  font-size: 13.5px;
  font-weight: 600;
  color: var(--dsp-text);
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
}

.route-arrow {
  margin: 0 5px;
  color: var(--dsp-text-muted);
}

.tm-job-sub {
  margin-top: 3px;
  display: flex;
  gap: 6px;
  font-size: 12px;
  color: var(--dsp-text-muted);
}

.tm-job-badges {
  display: flex;
  gap: 5px;
  flex-wrap: wrap;
  justify-content: flex-end;
}

.tm-mini-metrics {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 8px;
}

.tm-mini-stat {
  padding: 9px 11px;
  border-radius: var(--dsp-radius-sm);
  border: none;
  background: var(--dsp-fill-2);
  display: flex;
  flex-direction: column;
  gap: 2px;
}

.tm-mini-stat span {
  font-size: 11px;
  color: var(--dsp-text-muted);
}

.tm-mini-stat strong {
  font-size: 12.5px;
  color: var(--dsp-text);
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
}

.tm-job-meta {
  display: flex;
  align-items: center;
  justify-content: space-between;
  font-size: 12px;
  color: var(--dsp-text-muted);
}

.tm-job-err {
  font-size: 12px;
  color: var(--el-color-danger);
  background: var(--el-color-danger-light-9);
  border: 1px solid var(--el-color-danger-light-7);
  border-radius: var(--dsp-radius-sm);
  padding: 6px 10px;
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
}

.tm-job-footer {
  padding-top: 10px;
  border-top: 1px solid var(--dsp-border);
  display: flex;
  justify-content: flex-end;
}

.tbl-route-cell {
  display: flex;
  flex-direction: column;
  gap: 2px;
}

.muted-meta {
  font-size: 12px;
  color: var(--dsp-text-muted);
}

.grid-2 {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 12px;
}

.field-foot {
  margin-top: 4px;
  display: flex;
  justify-content: flex-end;
  width: 100%;
}

.wb-bar {
  display: flex;
  align-items: center;
  gap: 8px;
  width: 100%;
  padding: 8px 10px;
  border-radius: var(--dsp-radius-sm);
  border: 1px solid var(--dsp-border);
  background: var(--dsp-surface-2);
  flex-wrap: wrap;
}

.wb-filename {
  font-size: 12px;
  color: var(--dsp-text-secondary);
  flex: 1;
  min-width: 120px;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.sub-panel {
  padding: 14px;
  border-radius: var(--dsp-radius-sm);
  border: 1px solid var(--dsp-border);
  background: var(--dsp-surface-2);
}

.sub-panel-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
  font-size: 13px;
}

.preview-list {
  display: flex;
  flex-direction: column;
  gap: 10px;
}

.preview-row-card {
  padding: 12px 14px;
  border-radius: var(--dsp-radius-sm);
  border: 1px solid var(--dsp-border);
  background: var(--dsp-surface-2);
}

.preview-row-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
  font-size: 13px;
}

.code-box {
  margin: 10px 0 0;
  padding: 10px;
  border-radius: var(--dsp-radius-sm);
  background: var(--dsp-code-bg);
  border: 1px solid var(--dsp-border);
  max-height: 240px;
  overflow: auto;
  font-size: 12px;
  line-height: 1.5;
}

.drawer-footer-bar {
  display: flex;
  align-items: center;
  justify-content: space-between;
}

.detail-section h4 {
  margin: 0 0 8px;
  font-size: 13.5px;
  font-weight: 600;
}

.cols-grid {
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
}

.col-chip {
  font-size: 12px;
  padding: 3px 8px;
  border-radius: 5px;
  border: 1px solid var(--dsp-border);
  background: var(--dsp-surface-2);
  color: var(--dsp-text-secondary);
}

.src-table-picker {
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
  max-height: 140px;
  overflow: auto;
  padding: 8px;
  margin-bottom: 8px;
  width: 100%;
  border-radius: var(--dsp-radius-sm);
  border: 1px solid var(--dsp-border);
  background: var(--dsp-surface-2);
}

.src-table-chip {
  padding: 2px 8px;
  border-radius: 4px;
  border: 1px solid var(--dsp-border);
  background: var(--dsp-surface);
}
</style>
