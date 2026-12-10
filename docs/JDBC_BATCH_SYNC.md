# JDBC 定时同步 V0.3（实验版）

JDBC 定时同步独立于 Flink CDC，无需 MySQL Binlog 或复制权限。管理员在独立页面创建任务（默认暂停），可以立即执行、固定间隔调度（1–1440 分钟，0 为手工）或五段 UTC Cron。Cron 支持整数、列表、范围和步长；星期 0–6（0 为星期日），日期和星期都受限时按 OR 匹配。不支持 Quartz 秒字段、L/W/# 或时区扩展。错过的计划合并为一次执行，不补跑每个历史时间点。

## 当前适配范围

- 源：MySQL InnoDB 基表。源账户仅 SELECT 及元数据访问，不需要 REPLICATION CLIENT/SLAVE。
- MySQL 目标：同字段定义（允许显式重命名）、同主键定义的 InnoDB 表。允许显式开启缺表自动创建，生成受限 DDL，不复制默认表达式、其他唯一索引、触发器、外键、分区等业务结构，不修改已有表。自动建表需要目标 CREATE 权限；不支持特殊字段属性。
- PostgreSQL、KingbaseES、达梦、StarRocks：实验性目标适配；预建表，显式目标 schema（MySQL/StarRocks 目标库仍与数据源一致），复用现有方言与主键核验。仅接受保守兼容的有符号整数、部分字符、精确数值、日期及 DATETIME 等映射；跨库暂不接受 MySQL TIMESTAMP、字符串主键、LOB 等未验证语义。StarRocks 必须是 PRIMARY KEY 表且映射全部目标列。跨库实际兼容性以测试结果为准。
- FULL/TIME：1–4 列主键，MySQL 同库类型写入支持整数与二进制排序 VARCHAR。跨库键限整数。
- ID：仅单列整数自增主键。
- 所有模式要求源目标不同实例、目标表独占、无副作用触发器，运行时不变更 DDL。目标账号应具有 SELECT/INSERT/UPDATE，禁止共享目标写入。MySQL 和 PostgreSQL 可显式开启缺表自动创建，需要 CREATE 权限；其他目标预建表。PostgreSQL 自动建表仅映射有符号整数、VARCHAR、DECIMAL、DATE、DATETIME，不复制源自增语义、默认表达式或业务约束。

## 同步策略与恢复

- FULL：一致读视图，按主键分页 UPSERT，不删除源已不存在的行。
- ID：严格追加、提交顺序符合 ID 递增时使用。每个确认提交的页持久化最大 ID；失败后允许从已确认位点续跑。自增 ID 分配并不保证事务提交顺序，乱序提交低 ID 仍可能漏数；不适合 UPDATE/DELETE。
- TIME：按非空 DATETIME/TIMESTAMP 和主键组合分页，源服务器时钟减 60 秒冻结上限，成功后推进窗口终点，下轮回看指定分钟。TIME/FULL 失败重放原水位而非跳过旧快照页，以免新读视图漏数。建议联合索引。DATETIME 的业务时间必须与源配置 serverTimeZone 一致，注意夏令时。迟于回看范围的事务、未维护的更新时间、物理删除无法被检测，需定期全量或对账。
- 整数与时间、主键组合游标均使用绑定参数，禁止任意 SQL 注入。
- 目标 JDBC 按页提交，executeBatch 子批估算最多 8 MiB（最大单行估算 8 MiB）；达梦仍逐行执行；StarRocks 可选择 JDBC 逐行写入或 Stream Load JSON 子批写入。Stream Load 严格校验导入回执，部分导入、发布超时、网络异常均暂停并显示导入标签，管理员核对后再恢复。StarRocks 页内可能部分提交。保留数据转换警告拦截，仅忽略 MySQL 特定 VALUES() 弃用警告。
- 任务配置、最近 32 次执行、已确认进度与水位保存于 data/jdbc-batch-sync.json，不含密码；源目标密码复用平台数据源加密存储。
- 执行期间复用端点租约；遇到运行中的相关 CDC 作业或其他写入可能失败。进程退出后已确认目标页不会回滚。可配置确认回滚后的瞬态事务冲突重试（0–5 次，默认关闭，30 秒起指数退避）；提交已尝试、回滚失败、进程中断和 Stream Load 回执不明确不自动重试。已确认提交的 ID 位点保留；其他异常暂停，管理员核对后恢复。可配置每页间隔 0–60000 毫秒。没有全局事务或跨节点 exactly-once。源数据库外部写入和目标外部写入不能由本地租约约束。

## 自定义 SQL（FULL）

可选填写受限 SELECT，只支持同一 MySQL 数据库的 InnoDB 基表、显式 AS、INNER/LEFT JOIN、AND 比较、IS NULL。字面量绑定为 JDBC 参数，禁止函数、子查询、多语句、注释、锁定读及文件输出。结果必须保持配置源表的完整列名和兼容类型，主键直接来自源表；在同一一致读视图预检 JOIN 重复主键。仅支持 FULL，避免关联表更新未推进源表水位。示例：

    SELECT o.* FROM orders AS o INNER JOIN active_customer AS c ON o.customer_id=c.id WHERE c.status='ACTIVE'

条件过滤掉的旧目标行不会删除。不支持任意 SQL 聚合、函数或任意投影布局。查询 JOIN 可能增加源库压力，建议 DBA 创建索引。

## 尚未支持

非受限任意 SQL、非 MySQL 源、除 PostgreSQL 外的跨库自动建表、字段裁剪或表达式转换、多表任务、分布式 Worker 执行、不明确提交结果的自动重试、物理删除、全量覆盖。当前任务串行，默认每轮结束后再计算下一轮计划，不重叠运行。配置不可在线编辑，删除后重建会重置水位。生产前完成真实数据库和故障恢复验收。

## 测试

专用 CI 使用两个独立 MySQL 8.0 实例（源关闭 Binlog，使用仅 SELECT 账号测试）及 PostgreSQL 16。覆盖模式校验、警告识别、联合主键、Cron、字段映射、MySQL/PostgreSQL 自动建表、MySQL 到 PostgreSQL、重试策略、Stream Load 模拟 HTTP 回执。达梦、金仓、StarRocks 仍需对应实例联调。实库测试会删除测试表，不可连接生产数据库。

本地设置 CDC_BATCH_MYSQL_TEST=true、CDC_BATCH_SOURCE_PORT、CDC_BATCH_TARGET_PORT、CDC_BATCH_ROOT_PASSWORD，可选 CDC_BATCH_POSTGRES_PORT，执行：

    mvn -B -ntp -Dtest=JdbcBatchSyncServiceTest test

源目标数据库名均为 batch_test。所有测试结论以实际 Actions 结果为准。

压力测试：本轮 CI 默认执行 10000000 行，可通过 workflow_dispatch 的 stress_rows 选择 10000/1000000/10000000（工作流需在默认分支可调度时使用）。也可在独立测试环境设置 CDC_BATCH_STRESS_ROWS 后运行：

    mvn -B -ntp -Dtest=JdbcBatchStressTest test

检查确认页中断后 ID 续跑、目标总行数、最小/最大 ID、ID 求和与载荷长度；输出吞吐。不是进程级断电或真实生产流量测试。百万/千万级结果不能由 10000 行测试外推。
