# Docker 部署手册

## 1. 构建和发布

GitHub Actions 的 **Publish container image** 工作流会在推送 `main`、推送 `v*` 标签或从对应引用手动运行时构建镜像。每周也会从默认分支拉取基础镜像并重建。AMD64、ARM64 分别在原生 Linux Runner 上执行 Maven 验证和容器健康检查。两端都通过后才发布同一个多架构清单。

镜像地址为 `ghcr.io/374857922/dameng-starrocks-cdc`。分支构建发布 `:main`，版本标签构建发布对应版本号，构建还会发布 `:sha-<完整提交号>`。生产部署记下 Actions 摘要里的镜像清单 digest，并使用 `镜像@sha256:...` 固定制品。相同提交重新构建时，基础镜像可能更新，提交号标签也可能指向新制品。

同一次构建发布两个版本，两种架构均适用：

| 版本 | 主分支标签 | 版本标签示例 | 包含范围 |
|---|---|---|---|
| 完整版 | `main` | `v1.2.3` | 全部随应用分发的连接器 |
| 精简版 | `main-core` | `v1.2.3-core` | 达梦、金仓、MySQL、PostgreSQL、SQL Server、MongoDB CDC 源、StarRocks 所需的连接器和运行库 |

精简版保留 Flink 核心、共用库、checkpoint 依赖和独立采集 Worker。达梦、金仓仍需要挂载获授权的厂商插件。控制台在新增数据源时显示当前版本，精简版仅提供内置支持的类型。要运行其他数据库、Kafka 或湖仓任务，请使用完整版。

```bash
docker pull ghcr.io/374857922/dameng-starrocks-cdc:main-core
```

使用 Compose 时，把 `DSP_IMAGE` 改为对应标签或镜像 digest。精简版的提交标签为 `sha-<完整提交号>-core`。

工作流使用仓库的 `GITHUB_TOKEN` 写入 GHCR。若已有同名包，请在包设置中给当前仓库授予 Actions 写权限。私有包由部署机用具备读取权限的令牌执行 `docker login ghcr.io`，令牌通过 `--password-stdin` 提供。

容器使用 Eclipse Temurin 21 JDK 的 Ubuntu Noble 镜像，每次构建拉取该维护标签的当前版本。控制台和 Worker 使用 JDK 自带的 HTTP Server，镜像没有 Tomcat。厂商连接器、密码、数据库数据及 checkpoint 不进入镜像。

## 2. 单机首次启动

安装 Docker Engine 和 Compose V2。宿主机需要能访问镜像仓库、源数据库、目标数据库，以及 StarRocks Stream Load 所使用的 FE 和可达的 BE 地址。控制台本身无需元数据库。

在候选版本的源码目录执行以下命令。部署用 Compose 文件应与镜像来自同一候选版本。

```bash
install -d -m 0755 ./runtime ./runtime/vendor
umask 077
printf 'CDC_ADMIN_INITIAL_PASSWORD=%s\nCDC_JVM_HEAP=2g\n' \
  "$(openssl rand -hex 24)" > ./runtime/master.env

cat > ./runtime/docker.env <<ENV
DSP_IMAGE=ghcr.io/374857922/dameng-starrocks-cdc:main
DSP_WEB_PORT=18080
DSP_VENDOR_DIR=$PWD/runtime/vendor
DSP_MASTER_ENV=$PWD/runtime/master.env
ENV

docker compose -p dsp --env-file ./runtime/docker.env -f deploy/compose.standalone.yaml pull
docker compose -p dsp --env-file ./runtime/docker.env -f deploy/compose.standalone.yaml up -d
curl --fail http://127.0.0.1:18080/api/health
docker compose -p dsp --env-file ./runtime/docker.env -f deploy/compose.standalone.yaml logs --tail=100
```

已有数据卷时，保留原管理员账户和密码。首次登录用 `admin` 和 `runtime/master.env` 中的初始化密码。控制台默认只映射到宿主回环地址。远程操作可用 `ssh -L 18080:127.0.0.1:18080 用户@服务器`，再打开本机浏览器的 `http://127.0.0.1:18080`。

使用达梦或金仓 Debezium 时，把已授权的厂商 JAR 和所需依赖按连接器说明放到 `runtime/vendor`，确保容器 UID 10001 有读取和目录遍历权限，再重新创建使用该挂载的容器。普通公开连接器可保留空目录。厂商原生组件、数据库镜像及插件版本要按宿主架构分别验收。见 [厂商连接器部署说明](../vendor/README.md)。

## 3. 第一次同步

1. 在控制台添加源库和目标库。填写**容器可达**的地址，容器内的 `127.0.0.1` 指向容器自身。测试连接并查看 CDC 参数体检结果。
2. 按源库开启必要的归档、binlog 或逻辑复制权限。StarRocks 同时校验 SQL 和 Stream Load 地址，以及 FE 重定向后的 BE 连通性。
3. 先选一张带主键的表，把输出路由到独立目标测试表。首轮提前建表，关闭自动建表和 DDL 同步。检查生成的 YAML 再启动。
4. 看快照是否完成、增量是否追平、checkpoint 是否成功。插入、更新、删除几条测试数据，核对目标，并记录恢复位置。
5. 选择代表性宽行和较大的表再扩量，观察进程内存、日志保留空间和目标写入。堆上限之外还要为采集子 JVM、直接内存和系统留余量。参见 [生产旁路试跑](PRODUCTION_PILOT.md)。

## 4. 多 Worker、备份与升级

单机验证完成后，按 [Docker 多节点部署](DOCKER_DEPLOYMENT.md) 配置单 Master 和多个 Worker。每个 Worker 使用独立节点 ID、访问令牌和数据卷，跨机器用私网 HTTPS。节点失联时确认原任务状态再恢复操作。共享 checkpoint 需单独配置和验证。参见 [共享 checkpoint](SHARED_CHECKPOINTS.md)。

升级前正常停止相关任务并记录已完成的 checkpoint，备份 Master 和各 Worker 的数据卷、加密密钥、厂商 JAR 和节点配置。检查点若在共享存储，还要保留相应路径和身份标记。修改 `DSP_IMAGE` 为新镜像 digest，使用同一个 Compose 项目名执行 `pull` 和 `up -d`，核验健康后先恢复一条任务。旧版本回退前需确认旧制品能读取已写入的配置和 checkpoint，必要时使用升级前备份。日常停止用 `stop`，保留数据卷。

离线部署时，在可联网的同架构机器上拉取固定 digest，再用 `docker image save` 导出并在目标机 `docker image load`。多节点若使用 Nginx TLS 代理，也要随同传输对应架构的代理镜像。

## 5. 从源码构建和运行

### 获取源码并构建

安装 Git、JDK 21 和 Maven。构建机需要能下载 Maven 依赖。用 `java -version` 和 `mvn -version` 确认两者都使用 JDK 21。已有源码目录可直接从构建命令开始。部署时检出已经验收的提交或版本标签。

```bash
git clone https://github.com/374857922/dameng-starrocks-cdc.git
cd dameng-starrocks-cdc
git rev-parse HEAD
mvn -B -ntp clean verify
```

构建产物包括主程序 JAR、`target/runtime-libs/` 和 `target/capture-worker/`。构建后如需部署到另一台机器，运行 `python3 deploy/package-runtime.py`，将 `target/dist/datasyncpilot-runtime.zip` 连同校验文件一起传输并解压。在目标机安装 JDK 后即可运行部署脚本。达梦和金仓任务需另外安装获授权的厂商 JAR，默认从项目根目录的 `vendor/` 加载，也可通过 `CDC_CONNECTOR_DIR` 指向绝对路径。重新构建或替换运行目录前应先正常停止运行中的进程。

### Linux / macOS 控制台

在项目根目录执行。示例为 Bash 命令。首次启动输入至少 12 位的独立管理员密码，已有数据目录沿用原密码。

```bash
read -r -s -p '初始管理员密码: ' CDC_ADMIN_INITIAL_PASSWORD
printf '\n'
export CDC_ADMIN_INITIAL_PASSWORD
export CDC_JVM_HEAP=2g
bash deploy/start.sh standalone 18080 data
```

### Windows PowerShell 控制台

在项目根目录执行。

```powershell
$env:CDC_ADMIN_INITIAL_PASSWORD = [System.Net.NetworkCredential]::new('', (Read-Host '初始管理员密码' -AsSecureString)).Password
$env:CDC_JVM_HEAP = '2g'
.\deploy\start.bat standalone 18080 data
```

浏览器打开 `http://127.0.0.1:18080`，用 `admin` 登录。Linux/macOS 可在另一个终端运行 `curl --fail http://127.0.0.1:18080/api/health`；PowerShell 可用 `Invoke-RestMethod http://127.0.0.1:18080/api/health`。添加数据源、建立隔离测试表和启动任务的步骤见第 3 节。

独立 Worker 也使用同一套构建产物。每个进程分配独立端口和数据目录，用 `deploy/start.sh worker 18081 worker-data-a` 或 Windows 对应批处理启动；Master 用 `master` 模式启动并加载节点清单。节点身份、令牌、systemd 和跨机配置见 [非容器多节点部署](DEPLOYMENT.md)。

### 直接运行 YAML

从控制台导出任务 YAML，或复制 `config/dameng-to-starrocks.example.yaml` 后填入连接配置。以下命令假设文件保存为 `config/dameng-to-starrocks.yaml`。

Linux / macOS：

```bash
java -Xmx2g \
  -cp 'target/flink-cdc-pipeline-connector-dameng-3.7.0-SNAPSHOT.jar:target/runtime-libs/flink-cdc-flink2-compat-3.7.0-2.2.jar:target/runtime-libs/flink-cdc-runtime-3.7.0-2.2.jar:target/runtime-libs/*' \
  com.dm8.cdc.app.DamengToStarRocksApp \
  --yaml config/dameng-to-starrocks.yaml \
  --checkpoint-dir data/cli-checkpoints/dameng-to-starrocks
```

Windows PowerShell：

```powershell
.\run-yaml.bat config\dameng-to-starrocks.yaml data\cli-checkpoints\dameng-to-starrocks
```

保留相同的任务配置和 checkpoint 目录用于续跑。修改源表、目标路由或连接器后，先核对旧位点是否兼容。停止前确认任务状态及最近完成的 checkpoint，备份运行目录和检查点。YAML 中的连接密码需限制文件访问权限。
