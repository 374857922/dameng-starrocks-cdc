#!/usr/bin/env bash
# DataSyncPilot Linux / 麒麟 V10 (ARM64 aarch64 & x86_64) 启动脚本
# 运维提示：若从 Windows 拷贝至麒麟服务器，请先执行 sed -i 's/\r$//' deploy/*.sh

set -euo pipefail

APP_HOME="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$APP_HOME"

# 加载环境变量配置（优先 /etc/datasync-pilot.env，其次项目内 deploy/datasync-pilot.env）
if [[ -f "/etc/datasync-pilot.env" ]]; then
    # shellcheck disable=SC1091
    set -a && source "/etc/datasync-pilot.env" && set +a
elif [[ -f "$APP_HOME/deploy/datasync-pilot.env" ]]; then
    # shellcheck disable=SC1091
    set -a && source "$APP_HOME/deploy/datasync-pilot.env" && set +a
fi

ARCH="$(uname -m)"
OS_DESC="Linux"
if [[ -f /etc/kylin-release ]]; then
    OS_DESC="$(head -n 1 /etc/kylin-release)"
elif [[ -f /etc/os-release ]]; then
    OS_DESC="$(grep -E '^PRETTY_NAME=' /etc/os-release | cut -d= -f2- | tr -d '"')"
fi

# 自动探测 JDK 17+（兼容麒麟 V10 ARM64 OpenJDK / 毕昇 JDK / 龙芯/飞腾常用路径）
find_java() {
    if [[ -n "${JAVA_HOME:-}" && -x "$JAVA_HOME/bin/java" ]]; then
        echo "$JAVA_HOME/bin/java"
        return 0
    fi
    local candidates=(
        /usr/lib/jvm/java-21-openjdk-aarch64/bin/java
        /usr/lib/jvm/java-17-openjdk-aarch64/bin/java
        /usr/lib/jvm/java-21-openjdk/bin/java
        /usr/lib/jvm/java-17-openjdk/bin/java
        /usr/local/jdk-21/bin/java
        /usr/local/jdk-17/bin/java
        /opt/jdk-21/bin/java
        /opt/jdk-17/bin/java
    )
    for c in "${candidates[@]}"; do
        if [[ -x "$c" ]]; then
            echo "$c"
            return 0
        fi
    done
    if command -v java >/dev/null 2>&1; then
        command -v java
        return 0
    fi
    return 1
}

JAVA_BIN="$(find_java || true)"
if [[ -z "$JAVA_BIN" ]]; then
    echo "[ERROR] 未找到可用的 Java (JDK 17+)，请安装 OpenJDK 17/21 (aarch64) 或在 /etc/datasync-pilot.env 中设置 JAVA_HOME。" >&2
    exit 1
fi

JAVA_VER_RAW="$("$JAVA_BIN" -version 2>&1 | head -n 1)"
JAVA_MAJOR="$("$JAVA_BIN" -version 2>&1 | awk -F'"' '/version/ {print $2}' | awk -F'.' '{print ($1=="1"?$2:$1)}')"
if [[ -z "$JAVA_MAJOR" || "$JAVA_MAJOR" -lt 17 ]]; then
    echo "[ERROR] 当前 JDK 版本过低（$JAVA_VER_RAW），需要 JDK 17 或 JDK 21。" >&2
    exit 1
fi

MAIN_JAR="$APP_HOME/target/flink-cdc-pipeline-connector-dameng-3.7.0-SNAPSHOT.jar"
RUNTIME_JAR="$APP_HOME/target/runtime-libs/flink-cdc-runtime-3.7.0-2.2.jar"
if [[ ! -f "$MAIN_JAR" || ! -d "$APP_HOME/target/runtime-libs" ]]; then
    echo "[ERROR] 未找到打包产物：$MAIN_JAR 或 target/runtime-libs/，请先执行 mvn package。" >&2
    exit 1
fi

# 关键：flink-cdc-runtime 置于 runtime-libs/* 之前，确保其补丁版 Calcite SqlTypeName 优先加载
if [[ -f "$RUNTIME_JAR" ]]; then
    CLASSPATH="$MAIN_JAR:$RUNTIME_JAR:$APP_HOME/target/runtime-libs/*"
else
    CLASSPATH="$MAIN_JAR:$APP_HOME/target/runtime-libs/*"
fi

PORT="${CDC_PORT:-18080}"
DATA_DIR="${CDC_DATA_DIR:-$APP_HOME/data}"
JVM_XMS="${CDC_JVM_XMS:-1g}"
JVM_XMX="${CDC_JVM_XMX:-4g}"
LOG_DIR="$APP_HOME/logs"
mkdir -p "$DATA_DIR" "$LOG_DIR"

# ARM64 / 麒麟 V10 稳定 JVM 参数（无任何 x86 专用指令参数）
JVM_OPTS=(
    "-Xms${JVM_XMS}"
    "-Xmx${JVM_XMX}"
    "-XX:+UseG1GC"
    "-XX:MaxGCPauseMillis=200"
    "-XX:+HeapDumpOnOutOfMemoryError"
    "-XX:HeapDumpPath=${LOG_DIR}/oom-heapdump.hprof"
    "-Dfile.encoding=UTF-8"
    "-Duser.timezone=Asia/Shanghai"
    "-Djava.awt.headless=true"
    "-Djava.net.preferIPv4Stack=true"
)

echo "[INFO] OS: ${OS_DESC} | Arch: ${ARCH} | Java: ${JAVA_VER_RAW}"
echo "[INFO] DataDir: ${DATA_DIR} | Port: ${PORT} | AutoResume: ${CDC_AUTO_RESUME_ON_BOOT:-true}"

# 若用户传入自定义参数（如 --worker / --yaml / --check）则透传；默认以 --web 模式启动
if [[ $# -gt 0 ]]; then
    exec "$JAVA_BIN" "${JVM_OPTS[@]}" -cp "$CLASSPATH" com.dm8.cdc.app.DamengToStarRocksApp "$@"
else
    exec "$JAVA_BIN" "${JVM_OPTS[@]}" -cp "$CLASSPATH" com.dm8.cdc.app.DamengToStarRocksApp \
        --web --port "$PORT" --data-dir "$DATA_DIR"
fi
