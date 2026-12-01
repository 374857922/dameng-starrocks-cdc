#!/usr/bin/env bash
# 麒麟 V10 (ARM64 aarch64 / x86_64) 一键安装 systemd 守护服务脚本
# 用法：
#   sudo bash deploy/install-kylin-service.sh [--user root] [--port 18080] [--data-dir /opt/datasync-pilot/data]
#   sudo bash deploy/install-kylin-service.sh --uninstall

set -euo pipefail

SERVICE_NAME="datasync-pilot"
UNIT_PATH="/etc/systemd/system/${SERVICE_NAME}.service"
ENV_PATH="/etc/${SERVICE_NAME}.env"
APP_HOME="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

RUN_USER="root"
PORT="18080"
DATA_DIR="$APP_HOME/data"
UNINSTALL="false"

while [[ $# -gt 0 ]]; do
    case "$1" in
        --user) RUN_USER="$2"; shift 2 ;;
        --port) PORT="$2"; shift 2 ;;
        --data-dir) DATA_DIR="$2"; shift 2 ;;
        --uninstall) UNINSTALL="true"; shift ;;
        *) echo "未知参数: $1"; exit 1 ;;
    esac
done

if [[ "$(id -u)" -ne 0 ]]; then
    echo "[ERROR] 请使用 root 或 sudo 运行此安装脚本。" >&2
    exit 1
fi

if [[ "$UNINSTALL" == "true" ]]; then
    systemctl disable --now "$SERVICE_NAME" 2>/dev/null || true
    rm -f "$UNIT_PATH"
    systemctl daemon-reload
    echo "[OK] 已卸载 ${SERVICE_NAME} 系统服务（配置文件 ${ENV_PATH} 与数据目录已保留）。"
    exit 0
fi

# 清理从 Windows 复制过来可能携带的 CRLF 换行符
sed -i 's/\r$//' "$APP_HOME/deploy/start-kylin.sh" "$APP_HOME/deploy/datasync-pilot.env.example" 2>/dev/null || true
chmod +x "$APP_HOME/deploy/start-kylin.sh" "$APP_HOME/deploy/install-kylin-service.sh"

# 确认运行用户存在
if ! id "$RUN_USER" >/dev/null 2>&1; then
    echo "[INFO] 创建系统运行账号: $RUN_USER"
    useradd -r -s /sbin/nologin "$RUN_USER"
fi

mkdir -p "$DATA_DIR" "$APP_HOME/logs"
chown -R "$RUN_USER:$RUN_USER" "$DATA_DIR" "$APP_HOME/logs"

# 初始化环境配置文件（不覆盖已有生产配置）
if [[ ! -f "$ENV_PATH" ]]; then
    cat > "$ENV_PATH" <<EOF
CDC_WEB_BIND=127.0.0.1
CDC_PORT=${PORT}
CDC_DATA_DIR=${DATA_DIR}
CDC_JVM_XMS=1g
CDC_JVM_XMX=4g
CDC_AUTO_RESUME_ON_BOOT=true
EOF
    chmod 600 "$ENV_PATH"
    echo "[INFO] 已生成环境配置: ${ENV_PATH}（如需对外开放请先改完密码再修改 CDC_WEB_BIND）"
else
    echo "[INFO] 检测到已有环境配置 ${ENV_PATH}，保留原配置不覆盖。"
fi

# 生成指向当前绝对路径的 systemd 单元文件
cat > "$UNIT_PATH" <<EOF
[Unit]
Description=DataSyncPilot Heterogeneous Realtime CDC Sync Service ($(uname -m))
After=network-online.target local-fs.target
Wants=network-online.target

[Service]
Type=simple
User=${RUN_USER}
WorkingDirectory=${APP_HOME}
EnvironmentFile=-${ENV_PATH}
ExecStart=/bin/bash ${APP_HOME}/deploy/start-kylin.sh
Restart=always
RestartSec=10
StartLimitIntervalSec=300
StartLimitBurst=10
TimeoutStopSec=60
KillSignal=SIGTERM
SuccessExitStatus=143
LimitNOFILE=65536
LimitNPROC=65536
StandardOutput=journal
StandardError=journal

[Install]
WantedBy=multi-user.target
EOF

systemctl daemon-reload
systemctl enable --now "$SERVICE_NAME"

echo "======================================================================"
echo "  [OK] DataSyncPilot 守护服务安装并启动完成! (架构: $(uname -m))"
echo "  查看状态: systemctl status ${SERVICE_NAME}"
echo "  实时日志: journalctl -u ${SERVICE_NAME} -f"
echo "  重启服务: systemctl restart ${SERVICE_NAME}"
echo "  环境配置: ${ENV_PATH}"
echo "======================================================================"
