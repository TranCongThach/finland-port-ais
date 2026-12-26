#!/usr/bin/env bash
# Chạy Airflow trên máy, không cần Docker. Airflow nằm ở môi trường riêng trong ~/.cache/finland-port-ais.
#   reconcile/airflow-local.sh install   cài Airflow 3.4.1
#   reconcile/airflow-local.sh once      chạy cả chuỗi đối soát một lần rồi thoát, không cần bật dịch vụ
#   reconcile/airflow-local.sh start     bật giao diện web ở http://127.0.0.1:8080 và lịch chạy mỗi đêm
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
HOME_DIR="${FPA_HOME:-$HOME/.cache/finland-port-ais}"
VENV="$HOME_DIR/airflow-venv"
export AIS_PROJECT_DIR="$ROOT" AIRFLOW_HOME="$HOME_DIR/airflow"
export AIRFLOW__CORE__DAGS_FOLDER="$ROOT/reconcile/dags" AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__API__HOST=127.0.0.1 AIRFLOW__CORE__PARALLELISM=2
export PATH="$VENV/bin:$PATH" PYTHONDONTWRITEBYTECODE=1

case "${1:-}" in
  install)
    uv venv --python 3.13 "$VENV"
    uv pip install --python "$VENV/bin/python" "apache-airflow==3.4.1" --constraint \
      https://raw.githubusercontent.com/apache/airflow/constraints-3.4.1/constraints-3.13.txt ;;
  once) airflow db migrate > /dev/null; airflow dags test doi_soat_moi_dem ;;
  start)
    # Không dùng "airflow standalone" vì lệnh đó mở cổng xem log ra mọi mạng; ở đây log đọc thẳng từ file
    airflow db migrate > /dev/null
    trap 'trap - INT TERM EXIT; kill $(jobs -p) 2> /dev/null; wait' INT TERM EXIT
    airflow api-server --host 127.0.0.1 --port 8080 & airflow scheduler --skip-serve-logs & airflow dag-processor &
    echo "Mở http://127.0.0.1:8080, tài khoản admin, mật khẩu ở $AIRFLOW_HOME/simple_auth_manager_passwords.json.generated"
    echo "Ctrl-C để dừng"
    wait -n ;;
  *) echo "Dùng: $0 install | once | start" >&2; exit 2 ;;
esac
