#!/usr/bin/env bash
# PostgreSQL và Grafana trên máy, không cần Docker. Chỉ mở ở 127.0.0.1 (cổng 5433 và 3000).
#   dashboard/local.sh install | start | stop | status
# Mật khẩu trong file này chỉ dùng cho máy cá nhân.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
HOME_DIR="${FPA_HOME:-$HOME/.cache/finland-port-ais}"
PG="$HOME_DIR/postgres" PG_DATA="$HOME_DIR/pg-data" GF="$HOME_DIR/grafana" GF_DATA="$HOME_DIR/grafana-data"
PID="$HOME_DIR/grafana.pid"
PG_URL=https://repo1.maven.org/maven2/io/zonky/test/postgres/embedded-postgres-binaries-linux-amd64/18.7.0/embedded-postgres-binaries-linux-amd64-18.7.0.jar
PG_SHA256=10a1954a80519c634b59a9c452c3a4c5ea24c409fa0a65ba28b76f36157edecc
GF_URL=https://dl.grafana.com/grafana/release/13.4.1/grafana_13.4.1_50820429376_linux_amd64.tar.gz
GF_SHA256=b5b19a018c5cd20bb94b6fdbe248a1572a04a51b060e9cf4ee16275ccc8f32ba

fetch() { curl -fL --retry 3 -o "$2" "$1"; echo "$3  $2" | sha256sum -c -; }
grafana_running() { [ -f "$PID" ] && grep -qsF -- "$GF" "/proc/$(cat "$PID")/cmdline"; }

case "${1:-}" in
  install)
    mkdir -p "$HOME_DIR/dl"
    if [ ! -d "$PG" ]; then
      fetch "$PG_URL" "$HOME_DIR/dl/pg.jar" "$PG_SHA256"
      rm -rf "$PG.tmp"; mkdir "$PG.tmp"
      unzip -p "$HOME_DIR/dl/pg.jar" postgres-linux-x86_64.txz | tar xJ -C "$PG.tmp"
      mv "$PG.tmp" "$PG"
    fi
    if [ ! -d "$GF" ]; then
      fetch "$GF_URL" "$HOME_DIR/dl/grafana.tgz" "$GF_SHA256"
      rm -rf "$GF.tmp"; mkdir "$GF.tmp"
      tar xzf "$HOME_DIR/dl/grafana.tgz" -C "$GF.tmp" --strip-components=1
      mv "$GF.tmp" "$GF"
    fi
    echo "Đã có PostgreSQL và Grafana" ;;
  start)
    if [ ! -f "$PG_DATA/PG_VERSION" ]; then
      "$PG/bin/initdb" -D "$PG_DATA" -U port_ais -E UTF8 --locale=C --auth=scram-sha-256 \
        --pwfile=<(echo port_ais) > /dev/null
      echo "create database port_ais;" | "$PG/bin/postgres" --single -D "$PG_DATA" postgres > /dev/null
    fi
    if ! "$PG/bin/pg_ctl" -D "$PG_DATA" status > /dev/null; then
      "$PG/bin/pg_ctl" -D "$PG_DATA" -w -l "$HOME_DIR/postgres.log" \
        -o "-p 5433 -c listen_addresses=127.0.0.1 -c unix_socket_directories=''" start > /dev/null
    fi
    if ! grafana_running; then
      export AIS_PG_HOST=127.0.0.1:5433 AIS_DASHBOARDS="$ROOT/dashboard/grafana/dashboards"
      export GF_PATHS_DATA="$GF_DATA" GF_PATHS_LOGS="$GF_DATA/log" GF_PATHS_PROVISIONING="$HOME_DIR/grafana-provisioning"
      export GF_SERVER_HTTP_ADDR=127.0.0.1 GF_AUTH_ANONYMOUS_ENABLED=true GF_ANALYTICS_REPORTING_ENABLED=false
      export GF_ANALYTICS_CHECK_FOR_UPDATES=false GF_DASHBOARDS_DEFAULT_HOME_DASHBOARD_PATH="$AIS_DASHBOARDS/port_ais.json"
      mkdir -p "$GF_PATHS_PROVISIONING"
      ln -sfn "$ROOT/dashboard/grafana/datasources" "$GF_PATHS_PROVISIONING/datasources"
      ln -sfn "$ROOT/dashboard/grafana/dashboards" "$GF_PATHS_PROVISIONING/dashboards"
      setsid nohup "$GF/bin/grafana" server --homepath "$GF" > "$HOME_DIR/grafana.log" 2>&1 < /dev/null &
      echo $! > "$PID"
    fi
    for _ in $(seq 60); do
      if curl -sf http://127.0.0.1:3000/api/health > /dev/null; then echo "Grafana: http://127.0.0.1:3000"; exit 0; fi
      sleep 1
    done
    echo "Grafana không khởi động được, xem $HOME_DIR/grafana.log" >&2; exit 1 ;;
  stop)
    if grafana_running; then
      kill "$(cat "$PID")"
      for _ in $(seq 60); do grafana_running || break; sleep 0.5; done
      if grafana_running; then echo "Grafana chưa dừng sau 30 giây" >&2; exit 1; fi
      rm "$PID"
    fi
    "$PG/bin/pg_ctl" -D "$PG_DATA" -m fast stop || true ;;
  status)
    "$PG/bin/pg_ctl" -D "$PG_DATA" status | head -1 || true
    if grafana_running; then echo "Grafana đang chạy"; else echo "Grafana không chạy"; fi ;;
  *) echo "Dùng: $0 install | start | stop | status" >&2; exit 2 ;;
esac
