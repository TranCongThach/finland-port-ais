#!/usr/bin/env bash
# Chạy Kafka một node trên máy, không cần Docker hay quyền quản trị.
#   streaming/kafka-local.sh install | start | stop | status
# install tải Java 17 và Kafka 4.3.2 bản chính thức vào ~/.cache/finland-port-ais, có kiểm mã băm (khoảng 180 MB).
# Kafka chỉ mở ở 127.0.0.1.
set -euo pipefail
HOME_DIR="${FPA_HOME:-$HOME/.cache/finland-port-ais}"
export JAVA_HOME="$HOME_DIR/jre" KAFKA_HEAP_OPTS="-Xms256m -Xmx512m" LOG_DIR="$HOME_DIR/kafka-logs"
BIN="$HOME_DIR/kafka/bin" CONF="$HOME_DIR/server.properties" PID="$HOME_DIR/kafka.pid"

# Phải đúng là Kafka này: sau khi khởi động lại máy, số PID cũ có thể thuộc về chương trình khác.
running() { [ -f "$PID" ] && grep -qsF -- "$CONF" "/proc/$(cat "$PID")/cmdline"; }

JRE_URL=https://github.com/adoptium/temurin17-binaries/releases/download/jdk-17.0.21.1%2B2/OpenJDK17U-jre_x64_linux_hotspot_17.0.21.1_2.tar.gz
JRE_SHA256=5a092a0bc21de4c3d855480edd7945be9cfe157b38cdb84dac280511893bb009
KAFKA_URL=https://archive.apache.org/dist/kafka/4.3.2/kafka_2.13-4.3.2.tgz
KAFKA_SHA512=c2063485f90312bba795052df3e49b8eea337adf97f1111b946c60771c7a2f088055d2ccc7221d72fe30bd6a3f7a58348f14e14240eaddfe60446ea1c033618b

fetch() {  # fetch <url> <lệnh băm> <mã băm> <thư mục đích>
  if [ -d "$HOME_DIR/$4" ]; then echo "Đã có $4"; return; fi
  local file="$HOME_DIR/dl/$4.tgz"
  curl -fL --retry 3 -o "$file" "$1"
  echo "$3  $file" | "$2" -c -
  rm -rf "$HOME_DIR/$4.tmp"
  mkdir "$HOME_DIR/$4.tmp"
  tar xzf "$file" -C "$HOME_DIR/$4.tmp" --strip-components=1
  mv "$HOME_DIR/$4.tmp" "$HOME_DIR/$4"
}

case "${1:-}" in
  install)
    mkdir -p "$HOME_DIR/dl"
    fetch "$JRE_URL" sha256sum "$JRE_SHA256" jre
    fetch "$KAFKA_URL" sha512sum "$KAFKA_SHA512" kafka ;;
  start)
    if running; then echo "Kafka đang chạy, PID $(cat "$PID")"; exit 0; fi
    mkdir -p "$LOG_DIR"
    cat > "$CONF" <<EOF
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:9093
listeners=PLAINTEXT://127.0.0.1:9092,CONTROLLER://127.0.0.1:9093
advertised.listeners=PLAINTEXT://127.0.0.1:9092
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
log.dirs=$HOME_DIR/kafka-data
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
auto.create.topics.enable=false
log.retention.hours=168
EOF
    if [ ! -f "$HOME_DIR/kafka-data/meta.properties" ]; then
      "$BIN/kafka-storage.sh" format -t "$("$BIN/kafka-storage.sh" random-uuid)" -c "$CONF" > /dev/null
    fi
    setsid nohup "$BIN/kafka-server-start.sh" "$CONF" > "$LOG_DIR/stdout.log" 2>&1 < /dev/null &
    echo $! > "$PID"
    for _ in $(seq 30); do
      if (exec 3<> /dev/tcp/127.0.0.1/9092) 2>/dev/null; then echo "Kafka đã sẵn sàng ở 127.0.0.1:9092"; exit 0; fi
      running || break
      sleep 1
    done
    echo "Kafka không khởi động được, xem $LOG_DIR/stdout.log" >&2; exit 1 ;;
  stop) if ! running; then echo "Kafka không chạy"; exit 0; fi
    kill "$(cat "$PID")"
    for _ in $(seq 60); do
      if ! running; then rm "$PID"; echo "Đã dừng Kafka"; exit 0; fi
      sleep 0.5
    done
    echo "Kafka chưa dừng sau 30 giây" >&2; exit 1 ;;
  status) if running; then echo "đang chạy, PID $(cat "$PID")"; else echo "không chạy"; fi ;;
  *) echo "Dùng: $0 install | start | stop | status" >&2; exit 2 ;;
esac
