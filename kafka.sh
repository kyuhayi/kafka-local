#!/usr/bin/env bash
# Kafka 로컬 헬퍼 — podman run 전용 (compose 불필요)
set -euo pipefail

NETWORK="kafka-net"
KAFKA_CTR="kafka"
UI_CTR="kafka-ui"
KAFKA_IMAGE="docker.io/apache/kafka:3.8.1"
UI_IMAGE="docker.io/provectuslabs/kafka-ui:latest"
VOLUME="kafka_data"
BOOTSTRAP="localhost:9092"
KAFKA_BIN="podman exec ${KAFKA_CTR} /opt/kafka/bin"

# ── 색상 ──────────────────────────────────────────────
GREEN='\033[0;32m'; YELLOW='\033[1;33m'; RED='\033[0;31m'; NC='\033[0m'
info()  { echo -e "${GREEN}▶${NC} $*"; }
warn()  { echo -e "${YELLOW}!${NC} $*"; }
error() { echo -e "${RED}✗${NC} $*"; exit 1; }
ok()    { echo -e "${GREEN}✓${NC} $*"; }

usage() {
  cat <<EOF

사용법: ./kafka.sh <command> [args]

  [클러스터]
    up              Kafka + UI 시작
    down            컨테이너 중지 및 제거
    down --volumes  컨테이너 + 볼륨 완전 삭제
    restart         재시작
    status          컨테이너 상태
    logs            Kafka 로그 (실시간)
    logs-ui         Kafka UI 로그

  [토픽]
    topic-list
    topic-create <name> [partitions]
    topic-delete <name>
    topic-describe <name>

  [메시지]
    produce <topic>         stdin → Kafka
    consume <topic>         처음부터 수신
    consume-latest <topic>  최신부터 수신

  [컨슈머 그룹]
    group-list
    group-describe <group>
    group-reset <group> <topic>

EOF
}

# ── 네트워크 / 볼륨 보장 ──────────────────────────────
ensure_network() {
  if ! podman network exists "${NETWORK}" 2>/dev/null; then
    info "네트워크 생성: ${NETWORK}"
    podman network create "${NETWORK}"
  fi
}

ensure_volume() {
  if ! podman volume exists "${VOLUME}" 2>/dev/null; then
    info "볼륨 생성: ${VOLUME}"
    podman volume create "${VOLUME}"
  fi
}

# ── Kafka 헬스체크 대기 ───────────────────────────────
wait_kafka() {
  info "Kafka 준비 대기 중..."
  local retries=30
  until podman exec "${KAFKA_CTR}" \
        /opt/kafka/bin/kafka-topics.sh \
        --bootstrap-server localhost:9092 \
        --list > /dev/null 2>&1; do
    retries=$((retries - 1))
    [[ $retries -le 0 ]] && error "Kafka 시작 타임아웃"
    sleep 2
  done
  ok "Kafka 준비 완료"
}

# ── 명령 처리 ─────────────────────────────────────────
cmd="${1:-help}"
shift || true

case "${cmd}" in

  # ── up ──────────────────────────────────────────────
  up)
    ensure_network
    ensure_volume

    # Kafka
    if podman container exists "${KAFKA_CTR}" 2>/dev/null; then
      warn "${KAFKA_CTR} 이미 존재 → 재사용"
      podman start "${KAFKA_CTR}" 2>/dev/null || true
    else
      info "Kafka 컨테이너 시작..."
      podman run -d \
        --name "${KAFKA_CTR}" \
        --network "${NETWORK}" \
        --restart unless-stopped \
        -p 9092:9092 \
        -p 9093:9093 \
        -v "${VOLUME}:/var/lib/kafka/data:Z" \
        -e KAFKA_NODE_ID=1 \
        -e KAFKA_PROCESS_ROLES=broker,controller \
        -e KAFKA_LISTENERS=EXTERNAL://0.0.0.0:9092,INTERNAL://0.0.0.0:29092,CONTROLLER://0.0.0.0:9093 \
        -e KAFKA_ADVERTISED_LISTENERS=EXTERNAL://localhost:9092,INTERNAL://${KAFKA_CTR}:29092 \
        -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,EXTERNAL:PLAINTEXT,INTERNAL:PLAINTEXT \
        -e KAFKA_INTER_BROKER_LISTENER_NAME=INTERNAL \
        -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
        -e KAFKA_CONTROLLER_QUORUM_VOTERS="1@${KAFKA_CTR}:9093" \
        -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
        -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
        -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
        -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
        -e KAFKA_NUM_PARTITIONS=3 \
        -e KAFKA_DEFAULT_REPLICATION_FACTOR=1 \
        -e KAFKA_AUTO_CREATE_TOPICS_ENABLE=true \
        -e KAFKA_LOG_RETENTION_HOURS=24 \
        "${KAFKA_IMAGE}"
    fi

    wait_kafka

    # Kafka UI
    if podman container exists "${UI_CTR}" 2>/dev/null; then
      warn "${UI_CTR} 이미 존재 → 재사용"
      podman start "${UI_CTR}" 2>/dev/null || true
    else
      info "Kafka UI 컨테이너 시작..."
      podman run -d \
        --name "${UI_CTR}" \
        --network "${NETWORK}" \
        --restart unless-stopped \
        -p 8080:8080 \
        -e KAFKA_CLUSTERS_0_NAME=local \
        -e "KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS=${KAFKA_CTR}:29092" \
        -e DYNAMIC_CONFIG_ENABLED=true \
        -e SERVER_MAX_HTTP_REQUEST_HEADER_SIZE=65536 \
        "${UI_IMAGE}"
    fi

    ok "완료"
    echo ""
    echo "  Kafka     : localhost:9092"
    echo "  Kafka UI  : http://localhost:8080"
    ;;

  # ── down ────────────────────────────────────────────
  down)
    for ctr in "${UI_CTR}" "${KAFKA_CTR}"; do
      if podman container exists "${ctr}" 2>/dev/null; then
        info "${ctr} 중지 및 제거"
        podman stop "${ctr}" 2>/dev/null || true
        podman rm   "${ctr}" 2>/dev/null || true
      fi
    done
    if [[ "${1:-}" == "--volumes" ]]; then
      info "볼륨 삭제: ${VOLUME}"
      podman volume rm "${VOLUME}" 2>/dev/null || true
      info "네트워크 삭제: ${NETWORK}"
      podman network rm "${NETWORK}" 2>/dev/null || true
    fi
    ok "완료"
    ;;

  # ── restart ─────────────────────────────────────────
  restart)
    "$0" down
    "$0" up
    ;;

  # ── status ──────────────────────────────────────────
  status)
    podman ps -a \
      --filter "name=${KAFKA_CTR}" \
      --filter "name=${UI_CTR}" \
      --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}"
    ;;

  # ── logs ────────────────────────────────────────────
  logs)     podman logs -f "${KAFKA_CTR}" ;;
  logs-ui)  podman logs -f "${UI_CTR}"    ;;

  # ── 토픽 ─────────────────────────────────────────────
  topic-list)
    $KAFKA_BIN/kafka-topics.sh --bootstrap-server $BOOTSTRAP --list
    ;;

  topic-create)
    TOPIC="${1:?토픽 이름 필요}"
    PARTS="${2:-3}"
    $KAFKA_BIN/kafka-topics.sh \
      --bootstrap-server $BOOTSTRAP \
      --create --if-not-exists \
      --topic "$TOPIC" \
      --partitions "$PARTS" \
      --replication-factor 1
    ok "토픽 생성: ${TOPIC} (partitions=${PARTS})"
    ;;

  topic-delete)
    TOPIC="${1:?토픽 이름 필요}"
    $KAFKA_BIN/kafka-topics.sh \
      --bootstrap-server $BOOTSTRAP \
      --delete --topic "$TOPIC"
    ok "토픽 삭제: ${TOPIC}"
    ;;

  topic-describe)
    TOPIC="${1:?토픽 이름 필요}"
    $KAFKA_BIN/kafka-topics.sh \
      --bootstrap-server $BOOTSTRAP \
      --describe --topic "$TOPIC"
    ;;

  # ── 메시지 ───────────────────────────────────────────
  produce)
    TOPIC="${1:?토픽 이름 필요}"
    echo "→ '${TOPIC}' 에 입력 (Ctrl+C 종료):"
    podman exec -i "${KAFKA_CTR}" /opt/kafka/bin/kafka-console-producer.sh \
      --bootstrap-server $BOOTSTRAP \
      --topic "$TOPIC"
    ;;

  consume)
    TOPIC="${1:?토픽 이름 필요}"
    echo "← '${TOPIC}' 수신 (처음부터, Ctrl+C 종료):"
    podman exec -i "${KAFKA_CTR}" /opt/kafka/bin/kafka-console-consumer.sh \
      --bootstrap-server $BOOTSTRAP \
      --topic "$TOPIC" \
      --from-beginning
    ;;

  consume-latest)
    TOPIC="${1:?토픽 이름 필요}"
    echo "← '${TOPIC}' 수신 (최신부터, Ctrl+C 종료):"
    podman exec -i "${KAFKA_CTR}" /opt/kafka/bin/kafka-console-consumer.sh \
      --bootstrap-server $BOOTSTRAP \
      --topic "$TOPIC"
    ;;

  # ── 컨슈머 그룹 ──────────────────────────────────────
  group-list)
    $KAFKA_BIN/kafka-consumer-groups.sh \
      --bootstrap-server $BOOTSTRAP --list
    ;;

  group-describe)
    GROUP="${1:?그룹 이름 필요}"
    $KAFKA_BIN/kafka-consumer-groups.sh \
      --bootstrap-server $BOOTSTRAP \
      --group "$GROUP" --describe
    ;;

  group-reset)
    GROUP="${1:?그룹 이름 필요}"
    TOPIC="${2:?토픽 이름 필요}"
    $KAFKA_BIN/kafka-consumer-groups.sh \
      --bootstrap-server $BOOTSTRAP \
      --group "$GROUP" --topic "$TOPIC" \
      --reset-offsets --to-earliest --execute
    ;;

  *)
    usage
    ;;
esac
