# Kafka 로컬 헬퍼

Docker Compose 없이 **Podman** 단독으로 Kafka + Web UI를 로컬에서 실행하는 셸 스크립트입니다.

## 구성

| 항목 | 값 |
|------|----|
| 런타임 | Podman (Docker Compose 불필요) |
| Kafka | `apache/kafka:3.8.1` — KRaft 모드 (ZooKeeper 없음) |
| Kafka UI | `provectuslabs/kafka-ui:latest` |
| Kafka 포트 | `localhost:9092` |
| UI 주소 | `http://localhost:8080` |
| 데이터 볼륨 | `kafka_data` |
| 컨테이너 네트워크 | `kafka-net` |

## 사전 요구사항

- [Podman](https://podman.io/) 설치

```bash
# macOS
brew install podman
podman machine init && podman machine start
```

---

## 클러스터 관리

### 시작

```bash
./kafka.sh up
```

- `kafka-net` 네트워크, `kafka_data` 볼륨이 없으면 자동 생성합니다.
- Kafka가 완전히 준비될 때까지 대기한 뒤 UI 컨테이너를 기동합니다.
- 이미 컨테이너가 존재하면 삭제하지 않고 재사용합니다.

```
  Kafka     : localhost:9092
  Kafka UI  : http://localhost:8080
```

### 중지 및 제거

```bash
# 컨테이너만 중지·제거 (데이터 볼륨 유지)
./kafka.sh down

# 컨테이너 + 볼륨 + 네트워크 완전 삭제
./kafka.sh down --volumes
```

> `--volumes` 옵션은 토픽과 메시지 데이터를 모두 삭제합니다. 주의해서 사용하세요.

### 재시작

```bash
./kafka.sh restart
```

`down` 후 `up`을 순서대로 실행합니다.

### 상태 확인

```bash
./kafka.sh status
```

```
NAMES       STATUS          PORTS
kafka       Up 2 minutes    0.0.0.0:9092-9093->9092-9093/tcp
kafka-ui    Up 2 minutes    0.0.0.0:8080->8080/tcp
```

### 로그 확인

```bash
# Kafka 브로커 로그 (실시간)
./kafka.sh logs

# Kafka UI 로그 (실시간)
./kafka.sh logs-ui
```

`Ctrl+C`로 종료합니다.

---

## 토픽 관리

### 토픽 목록 조회

```bash
./kafka.sh topic-list
```

### 토픽 생성

```bash
# 파티션 수 기본값(3)으로 생성
./kafka.sh topic-create my-topic

# 파티션 수 지정
./kafka.sh topic-create my-topic 6
```

이미 존재하는 토픽은 에러 없이 넘어갑니다 (`--if-not-exists`).

### 토픽 삭제

```bash
./kafka.sh topic-delete my-topic
```

### 토픽 상세 조회

```bash
./kafka.sh topic-describe my-topic
```

파티션별 리더, 레플리카, ISR 정보를 출력합니다.

---

## 메시지 송수신

### 메시지 전송 (Producer)

```bash
./kafka.sh produce my-topic
```

실행 후 한 줄씩 입력하면 엔터마다 메시지 한 건이 Kafka로 전송됩니다.  
`Ctrl+C`로 종료합니다.

```
→ 'my-topic' 에 입력 (Ctrl+C 종료):
hello world
첫 번째 메시지
^C
```

파이프로 한 번에 여러 메시지를 보낼 수도 있습니다.

```bash
echo "hello" | ./kafka.sh produce my-topic

# 파일 내용 전체 전송
cat messages.txt | ./kafka.sh produce my-topic
```

### 메시지 수신 (Consumer) — 처음부터

```bash
./kafka.sh consume my-topic
```

토픽에 쌓인 **모든 메시지를 처음부터** 읽어옵니다.  
`Ctrl+C`로 종료합니다.

### 메시지 수신 (Consumer) — 최신부터

```bash
./kafka.sh consume-latest my-topic
```

명령 실행 **이후에 들어오는 새 메시지만** 수신합니다.

---

## 컨슈머 그룹 관리

### 그룹 목록 조회

```bash
./kafka.sh group-list
```

### 그룹 상세 조회

```bash
./kafka.sh group-describe my-group
```

파티션별 현재 오프셋, 마지막 오프셋, 랙(lag) 정보를 출력합니다.

```
GROUP       TOPIC      PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG
my-group    my-topic   0          10              10              0
my-group    my-topic   1          8               8               0
my-group    my-topic   2          12              12              0
```

### 오프셋 초기화 (처음부터 재처리)

```bash
./kafka.sh group-reset my-group my-topic
```

해당 그룹의 오프셋을 **가장 처음(earliest)** 으로 되돌립니다.  
그룹의 모든 컨슈머가 중지된 상태에서 실행해야 합니다.

> 실행 즉시 적용(`--execute`)되므로 신중하게 사용하세요.

---

## 빠른 시작 예시

```bash
# 1. Kafka 시작
./kafka.sh up

# 2. 토픽 생성
./kafka.sh topic-create orders

# 3. 터미널 A — 컨슈머 실행 (처음부터 수신 대기)
./kafka.sh consume orders

# 4. 터미널 B — 메시지 전송
./kafka.sh produce orders
# 입력: {"orderId": 1, "item": "coffee"}

# 5. 상태 확인
./kafka.sh status

# 6. 종료 (데이터 보존)
./kafka.sh down
```

---

## Kafka 설정 요약

`up` 실행 시 적용되는 주요 Kafka 브로커 설정입니다.

| 설정 | 값 | 설명 |
|------|-----|------|
| `KAFKA_PROCESS_ROLES` | `broker,controller` | KRaft 단일 노드 모드 |
| `KAFKA_NUM_PARTITIONS` | `3` | 기본 파티션 수 |
| `KAFKA_AUTO_CREATE_TOPICS_ENABLE` | `true` | 토픽 자동 생성 허용 |
| `KAFKA_LOG_RETENTION_HOURS` | `24` | 메시지 보존 기간 (24시간) |
| `KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS` | `0` | 리밸런스 대기 없음 (로컬 개발용) |

### 리스너 구성

| 리스너 | 포트 | 용도 |
|--------|------|------|
| `EXTERNAL` | 9092 | 호스트(localhost)에서 접근 |
| `INTERNAL` | 29092 | 컨테이너 간 통신 (UI → Kafka) |
| `CONTROLLER` | 9093 | KRaft 컨트롤러 전용 |
