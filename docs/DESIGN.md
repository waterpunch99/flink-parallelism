# Flink Parallelism 실험 설계

고정 CPU에서 전체 parallelism을 바꾼 실험부터 Hot Key와 집계 구조 비교까지, 네 실험의 환경과 측정 조건을 정리한다. 실제 실행 결과는 [실측 및 검증 기록](STATUS.md)에 있다.

## 공통 처리 구조

- Flink DataStream에서 KafkaSource → parse → keyed-window → Kafka sink Writer → Committer를 분리한다. 동일 P에서는 parse 앞과 sink 쪽이 forward이고 parse→keyed-window는 hash다. HashMap backend의 keyed MapState에 window별 정수 count/sum/check를 넣고 end−1에 event-time timer로 한 행을 방출한다. 열림/닫힘 경계는 하단의 window 계약과 같다. relay는 parse와 원본 바이트 전달 경로를 사용하며 mixer 및 keyed state를 생략한다.
- payload v1의 헤더는 big-endian 41 B다. seed, ID와 domain 상수를 섞어 key·hot 여부·지터·value를 따로 구한다. 나머지 공간은 0 padding이다. 운영 강도는 합성 반복 정수 혼합 횟수로 조절한다. 매 원본의 checksum을 집계 결과에 반영한다. 독립 참조기는 workload class를 사용하지 않고 일정표를 재생성한다. 참조기의 value별 checksum 사전 계산은 종료 후 분석에만 사용한다.
- Java client 컨테이너에서 Kafka 비동기 producer·출력 consumer·Admin 수집을 독립 루프로 실행한다. Python runner는 WSL에서 loopback의 JM REST와 Docker 컨테이너의 cgroup을 읽는다. 수집기 예산은 관측한 RSS·CPU 사용으로 확인한다. Compose는 run별 네트워크와 broker volume을 만들며 checkpoint는 run별 ext4 경로를 쓰고 종료 시 정리한다.
- 지표 ID, 보간과 결측 기준은 [지표 사전](METRICS.md)에 정리했다.

## 실험 질문과 비교 조건

| 실험 | 질문 | 변경 조건 | 측정 항목 |
|---|---|---|---|
| E1 | 고정 자원에서 전체 P를 늘리면 안정 입력률이 얼마나 오르며 어디서 둔화되는가? | 균등 key, TM quota C0에서 전체 P와 입력률 | P별 안정 경계와 바로 위 부하, source/sink 여유, 병목 vertex, 기준 P0와 다음 후보 P1 |
| E2 | 같은 CPU에서 병목 P를 늘리는 것과 P를 고정하고 CPU를 늘리는 것의 효율은 어떤가? | 동일 graph의 2×2 및 전체 P 증가 | 같은 actual input에서의 안정성·사용 CPU와 조건별 capacity, E3의 C·P 쌍 |
| E3 | 한 key로 일이 몰릴 때 P 증가만으로 포화를 해소하는가? | 동일 C·입력에서 key 분포와 keyed P | Kafka 편차, hot key의 실제 subtask, skew와 포화 구분, E4 재사용 조건 |
| E4 | 원본을 분산한 뒤 병합하거나 상류에서 미리 합치면 같은 정답을 내는 비용이 어떻게 달라지는가? | 동일 C·입력·분포에서 A/B/C/D 구조 | 원본당 CPU·shuffle, state/checkpoint, latency와 정합성 |

Pilot으로 CPU 작업량, 입출력 여유와 판정 기준을 정했다. 최대 처리량은 반복 측정에서 확인한 경계에 한해 보고한다.

## 호스트에 맞춘 실행 단위

Ryzen 5 5600X 6코어/12스레드, 물리 RAM 16 GB급인 Windows 호스트에서 WSL2 Ubuntu와 Docker Desktop을 사용한다. 실험 호스트의 `.wslconfig`는 `[wsl2]` 아래 `memory=10GB`, `processors=12`, `swap=2GB`였다. WSL `MemTotal`과 Docker `MemTotal`이 모두 10,429,927,424 B(9.71 GiB), 논리 CPU도 모두 12였다. WSL과 Docker가 보는 RAM은 같은 VM 예산이다. [Microsoft WSL 설정과 적용 시점](https://learn.microsoft.com/en-us/windows/wsl/wsl-config)

22:13 KST 조사에서 WSL MemAvailable은 8.50 GiB, swap 사용은 0이었다. Windows 가용 물리는 약 6.22 GiB, 프로젝트 ext4 여유 약 929 GiB, C 드라이브 약 161 GiB였다. 기존 PostgreSQL 한 개는 순간 표본에서 CPU 0.02%, 메모리 41.81 MiB였다. 실행 직전 다시 확인하며 Windows와 VM의 가용 메모리를 합산하지 않는다. 이전 Docker overlay 여유 측정과 현재 host 여유는 [조사 기록](STATUS.md)에 따로 남겼다.

**버전 잠금**. 아래 SHA-256은 태그가 가리킨 linux/amd64 플랫폼 manifest다. Compose와 빌드는 `이름@sha256:…`로 고정한다. 빌드는 Maven 3.9.9, Java release 17, 런타임은 Flink 배포판 기본 module opens를 보존한다.

| 역할 | 배포판/태그 | linux/amd64 digest | 이미지 metadata의 Java |
|---|---|---|---|
| Flink JM/TM | flink:1.20.5-scala_2.12-java17 | `sha256:a1e5082748388267468d8febe52b22c50f13231d7796be98a6d040cd151dccfd` | 17.0.21.1+2 |
| 단일 KRaft broker/controller | apache/kafka:3.9.1 | `sha256:5862db4a63a6dd7d46fd14771b10a1b39e069c2c47f17d8e4640f960720a0ead` | 21.0.7+6 |
| 빌드 | maven:3.9.9-eclipse-temurin-17 | `sha256:82e47241881f23ad774f5db8829efca15758e8fdb5b1d64ea9f8d6420a85068e` | 17.0.15+6 |

Java DataStream `flink-streaming-java`와 `flink-clients` 1.20.5는 provided, `org.apache.flink:flink-connector-kafka:3.4.0-1.20`와 필요한 runtime 의존성은 job JAR에 한 번만 포함한다. 공식 호환표는 이 connector에 1.20.x를 지정한다. upstream POM의 kafka-clients는 3.4.0이며 producer/observer도 같은 client를 쓴다. 3.9.1 broker와 client는 지원 API 버전을 협상한다. 빌드에서 dependency tree와 JAR 해시를 기록하고 smoke·pilot에서 source/sink 왕복을 검증했다. 빌드 도구·이미지·Maven 저장소는 배포물 취득에만 사용하고 실험 데이터는 로컬에 둔다. [Flink 1.20.5 릴리스](https://flink.apache.org/2026/06/08/apache-flink-1.20.5-release-announcement/) · [공식 connector 호환표](https://flink.apache.org/downloads/#apache-flink-kafka-connector-340) · [v3.4.0 POM](https://github.com/apache/flink-connector-kafka/blob/v3.4.0/pom.xml) · [Java 17 지원 범위와 JVM 옵션](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/deployment/java_compatibility/) · [Kafka 3.9 protocol](https://kafka.apache.org/39/design/protocol/) · [Kafka 3.9 Quick Start](https://kafka.apache.org/39/getting-started/quickstart/)

### 토폴로지와 자원 예산

프로젝트 전용 Compose network에서 open-loop producer → input topic → KafkaSource → parse/normalize → 원본별 CPU 연산을 포함한 집계 → KafkaSink → output topic → 독립 observer로 연결한다. Python 수집기는 Flink REST·Kafka Admin 결과·Docker/cgroup을 읽는다. 수집을 위해 컨테이너에 Docker socket을 마운트하지 않는다. 외부 포트가 필요하면 할당된 loopback 포트만 사용한다. DataStream으로 keyBy와 local forward를 명시하면 네 구조의 shuffle 위치를 고정할 수 있다. 단일 TM은 VM 메모리 안에서 slot과 CPU를 독립 변경할 수 있으며, TM 간 통신 비용에 대한 결론은 이 설계의 범위를 벗어난다.

| 역할 | 개수 | CPU quota(코어 상당) | 컨테이너 RAM 상한 | 세부 설정 |
|---|---:|---:|---:|---|
| TM | 1 | 1 / 2 / 4 | 3072 MiB | process 2560 MiB, HashMap, managed/task off-heap 0, network min=max 256, metaspace 256, overhead min=max 256, framework heap/off-heap 각 128 MiB. task heap 1536 MiB, JVM heap 합계 1664 MiB |
| JM | 1 | 0.5 | 1280 MiB | process 1024 MiB. 단일 job, 고정 scheduler/slots |
| Kafka | 1 | 1.25 | 1536 MiB | heap 640 MiB, 나머지는 native/page cache 여유. KRaft, RF=1, min ISR=1, 비압축, compaction 끔 |
| producer + output observer | 1 | 1 | 768 MiB | 한 JVM의 독립 송신·관측 루프, heap 384 MiB. 역할별 thread CPU는 보조 지표 |
| 수집기 | 1 | 0.25 | 256 MiB | Python 경량 수집. Docker/cgroup 조회용 host-side 프로세스 포함 예산. 실행 시 실제 RSS·CPU와 제한 적용 범위를 기록 |

합계 **6.75 GiB**, TM quota에 따라 **4/5/7코어 상당**이다. 컨테이너 limit과 host-side 수집기의 할당/실소비를 구분해 합산한다. build는 cluster를 내리고 2코어·2 GiB 이내에서 수행한다. 6.75 GiB는 조사 시점 VM 가용량 대비 약 1.75 GiB 여유를 둔 상한이다. 7.5 GiB까지 선점하면 Windows 메모리 압박과 기존 서비스 변동을 감당할 여지가 줄어든다. 최대 quota 합계 7은 논리 CPU 시간의 상한이다. SMT를 공유하는 물리 6코어에서 7개의 전용 코어를 확보한 것으로 해석할 수 없다.

**슬롯과 JVM.** TM 1개, slots 8개, 동일 slot-sharing group, maxParallelism=128, chaining 해제, 고정 P·streaming 모드로 운용한다. Flink 1.20.5의 메모리 계산기는 이 설정에서 `taskmanager.cpu.cores=8.0`을 산출했다. 이는 slot에서 유도된 scheduler 자원 표현이고, OS cpu.max와 실소비 cpu.stat은 각각 따로 확인한다. network 256 MiB는 segment 32 KiB일 때 전체 8192개 상당이다. per-edge 채널 수·필요 buffer와 local forward 비용은 graph에 따라 달라 P=8 pilot 배치와 E4의 추가 edge를 각각 검증했다. [Flink 1.20 network buffer](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/deployment/memory/network_mem_tuning/)

TM에는 기존 `-XX:ActiveProcessorCount=2`, G1을 유지하고 `-XX:ParallelGCThreads=2 -XX:ConcGCThreads=1`을 명시한다. quota를 4로 늘려도 JVM 자동 감지로 GC/공용 pool 크기까지 변하지 않게 한다. Flink task thread는 P에 따라 별도로 실행된다. 이 고정값이 quota 1에서는 경합을, quota 4에서는 GC 병렬성 제한을 만들 수 있어 GC 시간·pause·throttle을 함께 공개한다. 같은 CPU affinity 0–11, TM 메모리와 JVM flags를 모든 비교에 사용한다. [Java 17 ActiveProcessorCount](https://docs.oracle.com/en/java/javase/17/docs/specs/man/java.html#advanced-runtime-options-for-java)

run마다 Compose 렌더·Docker NanoCpus/Memory·TM의 cpu.max/cpuset/memory.max·실효 JVM 설정·REST의 사용 가능 슬롯과 vertex/subtask→TM 배치를 저장한다. quota만 바꾸는 쌍에서는 나머지 JVM/graph가 같아야 한다. P가 바뀌어 생긴 forward/rescale 변화는 graph와 bytes로 표시한다. 격리 기동 probe에서는 P=1/2와 TM 메모리 계산을 확인했다. P=8 배치는 smoke와 relay에서 확인했다.

Checkpoint는 aligned exactly-once snapshot 모드, interval 30초, timeout 60초, 동시 1개, 완료 2개 보관, 프로젝트 ext4의 run별 filesystem 경로를 JM/TM에 같은 경로로 마운트한다. incremental snapshot과 unaligned checkpoint는 끈다. 재시작 없음, autoscaling·reactive mode 없음. KafkaSink는 AT_LEAST_ONCE와 acks=all, producer idempotence 사용. 성능 run에서 restart나 중복 결과를 허용해 정답으로 간주하지 않는다. 장애 복구 보장은 별도 실험이다.

## 이벤트와 결과의 계약

- 기본 payload 128 B의 고정 이진 형식으로 schema version·event_id(연속 64비트)·원래 정수 key·event_time_ms·생성/전송 wall time·부호 있는 정수 value·padding. key 공간 1,024개, value 범위 ±1,000. 길이·cardinality·seed·분포·work rounds·rate를 설정으로 저장한다. event time은 run 기준 epoch(5초 경계)에 예정 송신 간격과 seed 기반 0~100 ms 지터를 적용한다. 초반 epoch 전으로 넘어가는 경우도 같은 바닥 나눗셈으로 처리한다. wall time은 지연 측정 전용이다. 비교 seed가 같으면 상대 event time·key·value·payload 길이가 같다.
- producer는 monotonic clock의 예정 시각에 비동기 송신하며 Flink 진척·lag를 기다리지 않는다. bounded inflight queue가 차거나 마감에 뒤처지면 지연·미달을 계수하고 무제한 catch-up burst를 금지한다. callback 성공 건 기준 실제 입력률, attempted/failed, Kafka client retry·buffer wait와 partition별 ack를 남긴다. 단일 producer, acks=all, idempotence, batch/linger(16 KiB/5 ms), compression=none 고정.
- Kafka input/output 각 8 partitions(P=8에서도 split을 하나씩 배정할 수 있고 sink 대조에도 8개 사용), auto-create/discovery 끔. 명시적으로 `partition=event_id % 8`을 선택한다. payload key와 salt는 서로 다른 seed domain의 hash로 뽑는다. uniform은 전체 key에서 균등, hot은 확률 h로 key 0, 나머지는 1..1023에서 균등. source P≤8이며 실제 split 배정을 저장한다. producer·broker histogram, source split별 rate, Flink의 정수 key hash→key-group→subtask 예상표와 같은 key를 처리한 실제 subtask index·건수를 대조한다. tuple salt도 실제 직렬화 타입/hash로 검산한다. [Flink 1.20.5 KeyGroupRangeAssignment](https://github.com/apache/flink/blob/release-1.20.5/flink-runtime/src/main/java/org/apache/flink/runtime/state/KeyGroupRangeAssignment.java)
- 원본마다 같은 정수 혼합 루프를 한 번 수행한다. 본 실험의 원본당 혼합 연산은 65,536 rounds다. 결과의 하위 16비트도 window checksum으로 합산해 observer에서 확인한다. 모든 구조에서 최종 `(key,start,end,count,sum(value),sum(check))`는 동일해야 한다. 거부된 late 레코드는 별도 계수한다. per-event CPU는 A/B의 keyed 집계, C의 salted partial, D의 local partial에서 실시한다. merge는 이미 계산한 정수 델타만 더한다. 이 선택으로 E3에서 한 key에 집중되는 CPU 비용과 E4에서 그 비용을 옮긴 효과를 관찰할 수 있다. 이 합성 CPU 작업의 운영 대표성은 미검증이다.
- window는 UTC epoch 기준 5초 tumbling `[start,end)`, end−1 ms에서 최종 1행, early firing 없음, allowed lateness 0. source split별 1초 bounded out-of-orderness, watermark 발행 주기 200 ms. 기본에서는 자동 idleness 제외를 끄고 빈 split이 watermark를 막는 구간도 기록한다. 열린 window에 대한 순서가 바뀐 이벤트는 수용한다. 이미 닫힌 window 입력은 `lateDropped` 계수로 확인한다. 성능 입력은 허용 지터 안에서만 만들고 late drop 0건을 요구한다. 의도적 late fixture는 모든 경로에서 watermark가 해당 경계를 지난 것을 확인하고 주입한다. idle 후 재개와 영구 빈 split을 별도 fixture로 검증한다.
- topic/group/output/checkpoint는 run마다 새로 만든다. producer가 보낼 event 수와 라우팅이 정해지므로 **빈 input topic**의 partition별 시작 0 및 exclusive stop offset을 제출 전에 계산할 수 있다. STREAMING 모드의 `KafkaSourceBuilder.setBounded(OffsetsInitializer.offsets(stopMap))`를 사용한다. Smoke와 pilot에서 빈 토픽으로 시작해 예정 stop까지 읽고, 종단 watermark로 창을 닫는지 확인했다. 빈 split은 E4 fixture에서 검증했다. 목표 부하 종료 후 ack를 회수하고 stopMap=broker end와 reader 도달을 확인한다. terminal watermark로 마지막 window까지 닫고 bounded job FINISHED, sink flush와 observer의 output end 도달 후 정답을 비교한다. 측정 중 Kafka를 미리 채우지 않는다. 전송 실패로 stop에 미달하거나 제한 시간 내 종료하지 못하면 원인을 남기고 cancel한다. [Connector 3.4.0 bounded source API](https://github.com/apache/flink-connector-kafka/blob/v3.4.0/flink-connector-kafka/src/main/java/org/apache/flink/connector/kafka/source/KafkaSourceBuilder.java) · [Flink 1.20 windows](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/windows/)

### E4에서 유지할 정답과 바꿀 경계

| 군 | 첫 원본 처리 → 최종 처리 | 검증할 물리적 차이 |
|---|---|---|
| A | 원래 keyBy → keyed P0 window | raw key shuffle 한 번 |
| B | 같은 구조, keyed P1 | A와 같은 salt 없는 key 배정, 나머지 P 고정 |
| C | keyBy(key, hash(event_id, salt seed) % S) → P1 partial → keyBy(original key) → P0 merge | 원본 shuffle와 partial shuffle 두 번. S=4, 실제 salt→subtask 충돌과 partial 수 기록 |
| D | parse와 같은 Pu의 forward local partial → keyBy(original key) → P0 merge | 첫 raw key shuffle 없음. Pu개 map에서 (key,window)별 부분 결과를 만든 뒤 partial만 key shuffle. forward edge의 local 전송 비용도 따로 보고 |

C와 D는 각 bucket/window가 닫힐 때 `(key,start,end,delta_count,delta_sum,delta_check)`를 한 번 내고 삭제한다. payload에 원래 경계를 싣고 record timestamp는 end−1로 유지한다. watermark보다 먼저 해당 partial 전부를 보내고 같은 크기의 downstream event-time window가 같은 원래 key로 병합한다. D는 subtask-local map과 watermark 처리 및 checkpoint용 managed operator state가 필요하다. checkpoint 때 flush하면 추가 partial과 지연이 생기므로 상태만 snapshot한다. 모든 군의 late 규칙·경계·원본 작업·최종 공개 주기는 동일하게 검증한다. [연속 window와 결과 timestamp](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/windows/#consecutive-windowed-operations)

독립 참조기는 Flink의 keyBy·watermark·집계 코드를 재사용하지 않고 seed/입력 명세로 정수 연산과 window 바닥 나눗셈을 수행한다. 입력 ACK·partition offsets, 총 원본 수, 예상/실제 (key,window) 집합의 missing/extra, 각 count/sum/check, 최종행 중복과 late 거부 수까지 비교한다. 작은 finite fixture에는 양 경계 ±1 ms, sparse/빈 window, 음수, uniform/hot, 같은 시각, 허용 순서 역전, 닫힌 window, idle partition·마지막 미완 window를 포함한다. E4는 네 구조의 fixture가 통과한 JAR로 부하를 발생시킨다. 본 run도 post-drain 전체 대조를 통과해야 하며, 틀린 군은 성능 결론에서 제외하고 raw를 보존한다.

## 계측 경계와 판정

Pilot에서 REST metric ID의 이름·단위·scope와 카운터의 단조성을 검산했다. 서버의 `metrics.fetcher.update-interval`은 2초, 수집 주기는 5초다. 첫/마지막 경계 sample을 별도 채취한다. [1.20 metric fetcher 설정](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/deployment/config/#metrics-fetcher-update-interval) 작업별 counter 두 점의 차이를 실제 monotonic 경과 시간으로 나누며 gauge 갱신 주기보다 촘촘한 관측은 독립 표본으로 세지 않는다. [1.20 Metrics](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/metrics/) · [1.20 Monitoring REST API](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/rest_api/)

| 지표·단위 | 원천과 계산 | 실패 시 처리·해석 경계 |
|---|---|---|
| 입력·처리·출력 (events/s, rows/s) | ack 원본/s, source emitted 원본/s, 최초 raw 집계 완료 직후 사용자 counter `rawApplied`/s를 따로 수집. 각 vertex numRecordsIn/Out. 최종 공개된 유일 key/window의 count 합과 final rows/s, partial rows/s 별도 | C/D merge에서 rawApplied 재증가 금지. sink 누적 갱신을 합산하지 않는다. input/read/apply/visibility의 차이를 남긴다 |
| backlog (records) | 8개 partition별 Admin latest(다음 offset) − (KafkaSourceReader.currentOffsets + 1). v3.4.0은 record.offset()을 기록한다. 첫 read 전에는 확인된 시작 offset 사용, 미등록과 sentinel 구별. LEO와 reader 채취 시각 차이도 기록 | 마지막 읽은 offset이 0인 1건 시험, drain 후 0 검산. committed group offset은 이미 next여서 LEO−committed를 별도 표기. pendingRecords는 fetch 단계 proxy로 검산 후만 사용 |
| 내부 대기 (events) | 누적 ACK−누적 rawApplied 및 누적 ACK−최종 공개 count. 마지막 것은 열린 window와 sink 대기 포함. 동일 watermark 단계·닫힌 window별 잔여와 장기 추세 대조 | 비동기 채취 오차로 생긴 음수도 원본에 남긴다. read lag만 작고 내부 대기가 증가하면 안정으로 인정하지 않는다 |
| busy/idle/BP (ms/s) | `/jobs/{jid}/vertices/{vid}/subtasks/{i}/metrics`에서 busyTimeMsPerSecond, idleTimeMsPerSecond, backPressuredTimeMsPerSecond. 같은 subtask의 입력률·downstream BP·CPU·GC를 대응 | subtask별 시계열·분포·max/mean·CV(평균 0은 N/A). chain 이름과 operator UID를 저장. 높은 BP 단독으로 병목을 확정하지 않는다 |
| CPU·메모리 | TM별 cpu.max, Δcpu.stat.usage_usec/1e6/Δ초, Δnr_throttled 및 Δthrottled_usec, memory.current/events와 JVM heap/GC. JM·broker·producer·observer CPU 및 VM /proc/stat, MemAvailable, swap도 동시간 수집 | 할당당 capacity=C(P)/quota, 사용당 효율=정상 구간 rawApplied 증가량/실소비 TM CPU-seconds. 보조로 전체 프로젝트 CPU 비용. VM 밖 Windows 경합은 관측 한계로 기록 |
| latency (ms) | event ID 기반 표본. 본 실험의 기본 비율은 1/1,024. 입력 직전 send wall time→A/B/C/D의 첫 원본 집계 완료 시각. 별도로 원래 window의 예정 wall-clock end→observer가 최종행 poll한 시각. sink poll/linger·clock skew 포함 | 같은 VM 기준 시계, 시작/종료 wall/monotonic 쌍과 observer 왕복으로 offset·오차 확인. 음수/시계 점프는 조사. subtask 원본 표본 병합 후 p50/p95/p99·n, backlog 중 아직 미처리된 표본 수와 drain 분리. 별도 지연 SLO 없음 |
| state·checkpoint (entries, B) | HashMap backend는 keyed state가 JVM heap에 있다. 현재 열린 (bucket,key,window) 수·partial 수를 사용자 gauge로 세고 GC/heap은 TM 전체로 기록. 완료 checkpoint ID별 REST state_size(full), checkpointed_size(해당 snapshot에 기록한 크기), duration/type, vertex별 값과 시점의 active windows를 보존 | operator별 live RAM bytes는 검증된 직접 metric이 없으면 N/A. full snapshot 설정이므로 incremental backend 실험값 N/A. checkpoint bytes는 직렬화된 상태의 proxy이며 heap/working-set과 다르다. RocksDB native estimate는 이 backend에 적용되지 않는다 |
| shuffle (B/s, records/s, B/event) | 단일 입력의 수신 vertex/subtask에서 Shuffle.Netty.Input.numBytesInLocal + numBytesInRemote 및 numRecordsIn의 구간 차분. raw→집계, partial→merge, forward와 sink 입력을 edge별로 표기. 공통 parse 출력부터 최종 집계 입력까지의 합계와 각 edge 유형을 보고 | 여러 입력이 섞이면 task 총량만 표기, edge attribution N/A. local/remote 분리, sender 재합산 금지. 1 TM에서는 remote 미관측이 예상된다. 체인 내부는 N/A. bytes가 없으면 실제 rows와 serializer 표본 길이 곱을 payload 추정치로 표시하고 checkpoint/disk/NIC I/O를 대신 넣지 않는다 |
| 신뢰성 | job/attempt/restart, completed/failed checkpoint, GC, OOM, Kafka 오류, seed별 정답, collector 비용·지연·누락·재시도 | reset을 포함한 delta 폐기, 원본 시각·사유 유지. 필수 구간 coverage 95% 미만 또는 연속 15초 초과 결측, 경계 counter 누락은 INVALID. 부하로 실패한 증거는 별도 보존 |

Offset 보정은 connector 버전에 의존한다. checkpoint의 업로드 크기와 full size도 원본 REST 필드로 대조한다. [3.4.0 split reader 구현](https://github.com/apache/flink-connector-kafka/blob/v3.4.0/flink-connector-kafka/src/main/java/org/apache/flink/connector/kafka/source/reader/KafkaPartitionSplitReader.java) · [1.20 checkpoint monitoring](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/monitoring/checkpoint_monitoring/) · [1.20 state backends](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/state/state_backends/)

### 실행 구간과 안정성

1. Fresh graph/state/offset, slots·quota·clock·disk 확인 후 READY에서 입력을 시작한다. smoke는 기능만, Pilot 및 단기 탐색은 기본 warm-up 30초, 정상 관측 90초, tail 5초에 기동과 drain을 더한다. 본 확증은 warm-up 90초 + 정상 300초 + 10초 같은 rate의 tail + 최대 90초 drain, 기타 기동/정리 포함 계획 9분, hard timeout 10분이다. 정상 종료 경계의 stop/flush와 terminal watermark는 정상 구간 밖에 둔다.
2. Pilot의 producer→Kafka 단독, pass-through P=1 및 P=8에서 정상 구간 내 ack/target, partition progress, 원본 처리·output 관측, CPU/BP/GC·backlog를 검산한다. 보수적으로 낮은 TM quota에서 입출력 경로를 검증한다. 통과한 actual 중 각 경로의 최고값을 H로 적고, 공통 부하 상한은 **min(H_producer, H_pass1, H_pass8)/1.25 이하** 및 디스크 허용 범위로 잠근다. P=8 제외 시 채택할 상단 P의 pass-through로 다시 검증한다. 중간 P나 다른 구조에서 source/sink 포화 징후가 있으면 동일 P의 경량 대조 없이는 operator capacity를 주장할 수 없다. headroom을 연장하려면 먼저 더 높은 실제 throughput에서 같은 대조와 디스크 계산이 필요하다.
3. 정상 구간 전체 actual/target 0.95~1.05, rawApplied rate/actual ≥0.99, 오류·restart 0, 정상 구간 완료 checkpoint ≥6·실패 0, post-drain 정확성 모두 충족해야 안정 후보다. read lag·ACK−rawApplied에 대해 5초 표본의 OLS 기울기 ≤ max(1 event/s, actual×0.005), 마지막 60초 평균−처음 60초 평균 ≤ max(8 events, actual×1초)를 **모두** 요구한다. 닫힌 window별 ACK−최종 공개 count의 잔여 추세도 같은 단위/구간으로 검사한다(상대 window 경계·동일 관측 지연으로 정렬). 지연된 window가 계속 늘면 실패다. 열린 window를 제외한 잔여는 source watermark만으로 자르지 않고 producer 예정 시각이 끝난 window와 sink의 공개 진척도 함께 비교해 watermark 정체를 검출한다. 짧은 탐색은 90초 관측 중 완료 checkpoint ≥2를 기능 기준으로 사용하고 그 결과는 경계 후보 선정에만 쓴다. 300초·완료 ≥6·3반복의 capacity 판정은 장기 확증에 적용한다. 초기/후기와 전체 기울기를 모두 남긴다. 임계값은 안정·과부하 pilot에서 검증했다.
4. 정상 입력을 냈지만 처리·backlog·checkpoint가 과부하로 무너지면 VALID_UNSTABLE, 모두 충족하면 VALID_STABLE. producer 미달·설정/계측 오류·외부 경합은 INVALID, 정답 오류는 INVALID_CORRECTNESS로 원인 조사, 안전 중단은 ABORTED와 마지막 관측·원인을 남긴다. producer가 시스템 한계인 지점도 보고한다. SLO 없는 latency는 분포로만 비교한다. 안정과 불안정이 섞이면 경계 불확실로 남긴다.
5. seed 41/42/43을 조건 간 매칭하고 각 seed block 내 확증 순서를 사전에 난수 순열로 저장한다. 탐색은 낮은 rate부터 fresh run으로 증가 후 경계 이분. capacity는 **3/3 안정인 가장 높은 시험 조건의 실측 입력률**(중앙값·범위와 개별 actual), 바로 위 시험점에 탐색/장기 여부·실제 안정/불안정 횟수와 유효 n을 붙인다. 탐색 상단만 있으면 장기 확증된 capacity는 하한으로 표시한다. 안정점만 있으면 하한 ≥, 첫 점부터 불안정이면 상한만 남긴다. 같은 부하 비교는 같은 목표 외에 paired actual 차이 ≤2%를 요구하고 효율은 안정·동일 처리량끼리만 비교한다. 기준 변경·코드 변경으로 비교가 깨지면 영향군 전체 재검증 또는 결론 보류다.

## 실험 매트릭스와 조건 선정

아래 표는 측정 전 수립한 신규 실행 계획이다. 재사용한 run은 원래 ID로 한 번만 센다. 핵심 조건은 seed 41/42/43으로 세 번 독립 반복한다.

| 구분 | 짧은 실행 | 장기 실행 | 비교 조건 |
|---|---:|---:|---|
| Smoke·pilot | 7 | 0 | 소량 end-to-end 1, producer/Kafka 1, 양 끝 P의 pass-through 2, 같은 keyed P에서 TM quota 1/2/4 pilot 3. headroom과 안전 조건을 동결 |
| E1 | 8 | 15 | 전체 P=1/2/4/8 각각 탐색 2점. P별 최고 안정 후보 4×3, 대표 P0의 바로 위 과부하 후보 1×3 |
| E2 | 1 | 21 | 고부하 후보 점검 1. 공통 부하에서 2×2와 전체 P 증가 5×3. 대표 고부하에서 CPU만 증가, 병목 P만 증가 2×3 |
| E3 | 1 | 15 | 같은 부하에서 uniform·80%는 P0/P1 양쪽, 50%는 P0까지 총 5셀×3. 50%·P1은 짧은 탐색 1 |
| E4 | 0 | 6~12 | C/D 각각 3. A/B는 각각 기존 3회의 동등성 전체를 확인하거나 해당 셀 3회 새로 측정. 기본 예산에는 A/B 재측정 전부 포함 |
| 재현 검증 | 1 | 1 | clean smoke와 대표 run 재검증. 표·차트 재생성은 별도 시간에 포함 |
| **계획** | **18** | **58~64** | **76~82회**. E4 A/B 모두 새로 측정하면 82회 |

### Pilot에서 확인하는 자원과 부하

- 기능 smoke에서 정답·drain·checkpoint·계측·정리와 저율 8-slot 배치를 확인한다. headroom pilot은 디스크와 예상 부하를 기준으로 낮은 부하부터 올려 후보를 정하고 일정 부하 구간을 별도로 보존한다. 단독 producer 시험은 Flink checkpoint 기준 적용 대상 밖이다. 짧은 ramp·산술 fixture·단위 테스트는 capacity 표본 수에 넣지 않는다. 새 job으로 성능 조건을 추가하면 예비 run을 차감한다.
- quota pilot 3개는 Pu와 keyed P(초기 4), seed, workload 강도와 입력 계획을 맞춰 cgroup/graph 적용, 정상/작은 과부하에서 TM busy·BP·실소비·throttle 및 다른 구성요소의 여유를 확인한다. 기본 비교 후보는 **2→4**다. 4코어에서 지속적인 호스트 경합이나 producer/broker/sink 미달로 병목을 분리할 수 없으면 **1→2**를 선택한다. 선택한 쌍의 낮은 quota를 E1의 고정 C0, 높은 quota를 E2의 C1으로 잠근다. 유효한 quota 쌍이 없으면 직접 비교 가능한 결과가 확보되지 않은 것으로 기록한다. rounds는 입출력 여유 안에서 keyed 병목을 관측할 수 있는 최소 후보로 고정한다. 교정이 더 필요하면 예비 run을 사용하고 바뀐 조건의 대조를 다시 검증한다.
- P=8에서 split/slot 배치 실패, buffer 부족, 지속 GC·swap, 비집계 경로 포화가 있으면 로그·graph·다른 P와의 차이를 남긴다. runner 오류를 먼저 고치고, 자원 한계이면 상단 후보를 P=4로 낮춰 그 입출력 여유를 확인한다. 제외된 P=8은 시스템 한계 또는 미검증이다. headroom이 충분한데 keyed 집계가 과부하인 경우는 유효한 관측으로 보존한다. C/P를 변경하면 사유를 기록한다.

### 확증할 비교와 결론의 범위

**E1.** 모든 operator와 source/sink P를 함께 변경한다. 각 P의 첫 탐색점은 pilot에서 확인한 입력 범위, 둘째는 actual·lag·CPU를 보고 사전에 정한 배증(상한 내) 또는 알려진 안정/과부하 사이 중점으로 잡는다. 각 P에서 가장 높은 안정 후보를 3회 확인한다. 확장 가능한 인접 P쌍 중 source/sink 여유와 keyed 병목 증거가 있는 가장 작은 P를 대표 P0로 정하고 다음 P를 P1로 둔다. 이 선택을 장기 과부하 검증 전에 기록한다. P0의 첫 상위 과부하 후보를 3회 확인한다. 예산 안에서 상단이 안 보이면 최고 시험점의 하한만, 혼재하면 개별 결과와 불확실성을 낸다. 불안정 결과를 빼고 다른 seed로 채우지 않는다. 기준과 비교 P가 모두 장기 경계로 뒷받침될 때 speedup, 증분 개선율, speedup/(P/P기준)을 계산한다. 하한끼리의 비율을 포화 capacity 비율로 쓰지 않는다.

**E2.** baseline=(C0,P0), targeted=(C0,P1), CPU=(C1,P0), both=(C1,P1)의 병목 외 P는 모두 P0. 다섯째는 C0에서 source/parse/keyed/sink 전체 P1이다. 공통 부하는 E1 baseline 안정점의 약 80% 이하에서 headroom과 다섯 조건의 예상 처리 범위를 보고 동결한다. 5×3 비교는 같은 actual(쌍별 차이 ≤2%)에서 raw throughput, TM CPU-seconds/원본 수와 그 역수, quota, throttling, GC, latency, Busy/BP를 비교한다. 불안정 셀도 표에 남긴다. 동일 처리량 효율과 최소 검증 quota 주장은 실제로 같은 처리량·안정 기준을 충족한 셀에 한한다.

별도의 높은 부하는 E1 baseline의 대표 상위 시험점을 우선한다. 짧은 점검으로 headroom을 확인하고 **같은 고부하**에서 targeted와 CPU만 증가한 조건을 각각 3회 검증한다. 동일 조건의 E1 baseline/전체 P1은 원래 ID로 연결한다. 기준군 3/3 불안정·변경군 3/3 안정이라면 해당 부하에서 안정 처리 여부가 달라졌다고 말할 수 있다. 최고 안정점과 상단까지 확보된 비교에만 capacity 증가율과 할당 코어당 capacity를 제시한다. 같은 P에서 CPU 증설 대비 개선율은 (capacity1/capacity0−1)/(quota1/quota0−1)로 계산한다. 나머지 셀은 최대치 N/A, 검증된 하한이나 탐색 범위를 별도로 제시한다. 공통 고부하 기준군을 재사용할 수 없으면 예비 3회로 보충하거나 독립된 절대 관측으로만 보고한다.

**E3.** E2에서 검증한 자원과 E1의 가능한 P 중 입출력 여유가 있는 인접 P0/P1을 선택한다. E3의 P0는 최소 2로 잡아 균등 입력에서도 subtask 간 편차를 비교할 수 있게 한다. E2와 P쌍이 달라지면 이를 명시하고 서로 다른 graph의 수치를 직접 대입하지 않는다. source/parse Pu=P1 및 sink P를 고정한다. uniform P0가 안정일 것으로 예상되는 E1/E2의 검증 부하 안에서 한 rate를 정해 50%·P1 탐색 후 장기 실행 전에 잠근다. 25% 조건은 기본 배정에서 제외한다. 중간 집중도 효과는 P0에서, P 확장의 효과는 uniform과 80%에서 각각 3회로 비교한다. producer key 및 partition histogram, source별 속도, hot key의 실제 subtask 배정과 input/busy/BP 분포·CV, p50/p95/p99·lag를 함께 제시한다. 동일 rate에서 집중만 관측되면 capacity 한계로 확대 해석하지 않는다.

**E4.** E3의 80% 쌍을 우선하고, 다른 분포가 선택되면 workload·근거를 먼저 기록한다. A/B/C/D 모두 동일 부하·자원에서 전체 key/window 정답을 통과해야 한다. 정확성 fixture는 네 군에 수행하며 per-event CPU·partial flush·local/remote shuffle·state proxy·checkpoint·CPU와 latency를 함께 비교한다. 열린 window·key cardinality를 맞춘다. variant별 최대치 재탐색과 salt 수 sweep은 기본 배정에서 제외한다. 병목이 재현되지 않으면 동일 조건의 비용·관측 결과만 보고한다.

### 실험 간 표본 재사용 조건

E1→E2 또는 E3→E4에서 동일한 **셀 단위**로 원본 manifest를 조인한다. 세 seed 각각에 대해 아래 항목이 일치해야 한다.

1. 실행 코드/실제 배포 JAR SHA-256와 의존성·이미지 digest, 입력 생성기·계측·판정 코드 및 설정. E4에서 C/D를 추가해 A/B까지 새 JAR로 배포하면 기존 A/B의 소스가 비슷해도 재측정한다.
2. UID·edge·partitioner·chaining·slot-sharing·배치 등 물리 graph(새 run ID 등 실행 식별자 제외), 모든 P 및 maxP, source/sink P, CPU quota/affinity·TM 수·RAM·JVM·GC와 호스트 여유 조건.
3. 분포·salt 해당 여부·seed·원본 ID 범위·상대 event time·payload·rounds, partition/routing·offset 범위, window/watermark, backend·checkpoint 및 sink 동작. 동일 target과 paired actual 차이 ≤2%, 각 run 목표 오차 ±5%를 모두 확인한다.
4. warm-up/정상 300초/tail/drain 규칙, 샘플링·필수 지표 coverage와 post-drain 정답, phase=장기 확증, 유효한 독립 3회. VALID_UNSTABLE도 원인·정확성·비교 가능성이 충족되면 포함한다. 실패 표본을 숨기거나 pilot을 승격하지 않는다.

일치·불일치 필드, 원 run ID, 새 확인 대상과 판정 이유를 결과표에 남긴다. E3의 50%·P1 짧은 run은 장기 B로 쓸 수 없다. 세 seed 중 하나라도 비교할 수 없으면 해당 A 또는 B 셀 3회를 새로 수행한다. 재사용한 표본은 새 독립 반복으로 세지 않는다. 환경 probe는 환경·지표 가용성 근거로만 사용한다.

## 실행 시간·저장량·중단 한도

| 배정 | 실행 수 | 직렬 예상 시간 |
|---|---:|---:|
| 짧은 실행(탐색·pilot·smoke) | 18 | 18×4분 = 1시간 12분 |
| 장기 실행(E4 A/B 모두 재사용 / 모두 새로 측정) | 58 / 64 | 각 9분, 합계 8시간 42분 / 9시간 36분 |
| 기본 합계 | 76 / 82 | **9시간 54분 / 10시간 48분** |
| 별도 예비 | 최대 3 | 장기 기준 계획 +27분, timeout 기준 +30분 |

성능 pilot과 대표 조건 재검증을 포함하고 기능 smoke 두 건을 빼면 성능 실행 **74~80회**다(E1~E4 신규 67~73회). 무재사용 기준 82회와 예비 3회를 더한 **절대 상한 85회**, 전체 **14시간**이다. 예비는 무효/중단 원인 수정·필수 headroom 또는 대표 경계 확인에 우선 사용한다. 한 셀을 추가 확증하면 3회를 모두 쓴다. 정상적으로 관측된 불안정이나 혼재를 무효 처리해 반복을 교체하지 않는다. 재사용으로 절약한 6회는 기본적으로 절약분으로 남긴다.

hard timeout을 모두 써도 18×5 + 64×10 + 3×10 = 760분(12시간 40분)이다. 나머지 80분에는 build·기동·유한 정답검사·분석 재생성·정리를 포함한다. run 수와 누적 실행 시간 중 먼저 도달하는 한도에서 중단한다. 측정 300초, 오류 원본, 정답 대조는 예산 조정 대상에서 제외한다. 운영 인프라 사용료는 0원이다.

**디스크 20 GiB.** 이미지/build cache 5, 활성 Kafka 3, checkpoint/임시 2, 불변 raw/derived 8, 정리 여유 2 GiB. 장기 run의 입력 payload는 `400초 × actual events/s × 128 B`, 집계 output은 대략 `81 windows × 1024 keys × 64 B` 이내(빈 window·지터 경계에 따라 다름). 각 run 전에 예상 input/output 길이·segment/index·잔존 topic과 pilot에서 관측한 저장 배율을 적용해 활성 3 GiB 이내인지 확인한다. 넘으면 rate 상한을 낮춘다. 50 MiB/run 보존 가정에서 85회는 약 4.15 GiB이며 파일 실측치로 잔여 예산을 갱신한다. 정상 측정 중 retention 삭제를 막고 post-drain 검증 후 해당 run 임시 데이터만 회수한다.

**시작/중단.** stack 기동 전 VM MemAvailable ≥7.75 GiB(프로젝트 6.75 + 여유 1), Windows 가용 물리 ≥4 GiB, 프로젝트/엔진 FS와 실제 VHD backing drive 여유 ≥30 GiB를 확인한다. stack 기동 후에는 VM·Windows 여유, 기존 서비스와 비프로젝트 CPU를 idle 기준과 비교한다. 5초 주기로 monitor하며 VM MemAvailable <1 GiB 또는 Windows 가용 <2 GiB가 15초, 지속 swap-out 15초, OOM, 디스크 여유 <15 GiB, 프로젝트 사용량 ≥18 GiB, run/총시간 제한에 도달하면 신규 발행을 멈춘다. Windows page-in·가용량, cgroup throttling·memory.events, GC, broker/producer/observer CPU로 호스트 교란과 TM quota 포화를 구분한다. 정상화되지 않으면 해당 run을 보존하고 다음 실행을 보류한다. 기존 서비스 종료나 Windows 설정 변경을 실행 절차에 넣지 않는다.

- 정상 종료는 발행 종료 → ack/stop offset 확인 → 최대 90초 drain/terminal watermark → output 가시성/정답 → manifest 봉인 → 해당 run의 임시 topic·checkpoint만 회수한다. 비상 시 발행 중지, job ID로 cancel, 가능한 마지막 원본·offset·stderr·리소스/사유 기록, 해당 Compose project 이름과 label을 확인해 서비스 종료. 메모리/OOM·디스크 긴급이면 즉시 종료를 우선한다. 다른 컨테이너·볼륨과 공용 캐시, 기존 raw는 정리 대상 밖이다. 안전 정리와 중단 절차는 smoke와 pilot에서 확인했다.

## Capacity 증거 범위

E1은 전체 P마다 최고 안정 후보를 세 번 검증하고 대표 P0에서 상위 부하를 세 번 확인한다. 장기 불안정 상단이 확인되지 않으면 안정 하한만 보고한다.

E2는 다섯 조건의 동일 부하 효율과 대표 고부하에서 CPU만 늘린 조건 및 keyed P만 늘린 조건을 비교한다. 장기 안정·불안정 경계가 함께 관측된 조건에서만 최대 capacity를 보고한다. 나머지는 안정 하한 또는 N/A로 기록한다.

## 원본과 재현

`runs/<phase>/<run_id>/`를 배타적으로 생성한다. UTC 시작 시각+난수 suffix, experiment/scenario, seed, schema, 코드 commit과 소스·JAR·설정 SHA-256, image digests와 java -version, 실효 설정, 시작/종료 offsets, 환경 및 자원 표본, job ID/graph·placement, 구간별 wall/monotonic 시간, 정답/오류·제외 사유·종료 상태를 manifest에 연결한다. raw는 append-only로 봉인하고 derived에는 분석 버전·입력 해시·명령을 남긴다. fixture와 smoke/pilot/탐색/확증은 경로·차트 라벨을 구분한다. 변경 전 결과를 덮어쓰지 않는다. 결과는 run ID→원본→요약 CSV→단위·n·환경이 붙은 차트 경로로 역추적하며 관측·가설·미검증을 구별한다.

이 문서의 외부 자료 확인일은 2026-11-25 KST다.

## E1 시작 조건

| 항목 | 적용값 |
|---|---|
| 고정 자원 | TM 1개, slots 8, TM CPU C0=2·C1=4코어 상당. E1은 C0. TM 컨테이너 3 GiB, process 2,560 MiB. 나머지는 위 서비스 표를 적용 |
| 전체 P 후보 | 1, 2, 4, 8. E1에서는 source/parse/keyed/Writer·Committer P를 함께 변경 |
| 공통 workload | 8/8 partitions, 128 B, 균등 1,024 key, 65,536 혼합 rounds, 5초 event-time window, 1초 watermark 지연. seed 41/42/43로 핵심 셀 3회 |
| E1 탐색 후보 | 1,050 / 2,100 / 4,200 / 4,700 events/s. 각 P의 2,100부터 시작하고 안정이면 4,200, 불안정이면 1,050으로 두 번째 점을 잡는다. 4,700은 상한이자 대표 상위 점 검토 후보. 1,050과 2,100의 정상 여부는 E1에서 확인한다 |
| 입출력 여유 상한 | 세 경량 대조에서 최저 실제 5,999.78 events/s. 1.25로 나눈 4,799.82 이하에서 목표 상한 4,700으로 채택 |
| 시간·판정 | 짧은 탐색 30/90/5초, 장기 확증 90/300/10초, drain 최대 90초. 안정·제외 기준은 [공통 프로토콜](PILOT-PROTOCOL.md)과 [지표 사전](METRICS.md) 적용 |

C0/C1은 같은 P=4·4,200 목표의 실측에서 graph와 TM 메모리·cpuset을 고정한 채 cpu.max 200000·400000 / 100000을 확인해 선정했다. 8-slot P=8 배치는 finite smoke와 relay에서 확인했다. 4,200 안정 근거는 현재 환경의 P=4·quota 2/4에 해당한다. 첫 E1 탐색점은 그 절반을 사용한다. 4,700은 경계 교정을 위한 상한이며, pilot의 단일 비교로 P별 capacity를 확정할 수 없다. 실행과 한계는 [STATUS.md](STATUS.md)에 연결한다.
