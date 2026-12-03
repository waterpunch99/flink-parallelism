# 지표 사전

Flink 1.20.5, Kafka connector 3.4.0-1.20 / Kafka client 3.4.0, Kafka broker 3.9.1 기준이다. 버전과 이미지 digest는 [설계](DESIGN.md)에 있다. 정상 구간은 manifest의 `warm_until ≤ wall_ms < measure_until`로 정의한다. 발행 뒤 tail과 drain은 정상 구간 집계에서 제외한다.

## 원본과 시간 기준

| 원본 | 단위와 범위 | 주기 |
|---|---|---|
| `raw/samples.jsonl` | 각 endpoint의 REST 응답 값, job/checkpoint 상태, cgroup·VM·Windows 표본. 시작/종료 wall clock은 UTC epoch ms, 간격용 monotonic은 ns | 5초 및 정상 경계. REST fetcher는 2초 |
| `raw/kafka.csv` | Admin latest, committed next offset, 출력 latest 및 callback 누적값. partition 벡터 순서는 0–7. 쿼리 시작 ms, 쿼리 소요 ms, producer monotonic 경과 ns 포함 | 약 1초 |
| `raw/driver-final.csv` | ACK callback 시점의 warm/measure/tail/after 카운터, 시도/실패, 관측 output | 발행·ACK·drain 종료 |
| `raw/applied-*.csv` | 최초 처리 위치의 event ID, key, event/전송/완료 epoch ms | ID의 별도 해시 domain 기준 기본 1/1024 |
| `raw/output.csv` | 출력 partition/offset, 관측 epoch ms, key/window/count/sum/check. relay는 consumer가 전체 payload·ID 집합을 대조하고 총계로 남김 | 각 집계 결과 |
| `raw/expected.csv` | 예정 seed 이벤트를 독립 Java 참조기로 재생성하여 계산한 전체 key/window 결과 | 종료 후 |
| `raw/job*.json`, `raw/placement.json`, `raw/*checkpoints*.json` | 물리 graph, edge, 병렬성, subtask 배치, checkpoint 설정과 이력 | READY, 5초, 종료 |
| `derived/` | 재생성 가능한 시계열, subtask CSV, 요약 JSON과 SVG | 원본 봉인 뒤에도 재생성 가능 |

## 지표와 해석 범위

| 지표 | 원천과 산식 | 범위와 결측 |
|---|---|---|
| 실제 입력·시도·전송 실패·retry | 정상 구간 Kafka callback 성공 건/정상 초. 시도·ACK는 별도 누적. Kafka producer `record-retry-total`, `bufferpool-wait-time-ns-total` | 재전송된 요청을 이벤트 성공 수에 중복 합산하지 않는다. ACK의 측정 구간은 producer의 monotonic clock으로 구분한다 |
| source·적용·sink 처리량 | source vertex `numRecordsOut`, keyed/relay `rawApplied`, sink vertex `numRecordsIn`, 독립 consumer output rows·visible count의 경계 차분 | 단위는 원본/s 또는 집계 행/s. `rawApplied`는 CPU와 managed state 반영 직후 증가. topology는 chaining 해제. 동일 vertex의 task counter와 operator counter는 한 번만 쓴다 |
| 읽기 backlog | input LEO − (`KafkaSourceReader.topic.<topic>.partition.<partition>.currentOffset` + 1) | `currentOffset`은 source가 반환한 record의 offset. 등록된 -1은 fresh 시작 0, 미등록은 N/A. Kafka Admin과 REST의 채취 시각 및 갱신 차이를 표시한다. 음수 표본을 보존한다 |
| 커밋 lag | input LEO − Kafka Admin `listConsumerGroupOffsets`의 committed next | 처음 commit 전 N/A. checkpoint 간 sawtooth를 보조 지표로 읽는다. source의 소비율과 섞어서 해석하지 않는다 |
| 내부 대기 | ACK − rawApplied, ACK − visible, 예정 window 종료 +3초 기준 종료된 이벤트 수 − 해당 window에 가시화된 count | 마지막 지표는 예정 event epoch와 producer start의 차이를 보정한다. source watermark 정체도 포함한다. 열린 window는 보정 전 지표에 남는다 |
| busy/idle/BP | vertex별 `/subtasks/{i}/metrics`의 `busyTimeMsPerSecond`, `idleTimeMsPerSecond`, `backPressuredTimeMsPerSecond` | ms/s. subtask ID별 원본, keyed/relay 분포·max/mean·CV. 평균 0이면 비율 N/A. CPU는 cgroup에서 별도로 읽는다 |
| CPU·throttle·메모리 | 역할별 `cpu.max`, `cpu.stat.usage_usec/throttled_usec/nr_throttled`, memory current/max/events, cpuset. VM `/proc/stat`, MemAvailable, swap-out과 Windows 가용 RAM·디스크·page-in | 사용 CPU는 Δusage_usec/1e6/Δ초. TM scheduler의 8 CPU 표현은 slot 기반. Kafka sink는 TM 내부라 별도 프로세스 CPU N/A. observer와 producer의 Java main thread CPU는 보조이며 Kafka background threads까지는 client cgroup 합산만 제공 |
| latency | 처리: `applied_ms - send_ms`. 출력: `visible_ms - window_end_ms - (start - event_epoch)` | 처리 표본은 정상 구간에 전송한 원본, 출력 표본은 예정 window 경계가 정상 구간인 결과 행. 둘 다 drain에서 최종 관측한 표본 포함. nearest-rank p50/p95/p99와 n. 동일 VM wall clock 사용. 샘플 시계 차이와 음수는 보존 |
| state | aggregate `activeKeyWindows`의 논리 셀 수, checkpoint REST `state_size`와 `checkpointed_size` (B) | HashMap backend의 backend 직접 live bytes는 N/A. full checkpoint의 크기에는 source/timer 등도 포함. E4는 같은 관측 경계에서 구조별 수치를 비교한다 |
| shuffle | 같은 수신 vertex의 `Shuffle.Netty.Input.numBytesInLocal`, `Shuffle.Netty.Input.numBytesInRemote`와 `numRecordsIn` 차분 | 단일 입력 edge별 B/records, 배치가 단일 TM이므로 remote=0은 그 배치의 관측이다. Kafka I/O, checkpoint I/O, 송신 계수를 더하지 않는다 |
| 신뢰성 | job/vertex/subtask attempt, Exceptions REST, 완료·실패 checkpoint, JVM GC/heap, Kafka 오류·재시도, 결과 전체 대조 | 계측 및 외부 교란을 성능 불안정과 구별한다. counter reset은 유효 delta에서 제외한다 |

Flink dump의 실제 시각을 같은 TM의 `metricSnapshotMs` gauge로 읽는다. 요청 대비 −950~+2,400 ms인 dump를 채택하며, 경계 counter는 2.5초 이내 표본과 앞뒤 시각을 사용한다. 읽기 backlog 및 ACK−rawApplied에는 같은 dump 시각으로 Kafka Admin의 전후 표본을 보간한다. 원본 partition offset과 채취 시각은 그대로 남긴다. 커밋은 계단형이므로 보간하지 않는다. 필수 표본 95%와 연속 결측 15초 제한을 적용한다. 파생물의 공란/JSON null은 N/A다. 실제 값 0은 별도로 남는다.

공식 문서는 2026-11-25에 확인했다. [Flink 1.20 Metrics](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/metrics/) · [Flink 1.20 REST](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/rest_api/) · [KafkaSourceReaderMetrics v3.4.0](https://github.com/apache/flink-connector-kafka/blob/v3.4.0/flink-connector-kafka/src/main/java/org/apache/flink/connector/kafka/source/metrics/KafkaSourceReaderMetrics.java) · [Flink 1.20 checkpoint monitoring](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/monitoring/checkpoint_monitoring/)

backlog 기울기와 E1/E2의 subtask 평균은 정상 구간의 신선한 Flink 표본으로 계산한다. 표본 수 판정에는 정상 경계에 예약된 수집을 기존과 같이 포함한다. CPU 정상 경계 차분은 각 cgroup의 실제 조회 시각을 기준으로 한다. 경계 보간에 쓰는 전후 표본을 포함해 카운터가 중간에 감소하면 해당 차분은 N/A다. 단계별 원본과 당시 파생물은 보관한다. [실측 및 검증 기록](STATUS.md)

## E2 비교 지표

- 할당 TM 코어 상당량은 cgroup `cpu.max`의 quota ÷ period다. 정상 구간의 실제 CPU-seconds는 같은 cgroup의 `usage_usec` 경계 차분 ÷ 10⁶이다. E2 집계는 컨테이너별 `wall_ms`를 사용해 정상 구간의 양쪽 경계를 보간한다. 가장 가까운 값의 경계 거리 2.5초와 전후 표본 간격 15초를 공통 분석 기준대로 적용한다.
- TM 평균 실사용 코어는 실제 CPU-seconds ÷ 정상 구간 초다. 고정 부하 처리량/할당 코어와 처리량/CPU-second는 정상 구간 `rawApplied/s`를 각각 quota와 평균 실사용 코어로 나눈다. CPU-seconds/백만 applied는 각 비율의 역수에 10⁶을 곱한다. 할당과 실사용 모두 TM 전체 범위다. WSL 사용 코어와 JM, Kafka, client cgroup은 보조 계열이다.
- TM throttle은 정상 구간 `cpu.stat.nr_throttled`와 `throttled_usec`의 차분으로 기록한다. 후자는 throttle 누적 시간이며 CPU 사용 시간과 별개다. GC는 TM REST `Status.JVM.GarbageCollector.All.Count` 및 `All.Time`의 같은 구간 차분이다. 수집·REST 갱신 시각 때문에 보간된 카운터의 차분은 소수일 수 있다. cgroup memory와 JVM heap의 피크는 정상 구간 관측 표본의 최댓값이다.
- Busy/BP 비교표는 subtask별 정상 구간 평균을 낸 뒤 vertex에서 가장 높은 subtask 값을 취한다. 지연 요약은 run별 p50/p95/p99의 셀 중앙값과 범위다. inter-task shuffle은 parse·keyed·Writer·Committer의 수신 계수 차분으로 합산하며 각 edge는 수신측에서 한 번 센다. Kafka I/O, checkpoint I/O와는 관측 경계가 다르다.
- Capacity 표의 안정 하한/할당 코어는 3/3 안정인 최고 시험점 actual 중앙값 ÷ quota다. 상위 불안정점까지 장기 반복으로 확인된 경우에 capacity/할당 코어와 비교 간 증가율을 계산한다. N/A는 CSV의 빈 칸, JSON의 `null`로 남긴다. [E2 프로토콜](CPU-PARALLELISM-PROTOCOL.md) · [Linux 6.18 cgroup v2](https://www.kernel.org/doc/html/v6.18/admin-guide/cgroup-v2.html)

## Pilot에서 검산한 범위

- P=4·quota 2의 정상 구간 19개 표본에서 read backlog는 약 14~52건, committed lag는 3,629~109,040건이었다. Source의 partition 진척과 independently sampled Kafka group commit이 서로 다른 계열임을 확인했다. 종료 시 partition별 input LEO=ACK=planned stop이었고 최종 source emitted는 525,000건이었다. [원본 및 분석](../runs/pilot/20261125t141331z-2cf898/)
- 같은 run의 parse→keyed HASH edge 수신 계수는 정상 구간 약 69.65 MB local, 0 B remote, 378,059 records였다. activeKeyWindows 정규 표본은 1,024~1,236개였으며, 정상 구간 완료 checkpoint 3회의 `state_size`와 `checkpointed_size`는 각각 73,492 B였다. per-vertex checkpoint 상세 REST 응답도 보존했다. [원본 및 분석](../runs/pilot/20261125t141331z-2cf898/)

## E3 key와 Kafka/Flink 부하 대조

| 지표 | 원본과 산식 |
|---|---|
| 실제 key 및 Kafka partition별 분포 | `raw/key-acks.csv`의 각 나눗셈 셀은 Kafka 성공 callback의 `RecordMetadata.partition()`과 전송 payload의 key에 대응한다. `all_acks`는 전체, `measure_acks`는 정상 구간이다. partition별 합계와 종료 LEO·ACK·예정 stop을 대조한다. `keys.csv`와 `partitions.csv`에 정상 ACK 비율·입력률을 제공한다 |
| 실제 keyed 처리 위치 | `raw/key-inputs-{subtask}.csv`는 keyed 함수에 들어온 모든 이벤트를 현재 runtime subtask와 key별로 계수한다. Flink 1.20.5의 `assignToKeyGroup`과 `computeOperatorIndexForKeyGroup`로 계산한 결과를 실제 처리 위치와 검증한다. 전체 입력 계수는 ACK, 독립 참조, 출력의 key별 합계와 일치해야 한다 |
| Source 소유권과 편차 | 정상 구간 KafkaSourceReader의 `currentOffset`이 등록된 metric endpoint에서 각 파티션의 실제 source subtask를 확인한다. partition 읽기 속도는 해당 offset의 경계 차분이다. Source 출력, Parse와 Keyed 입력률은 실제 vertex 카운터의 경계 차분이다 |
| 집중 및 P 효과 | subtask별 정상 구간 평균 Busy·BP에는 Flink dump 시각을 확인한 표본을 사용한다. 각 run에서 subtask 또는 partition 평균 대비 모집단 표준편차(CV)와 최댓값/평균을 계산한다. `pairs.csv`는 동일 seed의 실제 ACK 차이와 P=4 − P=2 등 비교 방향을 기록한다. 음수 또는 0인 측정값은 그대로 보존하고 결측은 N/A로 둔다 |

E3는 `--key-audit`를 모든 조건에 적용한다. ACK 및 keyed 입력 계측은 메모리 카운터를 사용하고 histogram은 발행 및 작업이 끝날 때 기록한다. 배정, 분석 경계와 capacity 귀속 기준은 [Hot Key 프로토콜](HOT-KEY-PROTOCOL.md)에 있다.

## E4의 원본 처리와 부분 집계 비용

[비교 조건](AGGREGATION-PROTOCOL.md)에 따라 A/B의 keyed, C의 salted, D의 local에 원본 적용 계수와 표본 시계를 둔다. D에서 local watermark보다 뒤늦게 도착한 원본은 global merge에서 정확히 한 번 수용하거나 거부한다. 종료 시 각 stage의 원본 적용·late 전수 계수를 참조기와 대조한다. C의 key 0에 대해 salt별로 실제 처리한 subtask와 전체 입력 건수를 저장한다. 분포 계수는 종료 전까지 메모리에 유지한다.

|결과 열|단위·관측 경계|
|---|---|
|actual / applied / visible|정상 구간 브로커 ACK/s, 원본 적용/s, 공개된 최종 행의 count 가중 events/s. sink 행률은 별도다|
|apply / visibility|표본 원본의 send→적용 및 window 종료→Kafka observer의 가시성 지연 ms. 각각 p50/p95/p99|
|partials|global merge에 도착한 records/s. 본 부하에서 모든 레코드가 창 종료 delta인지 별도 종료 계수로 검증한다. merge busy는 flush 단독 CPU와 구별한다|
|edges.csv|실물 graph의 수신 vertex별 records 및 Flink Netty local·remote bytes 경계 차분을 정상 측정 초 또는 같은 구간의 applied 원본 건수로 나눈다. FORWARD와 HASH 및 Kafka Writer/Committer 전송을 포함한다. Kafka broker 통신량은 별도 경계다|
|active / checkpoint / memory|동시에 열린 (단계, 소유 subtask, key/bucket, window) 수의 시계열 평균, 정상 구간에 완료한 full checkpoint 전체 state_size의 중앙값(KiB), TM cgroup memory.current의 표본 평균(MiB). 직접 state 바이트와 incremental 크기는 N/A다|
|cpu / used_cores|TM cgroup cpu.stat의 사용 CPU-s/백만 applied 원본 및 정상 구간 사용 코어 상당. quota 2와 별도로 측정한다|
