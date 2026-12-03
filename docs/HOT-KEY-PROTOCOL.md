# E3 · Hot Key와 subtask 부하

E2의 quota 2에서 keyed P=1/2가 4,700 events/s를 세 번 안정 처리했다. E1의 전체 P=2/4는 같은 quota에서 4,200을 세 번 안정 처리했다. E3의 source·keyed·sink P 조합은 균등 입력에서도 안정성을 따로 검증한다. E3 공통 목표 4,700 events/s는 broker-only 및 P=1/8 relay에서 확인한 입출력 여유 상한이며, 이 안에서 단일 key 집중이 한 subtask를 포화시키는지 확인할 수 있는 가장 높은 시험점이다. [E2 결과](STATUS.md#e2--cpu와-operator-parallelism--pass) · [입출력 여유](PILOT-PROTOCOL.md#입출력-여유-판정)

## 통제와 배정

- TM 1개, 실효 quota 2코어 상당, RAM 3 GiB, 8 slots 중 4점유, cpuset 0–11, 고정 JVM/GC, chaining off, 기본 slot sharing, maxParallelism 128, Source·Parse P=4와 Writer·Committer P=1이다. keyed P는 2/4다. Source→Parse FORWARD, Parse→Keyed HASH, Keyed→Writer REBALANCE, Writer→Committer FORWARD를 실물 graph로 대조한다. checkpoint·watermark·sink·시계·집계 정답은 공통 기준을 적용한다.
- 키 1,024개, 128 B, 65,536 rounds, window 5초, 기본 처리 지연 표본 1/1,024를 유지한다. 균등은 0–1,023에서 해시로 키를 고른다. 집중 조건은 별도 고정 해시로 0번 키에 50% 또는 80%의 확률을 부여하며 나머지는 1–1,023에서 고른다. Kafka 입력은 key와 독립인 event ID modulo 8로 라우팅한다. 같은 seed와 분포는 P에 관계없이 같은 원본을 생성한다. 부하·분포를 결과에 맞추어 높이지 않는다.
- 탐색 1회는 50%·P=4·seed 41을 공통 목표에서 수행하며 계측과 입출력을 확인한다. 탐색은 warm-up/측정/tail 30/90/5초다. 확증은 균등 P=2/4, 50% P=2, 80% P=2/4 다섯 셀을 seeds 41/42/43으로 각각 새로 실행한다. seed 블록 안의 셀 순서는 seed로 셔플한다. 장기 90/300/10초와 최대 drain 90초를 적용한다. 50%·P=4의 장기 근거는 N/A다.
- 짧은 1회와 장기 15회, runner 예상 약 139분 이내, hard budget 155분이다. 프로젝트 자원은 수집기 포함 최대 6.75 GiB·5코어 상당이다. run마다 독립 Compose project를 사용한다. 발행 전 VM/Windows/디스크 기준, run별 Kafka 3 GiB·프로젝트 18 GiB, 5초 샘플 안전 점검, 타임아웃/취소 및 프로젝트 단위 정리를 그대로 적용한다. [실행 및 자원 한도](DESIGN.md) · [공통 판정](PILOT-PROTOCOL.md#공통-판정-고정)

## 검증 및 해석

- 브로커 ACK callback의 실제 metadata partition × payload key 전수 histogram을 전체와 정상 구간으로 보존한다. partition별 전체 계수는 ACK·Kafka 종료 LEO·예정 stop과, key별 전체 계수는 keyed runtime의 input 기록 및 독립 참조 결과와 연결한다. 정상 구간은 Kafka ACK/s 및 각 partition의 hot key 비율을 계산한다. Source의 분할 소유는 currentOffset metric의 subtask scope로 확인한다. 각 Source의 numRecordsOut/s, Parse와 Keyed의 numRecordsIn/s를 정상 경계에서 구한다.
- 실제 key를 읽은 subtask의 전수 histogram 파일을 Flink 런타임의 key-group hash/group-to-subtask 계산과 대조한다. 재시작과 재배치를 실제 placement와 attempt로 검사한다. group 128개에 여러 key가 들어가거나 같은 subtask가 여러 group을 맡는 것을 따로 집계한다. 측정 계측은 모든 E3 셀에서 동일하다.
- seed마다 같은 부하의 유효 run끼리 actual 차이 ≤2%를 요구한다. R3에 정한 안정성·정합성·결측·제외 기준을 사용한다. 각 subtask의 정상 구간 Busy·BP 평균과 경계 입력률, keyed와 source의 max/mean·CV, 처리/가시성 p50/p95/p99, 전체 ACK·apply·가시성 처리량, read backlog·committed lag·내부 backlog 및 시간 추세를 공개한다.
- 80%에서 hot subtask에 일이 집중되며 P가 늘어도 한 subtask에 key 0의 부하가 남는다는 가설을 검증한다. Capacity 제한은 균등 대조군의 안정에 더해 집중군의 반복된 처리 부족 또는 backlog 증가, hot subtask의 높은 Busy와 upstream BP, 다른 경로의 여유가 함께 관측될 때 귀속한다. E1 공통 지문인 keyed 최대 평균 Busy ≥800 ms/s, upstream 최대 평균 BP ≥100 ms/s, downstream 최대 평균 BP <100 ms/s를 보조 지표로 사용한다. 입력률 한 점으로 최대 capacity는 산출하지 않는다.
- E4의 기준은 80%·P=2/4이며, workload·quota·source/sink P와 정상 구간을 고정한다. 실제 ACK 범위와 run ID를 기록한다. 상한인 4,700 events/s 및 80%에서도 안정이면 E4는 해당 부하의 성능과 비용을 비교한다.

2026-11-26 KST에 고정 버전의 task metrics, Kafka source partition offsets와 Flink hash/group routing API를 대조했다. [Flink 1.20 Metrics](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/metrics/) · [KafkaSourceReaderMetrics 3.4.0](https://github.com/apache/flink-connector-kafka/blob/v3.4.0/flink-connector-kafka/src/main/java/org/apache/flink/connector/kafka/source/metrics/KafkaSourceReaderMetrics.java) · [Flink 1.20.5 KeyGroupRangeAssignment](https://github.com/apache/flink/blob/release-1.20.5/flink-runtime/src/main/java/org/apache/flink/runtime/state/KeyGroupRangeAssignment.java)
