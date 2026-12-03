# 상세 요구사항 — Flink Parallelism 정하는 법

## R0. 프로젝트 목표 및 범위
목표는 목표 입력 부하를 안정적으로 처리할 P를 측정하고, CPU와 operator P의 효율, Hot Key 한계, 분산 집계 구조의 비용·효과를 순서대로 검증하는 것이다. 네 실험을 하나의 공통 workload와 수집 체계 위에서 진행한다. 데이터와 결과는 합성 이벤트 및 실제 실행 측정값만 사용한다. 운영 환경 전체를 모사하거나 어떤 P가 보편적으로 최적이라고 증명하는 것은 범위 밖이다.

## R1. 환경 및 공통 workload
- Java DataStream API, Kafka, Docker Compose 기반 로컬 Flink standalone, Python을 사용한다. 고정 버전과 호환성은 [실험 설계](DESIGN.md)에 기록한다.
- 논리 구성: open-loop producer → Kafka input → Flink source → parse/normalize → CPU/State를 사용하는 keyed aggregation → sink → 결과 검증/측정. 별도 수집기는 입력·Flink·컨테이너·sink 지표를 수집한다. source/sink가 결과를 제한하는지 검증 가능한 경량 대조 job도 제공한다.
- 공통 이벤트는 event_id, key, event_time, 생성/전송 측정용 시간, 정수 value 등을 갖고 seed로 재생성 가능해야 한다. 데이터 크기·key cardinality·분포·CPU 작업량·입력률을 설정으로 바꿀 수 있게 한다. 5초 event-time tumbling window에서 정수 count/sum/check를 계산한다. 집계 구조별로 같은 window의 최종 결과가 일치해야 한다. 동일 window 경계·결과 의미·원본 이벤트 단위 작업량을 모든 대조군에 유지한다.
- CPU 연산량은 현실적으로 관측 가능한 병목을 만드는 정도로 pilot에서 조정하되 동일 비교군에 고정한다. sleep을 CPU 작업인 것처럼 사용하거나 결과가 폐기되어 JIT가 제거할 수 있는 무의미 연산을 사용하지 않는다. synthetic workload의 한계와 처리 로직을 설명한다.
- producer는 Flink 처리 속도와 독립적인 목표 rate를 유지하고 attempted, acknowledged, failed/retried, actual rate를 기록한다. Kafka partition 수는 검증된 Source P 상한을 수용하게 충분히 두고, key 분포 실험에서는 원래 event key와 Kafka partition routing을 분리해 source partition 편향을 방지한다. 단일 hot key가 Kafka partition 하나를 포화시키는 상황은 별도 교란으로 처리한다.
- TM 수, slot 수, maxParallelism, heap/managed/network memory, state backend, checkpoint interval/mode/storage, restart 정책, serialization, Kafka partition/replication/acks, sink 설정, OS/CPU quota·cpuset·VM 제한, JDK 옵션을 명시한다. P와 CPU를 독립 설정할 수 있어야 한다. 고정 CPU 비교에서 slot 부족이 없도록 하고 실제 job graph 및 배치·chaining을 확인한다. 변경한 설정 이외는 고정한다. 필요하면 별도 실험 라벨로 교란을 기록한다.
- 프로젝트 전용 topic/group/output/run 경로로 실행을 격리하고 각 비교는 fresh job/state와 명확한 시작 offset으로 진행한다. 주 측정 종료 후 drain·window flush·sink 가시성 및 정확성을 검증한다. drain은 정상 측정 구간에 합치지 않는다. 체크포인트는 기본 실험에서 활성화하고 완료 여부를 확인한다. 별도 장애 복구/Exactly-once 실험은 범위 밖이며 실제로 증명하지 않은 보장을 주장하지 않는다.

## R2. 계측 및 산출물 계약
다음 지표를 실제 실행에서 수집하고 정의/단위/범위/출처/metric 이름/샘플링 간격/결측 처리를 `docs/METRICS.md`에 기록한다. Flink REST API, metrics reporter, Kafka offsets, cgroup/docker stats 등 구현은 자율이다. REST vertex가 operator chain을 대표하면 이를 operator 단위로 오인하지 말고, 필요한 경우 관측 가능한 graph 구성이나 사용자 지표를 사용한다. 동일 비교군에 계측 오버헤드 조건을 유지한다.

| 지표 | 요구 정의 |
|---|---|
| 입력률 | Kafka에 실제 성공적으로 기록한 원본 이벤트 수/초. 목표·시도율과 분리 |
| 처리량 | keyed 처리 완료 원본 이벤트 수/초 또는 중복 없는 반영 이벤트 수/초로 정의. source 읽기·operator input/output·sink aggregate rows/s 별도 기록 |
| 출력 | 집계 결과 레코드/초와 최종 반영 원본 이벤트 수를 구분. COUNT/partial count로 검증하고 누적값 이중 합산 금지 |
| Backlog | partition별 log-end offset과 실제 source read progress 차이(다음 offset/마지막 읽은 offset 차이 보정), 또는 검증된 pendingRecords. committed consumer lag는 보조 지표로 별도 저장 |
| 처리 완료 backlog | 가능하면 누적 성공 입력−실제 반영 원본 이벤트 수. window 대기/의도된 버퍼와 미처리 증가 구분. 내부 buffer 및 sink 병목 검증 |
| Busy/Idle/Backpressure | subtask별 ms/s, 시간 구간·max·분포 기록. CPU와 동일시하지 않음. downstream 전파 관계를 함께 확인 |
| CPU | TM별 quota(코어 상당량)와 실제 소비 CPU-seconds/elapsed seconds, throttling, 전체 호스트 및 Kafka/producer/sink CPU. 할당 기준과 사용 기준 효율 구분 |
| Latency | 대표 표본의 ingest→원본 처리 지점 latency와 window 종료→최종 sink 가시성 latency(또는 정의 가능한 ingest→집계 가시성)를 구분. p50/p95/p99, 표본 수·시계 동기화·window 포함 범위 기록 |
| State | 가능한 backend별 실제 state 지표 및 checkpoint full/incremental bytes 별도 수집, 측정 시점/활성 window/cardinality 통제. checkpoint 크기는 live state/RAM과 다름 |
| Shuffle | 동일 graph 경계의 inter-task shuffle bytes 및 records, local/remote 범위 명시. 같은 edge의 송신·수신 이중 집계 금지. network I/O와 checkpoint I/O 구분 |
| 신뢰성 | job 상태, restart, checkpoint 성공·실패, GC, 메모리, 오류, 데이터 정합성, 계측 누락 |

- 통상 2~5초 샘플링을 출발점으로 하되 선택 버전의 metric 갱신 주기에 맞춘다. counter reset과 run 경계를 처리한다. gauge 평균으로 전체 latency percentile을 만들지 않는다. 원본 분포를 병합하거나 적절한 histogram으로 계산한다. 최대/평균 Busy만으로 불균형을 판단하지 말고 subtask ID별 값, max/mean 또는 CV(평균 0 시 N/A)를 기록한다.
- run별 manifest: run_id, experiment, scenario, phase, seed, 실제 config/job graph, 버전 및 코드 해시, 시작/종료 시각, 각 구간, 환경, 오류, 종료 상태. 원본 CSV/JSON 등 시간계열, 요약표, 그래프, 분석 및 실행 로그를 연결한다. 구조/파일명은 자율이나 raw와 derived를 분리하며 재생성 가능해야 한다.
- 판정과 plotting용 fixture는 실제 데이터와 경로를 분리한다. 단위 테스트로 누락/불안정/경계값, rate counter, key 분포, 통계, 정확성 검증 및 차트 생성 로직을 확인한다. 차트에는 단위, 실제 환경, 측정 조건, 반복 횟수, run ID 또는 요약 데이터 경로를 남긴다.

## R3. 공통 실험 프로토콜과 Capacity 판정
- smoke(수 초~수 분, 기능만), pilot(범위·병목·안정성 기준 교정), 본 실험(결론 근거)을 명시적으로 분리한다. 장기 확증은 warm-up 90초, 정상 측정 300초, tail 10초와 별도 drain으로 구성한다. 핵심 조건은 세 seed로 독립 반복한다. 너무 짧거나 반복 부족이면 탐색 결과로 표시한다.
- 각 P에서 낮은 실제 입력률부터 증가시키는 탐색을 수행하고 포화 경계 근방을 좁힌다. 탐색은 단계형으로 가능하지만 이전 backlog·state 잔류를 통제하고, 본 실험에서는 독립 run 및 초기 상태로 검증한다. 경계 주변 안정/불안정 조건을 반복한다. 조건 순서를 가능한 교차·무작위화하며 seed를 매칭해 공정하게 비교한다. 전체 Cartesian product 대신 질문에 필요한 조건만 확증하고 나머지는 탐색으로 분리한다.
- 안정성 기준은 pilot 후 결과 확인 전에 고정한다. actual input이 목표의 ±5% 이내, 정상 구간 처리 완료 원본 이벤트율/actual input ≥ 0.99, backlog 증가 추세가 지속되지 않음(회귀 기울기·초반/후반 구간 및 측정 오차 허용치를 사전 지정), 오류/재시작 0, 필수 checkpoint 정상 완료, 사전 정의한 latency SLO가 있는 경우 충족. 집계 window의 주기적 버퍼는 완료 window 단위 또는 충분한 구간으로 보정한다. 마지막 일부 구간의 일시적 안정만으로 전체 run을 PASS 처리하지 않는다. post-drain 결과 정확성도 통과해야 한다.
- 지연은 분포로 비교한다. 이 실험에는 절대 latency SLO를 설정하지 않았다. 기준을 바꾸면 이유·시점·영향 범위를 문서화하고 동일 기준으로 모든 비교를 재분석/재실행한다.
- capacity = 사전 정의한 반복 판정(권장 3/3 안정)을 통과한 가장 높은 **실제 테스트 입력률**. 대표값은 반복의 중앙값 및 범위, 개별 점과 n을 보인다. 다음 불안정 조건과 함께 범위를 제시한다. 포화를 찾지 못했다면 하한(≥)만 보고하고 외삽하지 않는다. 안정/불안정이 혼재하면 경계 재검증 또는 불확실성으로 표시한다.
- run 상태는 VALID_STABLE/VALID_UNSTABLE/INVALID/ABORTED 등으로 구분. 불안정 조건도 성공적으로 수행한 실험이다. producer 미달, metrics 누락, 외부 교란, 오류 여부와 해석을 사전 기준으로 명시한다. 성능상 과부하로 인한 restart 등은 불안정 증거로 보존한다. 데이터 오류는 별도 정확성 실패 및 원인 조사 대상이다.
- producer→Kafka→source→sink의 headroom을 pass-through 또는 독립 부하 검증으로 확인한다. 가능한 목표 최대 부하보다 여유 있게 처리하는지 확인하고, source/sink/호스트 자원이 먼저 포화되면 해당 결과를 시스템 한계로 구분하며 operator capacity로 주장하지 않는다. CPU quota 고정이 전체 host 경합까지 없애지는 못하므로 관측한다.

## E1. 실험 1 — 지속 부하 기반 Capacity 측정
- 가설: 고정 자원에서 P 증가가 capacity를 개선할 수 있으나 어느 지점부터 효과가 감소하거나 역전될 수 있다.
- Pilot에서 확인한 전체 P=1/2/4/8을 사용한다. 주 비교군은 Job 전체의 측정 대상 operator P를 동일하게 변경하고 source/sink P도 어떻게 변화했는지 명시한다. Source/Sink P 고정 대조가 필요한 경우 별도로 실행한다. TM/CPU/memory 등은 고정하고 actual input을 단계적으로 늘린다. 균등 key와 동일 처리 로직 사용.
- 결과: P별 capacity 및 불안정 상한, actual input/output과 lag 시계열(안정·경계·과부하), CPU/BP, speedup=C(P)/C(기준), 증분 개선율 및 병렬성 효율(speedup/(P/P기준)). P×부하 안정/불안정 표, 둔화 지점이 관측되면 근거와 후보 P를 제시한다. 둔화가 없으면 미관측으로 보고한다.
- 검증 기준은 필수 측정과 반복 검증, source/sink 병목 구분, 비교 가능한 P별 capacity/범위가 확보되어야 한다. 포화 미관측과 외부 경로의 한계는 결과의 범위에 명시한다.

## E2. 실험 2 — CPU와 Operator Parallelism 비교
- E1 지표로 병목 vertex/operator를 후보로 선정하고 actual CPU/Busy/BP/입출력과 graph를 함께 확인한다. 높은 BP만으로 원인을 지정하지 않는다. 필요하면 경량 대조 실험으로 원인 확인.
- baseline (C0,P0), CPU 고정·병목 P 증가 (C0,P1), 병목 P 고정·CPU 증가 (C1,P0), 동시 증가 (C1,P1), 전체 P 증가(C0 또는 C1에서 목표 P 비교)를 기본 조합으로 한다. C0/C1은 실제 적용 가능한 TM CPU quota, P0/P1은 병목 operator P. TM 개수·slot·메모리·나머지 P·chaining을 가능한 고정하고, graph 변경으로 생긴 교란을 표시한다. 각 조건의 CPU quota가 실제 적용되었는지 확인한다.
- 동일 actual input(동일한 목표 부하를 만족하는 조건) 비교와 조건별 최대 안정 capacity 비교를 분리한다. 동일 처리량 비교는 SLO·안정성도 같은 조건이어야 한다. 조건별 capacity, 할당 코어당 capacity, 실제 CPU 코어당 처리량 또는 records/CPU-second, CPU 증가 대비 capacity 개선율, 목표 부하를 만족하는 최소 검증 CPU 조합, bottleneck 전후 Busy/BP 및 전체 P 대 targeted P 효율을 출력한다.
- CPU만 증가해도 효과가 없거나 targeted P의 이점이 없으면 그대로 설명한다. CPU 증설에 TM 수 변화가 필요하다면 scale-out은 독립 대조군으로 구분한다. 검증 기준은 자원/병목 P의 독립 비교와 실제 적용 검증, 충분한 반복, 비교 가능한 효율표 확보.

## E3. 실험 3 — Hot Key 병목 검증
- E1/E2 결과로 고정 CPU와 기준 P, 확장 P를 결정. 균등 분포와 단일 key 집중률 50%·80%에서 같은 actual input, payload, 작업량, window 조건 사용. 단일 hot key 이외의 key 분포 정의. 하나의 공통 부하에서 P와 분포를 비교하고 필요 시 capacity 경계 탐색을 추가한다.
- producer의 실제 key histogram 및 Kafka partition별 입력 편차 확인. Flink keyBy의 실제 key-group/subtask 매핑과 hot key가 처리되는 subtask 확인. 해시 충돌·task 재배치를 기록한다. 동일 key가 하나의 keyed subtask로 처리된다는 속성을 이용하되 여러 P에서 실제 관측으로 확인한다.
- 결과: 분포별 처리량·latency p50/p95/p99·lag, P별 subtask busy heatmap/bar 및 입력률/BP 분포, 불균형 수치, hot key 비율별 변화. 동일 입력률에서 균등군은 안정인데 hot 군은 포화하는 조건이 있으면 E4 후보로 선택. 비포화 조건에서도 skew는 존재할 수 있으므로 capacity 제한과 분리한다.
- 검증 기준은 데이터 편향과 Kafka/source 편향이 구분되고 실제 subtask 집중 여부가 검증되어야 한다. 병목이 관측되지 않으면 환경 한도 안에서 입력률·분포를 사전 기록해 추가 탐색하되 특정 결과를 강제하지 않는다. 그래도 한계가 없으면 E4는 개선 가설의 탐색으로 제한하고 의사결정 기록을 남긴다.

## E4. 실험 4 — Salting·2단계 집계 개선 비교
- E3에서 선택한 분포/부하/CPU/기준 P 및 같은 원본 이벤트 의미를 사용. 네 필수 비교군: (A) 원래 keyBy 집계, (B) 원 구조 P 증가, (C) salted key 기반 부분 집계 후 원래 key 최종 병합, (D) upstream subtask-local 부분 집계 후 원래 key global merge(초기 salted key shuffle 없음). C와 D의 실제 graph 및 flush 경계를 비교한다.
- 기본 집계는 동일 event-time window의 COUNT/SUM 등 mergeable 함수. salting은 event_id 기반 재현 가능한 salt, salt 개수 및 실제 분산을 확인. C는 salted-key 단계에 원본 이벤트를 분산시키며 부분 집계를 병합, D는 source/상류 partition 내에서 먼저 집계하여 global shuffle의 record 수를 줄이는 구조를 의도한다. 최종 원래 key가 다시 한 subtask에 모이는 것은 자연스러우며 partial record 수·merge CPU가 줄어드는지 검증한다. 각 topology의 실제 operator P, max P, TM CPU, total slots 및 추가 operator/버퍼를 보고한다.
- 부분 집계의 중복/누락·delta vs cumulative merge·window 경계·watermark 전달·idleness·late-event·end-of-input flush를 설계한다. 모든 variant가 동일 최종 (key, window_start, window_end, count, sum)을 생성하도록 한다. 조기 결과나 changelog가 있다면 최종 확정 결과로 정규화하되 갱신 횟수/지연 차이는 별도 공개. 단순히 output row 수를 원본 event throughput으로 비교하지 않는다.
- 동일 seed의 유한 입력/재생 데이터에서 독립 참조 집계와 전체 결과 key/window 집합 및 값, 중복 최종 결과, missing/extra, 총 원본 이벤트 수를 검증한다. hot/균등, sparse window, 경계 timestamp, idle partition, 허용/거부되는 late event 및 마지막 window flush를 포함한다. 정확성 실패 variant는 성능 승자로 선정하지 않는다. 본 성능 run도 drain 후 가능한 원본 이벤트 반영 검증을 수행한다.
- 동일 부하와 CPU에서 성능·비용 비교 및 필요시 variant별 capacity 탐색. 그래프: 원본 event 처리량/안정성, latency 분포, subtask 분포, State(full/incremental checkpoint 별도) 및 메모리, shuffle bytes/records (초당 및 원본 이벤트당), CPU 사용량, 추가 단계 및 flush 비용. 측정 구간은 동일하며 active window 수 등 상태 맥락 표시. proxy만 가능한 지표는 이름/제약을 표시한다. 개선이 없거나 latency/state/네트워크 trade-off가 크면 그대로 분석한다.
- 검증 기준은 모든 필수 variant의 실제 graph 및 동일 집계 의미 확인, 정확성 테스트 통과, 성능/비용 비교와 반복 근거 확보. 누락된 직접 state 지표를 checkpoint proxy로 표시할 수 있으나 직접 측정으로 표현하지 않는다.

## R4. 최종 블로그 근거 패키지
- 환경/워크로드/가설/방법/안정 기준/실제 입력률/반복 수 및 한계가 포함된 [통합 결과](BENCHMARK-RESULTS.md), 실험별 결과 보고서, 통합 요약표, 재현 명령, raw 및 derived 데이터, 생성 스크립트, SVG와 캡션을 제공한다.
- 각 주장마다 실험/조건/run ID/파일 경로를 표시하고 관측 사실, 가능한 원인, 미검증 추론을 구별한다. 포화가 없거나 차이가 불확실하면 그대로 기재한다. 로컬/합성 workload라는 한계를 밝힌다.
- 목표 부하→검증된 capacity/지연 조건→CPU 효율→operator 및 subtask 병목→skew/집계 구조→재평가로 이어지는 decision guide를 작성한다. 여유율(예: 목표 peak가 검증 capacity의 70~80% 이내)은 운영 SLO/변동성/장애·복구 요구에 따른 정책 예시일 뿐 실험에서 보편적으로 확정한 숫자가 아님을 표시한다. 필요한 경우 headroom 시나리오와 후보 P 산정식을 제공하되 선형 scaling을 가정하지 않는다.
- 최종 검증: 깨끗한 환경에서 최소 smoke 및 결과 재생성 실행, 필수 그래프와 원본 연결 확인, 대표 run 재검증(예산 내), 모든 누락과 제한 사항 명시. 실제 벤치마크 결과가 없으면 블로그 결과를 완성된 것처럼 쓰지 않는다.

## 참고 공식 문서
- Flink Architecture: https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/concepts/flink-architecture/
- Metrics: https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/metrics/
- Kafka connector: https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/datastream/kafka/
- Monitoring Back Pressure: https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/monitoring/back_pressure/
- Windows: https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/windows/
- Table/SQL Performance Tuning (local-global 개념 참고): https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/tuning/
- Checkpoint monitoring: https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/monitoring/checkpoint_monitoring/
