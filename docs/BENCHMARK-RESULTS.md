# Flink 병렬성 벤치마크 결과

2026-11-25~27 KST에 로컬에서 수행한 네 실험의 측정값과 블로그용 도표를 제공한다. 표의 셀은 300초 정상 구간에서 run별 지표를 계산한 뒤 얻은 seed 41·42·43의 중앙값이다. 범위는 관측 최솟값과 최댓값이다. 각 반복은 새 Kafka topic/group, Flink job/state 및 offset 0에서 시작했다. 탐색, pilot, fixture와 대표 재현 run은 본 실험 반복수에서 제외했다. [실측 및 검증 기록](STATUS.md) · [run별 감사표](../runs/verification/reproduction/run-audit.csv) · [요약·차트 해시 대조](../runs/verification/reproduction/derived-hashes.csv)

## 환경과 판정

| 항목 | 실험 설정 |
|---|---|
| 호스트 | AMD Ryzen 5 5600X 6코어/12스레드, WSL2 x86-64, 12 vCPU·약 9.71 GiB, Docker Desktop 29.4.0·cgroup v2 |
| 소프트웨어 | Flink 1.20.5·Java 17.0.21.1+2, Kafka connector 3.4.0-1.20 및 client 3.4.0, broker 3.9.1·Java 21.0.7+6, Python 3.14.4 |
| Flink 배치 | TM 1개·3 GiB, 슬롯 8개, 실제 TM CPU quota 2 또는 4코어 상당(E2), cpuset 0–11, G1·APC=2, chaining 해제, 기본 slot sharing, maxParallelism=128 |
| 입력 | Kafka 8+8 partitions, 단일 broker, event ID modulo 8 라우팅, open-loop, 128 B, 1,024 keys, 원본당 합성 CPU 작업 65,536 rounds |
| 결과 | event-time 5초 tumbling window, source split watermark 지연 1초·발행 주기 200 ms, allowed lateness 0, 최종 key/window별 정수 count/sum/check, 마지막 window까지 전수 대조 |
| 신뢰성 | 30초 checkpoint, HashMapStateBackend, aligned, 동시 1개, 재시작 없음. KafkaSink AT_LEAST_ONCE. 장애 복구 보장은 미측정 |
| 실행 구간 | 확증 warm-up 90초·정상 300초·tail 10초, 별도 drain 최대 90초. E1~E3 단기 탐색 30/90/5초 |

실제 입력률은 정상 구간에서 Kafka ACK에 성공한 원본 events/s다. 적용률은 rawApplied의 정상 경계 차분이고, 최종 가시성은 결과행과 그 행에 반영된 원본 수를 따로 기록한다. 안정으로 분류하려면 actual이 목표의 ±5%, 적용/actual ≥0.99, read backlog·ACK−applied·닫힌 창 잔여의 기울기 ≤max(1 event/s, actual×0.005), 첫/끝 60초 평균의 증가 ≤max(8 events, actual×1초), 필수 표본 ≥95%와 누락 간격 ≤15초, 정상 구간 checkpoint ≥6회 및 전체 실패 0회, 재시작·late·정답 오류 0건이어야 한다. 단기 탐색은 각각 30초 비교와 checkpoint ≥2회다. 지연 SLO는 설정하지 않았다. 지연은 개별 표본의 run별 p50/p95/p99와 표본 수로 읽는다. [설계와 이미지 digest](DESIGN.md) · [안정성 프로토콜](PILOT-PROTOCOL.md#공통-판정-고정) · [지표·시계·누락 정의](METRICS.md)

pilot broker-only와 P=1/8 relay의 실제 Kafka ACK는 5,999.78–6,000.08 events/s였다. 그중 최저 actual과 계획 여유 배수 1.25로 시험 상한 4,700을 정했다. 대조는 공통 입출력 경로에서 측정한 여유이며 이후 구조의 개별 edge 비용도 별도로 확인했다. [pilot broker-only](../runs/pilot/20261125t140726z-44173d/manifest.json) · [P=1 relay](../runs/pilot/20261125t141007z-0a3898/manifest.json) · [P=8 relay](../runs/pilot/20261125t140400z-71bef5/manifest.json)

## 통합 결과

| 실험 | 독립 변수와 가설 | 이 환경에서 관측한 결과 | 증거 범위 |
|---|---|---|---|
| E1 | 고정 CPU에서 전체 P의 증가가 지속 처리량을 높일 수 있다 | 4,200 목표에서 전체 P=1/2/4/8 모두 3/3 안정. P 증가와 함께 최대 keyed Busy가 낮아지고 TM 소비 CPU가 늘었다 | 각 P의 안정 하한. 포화·둔화·speedup 미확정 |
| E2 | 단일 keyed task가 한계에 가까우면 quota 증설과 keyed P 증가의 효과가 다를 수 있다 | 공통 부하에서 keyed P 증가가 Busy를 낮췄다. quota 2→4에서 실소비 CPU/원본은 비슷했다 | 3,700 전 조건, 4,700 세 조건의 같은 입력 비교. 최대 capacity와 quota 증설 이득은 미확정 |
| E3 | 한 key에 집중된 원본은 keyed P를 늘려도 하나의 subtask에 머문다 | 80% 군에서 key 0의 실제 단일 소유권이 유지됐다. 두 P 모두 4,700 목표에서 3/3 안정 | 단일 key의 작업 집중 확인. 반복 포화와 capacity 손실 미관측 |
| E4 | 동일 집계에서 원본 작업을 분산하면 최대 Busy가 줄고 부분 결과·체크포인트 비용이 달라질 수 있다 | local partial은 최대 Busy와 HASH B/원본을 줄였다. 전체 local B/원본과 full checkpoint, 가시성 p99는 A보다 높았다 | 같은 부하에서 비용·정확성 비교. 구조별 최대 capacity 미측정 |

## E1 · 고정 quota에서 전체 P

TM quota 2, 균등 분포에서 Source/Parse/Keyed/Writer/Committer의 P를 함께 변경했다. 4,200에서의 Busy는 가장 바쁜 keyed subtask의 정상 구간 평균이다. 안정 하한 열은 최고 검증 시험점의 actual ACK/s 중앙값과 범위다. [E1 결과·P×부하 판정](../runs/verification/reproduction/runs/e1/derived/report.md) · [안정점의 전체 run ID](../runs/verification/reproduction/runs/e1/derived/capacity.csv)

| 전체 P | 최고 시험점 actual ACK/s [범위] | 안정/유효 | 4,200 목표의 적용 events/s | 4,200 목표의 TM 사용 코어 | 4,200 목표의 최대 keyed Busy (ms/s) |
|---:|---:|---:|---:|---:|---:|
| 1 | ≥4,699.99 [4,699.98–4,700.07] | 3/3 | 4,200.42 | 0.969 | 864.4 |
| 2 | ≥4,200.00 [4,199.96–4,200.04] | 3/3 | 4,200.29 | 1.010 | 442.6 |
| 4 | ≥4,200.00 [4,199.97–4,200.03] | 3/3 | 4,199.93 | 1.110 | 245.9 |
| 8 | ≥4,200.04 [4,199.96–4,200.07] | 3/3 | 4,199.65 | 1.321 | 144.7 |

- **관측.** 4,700에서 P=1은 3/3 안정이고 keyed Busy는 953.1–954.6 ms/s였다. 원본 진척과 BP도 대조했다. run ID는 `20261126t040427z-d56d9e`, `20261126t045817z-7e78e9`, `20261126t052121z-17be10`이다. 4,200에서의 12개 ID는 run 색인의 confirmation·rate=4200 행에 있다. [P×부하 벡터 차트](../runs/verification/reproduction/runs/e1/derived/capacity.svg) · [4,700 대표 시계열](../runs/verification/reproduction/runs/confirmation/20261126t040427z-d56d9e/derived/e1-series.svg) · [run 색인](../runs/verification/reproduction/runs/e1/derived/run-index.csv)
- **해석.** 공통 4,200 부하에서 가장 바쁜 keyed subtask 작업시간은 P 증가에 따라 낮아졌다. 전체 P를 바꾼 비교에는 source·parse·sink의 배치와 edge 비용 변화도 포함된다. P=1의 높은 Busy를 E2에서 검증할 keyed 후보의 선정 근거로 사용했다. [동일 부하 수치와 후보 선정](../runs/verification/reproduction/runs/e1/derived/report.md)
- **미검증 가설.** 전체 P=2/4/8의 4,700과 모든 P의 반복 불안정 상단이 미측정이다. 최대 capacity 순위, 증분 개선율, speedup, 병렬 효율 및 둔화 지점은 N/A다. [경계 표](../runs/verification/reproduction/runs/e1/derived/capacity.csv)

## E2 · quota와 keyed P

표는 3,700 목표의 다섯 조건이다. Source와 Parse의 P는 같고 Sink P는 Writer/Committer 양쪽에 적용된다. 기준과 targeted는 4,700에서도 검증됐다. 그 구간의 기준 3회는 동일 실행 JAR·실효 config와 seed 및 manifest가 확인된 E1 자료를 재사용했다. [상단과 공통 부하 보고서](../runs/verification/reproduction/runs/e2/derived/report.md) · [조건별 중앙값·범위](../runs/verification/reproduction/runs/e2/derived/cells.csv) · [안정 하한과 run ID](../runs/verification/reproduction/runs/e2/derived/capacity.csv)

| 조건 | quota / Source·Keyed·Sink P | 안정/유효 | actual ACK/s | 사용 CPU-s/백만 applied | 적용 events/s/할당 코어 | 최대 keyed Busy (ms/s) | 최고 안정 시험점 actual ACK/s |
|---|---|---:|---:|---:|---:|---:|---:|
| 기준 | 2 / 1·1·1 | 3/3 | 3,700.02 | 235.20 | 1,850.09 | 765.73 | ≥4,699.99 |
| keyed P만 증가 | 2 / 1·2·1 | 3/3 | 3,699.97 | 235.05 | 1,850.01 | 392.58 | ≥4,699.99 |
| CPU만 증가 | 4 / 1·1·1 | 3/3 | 3,699.99 | 235.21 | 925.20 | 766.40 | ≥4,699.99 |
| CPU와 keyed P 증가 | 4 / 1·2·1 | 3/3 | 3,700.01 | 235.44 | 925.09 | 392.62 | ≥3,700.01 |
| 전체 P 증가 | 2 / 2·2·2 | 3/3 | 3,700.02 | 243.67 | 1,850.16 | 389.47 | ≥4,200.00 |

- **관측.** 3,700의 paired 비교에서 가장 큰 actual 차이는 0.0021%다. 할당 기준 효율과 실소비 비용은 각각 quota와 cgroup usage를 분모로 쓴다. baseline→targeted의 최대 keyed Busy는 765.73→392.58 ms/s, baseline→cpu는 765.73→766.40 ms/s다. 예시 seed 41은 `20261126t081117z-80b64d`, `20261126t085226z-e81637`, `20261126t090009z-a0db99`이고 셀·seed별 실제 ID는 paired 표에 있다. [paired run ID와 변화량](../runs/verification/reproduction/runs/e2/derived/pairs.csv) · [CPU·효율 SVG](../runs/verification/reproduction/runs/e2/derived/efficiency.svg) · [Busy·BP SVG](../runs/verification/reproduction/runs/e2/derived/operators.svg) · [지연 SVG](../runs/verification/reproduction/runs/e2/derived/latency.svg)
- **해석.** 3,700과 4,700 모두 quota 2에서 검증된 조합이 있다. quota 4의 추가 할당은 이 조건의 실소비 감소로 이어지지 않았다. keyed P를 단독 조작한 군에서는 keyed→Writer의 edge가 REBALANCE로 바뀌었다. [실효 자원과 실제 graph](../runs/verification/reproduction/runs/e2/derived/evidence.json) · [4,700 Busy/BP SVG](../runs/verification/reproduction/runs/e2/derived/operators-high.svg)
- **미검증 가설.** 양쪽 경계를 확보한 셀이 없다. 더 높은 입력에서 quota와 P를 함께 늘렸을 때의 이득, 최대 capacity/할당 코어와 용량 개선율은 N/A다. [안정 하한 SVG](../runs/verification/reproduction/runs/e2/derived/capacity.svg)

## E3 · Kafka 분할과 keyed 집중

quota 2, Source/Parse P=4, Writer/Committer P=1에서 keyed P와 key 분포를 바꿨다. 실제 ACK는 4,699.957–4,700.037 events/s였다. Busy는 keyed subtask 최대 평균, CV는 subtask 입력률의 모집단 표준편차/평균이다. [조건·범위·run ID](../runs/verification/reproduction/runs/e3/derived/cells.csv) · [상세 보고서](../runs/verification/reproduction/runs/e3/derived/report.md)

| 분포 / keyed P | 안정/유효 | key 0 ACK | key 0 보유 subtask 입력 | keyed 입력 CV | 최대 Busy (ms/s) | 적용 p99 (ms) | 정상 read backlog 중앙값 (건) |
|---|---:|---:|---:|---:|---:|---:|---:|
| 균등 / 2 | 2/3 | 0.101% | 48.96% | 0.021 | 489.05 | 193 | 19.08 |
| 균등 / 4 | 3/3 | 0.101% | 23.54% | 0.052 | 271.85 | 193 | 17.81 |
| 50% / 2 | 3/3 | 49.98% | 74.48% | 0.490 | 709.25 | 216 | 16.39 |
| 80% / 2 | 3/3 | 79.98% | 89.83% | 0.797 | 848.60 | 203 | 18.93 |
| 80% / 4 | 3/3 | 79.98% | 84.69% | 1.379 | 806.15 | 192 | 17.97 |

- **관측.** Kafka partition당 ACK/s는 587.493–587.507이었다. key 0은 group 94에서 P=2의 subtask 1, P=4의 subtask 2에서 처리됐다. 80% 각 군의 run ID는 `20261126t144124z-3532b4`, `20261126t150029z-f1a14b`, `20261126t161826z-96ff69` 및 `20261126t135014z-95261d`, `20261126t154605z-b392ad`, `20261126t161018z-4e1e1b`다. 균등/P=2의 불안정 1회는 `20261126t163350z-5eb5e4`의 발행 전 checkpoint 실패였다. [실제 key 위치](../runs/verification/reproduction/runs/e3/derived/keys.csv) · [파티션·Source 소유권과 입력률](../runs/verification/reproduction/runs/e3/derived/partitions.csv) · [실패 원본](../runs/confirmation/20261126t163350z-5eb5e4/raw/compose.log)
- **해석.** 균등하게 들어온 Kafka 입력도 keyBy 뒤에서 집중될 수 있다. 80%에서 keyed P를 늘리면 같은 subtask에 배정된 다른 키가 줄었지만 key 0은 한 곳에 유지됐다. seed별 최대 Busy 감소폭 중앙값은 균등 219.32, 80% 41.92 ms/s였다. [동일 seed 비교](../runs/verification/reproduction/runs/e3/derived/pairs.csv) · [keyed 분포 SVG](../runs/verification/reproduction/runs/e3/derived/keyed-subtasks.svg) · [P 증가 효과 SVG](../runs/verification/reproduction/runs/e3/derived/parallelism.svg)
- **미검증 가설.** 80% 두 P에서 장기 처리량 미달·상류 BP·지속 backlog 증가가 반복됐는지는 확인했으며 해당 포화 패턴을 관측하지 못했다. 50%/P=4는 90초 탐색 1회이며 장기 결과는 N/A다. 더 높은 target과 집중에서의 capacity 제한은 미검증이다. [처리량 SVG](../runs/verification/reproduction/runs/e3/derived/throughput.svg) · [지연 SVG](../runs/verification/reproduction/runs/e3/derived/latency.svg) · [backlog SVG](../runs/verification/reproduction/runs/e3/derived/backlog.svg)

## E4 · 같은 최종 결과에서 집계 구조 비용

80% 집중, 4,700 목표, Source/Parse P=4, Writer/Committer P=1, quota 2다. A/B는 원래 키로 HASH, C는 salted partial P=4→global merge P=2, D는 upstream local partial P=4→global merge P=2다. actual 범위는 4,699.957–4,700.083 events/s였다. [결과와 run ID](../runs/verification/reproduction/runs/e4/derived/report.md) · [중앙값과 seed 범위](../runs/verification/reproduction/runs/e4/derived/cells.csv)

| 군 | 안정/유효 | 적용 events/s | 최대 원본 처리 Busy (ms/s) | 적용 / 가시성 p99 (ms) | TM CPU-s/백만 applied | HASH / 전체 local (B/applied) | Full checkpoint (KiB) |
|---|---:|---:|---:|---:|---:|---:|---:|
| A 원래 key P=2 | 3/3 | 4,700.00 | 866.00 | 203 / 1,430 | 249.67 | 184.11 / 331.90 | 66.05 |
| B 원래 key P=4 | 2/3 | 4,700.30 | 818.23 | 187 / 1,439 | 253.06 | 184.22 / 332.06 | 57.82 |
| C salted partial | 2/3 | 4,699.84 | 436.93 | 192 / 1,500 | 251.38 | 191.76 / 339.53 | 154.18 |
| D local partial | 3/3 | 4,700.10 | 245.47 | 182 / 1,491 | 250.02 | 7.38 / 339.25 | 107.50 |

- **관측.** 네 실제 graph의 fixture에서 각 307건 중 300건 수용·고의 late 7건 거부와 마지막 창을 확인했다. 12개 본 run의 22,560,000건과 974,080개 최종행을 전수 대조했다. B/C의 각 seed 42 run `20261127t044456z-b98d97`·`20261127t043714z-b644e0`는 발행 전 checkpoint 실패로 유효 불안정이며 두 run 모두 정상 구간 checkpoint 10회를 완료했다. [fixture run ID와 결과](../runs/verification/reproduction/runs/e4/derived/fixtures.csv) · [본 실험별 부하·판정·정확성](../runs/verification/reproduction/runs/e4/derived/runs.csv) · [처리량과 안정 비율 SVG](../runs/verification/reproduction/runs/e4/derived/throughput.svg)
- **해석.** C의 hot salt 4개는 subtask 2와 3에 두 개씩 배치됐다. D는 상류의 네 subtask에 원본 처리를 분산했다. D에서 A 대비 HASH bytes와 최대 Busy가 줄었고, seed별 실제 CPU 차이의 중앙값은 +0.08 CPU-s/백만이었다. 전체 local bytes에는 FORWARD 비용이 포함된다. 완료 창의 가시성 p99와 checkpoint 크기도 함께 확인한다. 모든 짝은 동일 seed이며 epoch를 정규화한 참조 결과가 일치했다. 예시 seed 41의 A/D는 `20261127t041415z-bbc880`·`20261127t042933z-eb916e`다. [paired 원본](../runs/verification/reproduction/runs/e4/derived/pairs.csv) · [edge 비용표](../runs/verification/reproduction/runs/e4/derived/edges.csv) · [salt 위치](../runs/verification/reproduction/runs/e4/derived/hot-salts.csv) · [subtask SVG](../runs/verification/reproduction/runs/e4/derived/subtasks.svg) · [CPU·shuffle SVG](../runs/verification/reproduction/runs/e4/derived/cost.svg)
- **미검증 가설.** 구조별 최대 capacity·다른 salt 수·multi-TM remote shuffle·개별 operator CPU와 live-state bytes는 미측정이다. 단일 TM에서 remote 0 B를 관측했다. 열린 버킷 수, 전체 TM 메모리와 full checkpoint는 각자의 측정 경계를 유지한다. [상태 SVG](../runs/verification/reproduction/runs/e4/derived/state.svg) · [처리 및 가시성 지연 SVG](../runs/verification/reproduction/runs/e4/derived/latency.svg)

## 블로그용 SVG 캡션

| 그림 | 캡션 |
|---|---|
| [E1 capacity](../runs/verification/reproduction/runs/e1/derived/capacity.svg) | TM quota 2에서 전체 P별 검증된 입력. 각 점은 실제 Kafka ACK/s이고 테두리 점은 90초 탐색, 채운 점은 300초 확증이다. 가로 표시는 3/3 안정 시험점의 중앙값이다. 모든 P에서 상단은 미확정이다. |
| [E1 P=1 시계열](../runs/verification/reproduction/runs/confirmation/20261126t040427z-d56d9e/derived/e1-series.svg) | seed 41, 4,700 목표, 정상 300초. ACK·적용·가시 원본의 초당 수, 집계 행, read/committed lag, CPU와 vertex별 Busy/BP를 함께 표시했다. |
| [E2 같은 입력에서의 CPU](../runs/verification/reproduction/runs/e2/derived/efficiency.svg) | 3,700 목표, 다섯 조합에 유효 run 3회씩. 처리량, 실제 소비 코어, 백만 원본당 할당 및 사용 CPU-seconds의 중앙값과 seed 범위다. |
| [E3 keyed subtask](../runs/verification/reproduction/runs/e3/derived/keyed-subtasks.svg) | 4,700 목표, quota 2, 분포·P당 유효 run 3회. 주황 표시가 key 0의 실제 소유 subtask다. 입력·Busy·BP 값과 부재한 subtask를 표기한다. |
| [E4 구조별 비용](../runs/verification/reproduction/runs/e4/derived/cost.svg) | 80% hot key, 4,700 목표, 300초, 군당 유효 run 3회. HASH만 합친 수치와 모든 수신 edge의 local/remote 합을 각각 그렸다. |
| [E4 지연·상태](../runs/verification/reproduction/runs/e4/derived/latency.svg) · [상태 SVG](../runs/verification/reproduction/runs/e4/derived/state.svg) | 네 군의 run별 처리·최종 가시성 분위수, 열린 버킷과 checkpoint 비용. 수염은 seed 범위이며 직접 live-state 메모리는 N/A다. |

## 목표 부하에서 P 결정하기

1. 원본 ACK/s로 지속 목표와 peak 구간을 정하고, 처리 지연과 최종 가시성 지연의 SLO 및 recovery 여유를 각각 정한다. 필요한 여유가 정책상 `h`만큼의 capacity 비중이라면 필요한 시험 부하는 `peak / (1 - h)`로 정의할 수 있다. 그 시험 부하와 SLO에서 반복을 확인한다.
2. 예상 실제 workload의 payload·key 분포·window와 checkpoint 설정을 고정한다. producer/Kafka/Source/Sink의 headroom을 별도 대조로 검증하고, 후보 P별 독립 반복에서 검증된 stable actual·지연·정답을 비교한다. 상단을 못 찾았으면 안정 하한을 표시한다.
3. 그 목표를 충족한 후보에서 TM quota/실소비 코어, 가시성 지연과 처리량/CPU-second를 비교한다. 슬롯 점유와 병목 operator P도 독립적으로 기록한다. 동일 actual의 targeted P, quota 변경, 전체 P 변경을 짝지어 평가한다.
4. read backlog와 ACK−applied가 늘면 upstream BP, 각 vertex의 subtask별 최대 평균 Busy, Kafka partition 진척과 keyed 입력 CV를 따라간다. 단일 key/subtask 집중이 확인되면 전체 P와 함께 salt/local partial 같은 구조 후보를 확인하고, 최종 결과·지연·checkpoint·edge 비용을 다시 검증한다.
5. peak 길이, key 분포, 배치 또는 SLO가 바뀌면 실효 quota와 실제 graph를 다시 확인해 동일 절차로 측정한다. 관측한 시험점으로 후보를 결정하고, 시험하지 않은 P와 부하는 새로운 검증 대상으로 둔다.

## 제한과 재현

- 300초/3회 표본으로 관측 범위의 재현성을 판단했다. synthetic CPU 강도, 단일 TM/단일 broker, 로컬 WSL·동시 PostgreSQL, 8 partitions, 고정 GC/APC의 영향을 포함한다. multi-TM·장애 및 복구·운영 트래픽의 tail latency·계측 제거 효과는 미측정이다.
- E1/E2는 같은 실행 JAR를 사용하고 E2가 기준점을 재사용했다. E3는 key histogram을 계측하는 별도 JAR, E4는 새 JAR로 A/B까지 재측정했다. 단계별 비교는 각자의 동일한 계측과 JAR 범위에서 해석한다. E1 전체 P와 E3 keyed P는 변경하는 vertex 범위가 다르다.
- 초기 smoke에 사용한 일부 소스는 Git에 해당 바이트가 남아 있지 않다. run별 저장된 해시와 실행 파일·정확성 근거를 색인했다. E1~E4에서 사용된 계획 해시와 일지·manifest·중요 config를 대조했고, 중간 상태의 파일 해시는 [감사표](../runs/verification/reproduction/run-audit.csv)에 표시했다. `runs/`는 Git 추적 대상에서 제외되므로 새 머신에서는 원본과 계획·일지를 로컬로 함께 옮겨야 한다.

Git 이력이 있는 체크아웃에서 분석 스크립트에 원본 디렉터리를 지정한다. 실험 계획의 프로토콜 해시는 현재 문서와 Git에 기록된 원래 문서를 대조해 검증한다. 결과는 새 디렉터리에 생성된다. 아래 명령에는 Docker와 기존 `derived/` 파일이 필요 없다. 링크를 포함한 재생성 결과를 이동할 때는 원본과 재생성 디렉터리의 상대 경로를 유지한다.

```bash
python3 -m unittest discover -s tests -v
python3 scripts/audit_results.py --source /path/to/archived/runs --output runs/verification/reproduction-new
```

별도 smoke와 대표 재측정 자료까지 포함할 때는 같은 명령에 `--verification /path/to/archived/runs/verification/preflight-attempt`와 `--verification /path/to/archived/runs/verification/runtime-checkout/runs`를 추가한다. smoke와 대표 재현의 run ID·환경은 최종 상태에, seed 41의 epoch 정규화 후 전수 대조와 재현 지표는 별도 JSON에 있다. [재현 결과](STATUS.md#원본-감사와-결과-재현) · [대표 run 대조](../runs/verification/reproduction/representative.json)

런타임 smoke와 대표 조건 재현에는 WSL2·Docker Desktop과 설계에 고정된 이미지가 필요하다. 디스크 여유가 30 GiB 이상인 ext4 체크아웃과 빈 실행 디렉터리에서 아래 명령을 실행한다. 기록된 대표 측정에 사용한 소스는 `511848f229298c098c1e48739502ec4501168a14`다. Maven은 로컬 캐시에서 고정 의존성을 재사용할 수 있다.

```bash
bash scripts/build.sh
python3 scripts/run.py --experiment verification --phase smoke --scenario clean-local-partial \
  --variant D --cpu 2 --source-p 4 --keyed-p 4 --sink-p 1 --rate 120 \
  --warm 15 --measure 45 --tail 5 --keys 32 --hot 800000 --rounds 65536 --latency-sample 16
python3 scripts/run.py --experiment verification --phase confirmation --scenario representative-e4-D-s41 \
  --variant D --cpu 2 --source-p 4 --keyed-p 4 --sink-p 1 --rate 4700 --seed 41 \
  --warm 90 --measure 300 --tail 10 --keys 1024 --hot 800000 --rounds 65536 --latency-sample 1024
```
