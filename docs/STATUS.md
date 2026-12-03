# 실측 및 검증 기록

## 원본 감사와 결과 재현

2026-11-25~27 KST에 수행한 E1~E4의 결과는 [통합 결과](BENCHMARK-RESULTS.md)에 정리했다. 아래는 원본 대조, 실험별 판정과 재현에 사용한 실행 기록이다.

| 검증 대상 | 상태 | 검증 결과와 남은 범위 |
|---|---|---|
| 환경 및 런타임 검증 | PASS | 고정 이미지와 자원 설정, probe 5건의 입력과 로그를 검증했다. 실패 probe 3건은 그대로 보존했다. |
| Smoke·pilot | PASS | 시도 12개, 원본 299개. manifest 기준 안정 5·유효 불안정 2·무효 3·중단 2건. 이전에 분석을 교정한 smoke `20261125t140101z-ffa381`는 새 분석에서도 안정·7,800건 정합성 일치다. 당시 INVALID manifest와 원본은 보존했다. |
| E1 | PASS | 탐색 8회·확증 15회 모두 유효 안정, 발행 전 중단 1회. 같은 4,200 목표의 P=1/2/4/8은 각각 3/3 안정이었다. P=1의 4,700은 3/3 안정이며 전 P의 최대치·포화 상단·speedup은 N/A다. |
| E2 | PASS | 짧은 점검 1회·장기 21회 모두 유효 안정, 발행 전 중단 2회. E1의 두 참조 셀 6회는 해시·환경·graph·계측을 대조해 재사용하고 신규 반복에서 제외했다. 공통 부하 비용은 비교했고 셀별 최대치·quota 증설에 따른 capacity 이득은 N/A다. |
| E3 | PASS | 탐색 1회·장기 15회 유효, 발행 전 중단 1회. 장기는 안정 14·유효 불안정 1건이다. 실제 Kafka 분할과 key 0 소유권을 대조했다. 80% 두 P 모두 3/3 안정이고 상한 내 반복 포화는 미관측이다. 50%·P=4의 장기 반복은 NOT RUN이다. |
| E4 | PASS | 부하 전 네 fixture를 원본 입력·ACK·종료 계수·독립 정답으로 재검증했다. 신규 12회·18개 seed 쌍 모두 유효, 장기 안정 10·유효 불안정 2건이었다. 최대 capacity·multi-TM·salt sweep은 NOT RUN이다. |

대표 재현을 제외한 93개 manifest와 raw 2,759개를 확인했다. 실험 계획·일지·seed·실제 발행 순서, 명령과 종료 코드, 구간과 offset, 컨테이너 quota·이미지, 물리 graph·배치·checkpoint·정답을 교차 검증했다. 확인 가능한 소스 파일 해시는 저장소 이력과, 실행 해시는 봉인 계획과 대조했다. 초기 smoke의 저장되지 않은 수정본과 일부 E1~E4 중간 분석·감사 소스는 Git 객체로 확인할 수 없어 색인에 경로를 남겼다. E4 첫 C 실행의 사후 감사 해시 개정은 기존 계획과 개정 기록 양쪽을 사용해 검증했다. E3 1회 및 E4 2회의 발행 전 checkpoint 실패는 유효 불안정으로 유지했다. [환경 probe](../evidence/environment-probes/20261125T122053Z/) · [E4 감사 개정](../runs/e4/host-audit.json)

기존 감사는 대표 재현을 포함해 manifest 96개, raw 2,838개, 파생 파일 459개와 SVG 128개를 확인했다. 확증 판정과 3/3 안정 하한은 재생성 전후 일치했다. 초기 smoke 한 건의 당시 INVALID 판정과 재분석 VALID_STABLE은 모두 기록했다. [감사 결과](../runs/verification/reproduction/audit.json) · [run별 감사표](../runs/verification/reproduction/run-audit.csv) · [파생 파일 해시](../runs/verification/reproduction/derived-hashes.csv)

2026-12-03 KST. `python3 -m unittest discover -s tests -v`로 단위 테스트 23개를 통과했고 Python·Bash 구문 및 문서 링크를 검사했다. `scripts/audit_results.py`를 보관된 Git 이력과 원본으로 실행해 감사표 판정, SVG 128개, 대표 run 대조를 이전 결과와 검증했다. Docker 소켓 접근 제한으로 신규 런타임 검증은 NOT RUN이다. [결과 재생성 명령](BENCHMARK-RESULTS.md#제한과-재현)

고정 Maven 이미지와 기존 로컬 의존성 캐시를 사용해 새 ext4 Git 체크아웃 `511848f229298c098c1e48739502ec4501168a14`에서 빌드했다. `bash scripts/build.sh` exit 0 및 WorkloadProbe PASS. E4 기준 JAR와 재빌드 JAR의 전체 SHA-256은 다르며 6,922개 ZIP 엔트리의 내용과 순서는 일치했다. 메타데이터 차이는 ZIP 엔트리 23개의 타임스탬프였다. [빌드 로그](../runs/verification/build.log) · [JAR 대조](../runs/verification/jar-comparison.json)

최초 `/tmp` 체크아웃은 tmpfs 여유 4.72 GiB로 시작 한도 30 GiB에 못 미쳐 발행 전 ABORTED(exit 1)였다. 프로젝트 ext4의 새 체크아웃에서 시작 검사를 통과했다. D 구조 smoke `20261127t061448z-7213c8`은 exit 0, VALID_STABLE이다. 실제 입력 120.00 events/s, 적용 120.01 events/s, 7,800건·409행 전수 일치, 정상 checkpoint 1회·실패 0회였다. [중단 원본](../runs/verification/preflight-attempt/smoke/20261127t060112z-1e862e/manifest.json) · [smoke 원본](../runs/verification/runtime-checkout/runs/smoke/20261127t061448z-7213c8/manifest.json) · [실행 일지](../runs/verification/execution.log)

대표는 처리 집중과 HASH/전체 local 비용을 함께 보여 준 E4 D·seed 41을 선택했다. `20261127t061804z-9de2b6`은 exit 0, VALID_STABLE이다. 300초 정상 구간 실제 입력/적용은 4,700.02/4,700.20 events/s, 적용/가시성 p99는 173/1,488 ms, 정상 checkpoint 10회·실패 0회였다. 원래 `20261127t042933z-eb916e`와 1,880,000건, epoch 정규화 후 최종 81,174행 전체가 일치했다. 대표 재측정은 원래 E4 셀의 반복 수에서 제외했다. [대표 manifest](../runs/verification/runtime-checkout/runs/confirmation/20261127t061804z-9de2b6/manifest.json) · [원래 E4 run](../runs/confirmation/20261127t042933z-eb916e/manifest.json) · [대조 결과](../runs/verification/reproduction/representative.json)

재현에 사용한 발행 2회, runner 합계 585.67초였다. 대표 실행의 최저 WSL/Windows 가용 RAM은 5.63/3.52 GiB, Kafka 최대 287.42 MiB였다. 누적 발행은 85/85회이고 발행 전 중단은 시도 이력에 남겼다. 두 프로젝트의 컨테이너·볼륨·네트워크는 각각 0개, checkpoint 경로는 비어 있고 잠금은 해제됐다. 기존 PostgreSQL은 정상 실행 중이었다. [시작 조건](../runs/verification/ext4-readiness.jsonl) · [smoke 정리](../runs/verification/runtime-checkout/runs/smoke/20261127t061448z-7213c8/raw/down.log) · [대표 정리](../runs/verification/runtime-checkout/runs/confirmation/20261127t061804z-9de2b6/raw/down.log)

## E1 · 전체 Parallelism과 안정 처리량 · PASS

2026-11-26 KST. 탐색 8회와 장기 확증 15회는 모두 VALID_STABLE이다. 발행 전 중단 1회를 포함한 24개 manifest의 raw 700개를 대조했다. 총 원본 28,950,000건이 독립 참조 결과와 일치했다. 시험 범위에 불안정 상단이 없어 안정 하한을 보고한다. [프로토콜](CAPACITY-PROTOCOL.md) · [시도와 원본](../runs/e1/derived/run-index.csv)

TM 1개, 8 slots, cgroup `200000 100000`, 메모리 3 GiB, cpuset 0–11로 고정했다. 모든 비교에서 source·parse·keyed·sink Writer/Committer의 P만 함께 변경했다. 실제 graph와 배치, HASH/FORWARD edge, maxParallelism 128, checkpoint 설정과 빈 Kafka 토픽을 run별로 검산했다. 아래 actual은 가장 높은 3/3 안정점의 ACK/s 중앙값과 범위다. CPU와 Busy는 모든 P가 공유한 4,200 events/s의 3회 중앙값이다.

| 전체 P | 안정 하한 및 actual 범위 (events/s) | 4,200에서 처리 완료 (events/s) | 4,200에서 TM 사용 코어 | 4,200에서 최대 subtask 평균 keyed Busy (ms/s) |
|---|---:|---:|---:|---:|
| 1 | ≥4,699.99 [4,699.98–4,700.07] | 4,200.42 | 0.969 | 864.4 |
| 2 | ≥4,200.00 [4,199.96–4,200.04] | 4,200.29 | 1.010 | 442.6 |
| 4 | ≥4,200.00 [4,199.97–4,200.03] | 4,199.93 | 1.110 | 245.9 |
| 8 | ≥4,200.04 [4,199.96–4,200.07] | 4,199.65 | 1.321 | 144.7 |

4,200의 P 간 seed별 actual 최대 차이는 약 0.0021%였다. 같은 부하에서 전체 P가 클수록 keyed의 가장 바쁜 subtask는 덜 바빴고 TM CPU 사용량은 증가했다. P=1만 4,700을 검증했으므로 최고 시험점의 차이로 P별 capacity 순위를 정할 수 없다. 불안정 상단, 포화 시계열, capacity speedup, 증분 개선율 및 병렬성 효율은 N/A다. 확장 둔화는 미관측이다. [Capacity 그래프](../runs/e1/derived/capacity.svg) · [Capacity 수치](../runs/e1/derived/capacity.csv) · [run별 결과와 원본 연결](../runs/e1/derived/run-index.csv)

### E2 조건과 입출력 해석

- P=1·4,700 장기 세 run `20261126t040427z-d56d9e`, `20261126t045817z-7e78e9`, `20261126t052121z-17be10`에서 rawApplied는 4,700.06–4,700.48 events/s, 읽기 backlog 기울기는 −0.054~−0.041 events/s, 닫힌 window 잔여 기울기는 0이었다. keyed Busy는 953.1–954.6 ms/s, TM 실사용은 1.057–1.060코어였다. source/parse와 keyed/Writer/Committer의 평균 BP는 모두 0 ms/s였다. [상단 후보 시계열 예시](../runs/confirmation/20261126t040427z-d56d9e/derived/e1-series.svg) · [세 반복의 지표](../runs/e1/derived/report.md#병목과-e2-조건)
- pilot의 broker-only 및 P=1/8 relay가 약 6,000 events/s를 안정 처리했다. E1의 Kafka와 client 평균 사용률 최대는 각각 0.378/1.25, 0.140/1.00코어였고 source·sink BP와 닫힌 window의 누적 증가가 관측되지 않았다. 그 범위에서 입출력 포화 증거가 없다. P=2/4의 독립 relay 상한 시험은 NOT RUN이다. [입출력 대조군](#smoke와-pilot) · [E1 run 지표](../runs/e1/derived/run-index.csv)
- E2 병목 **후보**는 `keyed-window`다. 단일 keyed subtask의 높은 Busy와 4,200에서 전체 P 증가에 따른 keyed Busy 감소를 근거로 **P0/P1=1/2**를 선정했다. C0/C1은 pilot에서 실효 quota를 확인한 **2/4코어 상당**이다. TM 1개·8 slots·3 GiB와 JVM 설정을 유지하고, targeted 군에서는 나머지 operator P를 1로 고정한다. 전체 P=2 대조도 포함한다. [C0/C1 근거](DESIGN.md#e1-시작-조건) · [E2 결정 원본](../runs/e1/derived/evidence.json)

발행 전 중단 `20261126t030334z-fbe6ca`의 입력은 0건이다. 확증 15회의 실행 시간 합계는 약 2시간 20분, 최저 가용 메모리는 WSL 5.77 GiB 및 Windows 3.50 GiB, 활성 Kafka 최고 사용량은 287.2 MiB다. `python3 scripts/e1_report.py`로 비교 자료를 재생성한다. [탐색 일지](../runs/e1/exploration.jsonl) · [확증 일지](../runs/e1/confirmation.jsonl)

## E2 · CPU와 Operator Parallelism · PASS

2026-11-26 KST. 신규 24회 중 발행 전 중단 2회, VALID_STABLE 22회다. 신규 원본 34,067,500건을 대조했고 E1의 기준점 6회는 설치 환경·JAR·설정·판정과 seed를 확인해 재사용했다. 연결된 raw 802개를 해시 검증했다. [프로토콜](CPU-PARALLELISM-PROTOCOL.md) · [확증 일지](../runs/e2/confirmation.jsonl) · [원본 색인](../runs/e2/derived/run-index.csv)

Source·Parse·Keyed·Writer·Committer의 실제 graph, maxP=128, chaining 해제와 배치를 대조했다. TM 단일 인스턴스, 8 slots, 3 GiB, cpuset 0–11, JVM APC=2/G1을 공통으로 사용했다. 확인한 TM cgroup quota는 `200000 100000`, `400000 100000`다. 점유 슬롯은 최대 P에 따라 1 또는 2였다. keyed P만 높인 targeted/both의 keyed→Writer는 REBALANCE였다. [run별 구성·Busy/BP·checkpoint](../runs/e2/derived/evidence.json)

| 조건 | TM quota / Source·Keyed·Sink P | 3,700 실제 ACK/s | 실제 TM CPU-s/백만 applied | 처리량/할당 코어 | keyed Busy (ms/s) | 안정 하한 (events/s) |
|---|---|---:|---:|---:|---:|---:|
| baseline | 2 / 1·1·1 | 3,700.02 | 235.20 | 1,850.09 | 765.73 | ≥4,699.99 |
| targeted | 2 / 1·2·1 | 3,699.97 | 235.05 | 1,850.01 | 392.58 | ≥4,699.99 |
| cpu | 4 / 1·1·1 | 3,699.99 | 235.21 | 925.20 | 766.40 | ≥4,699.99 |
| both | 4 / 1·2·1 | 3,700.01 | 235.44 | 925.09 | 392.62 | ≥3,700.01 |
| all | 2 / 2·2·2 | 3,700.02 | 243.67 | 1,850.16 | 389.47 | ≥4,200.00 |

- 3,700 events/s에서 seed별 최대 actual 차이 0.0021%였다. 안정성 기준을 통과한 최소 검증 quota는 2코어 상당이며 조합은 baseline, targeted, all이다. [paired 비교](../runs/e2/derived/pairs.csv)
- 4,700 events/s에서 seed별 최대 actual 차이 0.0016%였다. 안정성 기준을 통과한 최소 검증 quota는 2코어 상당이며 조합은 baseline, targeted이다. [paired 비교](../runs/e2/derived/pairs.csv)
- 3,700 events/s, targeted → all. 최대 subtask 평균 keyed Busy는 392.6 → 389.5 ms/s였다. 실사용 CPU-s/백만 applied의 seed별 변화율 중앙값은 +3.00%였다. 범위는 +2.58~+5.02%였다. parse/keyed/Writer BP 중앙값은 0.0/0.0/0.0 → 0.0/0.0/0.0 ms/s였다. 수신 shuffle local B/applied는 332.49 → 332.59였다. [paired run ID와 수치](../runs/e2/derived/pairs.csv)
- 4,700 events/s, baseline → targeted. 최대 subtask 평균 keyed Busy는 954.3 → 489.2 ms/s였다. 실사용 CPU-s/백만 applied의 seed별 변화율 중앙값은 +0.09%였다. 범위는 -0.30~+0.18%였다. parse/keyed/Writer BP 중앙값은 0.0/0.0/0.0 → 0.0/0.0/0.0 ms/s였다. 수신 shuffle local B/applied는 331.71 → 331.73였다. [paired run ID와 수치](../runs/e2/derived/pairs.csv)
- 4,700 events/s, baseline → cpu. 최대 subtask 평균 keyed Busy는 954.3 → 952.0 ms/s였다. 실사용 CPU-s/백만 applied의 seed별 변화율 중앙값은 -0.20%였다. 범위는 -0.57~+0.57%였다. parse/keyed/Writer BP 중앙값은 0.0/0.0/0.0 → 0.0/0.0/0.0 ms/s였다. 수신 shuffle local B/applied는 331.71 → 331.72였다. [paired run ID와 수치](../runs/e2/derived/pairs.csv)
- 공통 상한 4,700 events/s 내에서 장기 불안정 상단을 확보하지 못한 경우 최대 capacity와 CPU 증설 대비 최대 capacity 개선율은 N/A로 남겼다. 전체 P=2의 4,700과 both의 3,700 초과는 장기 미배정이다. 기준군의 높은 Busy와 targeted의 감소는 단일 keyed subtask의 여유 차이를 보여주며 포화 경계의 이동은 미확인이다. [capacity 및 세 반복 범위](../runs/e2/derived/capacity.csv) · [capacity 그래프](../runs/e2/derived/capacity.svg)
- 신규 장기 정상 구간 최저 가용 RAM은 WSL 5.78 GiB, Windows 3.44 GiB였다. 실행 중 Kafka 최대는 287.40 MiB였다. [run별 자원과 정리](../runs/e2/derived/run-index.csv)

발행 전 자원 기준 미달은 2회다. `python3 scripts/e2_report.py`로 CPU·P 비교표와 그래프를 재생성한다. [20261126t104224z-da7100](../runs/confirmation/20261126t104224z-da7100/manifest.json) · [20261126t110539z-494a4b](../runs/confirmation/20261126t110539z-494a4b/manifest.json) · [E2 보고서](../runs/e2/derived/report.md)

## E3 · Hot Key와 subtask 부하 · PASS

2026-11-26~27 KST. 탐색 1회와 장기 15회가 유효했다. 장기는 안정 14회와 유효 불안정 1회다. 50%·P=4의 300초 반복은 NOT RUN이다. [프로토콜](HOT-KEY-PROTOCOL.md) · [확증 일지](../runs/e3/confirmation.jsonl)

Flink 1.20.5, Kafka connector 3.4.0-1.20, broker 3.9.1, JDK 17, Docker Desktop 29.4.0/cgroup v2로 실행했다. TM 1개, `cpu.max=200000 100000`, 3 GiB, cpuset 0–11, 고정 JVM/GC, 8 slots 중 4점유, maxParallelism=128과 chaining 해제를 확인했다. Source/Parse P=4, Writer/Committer P=1이었다. keyed P=2/4에서 edge는 각각 FORWARD → HASH → REBALANCE → FORWARD로 같았다. 정상 구간 TM 실사용은 1.151–1.211코어였다. [자원·graph·배치 검증](../runs/e3/derived/evidence.json)

Kafka 파티션별 실제 ACK는 장기 전체에서 587.493–587.507 events/s, 최대 CV는 0.00000284였다. 파티션은 key와 독립인 event ID modulo 8로 나눴다. Source 네 subtask가 각각 파티션 두 개를 읽었고, Source 출력률 최대 CV는 0.0000183이었다. Flink key-group 94에는 key 0·194·411·446이 함께 매핑됐다. key 0의 실제 처리 위치는 P=2의 subtask 1, P=4의 subtask 2였다. key 0 보유 subtask에는 각각 다른 키 500개와 240개가 배정됐다. 모든 실행에서 소유권은 run 동안 유지됐으며 재시작은 0회였다. [실제 key histogram](../runs/e3/derived/keys.svg) · [key별 매핑](../runs/e3/derived/keys.csv) · [partition·소유권](../runs/e3/derived/partitions.csv) · [Source 차트](../runs/e3/derived/source-subtasks.svg)

| 분포 · keyed P | 안정/유효 | key 0 ACK | key 0 보유 subtask 입력 | keyed 입력 CV | 최대 평균 keyed Busy (ms/s) | 처리 p99 (ms) | read backlog (건) |
|---|---:|---:|---:|---:|---:|---:|---:|
| 균등 · 2 | 2/3 | 0.101% | 48.96% | 0.021 | 489.05 | 193 | 19.08 |
| 균등 · 4 | 3/3 | 0.101% | 23.54% | 0.052 | 271.85 | 193 | 17.81 |
| 50% · 2 | 3/3 | 49.98% | 74.48% | 0.490 | 709.25 | 216 | 16.39 |
| 80% · 2 | 3/3 | 79.98% | 89.83% | 0.797 | 848.60 | 203 | 18.93 |
| 80% · 4 | 3/3 | 79.98% | 84.69% | 1.379 | 806.15 | 192 | 17.97 |

표는 장기 유효 3회에서 각 run의 정상 구간 지표를 먼저 계산한 뒤 구한 셀 중앙값이다. P=2→4에서 최대 평균 Busy의 seed별 감소폭 중앙값은 균등 219.32 ms/s, 80% 41.92 ms/s였다. 80%에서는 key 0이 한 subtask에 유지됐고 그 subtask에 함께 배정된 다른 키의 양이 줄었다. 장기 전체 적용률 범위는 4,699.695–4,700.626 events/s다. Source·Parse·Keyed·Writer의 subtask별 평균 BP 최댓값은 모든 run에서 0 ms/s였고, read backlog 기울기는 −0.036~+0.004 events/s였다. 80% 두 P 모두 세 번 안정 처리했다. 이 부하에서 작업 집중은 확인됐고 반복된 keyed capacity 제한은 관측되지 않았다. 최대 지속 capacity는 N/A다. [subtask별 입력·Busy·BP](../runs/e3/derived/keyed-subtasks.svg) · [불균형](../runs/e3/derived/imbalance.svg) · [P 증가 효과](../runs/e3/derived/parallelism.svg) · [처리량](../runs/e3/derived/throughput.svg) · [처리·가시성 p50/p95/p99](../runs/e3/derived/latency.svg) · [backlog·committed lag](../runs/e3/derived/backlog.svg)

균등·P=2·seed 43 `20261126t163350z-5eb5e4`에서 발행 약 6.4초 전, Source 초기 배치 중 첫 checkpoint 트리거가 실패했다. 이후 정상 구간 checkpoint 10회 완료, 전체 결과 정합성 통과, read backlog 기울기 −0.021 events/s였다. 공통 판정은 run 전체 checkpoint 실패 0회를 요구해 VALID_UNSTABLE을 유지했다. 유효 자료로 같이 공개했고 교체 실행은 0회다. [해당 원본](../runs/confirmation/20261126t163350z-5eb5e4/manifest.json) · [Flink 로그](../runs/confirmation/20261126t163350z-5eb5e4/raw/compose.log)

80%·keyed P=2/4의 실제 ACK/s 중앙값과 범위는 각각 4,700.003 [4,699.957–4,700.037], 4,699.990 [4,699.960–4,700.000]이다. E4는 이 부하와 같은 source/sink P 및 CPU quota를 사용한다. `python3 scripts/e3_report.py --regenerate`로 자료를 재생성한다. [E4 기준 run](../runs/e3/derived/evidence.json) · [E3 보고서](../runs/e3/derived/report.md)

## E4 · Salting과 Local-Global 집계 · PASS

2026-11-27 KST. 네 Kafka/Flink fixture와 장기 12회를 검증했다. 안정 10회, 유효 불안정 2회다. 총 22,560,000건에 대응하는 최종 974,080행 전수 검사에서 오류는 0건이었다. 네 구조는 같은 새 JAR로 측정했다. [프로토콜](AGGREGATION-PROTOCOL.md) · [실행 일지](../runs/e4/campaign.jsonl) · [E4 보고서](../runs/e4/derived/report.md)

### 실제 graph와 정확성

Flink 1.20.5, TM 1개·실효 quota 2코어·3 GiB, 8 slots 중 4점유, maxParallelism 128, chaining 해제, Source/Parse P=4, Writer/Committer P=1을 확인했다. A와 B는 원래 key HASH 집계 P=2/4다. C는 (key,salt) HASH → partial P=4 → 원래 key HASH → merge P=2다. D는 Parse에서 FORWARD → subtask-local partial P=4 → 원래 key HASH → merge P=2다. C/D의 정상 경로는 창 종료 시 count/sum/check delta 1개를 보내고 삭제한다. D의 checkpoint는 열린 버킷을 snapshot한다. 원본당 65,536 rounds, 5초 창과 watermark, Kafka 8+8 partitions, 128 B, seed별 입력 명세를 유지했다. [실제 edge별 계수](../runs/e4/derived/edges.csv) · [계측 경계](METRICS.md#e4의-원본-처리와-부분-집계-비용)

네 Kafka/Flink 유한 fixture가 본 부하 이전에 통과했다. 각 307건 중 300건 적용, 고의 late 7건 거부, 최종 11개 key/window의 누락·추가·중복·값 불일치 0건이었다. 균등·집중 블록, 경계 ±1 ms와 같은 시각, 음수·순서역전·빈 창을 검사했다. Partition 7은 빈 split이며 6은 입력을 일시 정지했다. D에서 세 local subtask의 watermark가 10,999 ms이고 global이 4,000 ms일 때 예외 원본 5건이 global에서 수용됐다. terminal watermark에서 마지막 [30,000, 35,000) ms 창도 확인했다. 본 부하는 독립 Java 참조기로 원본 전체를 재계산했고 late·예외 수용은 모두 0건이었다. [네 fixture와 run ID](../runs/e4/derived/fixtures.csv) · [D watermark와 수용 계수](../runs/fixture/20261127t035426z-85f2ff/raw/straggler-progress.json) · [본 부하 전수 대조](../runs/e4/derived/runs.csv)

### 같은 actual input에서의 비용

정상 구간은 300초이며 actual ACK는 4,699.957–4,700.083 events/s다. 동일 seed의 18쌍 모두 상대 차이 ≤0.00206%였고, epoch를 정규화한 참조 결과가 일치했다. 표는 각 run을 먼저 계산한 후의 세 seed 중앙값이다. Busy는 원본을 처리하는 단계에서 가장 바쁜 subtask의 평균이다. [짝별 actual과 run ID](../runs/e4/derived/pairs.csv) · [중앙값 및 범위](../runs/e4/derived/cells.csv)

|군|안정/유효|적용 events/s|최대 Busy ms/s|적용 / 가시성 p99 ms|TM CPU-s/백만 원본|HASH B/원본|full checkpoint KiB|
|---|---:|---:|---:|---:|---:|---:|---:|
|A 기존 P2|3/3|4,700.00|866.00|203 / 1,430|249.67|184.11|66.05|
|B 기존 P4|2/3|4,700.30|818.23|187 / 1,439|253.06|184.22|57.82|
|C salted partial|2/3|4,699.84|436.93|192 / 1,500|251.38|191.76|154.18|
|D local partial|3/3|4,700.10|245.47|182 / 1,491|250.02|7.38|107.50|

C의 hot key는 salt 4개가 실제 subtask 2와 3에 두 개씩 모였다. D는 원본을 상류 네 subtask에서 처리했다. C/D가 내보낸 partial은 각각 560.16/560.08 records/s였다. D의 HASH records/원본은 0.119, A는 1.000이었다. 다만 D의 첫 FORWARD도 직렬화·전송된다. 전체 edge의 local B/원본은 A 331.90, D 339.25였고 remote는 모두 0 B였다. D에서 원본 작업 집중과 HASH 전송량이 줄었지만 TM CPU 절감은 관측되지 않았고 full checkpoint와 최종 가시성 p99는 커졌다. 초당 처리량은 공통 입력 수준이었다. [salt별 실측](../runs/e4/derived/hot-salts.csv) · [subtask 입력·Busy·BP·활성 상태](../runs/e4/derived/subtasks.svg) · [CPU·shuffle·flush](../runs/e4/derived/cost.svg) · [지연 분포](../runs/e4/derived/latency.svg) · [checkpoint·메모리](../runs/e4/derived/state.svg)

모든 run이 정상 구간 checkpoint 10회를 완료했다. B/C seed 42 두 건은 발행 전 각각 약 8.1초/6.1초에 Source 초기 배치 중 checkpoint 트리거가 한 번 실패해 유효 불안정으로 유지했다. 반복 교체는 0회다. A/D는 이 부하에서 3/3 안정 하한을 확보했다. B/C는 같은 기준의 3/3 하한이 N/A다. E3의 시험 상한에서 집중군 포화가 반복되지 않아 variant별 최대 capacity 탐색은 사전 배정에서 제외했다. 최대 capacity·속도 향상 배수, 직접 state 메모리, incremental checkpoint와 flush/merge 단독 CPU는 N/A다. [B 원본 로그](../runs/confirmation/20261127t044456z-b98d97/raw/compose.log) · [C 원본 로그](../runs/confirmation/20261127t043714z-b644e0/raw/compose.log) · [처리량·안정](../runs/e4/derived/throughput.svg)

첫 C run의 VM 총 RAM은 E3와 4,096 B 차이가 났다. E4 fixture 4회와 본 측정의 VM 총 RAM은 모두 10,429,935,616 B였다. 감사 수정 기록에서 원래 계획과 변경 해시를 대조했다. `python3 scripts/e4_report.py --regenerate`로 결과를 다시 계산한다. [실험 계획](../runs/e4/plan.json) · [호스트 감사](../runs/e4/host-audit.json)

## Smoke와 pilot

2026-11-25 KST. 종단 정합성, 입출력 여유, TM quota, subtask 계측과 과부하 판정을 확인했다. 12개 manifest의 raw 299개 파일을 해시 대조했다. [공통 판정](PILOT-PROTOCOL.md) · [지표 사전](METRICS.md)

입력은 정상 구간 Kafka ACK/s, 처리는 rawApplied 카운터의 경계 차분이다. checkpoint 열은 정상 구간 완료 수와 전체 실패 수다. 모든 점은 독립 1회다.

| 조건 · run ID | 실제 입력 / 처리 (events/s) | TM 사용 코어 | checkpoint 완료 / 실패 | run 상태 · 사후 결과 |
|---|---:|---:|---:|---|
| 저부하 P=8 / quota 2 [20261125t140101z-ffa381](../runs/smoke/20261125t140101z-ffa381/) | 120.00 / 119.94 | 0.263 | 2 / 0 | 재분석 VALID_STABLE · 7,800 원본, 409행 일치 |
| relay P=8 / quota 2 [20261125t140400z-71bef5](../runs/pilot/20261125t140400z-71bef5/) | 6,000.02 / 6,002.43 | 0.398 | 3 / 0 | VALID_STABLE · 750,000 원본 payload 일치 |
| broker-only [20261125t140726z-44173d](../runs/pilot/20261125t140726z-44173d/) | 6,000.08 / N/A | N/A | N/A | VALID_STABLE · 750,000 원본 ACK/LEO 일치 |
| relay P=1 / quota 2 [20261125t141007z-0a3898](../runs/pilot/20261125t141007z-0a3898/) | 5,999.78 / 5,999.96 | 0.148 | 3 / 0 | VALID_STABLE · 750,000 원본 payload 일치 |
| P=4 / quota 2 [20261125t141331z-2cf898](../runs/pilot/20261125t141331z-2cf898/) | 4,199.80 / 4,200.70 | 1.118 | 3 / 0 | VALID_STABLE · 525,000 원본, 25,789행 일치 |
| P=4 / quota 4 [20261125t141634z-a3373a](../runs/pilot/20261125t141634z-a3373a/) | 4,200.01 / 4,197.99 | 1.102 | 3 / 0 | VALID_STABLE · 525,000 원본, 25,789행 일치 |
| P=4 / quota 1 [20261125t141938z-596955](../runs/pilot/20261125t141938z-596955/) | 4,199.93 / 4,228.29 | 1.000 | 3 / 0 | VALID_UNSTABLE · 525,000 원본, 25,789행 일치 |
| P=4 / quota 1, 상한 재검증 [20261125t142741z-1cb96b](../runs/pilot/20261125t142741z-1cb96b/) | 4,699.92 / 4,488.14 | 1.000 | 3 / 0 | VALID_UNSTABLE · 587,500 원본, 25,815행 일치 |

- 4,200 조건의 세 run은 배포 JAR·소스 SHA-256, graph nodes, P, TM 메모리 3 GiB, cpuset 0–11이 일치했다. `cpu.max` quota는 100000/200000/400000 µs, period는 모두 100000 µs였다. TM 로그의 G1 및 APC=2를 확인했다.
- quota 2의 읽기 backlog는 약 14~52건이고 커밋 lag는 3,629~109,040건이었다. quota 1의 닫힌 window 잔여는 +128.92 events/s, 첫/끝 평균 차이 +8,202건이었다. 적용/입력은 1.007이었다. keyed busy의 4개 subtask별 평균은 quota 2에서 234/213/205/220 ms/s, quota 1에서 957/914/888/956 ms/s였다. quota 1 max BP는 source 999, parse 996, keyed 0 ms/s, TM throttle은 약 10회/s였다. [quota 2 시계열](../runs/pilot/20261125t141331z-2cf898/derived/series.csv) · [quota 1 subtask](../runs/pilot/20261125t141938z-596955/derived/subtasks.csv)
- 상한 재검증에서 적용/입력은 0.955, 읽기 backlog 기울기는 +238.43 events/s, ACK−applied는 +210.41 events/s였다. tail 종료 11.73초 뒤 job이 FINISHED였고 전수 정답을 확인했다. [요약](../runs/pilot/20261125t142741z-1cb96b/derived/summary.json) · [시계열 그래프](../runs/pilot/20261125t142741z-1cb96b/derived/run.svg)
- quota 2의 처리 지연 p50/p95/p99는 92/168/194 ms (n=401), window-to-visibility는 1,380/1,467/1,503 ms (n=18,432)였다. quota 1의 같은 지표는 4,237/8,588/9,573 ms와 6,250/10,954/11,547 ms였다. [quota 2 요약](../runs/pilot/20261125t141331z-2cf898/derived/summary.json) · [quota 1 요약](../runs/pilot/20261125t141938z-596955/derived/summary.json)
- E4 계측은 quota 2에서 active key-window 1,024~1,236개, 완료 snapshot full/persisted 73,492/73,492 B, parse→keyed HASH 수신 local 69.65 MB / 378,059 records, remote 0 B를 확인했다. 직접 live-state bytes와 incremental checkpoint는 N/A다. [checkpoint 상세](../runs/pilot/20261125t141331z-2cf898/raw/checkpoint-latest-detail.json) · [subtask CSV](../runs/pilot/20261125t141331z-2cf898/derived/subtasks.csv)
- 세 입출력 대조의 최저 실제 5,999.78 ÷ 1.25 = 4,799.82 events/s로 검산했다. 공통 목표 상한은 **4,700 events/s**다. 채택 조합은 **C0/C1=2/4, P=1/2/4/8, rounds=65,536**이다. 탐색 후보는 **1,050/2,100/4,200/4,700 events/s**다. 본 확증은 90/300/10초와 별도 drain, seed 41/42/43 독립 3회, 최고 3/3 안정 시험점 기준을 적용한다. [시작 조건](DESIGN.md#e1-시작-조건)

```bash
bash scripts/build.sh
python3 -m unittest discover -s tests -v
python3 -m py_compile scripts/*.py
bash -n scripts/build.sh

python3 scripts/run.py --phase smoke --scenario finite-p8 --cpu 2 \
  --source-p 8 --keyed-p 8 --sink-p 8 --rate 120 --warm 15 --measure 45 --tail 5 \
  --keys 32 --hot 800000 --rounds 65536 --latency-sample 16
python3 scripts/analyze.py runs/smoke/20261125t140101z-ffa381
python3 scripts/run.py --phase pilot --scenario relay-p8 --mode relay --cpu 2 \
  --source-p 8 --keyed-p 8 --sink-p 8 --rate 6000
python3 scripts/run.py --phase pilot --scenario broker-only --mode producer --cpu 2 --rate 6000
python3 scripts/run.py --phase pilot --scenario relay-p1 --mode relay --cpu 2 \
  --source-p 1 --keyed-p 1 --sink-p 1 --rate 6000
for quota in 2 4 1; do
  python3 scripts/run.py --phase pilot --scenario "quota-$quota" --cpu "$quota" --rate 4200
done
python3 scripts/run.py --phase pilot --scenario quota-1-overload --cpu 1 --rate 4700
python3 scripts/run.py --phase pilot --scenario quota-1-overload-retry --cpu 1 --rate 4700
```

- smoke 기동 전 실패 `20261125t134805z-3274e7`와 `20261125t135216z-0f6193`는 각각 Windows 출력 인코딩과 Flink JVM 옵션 전달 오류로 exit 1이었다. 둘 다 발행 0건이다. Windows 인코딩을 명시하고 TM 환경변수로 옵션을 전달했다.
- 첫 종단 `20261125t135422z-635aae`는 6,000건·315행이 일치했으나 offset metric ID와 stale dump 문제로 exit 1이었다. 다음 smoke `20261125t140101z-ffa381`는 gauge가 다른 subtask에 등록된 경우를 놓쳐 최초 수집이 exit 1이었다. 원본과 manifest를 보존하고 봉인된 TM dump 시각으로 파생물을 재생성해 VALID_STABLE을 확인했다. 이후 pilot 수집기는 실제 gauge endpoint를 탐색했다.
- `20261125t142432z-0baa0c`는 ID 1,216에서 초기 발행 deadline을 넘겨 exit 1이었다. 원본을 보존하고 발행 중단, Flink cancel, 프로젝트 자원 정리를 확인했다. warm-up 첫 3초에 한해 1초 deadline을 허용하고 producer 실패를 observer에 바로 전달하도록 수정했다. 정상 구간의 150 ms와 in-flight 상한은 유지했다. 수정 전 4,200 비교는 같은 빌드로 실행했다. 수정 후 상한 검증은 별도 pilot으로 기록했다.
- 정상과 유효 과부하 pilot은 exit 0이다. 프로젝트의 Compose 컨테이너·volume·network 및 checkpoint 파일이 정리됐고 기존 PostgreSQL이 실행 중임을 조회했다. 12개 manifest에 봉인된 원본 299개 파일의 해시를 대조했다. 유효 요약 8건의 재생성은 모두 exit 0이며 판정이 일치했다. 최저 가용 WSL/Windows RAM은 5.76/3.84 GiB, 활성 Kafka 최대 디스크는 210.4 MiB였다. WSL 수집·조회 CPU의 run별 정상 평균 중 최대는 0.095코어 상당이었다.

## 환경 및 런타임 probe

2026-11-25 KST. WSL2와 Docker Desktop에서 고정 Flink 및 Kafka 이미지의 기동, 실제 graph 및 REST 지표, Kafka 송수신 및 end offset을 확인했다. 별도 격리 probe의 원본 출력이다. [호스트와 이미지](DESIGN.md#호스트에-맞춘-실행-단위)

| 실행 ID (KST 종료 시각, 분 단위) | 결과·원본 |
|---|---|
| flink-01 (21:34) | exit 1. JM/TM 스크립트 실행 뒤 REST 준비 확인 실패. [입력](../evidence/environment-probes/20261125T122053Z/flink-probe-01.sh) · [원본](../evidence/environment-probes/20261125T122053Z/flink-01.log) |
| kafka-01 (21:35) | exit 0. loopback broker 기동·송수신·offset 조회. [입력](../evidence/environment-probes/20261125T122053Z/kafka-probe.sh) · [원본](../evidence/environment-probes/20261125T122053Z/kafka-01.log) |
| flink-02 (21:37) | exit 1. loopback 바인딩 추가 후 진단 로그에서 JM이 동적 옵션을 host/webui 위치 인수로 파싱한 오류, 격리된 hostname 해석 실패 확인. [입력](../evidence/environment-probes/20261125T122053Z/flink-probe-02.sh) · [원본](../evidence/environment-probes/20261125T122053Z/flink-02.log) |
| flink-03 (21:40) | exit 1. `start localhost 8081`과 컨테이너 hostname을 명시해 기동 해결. P=1 JobID 9a614204f6b1c8312b5453bb18541511, checkpoint 완료 후 첫 metrics 목록에서 ID 선택 실패. [입력](../evidence/environment-probes/20261125T122053Z/flink-probe-03.sh) · [원본](../evidence/environment-probes/20261125T122053Z/flink-03.log) |
| flink-04 (21:42) | exit 0. 서버가 metric catalog를 게시할 때까지 재조회. P=1 JobID 53daff035e4e81a05a40e1722ad7630b, P=2 JobID 6d0ae553ba037b9fd9b7e953a4b295bc. [입력](../evidence/environment-probes/20261125T122053Z/flink-probe.sh) · [원본 REST 응답](../evidence/environment-probes/20261125T122053Z/flink-04.log) |

저장소 루트에서 위 고정 이미지가 로컬에 있을 때 아래 명령으로 최종 probe를 재현한다. 출력은 stdout이며 기존 증거를 덮어쓰지 않는다. 컨테이너에 호스트 경로를 마운트하지 않고, 모든 자식 프로세스는 해당 컨테이너 종료와 함께 회수한다.

```bash
probe_dir=evidence/environment-probes/20261125T122053Z
flink_image=flink@sha256:a1e5082748388267468d8febe52b22c50f13231d7796be98a6d040cd151dccfd
kafka_image=apache/kafka@sha256:5862db4a63a6dd7d46fd14771b10a1b39e069c2c47f17d8e4640f960720a0ead
docker run --pull=never --rm -i --label org.flink-parallelism.probe=environment \
  --hostname localhost --network none --cpus 1 --memory 3g --memory-swap 3g \
  --pids-limit 256 --security-opt no-new-privileges --entrypoint timeout \
  "$flink_image" 150 bash -s < "$probe_dir/flink-probe.sh"
docker run --pull=never --rm -i --label org.flink-parallelism.probe=environment \
  --network none --cpus 1 --memory 1g --memory-swap 1g --pids-limit 192 \
  --security-opt no-new-privileges -e 'KAFKA_HEAP_OPTS=-Xms256m -Xmx256m' \
  --entrypoint timeout "$kafka_image" 90 bash -s < "$probe_dir/kafka-probe.sh"
docker ps -aq --filter label=org.flink-parallelism.probe=environment
```
