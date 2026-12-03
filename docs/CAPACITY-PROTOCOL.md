# E1 · 전체 Parallelism과 안정 처리량

첫 E1 발행 전에 정한 계획이다. 고정 workload·자원·실험 예산은 [설계](DESIGN.md), 정상 구간과 판정식은 [공통 판정 기준](PILOT-PROTOCOL.md)과 [지표 사전](METRICS.md)을 적용한다.

## 조건과 반복

- 전체 P가 증가하면 원본 처리가 병렬화되어 지속 처리량이 증가할 수 있다. 고정 CPU quota 또는 다른 병목에 닿으면 증가폭이 작아질 수 있다. P와 목표 입력률을 바꾸고 TM 1개, 8 slots, quota 2코어 상당, 3 GiB, JVM 설정과 cpuset, 8/8 Kafka partitions, 균등 1,024 key, 128 B, 65,536 rounds, window·checkpoint·정답을 유지한다. Source, parse, keyed-window, sink Writer 및 Committer의 P를 함께 변경한다.
- 탐색은 seed 41과 30/90/5초다. P=1/2/4/8 각각 2,100 events/s에서 시작한다. 안정이면 4,200, 불안정이면 1,050 events/s를 실행한다. 최초 점이 무효이면 부하 방향을 판단할 수 없으므로 보수적으로 1,050을 시도하되 해당 최초 점은 무효로 남긴다. 두 차례 모두 P 순서를 별도로 섞는다. 같은 P의 서로 다른 부하에는 새 스택·job·state·offset을 사용한다.
- P별 가장 높은 유효 안정 탐색점에서 90/300/10초를 seed 41/42/43으로 별도 확증한다. 안정 탐색점이 없으면 해당 P의 장기 셀은 미배정이다. 대표 과부하 셀은 다음 문단의 규칙으로 정한다. 장기 셀과 seed 블록별 순서를 첫 장기 발행 전에 `runs/e1/confirmation-plan.json`에 봉인한다. 무효와 혼재를 원래 시도와 함께 보존한다.
- 대표 P0는 확장 가능한 인접 쌍 중 pilot의 입출력 대조 및 E1의 병목 위치 정황을 만족하는 가장 작은 P다. 우선 같은 rate에서 기준 P가 불안정하고 다음 P가 안정인 점을 찾는다. 후보 중 기준 P의 최초 상위 불안정 시험점을 사용한다. 경계가 미관측이면 기준 P의 4,200 탐색이 안정이면서 아래의 keyed 포화 패턴을 만족하고 심각한 입출력 포화 정황이 없을 때 4,700을 상단 검증 후보로 삼는다. 패턴을 충족하는 P쌍이 없으면 대표 상단 셀은 미배정이고 E2 결정은 보류한다.
- 진단 패턴은 정상 구간에서 가장 바쁜 keyed subtask의 평균 Busy ≥800 ms/s, source 또는 parse의 가장 높은 subtask 평균 BP ≥100 ms/s, keyed/Writer/Committer 각각의 최대 subtask 평균 BP <100 ms/s다. P0의 원래 CPU 사용과 throttle, output 진척, 배치, task별 Busy/BP, broker/client 여유 및 pilot relay와 함께 해석한다. 이 진단 기준은 안정 판정을 바꾸지 않는다. keyed BP나 sink 정체·broker/client 포화가 지속되면 같은 P의 대조 없이 keyed 단독 병목으로 귀속하는 것을 보류한다.
- 기동 전 pilot 원본 해시, 실행 JAR, 실제 Docker 엔진 및 Windows/WSL 여유를 확인한다. E1 배정은 짧은 8회와 장기 최대 15회다. 예비 3회는 pilot에 사용했다. 실행 timeout 합계 최대 190분이며, 개별 timeout은 탐색 300초, 장기 600초, drain 90초다. 디스크·RAM·swap·OOM 중단과 run 전용 정리는 공통 runner를 사용한다. 자원 보호·정리 실패는 판단 가능한 원인을 확인할 때까지 캠페인을 멈춘다.

## 보고와 E2 기준 조건

- capacity는 같은 목표의 3/3 안정 cell에서 ACK/s 중앙값과 최솟값·최댓값이다. 바로 다음 장기 조건이 3/3 불안정이면 그 actual 범위와 함께 경계를 적는다. 짧은 상위 관측, 상위 미관측, 확증 혼재와 무효를 표에서 구별한다. 3/3 안정점이 있고 장기 상단이 없으면 하한만 낸다. 장기 양쪽 경계가 있는 비교에서만 speedup, 증분 개선율과 병렬성 효율을 낸다.
- ACK/s·rawApplied/s·최종 가시 원본/s와 집계 행/s를 구분한다. Kafka read backlog·committed lag·ACK−applied·닫힌 window 잔여, TM 실사용 CPU/스로틀, vertex별 Busy/BP 시계열과 요약을 run ID에 연결한다. 판정 지표가 누락된 시도 및 미발행 시도도 따로 남긴다.
- E2의 조건은 E1 결과에서 병목 후보와 P0/P1을 확인하고 C0/C1=2/4를 사용한다. 공통 부하는 기준 안정점의 약 80% 이하에서 100 events/s 단위로 내리고, 높은 부하는 대표 장기 상단을 우선한다. 대상 외 P를 P0로 고정하고 전체 P1 조건과 비교한다.
