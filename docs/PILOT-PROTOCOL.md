# Smoke·pilot 프로토콜

Smoke는 종단 정확성을 확인하고 pilot은 입출력 여유와 안정성 기준을 검증한다. 자원 한도는 [실험 설계](DESIGN.md), 실제 설정과 실행 상태는 run별 manifest에 기록한다.

- 가설. 같은 P에서 TM quota를 줄이면 집계의 Busy/CPU와 앞 vertex로 전파되는 BP가 커지고, 실제 ACK를 유지하는 동안 처리 완료율이 떨어져 대기가 증가할 수 있다. 입출력 대조가 높은 rate에서 안정하면 관측한 범위의 공통 의존 경로에 여유가 있다.
- 기능 smoke는 P=8, 8 partitions, 낮은 rate에서 각 결과 행과 terminal drain을 대조한다. 기능 구간의 checkpoint는 완료 1회 이상을 기대한다.
- Quota pilot은 균등 분포, 1,024 keys, 128 B, seed 41, 전체 P=4와 동일 입력률·rounds에서 quota 1/2/4만 바꾼다. 90초 정상 구간의 CPU, lag 및 안정성을 비교한다.
- producer→Kafka, relay의 P=1 및 P=8을 별도 실행한다. 두 relay는 per-event mixer와 keyed-state 비용을 제거하고 payload 왕복과 원본 수를 대조한다. 채택 부하 상한은 확인한 세 대조의 최소 actual에 1.25 여유를 반영한다.
- 판정은 목표 대비 실제 입력률 ±5%, 적용률/실제 입력률 ≥0.99, 정상 90초 checkpoint 2회 이상, 실패 0, post-drain 정답과 추세를 사용한다. 설정·계측·정답 오류는 제외하고, 처리 불안정은 보존한다. 종료 시 상한과 측정 후보를 설계에 기록한다.

## 성능 pilot 입력점

| 조건 | 설정 |
|---|---|
| broker-only | 6,000 events/s, 128 B, seed 41 |
| relay P=1, P=8 | 6,000 events/s, 모두 같은 P, TM quota 2, 128 B, seed 41 |
| quota 1/2/4 | 4,200 events/s, 모두 P=4, 65,536 혼합 rounds, 128 B, 균등 1,024 key, seed 41 |

성능 pilot 구간은 warm-up 30초, 정상 90초, tail 5초다. drain은 최대 90초다. quota 1에 입력과 적용의 차이가 생기되 범위 내 drain을 마칠 것으로 예상해 4,200을 택했다. 대조군은 이 부하 대비 1.25배인 5,250 events/s를 넘겨 시험한다. 입력 목표 미달, 발행 중단 또는 경로 과부하가 발생하면 관측값을 보존하고, 상한은 실제 통과한 대조에만 근거한다.

## 입출력 여유 판정

세 대조의 정상 구간 실제 ACK는 broker-only 6,000.08, relay P=1 5,999.78, relay P=8 6,000.02 events/s다. 두 relay는 750,000개 원본 payload를 전수 확인했고 정상 구간 완료 checkpoint 3개씩을 관측했다. 최저 실제 입력률 ÷ 1.25 = 4,799.82 events/s다. 실험 후보의 공통 상한을 100 events/s 단위로 내린 **4,700 events/s**로 고정한다. 다른 P 또는 이후 구조에서 source/sink 포화 징후가 생기면 같은 P의 별도 대조를 근거로 해석한다.

## 공통 판정 고정

- 짧은 탐색은 warm-up 30초, 정상 90초, tail 5초다. 장기 확증은 90/300/10초이며 최대 90초의 drain을 따로 기록한다. 측정은 둘 다 5초 간격과 정상 구간 경계이며 phase별 원본을 섞지 않는다.
- 실제 ACK가 목표 ±5%이며 applied/actual ≥0.99여야 한다. read backlog, ACK−applied, 닫힌 window 잔여의 정상 구간 전체 회귀 기울기는 각각 ≤max(1 event/s, actual×0.005)여야 한다. 첫/끝 60초 평균 차이는 ≤max(8 events, actual×1초)로 제한한다. 90초 탐색에서는 첫/끝 30초를 비교한다. committed lag는 checkpoint 진척의 보조 지표다.
- 완료 checkpoint는 정상 90초에 2회, 정상 300초에 6회 이상이어야 한다. 실패·재시작·늦게 폐기된 레코드가 없어야 하며 post-drain 전수 대조를 통과해야 한다. latency 표본은 분포로 제시한다.
- 정상 입력과 신뢰 가능한 원본으로 관측한 처리율·backlog·checkpoint 불안정은 VALID_UNSTABLE이다. 실제 입력 미달, 설정 또는 외부 경합, 필수 표본 95% 미만, 연속 누락 15초 초과 및 경계 계수 누락은 INVALID다. 정답 오류는 INVALID_CORRECTNESS, 안전/시간 중단은 ABORTED다. 원본과 원인을 보존한다.
- 핵심 확증 셀은 독립 seed 41/42/43으로 3회 수행한다. 같은 seed block 안의 조건 순서는 측정 전에 seed 기반으로 섞는다. 확증 capacity는 3/3 안정인 최고 시험점의 실제 입력률 중앙값 및 범위다. 바로 위 조건을 함께 보고하고, 포화 경계가 없으면 검증된 하한을 제시한다. 조건 간 동일 부하 효율 비교의 paired actual 차이는 ≤2%를 적용한다.

## 과부하 대조

Quota 1의 4,200 events/s는 닫힌 window 잔여가 증가해 VALID_UNSTABLE이었다. 적용률/실제 입력률은 1.007이고 read backlog 기울기는 음수였다. 4,700 events/s에서 같은 P·rounds·분포·seed로 과부하를 추가 확인했다. [Pilot 실측](STATUS.md#smoke와-pilot)

4,700 events/s의 첫 시도 `20261125t142432z-0baa0c`는 원본 ID 1,216에서 producer deadline을 넘었다. 시작 3초의 지연 한도를 1초로 설정하고 producer 실패를 observer에 즉시 전달하도록 수정한 뒤 같은 부하를 다시 확인했다. 이후 발행의 지연 한도는 150 ms다. P=1·2,100 events/s의 별도 pilot은 NOT RUN이다.
