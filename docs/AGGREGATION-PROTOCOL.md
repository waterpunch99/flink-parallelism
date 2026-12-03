# E4 · Salting과 Local-Global 집계

기준 부하는 [E3의 80% 집중 조건 장기 6회](../runs/e3/derived/evidence.json)에서 정했다. 동일 부하에서 작업을 분산하면 최대 subtask busy가 줄어들 수 있고 추가 병합·직렬화·상태는 CPU와 가시성 지연을 높일 수 있다. P 이외의 구조 차이는 아래와 같다.

|군|Parse 이후 graph (P)|원본과 partial 경계|
|---|---|---|
|A/B|HASH keyed-window(2/4) → Writer(1)|원래 key, 5초 창마다 최종 1행|
|C|HASH salted-partial(4) → HASH global-merge(2) → Writer(1)|event ID 고정 해시 하위 2비트, (key,salt)마다 창 종료 시 44 B delta. 실제 salt 충돌 포함|
|D|FORWARD local-partial(4) → HASH global-merge(2) → Writer(1)|상류 subtask 내 key/window별 44 B delta. 열린 버킷은 checkpoint용 operator ListState에 저장|

원본 1건마다 기존 65,536 rounds를 적용하고 merge는 count/sum/check만 더한다. 부분은 창의 마지막 ms를 timestamp로 싣고 watermark 전에 전송한 뒤 삭제한다. source split별 1초 지연, 200 ms watermark, 자동 idle 제외 없음, terminal watermark 및 0 allowed lateness를 유지한다. 성능 입력은 jitter 0–100 ms이고 late 0건을 요구한다. 고의 late는 모든 경로의 watermark가 경계를 지난 뒤 주입한다.

부하 전 실제 Kafka/Flink 네 그래프에서 유한 fixture를 전수 검사한다. 빈 split 및 일시 정지 후 재개, 균등 및 집중 key 구간, 음수·같은 시각·경계 전후·순서역전·빈 창·마지막 창, 명시적 late 거부와 원본 총계, 유일한 최종행의 전체 집합 및 count/sum/check를 독립 계산과 대조한다. fixture는 본 실험에서 제외한다.

본 실험은 seed 41/42/43 블록 안의 A/B/C/D 순서를 seed로 셔플한 신규 장기 12회다. [Hot Key 비교 조건](HOT-KEY-PROTOCOL.md)와 동일한 80%·4,700 events/s·TM quota 2·Source/Parse P4·Writer/Committer P1, 정상 구간 300초와 [공통 판정 기준](PILOT-PROTOCOL.md)을 적용한다. 정상 구간 actual 차이가 seed 내 2%를 넘으면 비교에서 제외한다. 변경된 JAR로 A/B도 새로 측정한다. E3의 입력 상한에서 반복 포화가 관측되지 않아 variant별 최대 capacity와 salt 개수는 탐색 범위에서 제외했다. 안정 run은 해당 부하 처리의 근거다.

각 run 발행 전 호스트 자원 기준, 5초 안전 검사, 고유 프로젝트 정리, 90초 drain을 유지한다. 장기 run당 600초, 장기 12회 합계 최대 120분, 공통 85회/14시간과 디스크 상한도 적용한다. 정확성 실패·무효 run은 원본과 사유를 보존하고 중단한다. 유효 불안정 run은 교체하지 않는다. 처리·가시성 p50/p95/p99, subtask별 busy/BP/입력률, TM cgroup CPU·메모리, 활성 버킷 수·full checkpoint 크기/시간, edge별 local/remote bytes·records의 초당/원본당 비율을 비교한다. 단일 TM remote와 forward 전송을 구분한다. 연산자별 CPU·직접 state bytes·incremental checkpoint·flush 단독 CPU는 N/A이며 partial 출력 수/merge 입력률과 busy를 proxy로 사용한다.

2026-11-27 확인. Flink 1.20.5의 watermark 전달과 operator state snapshot API를 사용한다. [AbstractStreamOperator](https://github.com/apache/flink/blob/release-1.20.5/flink-streaming-java/src/main/java/org/apache/flink/streaming/api/operators/AbstractStreamOperator.java)

D에서 local watermark만 지난 원본은 32 B 예외 레코드로 보내고 global watermark에서 수용 여부를 결정한다. local 창을 다시 열거나 원본 작업을 두 번 수행하지 않는다. 수용되면 merge에서 원본 연산과 latency 계측을 한 번 수행한다. fixture가 비어 있는 partition 7과 느린 partition 6을 두고 이 경로를 검증한다. 본 실험은 모든 입력이 허용 jitter 안에 있으므로 종료 계수에서 예외 수용·late를 따로 확인한다.
