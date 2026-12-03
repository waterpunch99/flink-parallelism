# E2 · CPU quota와 Operator Parallelism

E1에서 4,700 events/s의 keyed-window 최대 subtask 평균 Busy는 953.1–954.6 ms/s, TM 실사용은 1.057–1.060코어, source·parse·keyed·sink BP는 0 ms/s였다. 전체 P를 1에서 2로 높인 E1의 4,200 비교에서는 keyed Busy가 약 864에서 443 ms/s로 낮아졌다. keyed-window가 첫 포화 후보라는 가설을 시험한다. quota 증설은 단일 keyed task의 여유를 크게 늘리지 못할 수 있고, 같은 keyed P라면 전체 P 증가는 추가 subtask·shuffle 비용을 수반할 수 있다. 기존 broker-only 및 P=1/8 relay의 약 6,000 events/s 근거로 공통 상한 4,700을 유지한다. [E1 근거](STATUS.md#e1--전체-parallelism과-안정-처리량--pass) · [입출력 여유](PILOT-PROTOCOL.md#입출력-여유-판정)

| 조건 | TM quota (코어 상당) | Source / Parse / Keyed / Writer / Committer P |
|---|---:|---|
| baseline | 2 | 1 / 1 / 1 / 1 / 1 |
| targeted | 2 | 1 / 1 / 2 / 1 / 1 |
| cpu | 4 | 1 / 1 / 1 / 1 / 1 |
| both | 4 | 1 / 1 / 2 / 1 / 1 |
| all | 2 | 2 / 2 / 2 / 2 / 2 |

TM 1개, 슬롯 8개, 메모리 3 GiB, cpuset 0–11, JVM APC/G1·스레드 설정, chaining off, 기본 slot sharing, maxP 128, checkpoint·watermark, 8+8 Kafka partitions, payload 128 B, 균등 1,024 keys, 65,536 rounds, JAR·계측·판정 코드를 고정한다. P 증가 시 최대 P만큼 slot이 점유된다. targeted/both에서 unequal P인 keyed→Writer의 물리 partitioner 변경은 P 조작에 따른 교란으로 기록한다. 슬롯 배치와 edge, quota, cgroup 실측을 각각 검사한다. [설계](DESIGN.md) · [안정성·제외 기준](PILOT-PROTOCOL.md#공통-판정-고정)

- **짧은 점검 1회.** targeted, 4,700 events/s, seed 41, 30/90/5초. graph·capacity headroom의 사전 점검이다. 발행 전 실패, 안전·정리 실패 또는 정확성·계측·구성 오류가 있으면 일지를 남기고 원인을 확인한다.
- **공통 부하 15회.** E1 baseline의 3/3 안정 actual 최솟값의 80%를 100 단위로 내린 3,700 events/s에서 다섯 셀을 모두 90/300/10초, seed 41/42/43으로 실행한다. 같은 seed의 paired actual 차이 ≤2%인 안정 run끼리 CPU/P의 비용을 비교한다. 같은 안정 기준과 지연 분포를 제시한다. 절대 latency SLO는 이 프로젝트에 설정되어 있지 않다.
- **높은 부하 6회.** 4,700 events/s에서 targeted/cpu를 동일 장기 구간·세 seed로 검증한다. E1 baseline 4,700 및 전체 P=2의 4,200은 원본 봉인·환경·JAR·graph·판정·seed 동등성 검사를 통과한 경우 각각 재사용한다. 전체 P=2의 4,200은 별도 하한 근거로 사용한다. both의 더 높은 부하와 전체 P=2의 4,700은 배정 범위 밖이다. 각 seed 블록에서 실행 순서를 고정된 난수로 섞고 발행 전에 봉인한다.
- **Capacity와 효율.** 장기 세 반복이 모두 유효·안정인 최고 시험점의 실제 ACK/s 중앙값 및 범위를 하한으로 보고한다. 장기 불안정 상단이 없으면 최대치·capacity ratio·CPU 증설 대비 capacity 개선율은 N/A다. 시험 하한/할당 코어와 최대 capacity/할당 코어를 구분한다. 고정 부하에서 정상구간 rawApplied/s를 quota와 실사용 코어(같은 구간 cgroup usage 차분)로 각각 나누고, 실제 CPU-seconds/백만 applied 및 할당 CPU-seconds/백만 applied를 기록한다. Busy/BP는 subtask별 5초 표본의 정상구간 평균을 낸 뒤 vertex의 최댓값을 비교한다. CPU·GC·shuffle·지연·checkpoint와 lag 추세를 함께 공개한다.
- **한도.** 1×300초 + 21×600초, 최대 215분 실행 timeout 합계, 종료 drain 90초/run. 직렬 실행, 총 프로젝트 사용량 18 GiB 시작 검사 및 활성 Kafka 3 GiB 상한, VM·Windows·swap·OOM 보호와 개별 Compose 정리는 공통 runner에 맡긴다. resource readiness를 최대 360초 기다린 뒤 중단할 수 있다. 연결/제어/정리 실패와 발행된 데이터는 봉인하고 보존한다.

2026-11-26 확인한 공식 문서는 Flink 1.20 operator 문서의 partitioning·chaining·slot sharing, Metrics의 task Busy/BP 및 JVM GC, Linux 6.18 cgroup v2의 `cpu.max`·`cpu.stat`이다. [Flink 1.20 Operators](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/overview/) · [Flink 1.20 Metrics](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/metrics/) · [Linux cgroup v2](https://www.kernel.org/doc/html/v6.18/admin-guide/cgroup-v2.html)
