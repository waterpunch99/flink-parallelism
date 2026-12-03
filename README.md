# Apache Flink 스트리밍 병렬성 벤치마크

Kafka에서 읽은 합성 이벤트를 Apache Flink의 5초 이벤트 시간 윈도우로 집계하는 로컬 벤치마크다. 입력률, 연산자 병렬성, TaskManager CPU 할당량, 키 분포, 집계 구조를 설정해 처리량과 대기량, 자원 사용량을 측정한다. 각 실행에서 Kafka에 기록된 최종 집계 행을 독립 참조 구현과 전수 대조한다.

## 아키텍처와 데이터 흐름

```mermaid
flowchart LR
    Producer["합성 이벤트 생성기"] --> Input["Kafka 입력 토픽"]
    Input --> Flink["Flink<br/>KafkaSource → 파싱 → 집계 → KafkaSink"]
    Flink --> Output["Kafka 출력 토픽"]
    Output --> Observer["출력 관측 Consumer"]
```

1. **입력 생성.** Java 생산자는 Flink의 처리 진척과 독립적으로 예정 시각에 이벤트를 비동기 전송한다. 시드와 이벤트 ID로 키, 이벤트 시간 지터, 정수 값을 재생성할 수 있다. 이진 페이로드는 스키마 버전, 이벤트 ID, 집계 키, 이벤트 시간, 생성·전송 시각, 정수 값을 담는다.
2. **Kafka 입력과 Flink 읽기.** 토픽별 파티션은 8개다. 생산자는 `event_id % 8`로 입력 파티션을 선택하므로 특정 집계 키에 부하가 집중되는 조건에서도 해당 키의 이벤트가 여러 파티션에 걸쳐 들어간다. Flink는 오프셋 0부터 파티션별로 미리 계산한 종료 오프셋 직전까지 읽는다.
3. **윈도우 집계.** 이벤트 시간 기준 5초 tumbling window `[start, end)`를 사용한다. 소스의 watermark는 최대 1초의 순서 역전을 고려한다. 집계는 윈도우가 닫힐 때 키별로 `key`, `start_ms`, `end_ms`, `count`, `sum`, `check`를 한 행으로 내보낸다. `sum`은 값의 합, `check`는 각 원본 이벤트의 정수 혼합 연산 결과를 합한 값이다. 이미 닫힌 윈도우에 도착한 이벤트는 별도로 계수한다.
4. **출력 관측과 대조.** 유한 입력을 모두 읽으면 종단 watermark가 남은 윈도우를 닫는다. 별도 Kafka Consumer가 출력 토픽의 끝까지 읽으며 가시화 시각과 결과를 기록한다. 참조 구현이 생성한 기대값을 실제 결과와 비교해 윈도우 경계, 키별 집계 값, 중복·누락·예상 외 행을 검사한다. 입력 파티션별 ACK 건수와 Kafka 종료 오프셋도 예정 종료 오프셋과 대조한다.

## 집계 구현

| 경로 | 파싱 이후의 처리 | 상태 관리 |
| --- | --- | --- |
| 기본 키 집계 (`A`, `B`) | 원래 키로 `keyBy`한 뒤 윈도우별 최종 행을 생성한다. `A`와 `B`는 같은 집계 로직에서 병렬성만 바꾸는 구성이다. | Flink keyed `MapState`와 이벤트 시간 타이머 |
| Salting (`C`) | 이벤트 ID를 해시해 네 가지 salt 중 하나를 붙인다. `(키, salt)`별 부분 집계를 만든 뒤 원래 키로 다시 분배해 병합한다. | 부분 집계와 최종 병합에 각각 keyed `MapState` 사용 |
| Local-Global 집계 (`D`) | 파싱 결과를 같은 병렬성의 로컬 연산자에 `FORWARD`한다. 각 subtask가 키와 윈도우별로 부분 집계하고, 원래 키 기준으로 전역 병합한다. | 로컬 윈도우를 operator `ListState`에 스냅샷하고 최종 병합에는 keyed `MapState` 사용 |

두 단계 경로는 윈도우 종료 시점에 부분 집계를 내보낸다. Local-Global 경로에서 로컬 watermark가 이미 윈도우 종료 시점을 지난 경우에는 원본을 전역 병합으로 전달하고, 그 단계의 watermark를 기준으로 포함 여부를 결정한다.

Flink는 `HashMapStateBackend`와 실행별 파일시스템 체크포인트를 사용한다. 상태 체크포인트의 모드는 `EXACTLY_ONCE`, 주기는 30초다. KafkaSink의 전달 설정은 `AT_LEAST_ONCE`이며, 작업은 재시작 없이 실행된다. 분석 범위는 단일 TaskManager에서의 처리와 종료 후 정합성 검증이다.

## 계측과 실행 산출물

Kafka Admin·생산자 콜백, Flink REST API, 컨테이너 cgroup v2에서 원본 지표를 수집한다. 성능 지표는 정상 측정 구간을 기준으로 산출하고, 정합성은 입력 종료 후 남은 처리가 끝난 시점의 전체 결과로 확인한다.

| 지표 | 관측 범위 |
| --- | --- |
| 처리량 | Kafka 성공 ACK, 소스 출력, Flink에 반영된 원본 이벤트, 출력 토픽에서 관측한 집계 행과 해당 행에 포함된 원본 이벤트 |
| 대기량 | 파티션별 Kafka 로그 끝과 소스 읽기 위치의 차이, consumer group 커밋 lag, 누적 ACK와 처리 완료 건수의 차이, 종료 예정 시각을 지난 윈도우의 미반영 원본 수 |
| 부하와 자원 | subtask별 busy·idle·backpressure, 전송 레코드와 수신 바이트, CPU 할당량·실사용량·스로틀링, 활성 키-윈도우 수와 체크포인트 크기 |
| 지연 | 표본 이벤트의 전송→집계 반영과 윈도우 종료→출력 관측까지의 p50·p95·p99 |

`--key-audit`는 Kafka 파티션별 키 분포와 기본 키 집계의 subtask별 입력 건수를 기록한다. 예상 subtask는 Flink의 키 그룹 배정 함수로 계산해 실제 처리 위치와 대조할 수 있다.

실행별로 Compose 프로젝트, Kafka 토픽·consumer group, 체크포인트 경로를 분리한다. 러너는 종료 시 실행에 사용한 컨테이너와 볼륨을 정리하고 관측 자료를 `runs/<phase>/<run-id>/`에 남긴다.

| 경로 | 내용 |
| --- | --- |
| `manifest.json` | 실행 인자, Git 리비전, 이미지 정보, 소스·JAR·수집 원본의 SHA-256, 실행 판정 |
| `raw/` | Kafka 오프셋·ACK, Flink 실행 그래프와 subtask 배치, 자원 및 체크포인트 표본, 실제·예상 집계 CSV |
| `derived/` | 실행 요약 `summary.json`, 시계열 `series.csv`, subtask별 `subtasks.csv`, 시계열 차트 `run.svg` |

## 실행

### 환경 준비

- Windows 호스트의 WSL2와 Docker Desktop에서 실행한다. 러너는 `x86_64`, cgroup v2, Docker에 할당된 논리 CPU 12개 이상, WSL과 Docker의 총 메모리 값 일치를 검사한다. 시작 시 WSL 가용 메모리 7.75 GiB 이상, Windows 가용 메모리 4 GiB 이상, 프로젝트와 Docker 저장 경로의 파일시스템 여유 30 GiB 이상이 필요하다.
- WSL 파일시스템에 `HEAD`가 있는 Git 체크아웃을 준비한다. 호스트에서는 Bash, Python 3.11 이상, Git, Docker Compose CLI를 사용한다. Java 17과 Maven 3.9.9는 빌드 컨테이너에서 사용한다.
- 런타임은 Flink 1.20.5, Flink Kafka Connector `3.4.0-1.20`, 단일 KRaft 브로커인 Kafka 3.9.1로 구성된다. 빌드와 실행에서 자동으로 이미지를 받지 않으므로 다음 이미지를 미리 준비한다.

```bash
docker pull maven@sha256:82e47241881f23ad774f5db8829efca15758e8fdb5b1d64ea9f8d6420a85068e
docker pull flink@sha256:a1e5082748388267468d8febe52b22c50f13231d7796be98a6d040cd151dccfd
docker pull apache/kafka@sha256:5862db4a63a6dd7d46fd14771b10a1b39e069c2c47f17d8e4640f960720a0ead
```

### 빌드와 단일 실행

저장소 루트에서 실행한다. 빌드 스크립트는 `target/benchmark.jar`와 `target/dependencies.txt`를 생성하고 Java `WorkloadProbe`를 실행한다. 아래 명령은 입력과 출력까지 포함하는 Local-Global 집계 경로를 실행한다.

```bash
bash scripts/build.sh

python3 scripts/run.py --experiment verification --phase smoke --scenario local-global \
  --variant D --cpu 2 --source-p 4 --keyed-p 4 --sink-p 1 --rate 120 \
  --warm 15 --measure 45 --tail 5 --keys 32 --hot 800000 --rounds 65536 --latency-sample 16
```

- `--cpu`는 TaskManager CPU quota이며 1·2·4코어 상당을 선택할 수 있다. TaskManager 슬롯은 8개로 고정된다. `--source-p`는 Source와 Parse, `--keyed-p`는 단일 키 집계와 salted partial, `--sink-p`는 Sink Writer와 Committer의 병렬성을 지정한다. 로컬 부분 집계는 Parse 병렬성을 따르고 전역 병합은 2로 고정된다.
- `--rate`는 목표 events/s, `--hot`은 키 `0` 집중 확률의 백만분율이다. `--hot 0`은 균등 키 분포를 선택한다. `--mode relay`는 집계 없이 입력을 출력 토픽으로 전달하며, `--mode producer`는 Kafka 입력 발행만 수행한다. 전체 옵션은 `python3 scripts/run.py --help`에서 확인할 수 있다.
- 기록이 있는 환경에서는 `raw/samples.jsonl`이 있는 smoke·pilot 실행이 합계 10건에 도달하면 두 단계의 신규 실행을 제한한다. 새 Git 체크아웃에서 예시를 실행하거나, 같은 인자에서 `--phase exploration`을 사용해 단일 실행을 시작할 수 있다.

### 검증과 재분석

Python 단위 테스트는 Docker 없이 실행할 수 있다. 윈도우 경계, 순서 역전, 늦은 이벤트, 비어 있는 파티션을 실제 Kafka와 Flink를 통해 재생하려면 빌드 후 `python3 scripts/e4_fixture.py`를 실행한다. 보관한 실행은 `python3 scripts/analyze.py <실행_디렉터리>`로 원본 해시를 확인한 뒤 `derived/`를 재생성할 수 있다.

```bash
python3 -m unittest discover -s tests -v
```

## 저장소 구성

| 경로 | 역할 |
| --- | --- |
| [`src/main/java/bench/`](src/main/java/bench/) | 이벤트 생성·직렬화, Kafka 생산자·관측기, Flink 작업·로컬 집계, 독립 참조 구현 |
| [`compose.yaml`](compose.yaml), [`pom.xml`](pom.xml) | JobManager·TaskManager·Kafka·client 배치 및 Java 의존성·패키징 설정 |
| [`scripts/`](scripts/) | 빌드, 단일 실행, 자원 계측, E1~E4 조건별 실행과 보고서 생성, 원본 감사 |
| [`src/test/java/`](src/test/java/), [`tests/`](tests/) | 이벤트 생성·포맷 검증용 Java probe와 계측·정합성·토폴로지 검증용 Python 단위 테스트 |
| [`docs/`](docs/), [`evidence/environment-probes/`](evidence/environment-probes/) | 설계·지표 사전·프로토콜과 환경 점검 스크립트·로그 |

실행 환경과 구성값은 [설계 문서](docs/DESIGN.md), 지표의 단위·보간·결측 처리 기준은 [지표 사전](docs/METRICS.md)에 정리되어 있다. `runs/`, `target/`, `.build-cache/`는 실행·빌드 시 생성되는 경로이며 Git에서 제외한다.
