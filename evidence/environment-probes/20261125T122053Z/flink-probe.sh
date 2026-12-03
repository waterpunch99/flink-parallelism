#!/usr/bin/env bash
# 공식 Flink 이미지의 기동과 REST 지표를 확인한다.
set -euo pipefail
cd /opt/flink
trap 'rc=$?; if (( rc != 0 )); then tail -n 40 log/*.log log/*.out 2>/dev/null || true; fi' EXIT
rest=http://127.0.0.1:8081
common=(-Djobmanager.rpc.address=localhost -Drest.address=localhost -Drest.bind-address=127.0.0.1 -Djobmanager.bind-host=127.0.0.1 -Dtaskmanager.bind-host=127.0.0.1 -Dtaskmanager.host=localhost)
java -version
cat /sys/fs/cgroup/cpu.max /sys/fs/cgroup/memory.max
bin/jobmanager.sh start localhost 8081 "${common[@]}" -Djobmanager.memory.process.size=1024m
bin/taskmanager.sh start "${common[@]}" -Dtaskmanager.numberOfTaskSlots=4 -Dtaskmanager.memory.process.size=1536m
for attempt in {1..30}; do
    overview=$(curl -fsS "$rest/overview" 2>/dev/null || true)
    if [[ "$overview" == *'"slots-total":4'* ]]; then break; fi
    sleep 1
done
echo "$overview"
[[ "$overview" == *'"slots-total":4'* ]]
mkdir /tmp/flink-probe-input
echo "red red blue" > /tmp/flink-probe-input/words
for p in 1 2; do
    submission=$(bin/flink run -d -p "$p" -Dexecution.checkpointing.interval=3s examples/streaming/WordCount.jar --input file:///tmp/flink-probe-input --discovery-interval 1s --execution-mode STREAMING)
    echo "$submission"
    jid=$(sed -n 's/.*JobID \([a-f0-9]\{32\}\).*/\1/p' <<< "$submission")
    [[ -n "$jid" ]]
    for attempt in {1..25}; do
        checkpoints=$(curl -fsS "$rest/jobs/$jid/checkpoints")
        if [[ "$checkpoints" =~ \"completed\":[1-9] ]]; then break; fi
        sleep 1
    done
    echo "$checkpoints"
    plan=$(curl -fsS "$rest/jobs/$jid/plan")
    echo "$plan"
    for vid in $(grep -oE '"id":"[0-9a-f]{32}"' <<< "$plan" | cut -d'"' -f4 | sort -u); do
        if [[ "$vid" == "$jid" ]]; then continue; fi
        base="$rest/jobs/$jid/vertices/$vid/subtasks/0/metrics"
        for attempt in {1..20}; do
            catalog=$(curl -fsS "$base")
            if [[ "$catalog" == *busyTimeMsPerSecond* ]]; then break; fi
            sleep 1
        done
        echo "metric catalog: $catalog"
        ids=$(grep -oE '"id":"[^"]+"' <<< "$catalog" | cut -d'"' -f4 | grep -E '^(busyTimeMsPerSecond|idleTimeMsPerSecond|backPressuredTimeMsPerSecond|numRecordsIn|numRecordsOut|.*[.]numBytesIn(Local|Remote))$' | paste -sd, -)
        echo "p=$p vertex=$vid subtask=0"
        curl -fsS "$base?get=$ids"
        echo
    done
    bin/flink cancel "$jid"
done
