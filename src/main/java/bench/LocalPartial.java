package bench;

import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Map;
import java.util.TreeMap;

import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.metrics.Counter;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;

import static bench.Workload.WINDOW;

// One map per upstream subtask. Records in the snapshot are pending deltas, never publications.
final class LocalPartial extends AbstractStreamOperator<byte[]> implements OneInputStreamOperator<Workload.Event, byte[]> {
    private final int rounds;
    private final long mask;
    private transient TreeMap<Long, Map<Integer, Job.Totals>> windows;
    private transient ListState<byte[]> snapshot;
    private transient Job.Latency latency;
    private transient Counter applied;
    private transient Counter late;
    private transient int active;
    private long watermark = Long.MIN_VALUE;

    LocalPartial(int rounds, long mask) {
        this.rounds = rounds;
        this.mask = mask;
    }

    @Override
    public void initializeState(StateInitializationContext context) throws Exception {
        super.initializeState(context);
        windows = new TreeMap<>();
        snapshot = context.getOperatorStateStore().getListState(new ListStateDescriptor<>("local-windows", byte[].class));
        for (byte[] bytes : snapshot.get()) {
            var record = ByteBuffer.wrap(bytes);
            int key = record.getInt();
            long start = record.getLong();
            record.getLong();
            Job.Totals totals = windows.computeIfAbsent(start, ignored -> new HashMap<>())
                    .computeIfAbsent(key, ignored -> { active++; return new Job.Totals(); });
            totals.count += record.getLong();
            totals.sum += record.getLong();
            totals.check += record.getLong();
        }
    }

    @Override
    public void snapshotState(StateSnapshotContext context) throws Exception {
        super.snapshotState(context);
        snapshot.clear();
        for (var window : windows.entrySet()) {
            for (var key : window.getValue().entrySet()) {
                snapshot.add(key.getValue().encode(key.getKey(), window.getKey()));
            }
        }
    }

    @Override
    public void open() throws Exception {
        super.open();
        applied = getMetricGroup().counter("rawApplied");
        late = getMetricGroup().counter("lateDropped");
        getMetricGroup().gauge("activeKeyWindows", () -> active);
        getMetricGroup().gauge("metricSnapshotMs", System::currentTimeMillis);
        latency = new Job.Latency(getRuntimeContext().getIndexOfThisSubtask(), mask);
    }

    @Override
    public void processElement(StreamRecord<Workload.Event> record) throws Exception {
        var event = record.getValue();
        long start = Workload.windowStart(event.eventTime);
        if (start + WINDOW - 1 <= watermark) {
            // Another input may still hold back the global watermark. Let merge decide admission.
            byte[] deferred = ByteBuffer.allocate(32).putInt(event.key).putLong(event.eventTime)
                    .putLong(event.id).putLong(event.sendTime).putInt(event.value).array();
            output.collect(new StreamRecord<>(deferred, event.eventTime));
            return;
        }
        var keys = windows.computeIfAbsent(start, ignored -> new HashMap<>());
        var totals = keys.get(event.key);
        if (totals == null) {
            totals = new Job.Totals();
            keys.put(event.key, totals);
            active++;
        }
        totals.add(event, rounds);
        applied.inc();
        latency.record(event);
    }

    @Override
    public void processWatermark(Watermark next) throws Exception {
        watermark = next.getTimestamp();
        while (!windows.isEmpty() && windows.firstKey() + WINDOW - 1 <= watermark) {
            var window = windows.pollFirstEntry();
            long start = window.getKey();
            for (var entry : window.getValue().entrySet()) {
                output.collect(new StreamRecord<>(entry.getValue().encode(entry.getKey(), start), start + WINDOW - 1));
                active--;
            }
        }
        super.processWatermark(next);
    }

    @Override
    public void close() throws Exception {
        if (latency != null) {
            latency.close();
            Job.writeCounts(getRuntimeContext().getIndexOfThisSubtask(), applied.getCount(), late.getCount(), new long[4]);
        }
        super.close();
    }
}
