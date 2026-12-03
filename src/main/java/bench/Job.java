package bench;

import java.io.BufferedWriter;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.serialization.AbstractDeserializationSchema;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.metrics.Counter;
import org.apache.flink.runtime.state.KeyGroupRangeAssignment;
import org.apache.flink.runtime.state.hashmap.HashMapStateBackend;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;

import static bench.Workload.PARTITIONS;
import static bench.Workload.WINDOW;

public final class Job {
    public static void main(String[] args) throws Exception {
        String run = args[0];
        boolean relay = args[1].equals("relay");
        long count = Long.parseLong(args[2]);
        int sourceP = Integer.parseInt(args[3]);
        int keyedP = Integer.parseInt(args[4]);
        int sinkP = Integer.parseInt(args[5]);
        int rounds = Integer.parseInt(args[6]);
        long sampleMask = Long.parseLong(args[7]) - 1;
        int auditKeys = args.length > 8 ? Integer.parseInt(args[8]) : 0;

        String variant = args.length > 9 ? args[9] : "baseline";
        String[] fixtureStops = args.length > 10 ? args[10].split(",") : null;
        String input = run + "-in";
        String output = run + "-out";
        Map<TopicPartition, Long> stops = new HashMap<>();
        for (int partition = 0; partition < PARTITIONS; partition++) {
            stops.put(new TopicPartition(input, partition), fixtureStops == null ? Workload.stop(count, partition) : Long.parseLong(fixtureStops[partition]));
        }

        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.disableOperatorChaining();
        env.setMaxParallelism(128);
        env.setStateBackend(new HashMapStateBackend());
        env.setRestartStrategy(RestartStrategies.noRestart());
        env.getConfig().setAutoWatermarkInterval(200);
        env.enableCheckpointing(30_000, CheckpointingMode.EXACTLY_ONCE);
        var checkpoint = env.getCheckpointConfig();
        checkpoint.setCheckpointStorage("file:///bench/checkpoints");
        checkpoint.setCheckpointTimeout(60_000);
        checkpoint.setMaxConcurrentCheckpoints(1);

        var source = KafkaSource.<byte[]>builder().setBootstrapServers("kafka:9092")
                .setTopics(input).setGroupId(run).setStartingOffsets(OffsetsInitializer.earliest())
                .setBounded(OffsetsInitializer.offsets(stops))
                .setProperty("partition.discovery.interval.ms", "-1")
                .setProperty("commit.offsets.on.checkpoint", "true")
                .setProperty("register.consumer.metrics", "true")
                .setValueOnlyDeserializer(new Bytes()).build();

        // Assign timestamps at the source so each split contributes its own watermark.
        var watermarks = WatermarkStrategy.<byte[]>forBoundedOutOfOrderness(Duration.ofSeconds(1))
                .withTimestampAssigner((bytes, previous) -> ByteBuffer.wrap(bytes).getLong(13));
        DataStream<Workload.Event> parsed = env.fromSource(source, watermarks, "kafka-source")
                .uid("source").setParallelism(sourceP)
                .map(Workload::decode).name("parse").uid("parse").setParallelism(sourceP);
        DataStream<byte[]> results;
        if (relay) {
            results = parsed.map(new Relay(sampleMask)).name("relay").uid("relay").setParallelism(keyedP);
        } else if (variant.equals("C") || variant.equals("D")) {
            DataStream<byte[]> partials = variant.equals("C")
                    ? parsed.keyBy(Job::saltedKey).process(new Aggregate(rounds, sampleMask, 0, variant))
                            .name("salted-partial").uid("salted-partial").setParallelism(keyedP)
                    : parsed.forward().transform("local-partial", org.apache.flink.api.common.typeinfo.PrimitiveArrayTypeInfo.BYTE_PRIMITIVE_ARRAY_TYPE_INFO, new LocalPartial(rounds, sampleMask))
                            .uid("local-partial").setParallelism(sourceP);
            results = partials.keyBy(bytes -> ByteBuffer.wrap(bytes).getInt()).process(new Merge(rounds, sampleMask))
                    .name("global-merge").uid("global-merge").setParallelism(2);
        } else {
            results = parsed.keyBy(event -> event.key).process(new Aggregate(rounds, sampleMask, auditKeys, variant))
                    .name("keyed-window").uid("aggregate").setParallelism(keyedP);
        }

        var sink = KafkaSink.<byte[]>builder().setBootstrapServers("kafka:9092")
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .setProperty("acks", "all").setProperty("enable.idempotence", "true")
                .setProperty("linger.ms", "5").setProperty("batch.size", "16384")
                .setProperty("compression.type", "none")
                .setRecordSerializer((value, context, timestamp) -> {
                    ByteBuffer data = ByteBuffer.wrap(value);
                    int partition = relay ? (int) (data.getLong(1) % PARTITIONS) : data.getInt(0) % PARTITIONS;
                    return new ProducerRecord<>(output, partition, null, value);
                }).build();
        results.sinkTo(sink).name("kafka-sink").uid("sink").setParallelism(sinkP);
        env.execute(run);
    }

    public static final class Bytes extends AbstractDeserializationSchema<byte[]> {
        @Override
        public byte[] deserialize(byte[] value) {
            return value;
        }
    }

    public static final class Totals {
        public long count;
        public long sum;
        public long check;
        public Totals() {}

        void add(Workload.Event event, int rounds) {
            count++;
            sum += event.value;
            check += Workload.work(event.value, rounds);
        }

        byte[] encode(int key, long start) {
            return ByteBuffer.allocate(Workload.RESULT_BYTES).putInt(key).putLong(start).putLong(start + WINDOW)
                    .putLong(count).putLong(sum).putLong(check).array();
        }
    }

    static int saltedKey(Workload.Event event) {
        return event.key * 4 + (int) (Workload.mix(event.id ^ 0x73b972e94ac10d65L) & 3);
    }

    static void writeCounts(int task, long applied, long late, long[] hot) throws Exception {
        try (var writer = Files.newBufferedWriter(Path.of("/bench/raw/event-counts-" + task + ".csv"),
                StandardOpenOption.CREATE_NEW)) {
            writer.write("subtask,applied,late,hot_salt0,hot_salt1,hot_salt2,hot_salt3\n");
            writer.write(task + "," + applied + "," + late);
            for (long value : hot) {
                writer.write("," + value);
            }
            writer.newLine();
        }
    }

    private static final class Merge extends KeyedProcessFunction<Integer, byte[], byte[]> {
        private transient MapState<Long, Totals> windows;
        private transient long active;
        private final int rounds;
        private final long mask;
        private transient Counter deferredApplied;
        private transient Counter late;
        private transient Latency latency;

        Merge(int rounds, long mask) {
            this.rounds = rounds;
            this.mask = mask;
        }

        @Override
        public void open(OpenContext context) throws Exception {
            deferredApplied = getRuntimeContext().getMetricGroup().counter("deferredApplied");
            late = getRuntimeContext().getMetricGroup().counter("lateDropped");
            latency = new Latency(getRuntimeContext().getIndexOfThisSubtask(), mask, "merge");
            windows = getRuntimeContext().getMapState(new MapStateDescriptor<>("merge", Long.class, Totals.class));
            getRuntimeContext().getMetricGroup().gauge("activeKeyWindows", () -> active);
        }

        @Override
        public void processElement(byte[] value, Context ctx, Collector<byte[]> out) throws Exception {
            var partial = ByteBuffer.wrap(value);
            int key = partial.getInt();
            boolean deferred = value.length == 32;
            long start = deferred ? Workload.windowStart(partial.getLong()) : partial.getLong();
            long timer = deferred ? start + WINDOW - 1 : partial.getLong() - 1;
            if (deferred && timer <= ctx.timerService().currentWatermark()) {
                late.inc();
                return;
            }
            if (key != ctx.getCurrentKey() || timer != start + WINDOW - 1
                    || (!deferred && ctx.timestamp() != timer) || timer <= ctx.timerService().currentWatermark()) {
                throw new IllegalStateException("Invalid partial boundary or watermark ordering");
            }
            Totals totals = windows.get(start);
            if (totals == null) {
                totals = new Totals();
                ctx.timerService().registerEventTimeTimer(timer);
                active++;
            }
            if (deferred) {
                var event = new Workload.Event();
                event.key = key;
                event.eventTime = ctx.timestamp();
                event.id = partial.getLong();
                event.sendTime = partial.getLong();
                event.value = partial.getInt();
                totals.add(event, rounds);
                deferredApplied.inc();
                latency.record(event);
            } else {
                totals.count += partial.getLong();
                totals.sum += partial.getLong();
                totals.check += partial.getLong();
            }
            windows.put(start, totals);
        }

        @Override
        public void close() throws Exception {
            if (latency != null) {
                latency.close();
                Files.writeString(Path.of("/bench/raw/merge-counts-" + getRuntimeContext().getIndexOfThisSubtask() + ".csv"),
                        "applied,late\n" + deferredApplied.getCount() + "," + late.getCount() + "\n",
                        StandardOpenOption.CREATE_NEW);
            }
        }

        @Override
        public void onTimer(long timer, OnTimerContext ctx, Collector<byte[]> out) throws Exception {
            long start = timer + 1 - WINDOW;
            out.collect(windows.get(start).encode(ctx.getCurrentKey(), start));
            windows.remove(start);
            active--;
        }
    }

    private static final class Aggregate extends KeyedProcessFunction<Integer, Workload.Event, byte[]> {
        private final int rounds;
        private final long sampleMask;
        private final int auditKeys;
        private transient MapState<Long, Totals> windows;
        private transient Counter applied;
        private transient Counter late;
        private transient long active;
        private transient Latency latency;
        private transient long[] keyInputs;

        private final String variant;
        private final long[] hotSalts = new long[4];

        Aggregate(int rounds, long sampleMask, int auditKeys, String variant) {
            this.variant = variant;
            this.rounds = rounds;
            this.sampleMask = sampleMask;
            this.auditKeys = auditKeys;
        }

        @Override
        public void open(OpenContext context) throws Exception {
            windows = getRuntimeContext().getMapState(new MapStateDescriptor<>("windows", Long.class, Totals.class));
            var metrics = getRuntimeContext().getMetricGroup();
            applied = metrics.counter("rawApplied");
            late = metrics.counter("lateDropped");
            metrics.gauge("activeKeyWindows", () -> active);
            metrics.gauge("metricSnapshotMs", System::currentTimeMillis);
            latency = new Latency(getRuntimeContext().getIndexOfThisSubtask(), sampleMask);
            keyInputs = auditKeys == 0 ? null : new long[auditKeys];
        }

        @Override
        public void processElement(Workload.Event event, Context context, Collector<byte[]> out) throws Exception {
            if (keyInputs != null) {
                keyInputs[event.key]++;
            }
            long start = Workload.windowStart(event.eventTime);
            long timer = start + WINDOW - 1;
            if (timer <= context.timerService().currentWatermark()) {
                late.inc();
                return;
            }
            Totals totals = windows.get(start);
            if (totals == null) {
                context.timerService().registerEventTimeTimer(timer);
                totals = new Totals();
                active++;
            }
            if (variant.equals("C") && event.key == 0) {
                hotSalts[context.getCurrentKey() & 3]++;
            }
            totals.add(event, rounds);
            windows.put(start, totals);
            applied.inc();
            latency.record(event);
        }

        @Override
        public void onTimer(long timestamp, OnTimerContext context, Collector<byte[]> out) throws Exception {
            long end = timestamp + 1;
            long start = end - WINDOW;
            Totals totals = windows.get(start);
            int key = context.getCurrentKey();
            out.collect(totals.encode(variant.equals("C") ? key / 4 : key, start));
            windows.remove(start);
            active--;
        }

        @Override
        public void close() throws Exception {
            if (latency != null) {
                latency.close();
            }
            if (!variant.equals("baseline")) {
                writeCounts(getRuntimeContext().getIndexOfThisSubtask(), applied.getCount(), late.getCount(), hotSalts);
            }
            if (keyInputs != null) {
                int subtask = getRuntimeContext().getIndexOfThisSubtask();
                int parallelism = getRuntimeContext().getNumberOfParallelSubtasks();
                int maxParallelism = getRuntimeContext().getMaxNumberOfParallelSubtasks();
                Path path = Path.of("/bench/raw/key-inputs-" + subtask + ".csv");
                try (var histogram = Files.newBufferedWriter(path, StandardOpenOption.CREATE_NEW)) {
                    histogram.write("key,key_group,expected_subtask,observed_subtask,records_in\n");
                    for (int key = 0; key < keyInputs.length; key++) {
                        if (keyInputs[key] > 0) {
                            int group = KeyGroupRangeAssignment.assignToKeyGroup(key, maxParallelism);
                            int expected = KeyGroupRangeAssignment.computeOperatorIndexForKeyGroup(
                                    maxParallelism, parallelism, group);
                            histogram.write(key + "," + group + "," + expected + "," + subtask
                                    + "," + keyInputs[key] + "\n");
                        }
                    }
                }
            }
        }
    }

    private static final class Relay extends RichMapFunction<Workload.Event, byte[]> {
        private final long sampleMask;
        private transient Counter applied;
        private transient Latency latency;

        Relay(long sampleMask) {
            this.sampleMask = sampleMask;
        }

        @Override
        public void open(OpenContext context) throws Exception {
            applied = getRuntimeContext().getMetricGroup().counter("rawApplied");
            getRuntimeContext().getMetricGroup().gauge("metricSnapshotMs", System::currentTimeMillis);
            latency = new Latency(getRuntimeContext().getIndexOfThisSubtask(), sampleMask);
        }

        @Override
        public byte[] map(Workload.Event event) throws Exception {
            applied.inc();
            latency.record(event);
            return event.payload;
        }

        @Override
        public void close() throws Exception {
            if (latency != null) {
                latency.close();
            }
        }
    }

    static final class Latency implements AutoCloseable {
        private final BufferedWriter file;
        private final long mask;

        Latency(int subtask, long mask) throws Exception {
            this(subtask, mask, "raw");
        }

        Latency(int subtask, long mask, String stage) throws Exception {
            this.mask = mask;
            String prefix = stage.equals("merge") ? "applied-merge-" : "applied-";
            file = Files.newBufferedWriter(Path.of("/bench/raw/" + prefix + subtask + ".csv"),
                    StandardOpenOption.CREATE_NEW);
            file.write("event_id,key,event_ms,send_ms,applied_ms\n");
        }

        void record(Workload.Event event) throws Exception {
            if ((Workload.mix(event.id ^ 0x452821e638d01377L) & mask) == 0) {
                file.write(event.id + "," + event.key + "," + event.eventTime + "," + event.sendTime
                        + "," + System.currentTimeMillis() + "\n");
                file.flush();
            }
        }

        @Override
        public void close() throws Exception {
            file.close();
        }
    }
}
