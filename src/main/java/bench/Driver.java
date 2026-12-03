package bench;

import java.io.BufferedWriter;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.GroupIdNotFoundException;

import static bench.Workload.PARTITIONS;

public final class Driver {
    private static final Path ROOT = Path.of("/bench");
    private static final Path RAW = ROOT.resolve("raw");
    private static final int MAX_INFLIGHT = 16_384;
    private static final long NS = 1_000_000_000L;
    private static final long STARTUP_NS = 3 * NS;
    private static final long STARTUP_MAX_DELAY_NS = NS;
    private static final long MAX_DELAY_NS = 150_000_000;

    private final String run;
    private final String mode;
    private final int rate;
    private final int warm;
    private final int measure;
    private final int tail;
    private final long seed;
    private final int keys;
    private final int hot;
    private final int size;
    private final long count;
    private final List<TopicPartition> input;
    private final List<TopicPartition> output;
    private final AtomicLongArray acks = new AtomicLongArray(PARTITIONS);
    private final AtomicLongArray ackPhases = new AtomicLongArray(4);
    private final long[][] keyAcks;
    private final long[][] measuredKeyAcks;
    private final AtomicLong attempted = new AtomicLong();
    private final AtomicLong failures = new AtomicLong();
    private final AtomicLong observed = new AtomicLong();
    private final AtomicLong visible = new AtomicLong();
    private final AtomicLong invalidRelay = new AtomicLong();
    private final AtomicLong observerCpu = new AtomicLong();
    private final AtomicLong producerCpu = new AtomicLong();
    private final AtomicReference<Throwable> error = new AtomicReference<>();
    private volatile long origin;
    private volatile long startWall;
    private volatile long epoch;
    private volatile boolean publishingDone;
    private volatile boolean observerDone;
    private volatile boolean adminDone;

    private Driver(String[] args) {
        run = args[1];
        mode = args[2];
        rate = Integer.parseInt(args[3]);
        warm = Integer.parseInt(args[4]);
        measure = Integer.parseInt(args[5]);
        tail = Integer.parseInt(args[6]);
        seed = Long.parseLong(args[7]);
        keys = Integer.parseInt(args[8]);
        hot = Integer.parseInt(args[9]);
        size = Integer.parseInt(args[10]);
        boolean auditKeys = args.length > 11 && Boolean.parseBoolean(args[11]);
        keyAcks = auditKeys ? new long[PARTITIONS][keys] : null;
        measuredKeyAcks = auditKeys ? new long[PARTITIONS][keys] : null;
        count = (long) rate * (warm + measure + tail);
        input = partitions(run + "-in");
        output = partitions(run + "-out");
    }

    private static List<TopicPartition> partitions(String name) {
        return IntStream.range(0, PARTITIONS).mapToObj(i -> new TopicPartition(name, i)).toList();
    }

    private static Properties properties(String client) {
        Properties props = new Properties();
        props.put("bootstrap.servers", "kafka:9092");
        props.put("client.id", client);
        return props;
    }

    private static void prepare(String run) throws Exception {
        try (Admin admin = Admin.create(properties("prepare"))) {
            List<NewTopic> topics = new ArrayList<>();
            for (String suffix : List.of("-in", "-out")) {
                topics.add(new NewTopic(run + suffix, PARTITIONS, (short) 1)
                        .configs(Map.of("cleanup.policy", "delete", "retention.ms", "-1")));
            }
            admin.createTopics(topics).all().get(25, TimeUnit.SECONDS);
            for (String suffix : List.of("-in", "-out")) {
                System.out.println(suffix + " latest=" + Arrays.toString(offsets(admin, partitions(run + suffix))));
            }
        }
    }

    public static void main(String[] args) throws Exception {
        if (args[0].equals("prepare")) {
            prepare(args[1]);
            return;
        }
        new Driver(args).execute();
    }

    private static BufferedWriter file(String name) throws IOException {
        return Files.newBufferedWriter(RAW.resolve(name), StandardOpenOption.CREATE_NEW);
    }

    private void execute() throws Exception {
        Properties props = properties("input-producer");
        props.put("key.serializer", "org.apache.kafka.common.serialization.ByteArraySerializer");
        props.put("value.serializer", "org.apache.kafka.common.serialization.ByteArraySerializer");
        props.put("acks", "all");
        props.put("enable.idempotence", "true");
        props.put("compression.type", "none");
        props.put("batch.size", 16_384);
        props.put("linger.ms", 5);
        props.put("max.block.ms", 500);
        props.put("request.timeout.ms", 5_000);
        props.put("delivery.timeout.ms", 10_000);
        try (Admin admin = Admin.create(properties("offset-observer"));
             KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(props)) {
            if (producer.partitionsFor(input.get(0).topic()).size() != PARTITIONS
                    || Arrays.stream(offsets(admin, input)).anyMatch(offset -> offset != 0)
                    || Arrays.stream(offsets(admin, output)).anyMatch(offset -> offset != 0)) {
                throw new IllegalStateException("Unexpected initial partition or offset");
            }
            Thread observation = mode.equals("producer") ? null : startThread("observe-output", this::observe);
            Thread samples = startThread("sample-kafka", () -> sample(admin, producer));
            try {
                Files.writeString(ROOT.resolve("client.ready"), "ready\n", StandardOpenOption.CREATE_NEW);
                while (!Files.exists(ROOT.resolve("start"))) {
                    check();
                    Thread.sleep(20);
                }
                startWall = Long.parseLong(Files.readString(ROOT.resolve("start")).strip());
                epoch = Workload.windowStart(startWall);
                origin = System.nanoTime() + (startWall - System.currentTimeMillis()) * 1_000_000;
                if (origin <= System.nanoTime()) {
                    throw new IllegalStateException("Missed start signal");
                }
                publish(producer);
            } catch (Exception | Error failure) {
                error.compareAndSet(null, failure);
                throw failure;
            } finally {
                publishingDone = true;
                if (observation != null) {
                    observation.join();
                }
                adminDone = true;
                samples.join();
            }
            check();
            long[] end = offsets(admin, input);
            long[] outputEnd = offsets(admin, output);
            for (int i = 0; i < PARTITIONS; i++) {
                if (end[i] != acks.get(i) || end[i] != Workload.stop(count, i)) {
                    throw new IllegalStateException("Input end/ack/stop mismatch at partition " + i);
                }
            }
            if (Arrays.stream(outputEnd).sum() != observed.get()) {
                throw new IllegalStateException("Output LEO differs from the observer row count");
            }
            if (keyAcks != null) {
                try (var histogram = file("key-acks.csv")) {
                    histogram.write("partition,key,all_acks,measure_acks\n");
                    for (int partition = 0; partition < PARTITIONS; partition++) {
                        for (int key = 0; key < keys; key++) {
                            histogram.write(partition + "," + key + "," + keyAcks[partition][key]
                                    + "," + measuredKeyAcks[partition][key] + "\n");
                        }
                    }
                }
            }
            Files.writeString(RAW.resolve("terminal-offsets.csv"), "partition,input_leo,input_ack,planned_stop,output_leo\n"
                    + IntStream.range(0, PARTITIONS).mapToObj(i -> i + "," + end[i] + "," + acks.get(i) + ","
                    + Workload.stop(count, i) + "," + outputEnd[i] + "\n").collect(Collectors.joining()),
                    StandardOpenOption.CREATE_NEW);
            Files.writeString(RAW.resolve("driver-final.csv"),
                    "attempted,failed,ack_warm,ack_measure,ack_tail,ack_after,output_rows,visible_events,relay_errors,epoch_ms,start_ms\n"
                    + attempted + "," + failures + "," + ackPhases.get(0) + "," + ackPhases.get(1) + ","
                    + ackPhases.get(2) + "," + ackPhases.get(3) + "," + observed + "," + visible + ","
                    + invalidRelay + "," + epoch + "," + startWall + "\n", StandardOpenOption.CREATE_NEW);
        }
    }

    private void publish(KafkaProducer<byte[], byte[]> producer) throws Exception {
        Semaphore inflight = new Semaphore(MAX_INFLIGHT);
        var threads = ManagementFactory.getThreadMXBean();
        for (long id = 0; id < count; id++) {
            long due = origin + id * NS / rate;
            long remaining;
            while ((remaining = due - System.nanoTime()) > 0) {
                LockSupport.parkNanos(Math.min(remaining, 2_000_000));
            }
            if (id % 32 == 0) {
                check();
            }
            // At most 10 ms of catch-up traffic in one dispatch before yielding.
            if (id % Math.max(1, rate / 100) == 0 && System.nanoTime() - due > 10_000_000) {
                LockSupport.parkNanos(2_000_000);
            }
            long lateness = System.nanoTime() - due;
            long maxDelay = due - origin < STARTUP_NS ? STARTUP_MAX_DELAY_NS : MAX_DELAY_NS;
            if (lateness > maxDelay) {
                throw new IllegalStateException("Producer deadline exceeded at event " + id + ": "
                        + TimeUnit.NANOSECONDS.toMillis(lateness) + " ms behind schedule");
            }
            if (!inflight.tryAcquire()) {
                throw new IllegalStateException("Producer in-flight budget exceeded at event " + id);
            }
            int partition = (int) (id % PARTITIONS);
            long generated = System.currentTimeMillis();
            byte[] payload = Workload.encode(id, seed, epoch, rate, keys, hot, size, generated,
                    System.currentTimeMillis());
            int key = keyAcks == null ? -1 : ByteBuffer.wrap(payload).getInt(Workload.KEY_OFFSET);
            attempted.incrementAndGet();
            try {
                producer.send(new ProducerRecord<>(input.get(0).topic(), partition, null, payload), (metadata, failure) -> {
                    if (failure == null) {
                        acks.incrementAndGet(partition);
                        long elapsed = Math.max(0, System.nanoTime() - origin);
                        int phase = elapsed < warm * NS ? 0 : elapsed < (warm + measure) * NS ? 1
                                : elapsed < (warm + measure + tail) * NS ? 2 : 3;
                        if (key >= 0) {
                            keyAcks[metadata.partition()][key]++;
                            if (phase == 1) {
                                measuredKeyAcks[metadata.partition()][key]++;
                            }
                        }
                        ackPhases.incrementAndGet(phase);
                    } else {
                        failures.incrementAndGet();
                        error.compareAndSet(null, failure);
                    }
                    inflight.release();
                });
            } catch (RuntimeException failure) {
                failures.incrementAndGet();
                throw failure;
            }
            if (id % 256 == 0) {
                producerCpu.set(threads.getCurrentThreadCpuTime());
            }
        }
        producer.flush();
        producerCpu.set(threads.getCurrentThreadCpuTime());
        Files.writeString(ROOT.resolve("client.published"), "published\n", StandardOpenOption.CREATE_NEW);
    }

    private void observe() throws Exception {
        Properties props = properties("sink-observer");
        props.put("key.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer");
        props.put("value.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer");
        props.put("enable.auto.commit", "false");
        props.put("auto.offset.reset", "earliest");
        var threads = ManagementFactory.getThreadMXBean();
        boolean relay = mode.equals("relay");
        BitSet seen = relay ? new BitSet(Math.toIntExact(count)) : null;
        try (var consumer = new KafkaConsumer<byte[], byte[]>(props);
             BufferedWriter rows = file("output.csv")) {
            rows.write("visible_ms,partition,offset,key,start_ms,end_ms,count,sum,check\n");
            consumer.assign(output);
            consumer.seekToBeginning(output);
            Map<TopicPartition, Long> end = null;
            while (true) {
                check();
                if (end == null && publishingDone && Files.exists(ROOT.resolve("finish"))) {
                    end = consumer.endOffsets(output, Duration.ofSeconds(5));
                }
                var batch = consumer.poll(Duration.ofMillis(100));
                long observedAt = System.currentTimeMillis();
                for (var record : batch) {
                    long events = 1;
                    if (relay) {
                        var event = Workload.decode(record.value());
                        ByteBuffer header = ByteBuffer.wrap(record.value());
                        boolean valid = event.id >= 0 && event.id < count
                                && record.partition() == event.id % PARTITIONS && !seen.get((int) event.id);
                        if (valid && Arrays.equals(record.value(), Workload.encode(event.id, seed, epoch, rate,
                                keys, hot, size, header.getLong(21), event.sendTime))) {
                            seen.set((int) event.id);
                        } else {
                            invalidRelay.incrementAndGet();
                        }
                    } else {
                        ByteBuffer data = ByteBuffer.wrap(record.value());
                        int key = data.getInt();
                        long start = data.getLong();
                        long stop = data.getLong();
                        events = data.getLong();
                        long sum = data.getLong();
                        long check = data.getLong();
                        if (record.value().length != Workload.RESULT_BYTES || stop - start != Workload.WINDOW
                                || start % Workload.WINDOW != 0 || key % PARTITIONS != record.partition()) {
                            throw new IllegalStateException("Invalid aggregate output header");
                        }
                        rows.write(observedAt + "," + record.partition() + "," + record.offset() + ","
                                + key + "," + start + "," + stop + "," + events + "," + sum + "," + check + "\n");
                    }
                    visible.addAndGet(events);
                    observed.incrementAndGet();
                }
                observerCpu.set(threads.getCurrentThreadCpuTime());
                if (end != null) {
                    boolean drained = true;
                    for (TopicPartition partition : output) {
                        drained &= consumer.position(partition, Duration.ofSeconds(5)) == end.get(partition);
                    }
                    if (drained) {
                        break;
                    }
                }
            }
        } finally {
            observerDone = true;
        }
    }

    private static long[] offsets(Admin admin, List<TopicPartition> partitions) throws Exception {
        var request = partitions.stream().collect(Collectors.toMap(p -> p, p -> OffsetSpec.latest()));
        var result = admin.listOffsets(request).all().get(3, TimeUnit.SECONDS);
        return partitions.stream().mapToLong(partition -> result.get(partition).offset()).toArray();
    }

    private Map<TopicPartition, org.apache.kafka.clients.consumer.OffsetAndMetadata> commits(Admin admin)
            throws Exception {
        if (!mode.equals("producer")) {
            try {
                return admin.listConsumerGroupOffsets(run).partitionsToOffsetAndMetadata().get(3, TimeUnit.SECONDS);
            } catch (ExecutionException failure) {
                if (!(failure.getCause() instanceof GroupIdNotFoundException)) {
                    throw failure;
                }
            }
        }
        return Map.of();
    }

    private static String vector(long[] values) {
        return Arrays.stream(values).mapToObj(Long::toString).collect(Collectors.joining(";"));
    }

    private static double metric(KafkaProducer<byte[], byte[]> producer, String name) {
        return producer.metrics().entrySet().stream()
                .filter(entry -> entry.getKey().name().equals(name) && entry.getKey().group().equals("producer-metrics"))
                .map(entry -> ((Number) entry.getValue().metricValue()).doubleValue()).findFirst().orElse(Double.NaN);
    }

    private void sample(Admin admin, KafkaProducer<byte[], byte[]> producer) throws Exception {
        try (BufferedWriter samples = file("kafka.csv")) {
            samples.write("wall_ms,elapsed_ns,offset_ms,attempted,failed,acks,ack_normal,leo,commit,output_rows,"
                    + "visible_events,retry_total,buffer_wait_ns,producer_thread_ns,observer_thread_ns,"
                    + "output_leo,observer_done,publishing_done\n");
            do {
                long offsetStart = System.currentTimeMillis();
                long[] end = offsets(admin, input);
                long[] outputEnd = offsets(admin, output);
                var commits = commits(admin);
                long offsetDuration = System.currentTimeMillis() - offsetStart;
                long[] ack = new long[PARTITIONS];
                long[] committed = new long[PARTITIONS];
                for (int i = 0; i < PARTITIONS; i++) {
                    ack[i] = acks.get(i);
                    var commit = commits.get(input.get(i));
                    committed[i] = commit == null ? -1 : commit.offset();
                }
                long elapsed = origin == 0 ? Long.MIN_VALUE : System.nanoTime() - origin;
                samples.write(offsetStart + "," + elapsed + "," + offsetDuration + "," + attempted + ","
                        + failures + "," + vector(ack) + "," + ackPhases.get(1) + "," + vector(end) + ","
                        + vector(committed) + "," + observed + "," + visible + "," + metric(producer, "record-retry-total")
                        + "," + metric(producer, "bufferpool-wait-time-ns-total") + "," + producerCpu + ","
                        + observerCpu + "," + vector(outputEnd) + "," + observerDone + "," + publishingDone + "\n");
                samples.flush();
                Thread.sleep(1_000);
            } while (!adminDone && error.get() == null);
        }
    }

    private Thread startThread(String name, CheckedRunnable task) {
        Thread thread = new Thread(() -> {
            try {
                task.run();
            } catch (Throwable failure) {
                error.compareAndSet(null, failure);
            }
        }, name);
        thread.setDaemon(true);
        thread.start();
        return thread;
    }

    private void check() throws Exception {
        if (error.get() != null) {
            throw new IllegalStateException("Client worker failed", error.get());
        }
        if (Files.exists(ROOT.resolve("abort"))) {
            throw new IllegalStateException("Runner aborted publication");
        }
    }

    @FunctionalInterface
    interface CheckedRunnable {
        void run() throws Exception;
    }
}
