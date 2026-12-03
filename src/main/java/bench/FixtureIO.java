package bench;

import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Properties;

import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;

public final class FixtureIO {
    public static void main(String[] args) throws Exception {
        String run = args[0];
        var props = new Properties();
        props.put("bootstrap.servers", "kafka:9092");
        if (args[1].equals("read")) {
            props.put("key.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer");
            props.put("value.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer");
            props.put("enable.auto.commit", "false");
            try (var consumer = new KafkaConsumer<byte[], byte[]>(props)) {
                var parts = java.util.stream.IntStream.range(0, 8)
                        .mapToObj(i -> new TopicPartition(run + "-out", i)).toList();
                consumer.assign(parts);
                consumer.seekToBeginning(parts);
                var ends = consumer.endOffsets(parts);
                System.out.println("partition,offset,key,start,end,count,sum,check");
                while (parts.stream().anyMatch(p -> consumer.position(p) < ends.get(p))) {
                    for (var row : consumer.poll(Duration.ofMillis(100))) {
                        var data = ByteBuffer.wrap(row.value());
                        if (data.remaining() != Workload.RESULT_BYTES) {
                            throw new IllegalStateException("Wrong result schema");
                        }
                        System.out.printf("%d,%d,%d,%d,%d,%d,%d,%d%n", row.partition(), row.offset(),
                                data.getInt(), data.getLong(), data.getLong(), data.getLong(), data.getLong(), data.getLong());
                    }
                }
            }
            return;
        }
        props.put("key.serializer", "org.apache.kafka.common.serialization.ByteArraySerializer");
        props.put("value.serializer", "org.apache.kafka.common.serialization.ByteArraySerializer");
        props.put("acks", "all");
        try (var producer = new KafkaProducer<byte[], byte[]>(props)) {
            List<String> input = Files.readAllLines(Path.of("/bench/raw/input.csv"));
            System.out.println("id,partition,offset");
            for (String line : input.subList(1, input.size())) {
                String[] fields = line.split(",");
                if (!fields[0].equals(args[1])) {
                    continue;
                }
                long id = Long.parseLong(fields[1]);
                int key = Integer.parseInt(fields[2]);
                long timestamp = Long.parseLong(fields[3]);
                int value = Integer.parseInt(fields[4]);
                long now = System.currentTimeMillis();
                var data = ByteBuffer.allocate(128).put((byte) 1).putLong(id).putInt(key).putLong(timestamp)
                        .putLong(now).putLong(now).putInt(value).array();
                var ack = producer.send(new ProducerRecord<byte[], byte[]>(run + "-in", (int) (id % 8), null, data)).get();
                System.out.println(id + "," + ack.partition() + "," + ack.offset());
            }
        }
    }
}
