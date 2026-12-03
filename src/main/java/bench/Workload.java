package bench;

import java.nio.ByteBuffer;

public final class Workload {
    public static final int PARTITIONS = 8;
    public static final long WINDOW = 5_000;
    public static final int HEADER = 41;
    static final int KEY_OFFSET = Byte.BYTES + Long.BYTES;
    public static final int RESULT_BYTES = 44;

    public static final class Event {
        public long id;
        public int key;
        public long eventTime;
        public long sendTime;
        public int value;
        public byte[] payload;

        public Event() {}
    }

    public static Event decode(byte[] bytes) {
        ByteBuffer data = ByteBuffer.wrap(bytes);
        if (bytes.length < HEADER || data.get() != 1) {
            throw new IllegalArgumentException("Invalid input schema or length");
        }
        Event event = new Event();
        event.id = data.getLong();
        event.key = data.getInt();
        event.eventTime = data.getLong();
        data.getLong(); // Generation wall time
        event.sendTime = data.getLong();
        event.value = data.getInt();
        event.payload = bytes;
        return event;
    }

    static byte[] encode(long id, long seed, long epoch, int rate, int keys, int hotPpm,
                         int size, long generated, long sent) {
        long keyHash = mix(id ^ seed ^ 0x243f6a8885a308d3L);
        boolean hot = Long.remainderUnsigned(mix(id ^ seed ^ 0x13198a2e03707344L), 1_000_000) < hotPpm;
        int key = hot ? 0 : hotPpm == 0
                ? (int) Long.remainderUnsigned(keyHash, keys)
                : 1 + (int) Long.remainderUnsigned(keyHash, keys - 1);
        long jitter = Long.remainderUnsigned(mix(id ^ seed ^ 0x082efa98ec4e6c89L), 101);
        int value = (int) Long.remainderUnsigned(mix(id ^ seed ^ 0xa4093822299f31d0L), 2_001) - 1_000;
        return ByteBuffer.allocate(size).put((byte) 1).putLong(id).putInt(key)
                .putLong(epoch + id * 1_000 / rate - jitter).putLong(generated).putLong(sent)
                .putInt(value).array();
    }

    static long mix(long x) {
        x = (x ^ (x >>> 30)) * 0xbf58476d1ce4e5b9L;
        x = (x ^ (x >>> 27)) * 0x94d049bb133111ebL;
        return x ^ (x >>> 31);
    }

    static int work(int value, int rounds) {
        long x = value;
        for (int i = 0; i < rounds; i++) {
            x = mix(x + 0x9e3779b97f4a7c15L);
        }
        return (int) (x & 0xffff);
    }

    static long stop(long events, int partition) {
        return (events + PARTITIONS - 1 - partition) / PARTITIONS;
    }

    static long windowStart(long timestamp) {
        return Math.floorDiv(timestamp, WINDOW) * WINDOW;
    }
}
