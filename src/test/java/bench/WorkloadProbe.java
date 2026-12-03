package bench;

import java.util.Arrays;

public final class WorkloadProbe {
    private static void equal(long actual, long expected) {
        if (actual != expected) {
            throw new AssertionError("expected " + expected + " but found " + actual);
        }
    }

    public static void main(String[] args) {
        equal(Workload.windowStart(-1), -5000);
        equal(Workload.windowStart(0), 0);
        equal(Workload.windowStart(4999), 0);
        equal(Workload.windowStart(5000), 5000);
        equal(Workload.stop(1, 0), 1);
        equal(Workload.stop(1, 1), 0);
        equal(Workload.stop(8001, 0), 1001);
        equal(Workload.stop(8001, 7), 1000);

        int[] partitionCounts = new int[8];
        int[] hotCounts = new int[8];
        boolean[] uniform = new boolean[1024];
        for (int id = 0; id < 16_000; id++) {
            byte[] first = Workload.encode(id, 41, 5000, 2000, 1024, 800000, 128, 4, 5);
            if (!Arrays.equals(first, Workload.encode(id, 41, 5000, 2000, 1024, 800000, 128, 4, 5))) {
                throw new AssertionError("Input is not deterministic");
            }
            var event = Workload.decode(first);
            equal(first.length, 128);
            equal(event.id, id);
            equal(event.sendTime, 5);
            long lag = 5000 + id * 1000L / 2000 - event.eventTime;
            if (lag < 0 || lag > 100 || event.key < 0 || event.key >= 1024
                    || event.value < -1000 || event.value > 1000) {
                throw new AssertionError("Input outside schema range");
            }
            int partition = id % 8;
            partitionCounts[partition]++;
            if (event.key == 0) {
                hotCounts[partition]++;
            }
            uniform[Workload.decode(Workload.encode(id, 41, 0, 2000, 1024, 0, 41, 0, 0)).key] = true;
        }
        for (int partition = 0; partition < 8; partition++) {
            equal(partitionCounts[partition], 2_000);
            if (hotCounts[partition] < 1_500 || hotCounts[partition] > 1_700) {
                throw new AssertionError("Hot key is unevenly routed");
            }
        }
        for (boolean seen : uniform) {
            if (!seen) {
                throw new AssertionError("Uniform keyspace was not covered");
            }
        }
        int result = Workload.work(-1000, 512);
        equal(result, Workload.work(-1000, 512));
        if (result == Workload.work(-999, 512) || result == Workload.work(-1000, 513)) {
            throw new AssertionError("Checksum should depend on both value and rounds");
        }
        System.out.println("WorkloadProbe PASS");
    }
}
