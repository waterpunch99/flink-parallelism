package bench;

import java.io.PrintWriter;
import java.util.HashMap;
import java.util.Map;

// Offline oracle. It derives the scheduled input and never reads the job's state or output.
public final class Reference {
    private static final long STEP = 0x9e3779b97f4a7c15L;

    private record Cell(int key, long start) {}

    private static long scramble(long x) {
        long first = (x >>> 30 ^ x) * 0xbf58476d1ce4e5b9L;
        long second = (first >>> 27 ^ first) * 0x94d049bb133111ebL;
        return second >>> 31 ^ second;
    }

    public static void main(String[] args) {
        long count = Long.parseLong(args[0]);
        long seed = Long.parseLong(args[1]);
        long epoch = Long.parseLong(args[2]);
        int rate = Integer.parseInt(args[3]);
        int keys = Integer.parseInt(args[4]);
        int hot = Integer.parseInt(args[5]);
        int rounds = Integer.parseInt(args[6]);
        var checks = new int[2001];
        for (int i = 0; i < checks.length; i++) {
            long number = i - 1000;
            for (int step = rounds; step > 0; step--) {
                number = scramble(STEP + number);
            }
            checks[i] = (int) (number & 65535);
        }

        Map<Cell, long[]> totals = new HashMap<>();
        for (long id = 0; id < count; id++) {
            long salted = seed ^ id;
            long key = scramble(0x243f6a8885a308d3L ^ salted);
            int valueIndex = (int) Long.remainderUnsigned(scramble(0xa4093822299f31d0L ^ salted), 2001);
            long delta = id * 1000 / rate - Long.remainderUnsigned(scramble(0x082efa98ec4e6c89L ^ salted), 101);
            int chosen = (int) Long.remainderUnsigned(key, hot == 0 ? keys : keys - 1);
            if (hot != 0) {
                boolean hotKey = Long.remainderUnsigned(scramble(0x13198a2e03707344L ^ salted), 1000000) < hot;
                chosen = hotKey ? 0 : chosen + 1;
            }
            long relativeBucket = Math.floorDiv(delta, 5000);
            var cell = new Cell(chosen, epoch + relativeBucket * 5000);
            var sum = totals.computeIfAbsent(cell, ignored -> new long[3]);
            sum[0]++;
            sum[1] += valueIndex - 1000;
            sum[2] += checks[valueIndex];
        }
        var writer = new PrintWriter(System.out);
        writer.println("key,start_ms,count,sum,check");
        totals.entrySet().stream().sorted(Map.Entry.comparingByKey(
                java.util.Comparator.comparingLong(Cell::start).thenComparingInt(Cell::key)))
                .forEach(row -> {
                    var cell = row.getKey();
                    var sums = row.getValue();
                    writer.println(cell.key + "," + cell.start + "," + sums[0] + "," + sums[1] + "," + sums[2]);
                });
        writer.flush();
    }
}
