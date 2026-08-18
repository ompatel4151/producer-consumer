package com.pcsim;

import java.util.Random;

/**
 * Stress test that would surface a locking bug if one existed.
 *
 * A single passing run of a concurrent program proves almost nothing — races are
 * timing-dependent. This runs many iterations with small buffers and lopsided
 * producer/consumer counts (the conditions that maximise lock contention and
 * blocking), and after each one asserts the invariant that matters:
 *
 *      produced == consumed == items,  and no deadlock.
 *
 * If the buffer ever overran, dropped, or double-delivered an item, or lost a
 * wakeup, the totals would not line up (or the watchdog would fire) and this
 * exits non-zero. Run it against the broken buffer to see it actually fail.
 *
 * Run:  java com.pcsim.StressTest [iterations] [--broken]
 */
public final class StressTest {

    public static void main(String[] args) throws InterruptedException {
        int iterations = args.length > 0 ? Integer.parseInt(args[0]) : 300;
        boolean broken = args.length > 1 && "--broken".equals(args[1]);

        Random rnd = new Random(42);
        int failures = 0;

        for (int i = 0; i < iterations; i++) {
            int capacity  = 1 + rnd.nextInt(8);     // small buffers => heavy blocking
            int producers = 1 + rnd.nextInt(8);
            int consumers = 1 + rnd.nextInt(8);
            int items     = 500 + rnd.nextInt(5_000);

            BoundedBuffer<Integer> buffer = broken
                    ? new BrokenNotifyBuffer<>(capacity)
                    : new SyncBoundedBuffer<>(capacity);

            Workload.Result r = Workload.run(buffer, producers, consumers, items, 5_000);

            if (!r.ok(items)) {
                failures++;
                System.out.printf(
                        "FAIL iter=%d cap=%d P=%d C=%d items=%d -> produced=%d consumed=%d deadlocked=%b%n",
                        i, capacity, producers, consumers, items, r.produced, r.consumed, r.deadlocked);
                if (broken) break; // one demonstration of the bug is enough
            }
        }

        System.out.println("-----------------------------------------");
        System.out.printf("iterations=%d failures=%d%n", iterations, failures);
        if (failures == 0) {
            System.out.println("PASS: produced == consumed == items on every run, no deadlock.");
        } else {
            System.out.println("FAILURES DETECTED (expected when running --broken).");
            System.exit(1);
        }
    }
}
