package com.pcsim;

import java.util.Random;

import com.pcsim.BufferFactory.Impl;

/**
 * Unified command-line entry point.
 *
 *   java com.pcsim.Main [--mode run|stress|shutdown] [--impl sync|lock|queue|broken]
 *                       [--capacity N] [--producers N] [--consumers N] [--items N]
 *                       [--iterations N]
 *
 * Examples:
 *   java com.pcsim.Main --mode run --impl lock --producers 8 --consumers 4 --items 200000
 *   java com.pcsim.Main --mode shutdown --impl queue --producers 4 --consumers 4 --items 100000
 *   java com.pcsim.Main --mode stress --impl lock --iterations 300
 */
public final class Main {

    public static void main(String[] args) throws InterruptedException {
        String mode = "run";
        Impl impl = Impl.LOCK;
        int capacity = 8, producers = 4, consumers = 4, items = 100_000, iterations = 300;

        for (int i = 0; i < args.length - 1; i += 2) {
            String v = args[i + 1];
            switch (args[i]) {
                case "--mode":       mode = v; break;
                case "--impl":       impl = BufferFactory.parse(v); break;
                case "--capacity":   capacity = Integer.parseInt(v); break;
                case "--producers":  producers = Integer.parseInt(v); break;
                case "--consumers":  consumers = Integer.parseInt(v); break;
                case "--items":      items = Integer.parseInt(v); break;
                case "--iterations": iterations = Integer.parseInt(v); break;
                default: throw new IllegalArgumentException("unknown flag: " + args[i]);
            }
        }

        switch (mode) {
            case "run":      run(impl, capacity, producers, consumers, items); break;
            case "shutdown": shutdown(impl, capacity, producers, consumers, items); break;
            case "stress":   stress(impl, iterations); break;
            default: throw new IllegalArgumentException("unknown mode: " + mode);
        }
    }

    private static void run(Impl impl, int cap, int p, int c, int items) throws InterruptedException {
        System.out.printf("[run] impl=%s capacity=%d producers=%d consumers=%d items=%d%n", impl, cap, p, c, items);
        BoundedBuffer<Integer> buffer = BufferFactory.create(impl, cap);
        Workload.Result r = Workload.run(buffer, p, c, items, 5_000);
        if (r.deadlocked) {
            System.out.printf("DEADLOCK: produced=%d consumed=%d of %d%n", r.produced, r.consumed, items);
            System.exit(1);
        }
        System.out.printf("produced=%d consumed=%d (all items=%b)  %dms  %.0f items/s%n",
                r.produced, r.consumed, r.ok(items), r.elapsedMs,
                r.consumed / (Math.max(r.elapsedMs, 1) / 1000.0));
    }

    private static void shutdown(Impl impl, int cap, int p, int c, int items) throws InterruptedException {
        int perProd = Math.max(1, items / p);
        System.out.printf("[shutdown] impl=%s capacity=%d producers=%d consumers=%d itemsPerProducer=%d%n",
                impl, cap, p, c, perProd);
        ShutdownDemo.Result r = ShutdownDemo.run(impl, cap, p, c, perProd, 5_000);
        long expected = (long) p * perProd;
        if (r.deadlocked) {
            System.out.printf("DEADLOCK during shutdown: produced=%d consumed=%d of %d%n", r.produced, r.consumed, expected);
            System.exit(1);
        }
        System.out.printf("produced=%d consumed=%d expected=%d (all delivered=%b)  %dms%n",
                r.produced, r.consumed, expected, r.ok(expected), r.elapsedMs);
    }

    private static void stress(Impl impl, int iterations) throws InterruptedException {
        System.out.printf("[stress] impl=%s iterations=%d%n", impl, iterations);
        Random rnd = new Random(42);
        int failures = 0;
        for (int i = 0; i < iterations; i++) {
            int cap = 1 + rnd.nextInt(8), p = 1 + rnd.nextInt(8), c = 1 + rnd.nextInt(8);
            int items = 500 + rnd.nextInt(5_000);
            Workload.Result r = Workload.run(BufferFactory.create(impl, cap), p, c, items, 5_000);
            if (!r.ok(items)) {
                failures++;
                System.out.printf("FAIL iter=%d cap=%d P=%d C=%d items=%d -> produced=%d consumed=%d deadlocked=%b%n",
                        i, cap, p, c, items, r.produced, r.consumed, r.deadlocked);
                if (impl == Impl.BROKEN) break;
            }
        }
        System.out.printf("iterations=%d failures=%d -> %s%n", iterations, failures, failures == 0 ? "PASS" : "FAIL");
        if (failures != 0) System.exit(1);
    }

    private Main() {}
}
