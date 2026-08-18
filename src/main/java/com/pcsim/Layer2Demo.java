package com.pcsim;

/**
 * Layer 2 demo: N producers and M consumers over the same bounded buffer.
 *
 * Run:  java com.pcsim.Layer2Demo [capacity] [producers] [consumers] [items] [--broken]
 *
 * Default runs the correct {@link SyncBoundedBuffer}. Passing --broken swaps in
 * {@link BrokenNotifyBuffer} (notify() instead of notifyAll()) to show how the
 * naive signalling loses a wakeup and stalls under the same load.
 */
public final class Layer2Demo {

    public static void main(String[] args) throws InterruptedException {
        int capacity  = args.length > 0 ? Integer.parseInt(args[0]) : 4;
        int producers = args.length > 1 ? Integer.parseInt(args[1]) : 4;
        int consumers = args.length > 2 ? Integer.parseInt(args[2]) : 4;
        int items     = args.length > 3 ? Integer.parseInt(args[3]) : 100_000;
        boolean broken = args.length > 4 && "--broken".equals(args[4]);

        BoundedBuffer<Integer> buffer = broken
                ? new BrokenNotifyBuffer<>(capacity)
                : new SyncBoundedBuffer<>(capacity);

        System.out.printf("impl=%s capacity=%d producers=%d consumers=%d items=%d%n",
                buffer.getClass().getSimpleName(), capacity, producers, consumers, items);

        Workload.Result r = Workload.run(buffer, producers, consumers, items, 5_000);

        System.out.println("-----------------------------------------");
        if (r.deadlocked) {
            System.out.printf("DEADLOCK: no completion within timeout. produced=%d consumed=%d (of %d)%n",
                    r.produced, r.consumed, items);
            System.out.println("This is the notify()-vs-notifyAll() lost-wakeup failure.");
            System.exit(1);
        }
        System.out.printf("produced=%d consumed=%d  (match=%b, all items=%b)%n",
                r.produced, r.consumed, r.produced == r.consumed, r.ok(items));
        System.out.printf("elapsed=%dms  throughput=%.0f items/s%n",
                r.elapsedMs, r.consumed / (Math.max(r.elapsedMs, 1) / 1000.0));
    }
}
