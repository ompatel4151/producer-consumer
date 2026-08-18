package com.pcsim;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Random;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import com.pcsim.BufferFactory.Impl;

/**
 * The test that would actually catch a locking bug. A single concurrent run
 * proves little, so each implementation is hammered with many randomized
 * workloads under small buffers and lopsided producer/consumer counts (maximum
 * contention), asserting the invariant that no race can preserve:
 *
 *     produced == consumed == items, with no deadlock.
 *
 * If a buffer ever overran, dropped, or double-delivered an item, or lost a
 * wakeup, one of these iterations fails.
 */
class ConcurrencyStressTest {

    @ParameterizedTest
    @EnumSource(names = {"SYNC", "LOCK", "QUEUE"})
    void producedEqualsConsumedAcrossManyRandomizedRuns(Impl impl) throws InterruptedException {
        Random rnd = new Random(1234);
        for (int i = 0; i < 60; i++) {
            int capacity  = 1 + rnd.nextInt(8);
            int producers = 1 + rnd.nextInt(8);
            int consumers = 1 + rnd.nextInt(8);
            int items     = 500 + rnd.nextInt(4_000);

            BoundedBuffer<Integer> buffer = BufferFactory.create(impl, capacity);
            Workload.Result r = Workload.run(buffer, producers, consumers, items, 10_000);

            assertFalse(r.deadlocked,
                    () -> "deadlock: cap=" + capacity + " P=" + producers + " C=" + consumers);
            assertEquals(items, r.produced, "produced count");
            assertEquals(items, r.consumed, "consumed count");
        }
    }
}
