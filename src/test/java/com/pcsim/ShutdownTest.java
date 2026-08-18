package com.pcsim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import com.pcsim.BufferFactory.Impl;

/**
 * Verifies the Layer 4 poison-pill shutdown: every produced item is delivered
 * (none lost, none stranded) and no thread is left blocked.
 */
class ShutdownTest {

    @ParameterizedTest
    @EnumSource(names = {"SYNC", "LOCK", "QUEUE"})
    void poisonPillShutdownDeliversEveryItem(Impl impl) throws InterruptedException {
        int producers = 4, consumers = 4, perProducer = 5_000;
        long expected = (long) producers * perProducer;

        ShutdownDemo.Result r =
                ShutdownDemo.run(impl, 8, producers, consumers, perProducer, 10_000);

        assertFalse(r.deadlocked, "shutdown must not deadlock");
        assertEquals(expected, r.produced, "all items produced");
        assertEquals(expected, r.consumed, "all items consumed (none lost to shutdown)");
    }
}
