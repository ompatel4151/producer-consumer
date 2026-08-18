package com.pcsim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import com.pcsim.BufferFactory.Impl;

/**
 * Contract tests every correct implementation must satisfy. Parameterised over
 * the three real implementations (the broken one is excluded on purpose), so a
 * single test body verifies all of them.
 */
class BoundedBufferContractTest {

    @ParameterizedTest
    @EnumSource(names = {"SYNC", "LOCK", "QUEUE"})
    void putThenTakeReturnsItemsInFifoOrder(Impl impl) throws InterruptedException {
        BoundedBuffer<Integer> b = BufferFactory.create(impl, 4);
        for (int i = 0; i < 4; i++) b.put(i);
        for (int i = 0; i < 4; i++) assertEquals(i, b.take());
    }

    @ParameterizedTest
    @EnumSource(names = {"SYNC", "LOCK", "QUEUE"})
    void putBlocksWhenFull(Impl impl) throws InterruptedException {
        BoundedBuffer<Integer> b = BufferFactory.create(impl, 1);
        b.put(1); // buffer is now full

        AtomicBoolean secondPutReturned = new AtomicBoolean(false);
        Thread blocked = new Thread(() -> {
            try {
                b.put(2);
                secondPutReturned.set(true);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        });
        blocked.start();

        Thread.sleep(150);
        assertFalse(secondPutReturned.get(), "put() must block while the buffer is full");

        assertEquals(1, b.take());       // free a slot
        blocked.join(1000);
        assertTrue(secondPutReturned.get(), "put() must complete once a slot frees up");
    }

    @ParameterizedTest
    @EnumSource(names = {"SYNC", "LOCK", "QUEUE"})
    void takeBlocksWhenEmpty(Impl impl) throws InterruptedException {
        BoundedBuffer<Integer> b = BufferFactory.create(impl, 4);

        AtomicBoolean took = new AtomicBoolean(false);
        Thread blocked = new Thread(() -> {
            try {
                b.take();
                took.set(true);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        });
        blocked.start();

        Thread.sleep(150);
        assertFalse(took.get(), "take() must block while the buffer is empty");

        b.put(42);
        blocked.join(1000);
        assertTrue(took.get(), "take() must complete once an item is available");
    }

    @ParameterizedTest
    @EnumSource(names = {"SYNC", "LOCK", "QUEUE"})
    void takeIsInterruptibleWhileBlocked(Impl impl) throws InterruptedException {
        BoundedBuffer<Integer> b = BufferFactory.create(impl, 4); // empty => take() blocks

        AtomicReference<Throwable> thrown = new AtomicReference<>();
        Thread blocked = new Thread(() -> {
            try {
                b.take();
            } catch (Throwable t) {
                thrown.set(t);
            }
        });
        blocked.start();

        Thread.sleep(150);
        blocked.interrupt();               // must break out, not busy-wait forever
        blocked.join(1000);

        assertFalse(blocked.isAlive(), "interrupt must unblock a parked take()");
        assertInstanceOf(InterruptedException.class, thrown.get(),
                "a blocked take() must respond to interruption with InterruptedException");
    }

    @ParameterizedTest
    @EnumSource(names = {"SYNC", "LOCK", "QUEUE"})
    void constructorRejectsNonPositiveCapacity(Impl impl) {
        assertThrows(IllegalArgumentException.class, () -> BufferFactory.create(impl, 0));
    }
}
