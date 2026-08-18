package com.pcsim;

/**
 * Chooses a buffer implementation by name so the CLI and tests can run the same
 * workload against every implementation.
 */
public final class BufferFactory {

    public enum Impl { SYNC, LOCK, QUEUE, BROKEN }

    public static Impl parse(String s) {
        return Impl.valueOf(s.trim().toUpperCase());
    }

    public static <T> BoundedBuffer<T> create(Impl impl, int capacity) {
        switch (impl) {
            case SYNC:   return new SyncBoundedBuffer<>(capacity);
            case LOCK:   return new LockBoundedBuffer<>(capacity);
            case QUEUE:  return new BlockingQueueBuffer<>(capacity);
            case BROKEN: return new BrokenNotifyBuffer<>(capacity);
            default:     throw new IllegalArgumentException("unknown impl: " + impl);
        }
    }

    private BufferFactory() {}
}
