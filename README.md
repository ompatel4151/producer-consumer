# Producer-Consumer (Bounded Buffer) Simulation

[![CI](https://github.com/ompatel4151/producer-consumer/actions/workflows/ci.yml/badge.svg)](https://github.com/ompatel4151/producer-consumer/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Java 21](https://img.shields.io/badge/Java-21-orange.svg)](https://adoptium.net/)

A small Java project working through the classic **producer-consumer** problem:
several producer threads and several consumer threads sharing a fixed-size buffer,
with correct blocking, no busy-waiting, and a clean, deadlock-free shutdown.

Each layer is a teaching step, and all of them stay runnable:

| Layer | Focus |
|-------|-------|
| 1 | Single producer / single consumer over a bounded buffer using `synchronized` + `wait()`/`notifyAll()` |
| 2 | Scale to many producers / many consumers; why the naive signalling breaks |
| 3 | Second implementation with `ReentrantLock` + two `Condition`s, plus a `BlockingQueue` variant; tradeoffs |
| 4 | Clean poison-pill shutdown with no lost items or deadlock |

> Status: **Complete (Layers 1 to 4).**

## The problem

A bounded buffer is shared state that many threads touch at once. Two things must
hold:

1. **Mutual exclusion.** No two threads may read or change the buffer's contents
   at the same time, or the size checks and insert/remove races corrupt it.
2. **Coordination.** A producer must block when the buffer is full and a consumer
   must block when it is empty, waking only when that actually changes, without
   spinning the CPU.

## Layout

```
src/main/java/com/pcsim/
  BoundedBuffer.java       # shared interface; every implementation satisfies it
  SyncBoundedBuffer.java   # Layer 1: intrinsic lock + wait/notifyAll (correct)
  BrokenNotifyBuffer.java  # Layer 2: same but notify(); deliberately broken, for contrast
  LockBoundedBuffer.java   # Layer 3: ReentrantLock + notFull/notEmpty Conditions
  BlockingQueueBuffer.java # Layer 3: ArrayBlockingQueue (the stdlib answer)
  Workload.java            # N-producer / M-consumer runner with a deadlock watchdog
  ShutdownDemo.java        # Layer 4: poison-pill graceful shutdown
  BufferFactory.java       # select an implementation by name
  Main.java                # unified CLI (run / stress / shutdown)
  Layer1Demo.java          # 1 producer, 1 consumer demo
  Layer2Demo.java          # N producers, M consumers demo (+ --broken)
  StressTest.java          # many randomized runs asserting produced == consumed == items
src/test/java/com/pcsim/
  BoundedBufferContractTest.java # blocking/interrupt/FIFO/capacity contract (all impls)
  ConcurrencyStressTest.java     # randomized invariant checks that would catch a race
  ShutdownTest.java              # poison-pill shutdown delivers every item
```

## Requirements

A JDK 21+ (`java -version`) and Maven (`mvn -version`). If you installed a
keg-only Homebrew JDK, point Maven at it with
`export JAVA_HOME=/opt/homebrew/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home`.

## Build & test

```bash
mvn test          # compile and run the full JUnit 5 suite (21 tests)
mvn package       # build the jar into target/
```

## Run

The demos and CLI have `main` methods; run them against the compiled classes:

```bash
mvn -q compile    # or: javac -d target/classes $(find src/main/java -name '*.java')
```

Unified CLI (the main entry point):

```bash
# run a workload   [--impl sync|lock|queue|broken]
java -cp target/classes com.pcsim.Main --mode run --impl lock --capacity 8 --producers 8 --consumers 4 --items 200000

# graceful shutdown that drains every item
java -cp target/classes com.pcsim.Main --mode shutdown --impl queue --producers 4 --consumers 4 --items 100000

# stress test: many randomized runs, asserts produced == consumed == items
java -cp target/classes com.pcsim.Main --mode stress --impl lock --iterations 300
java -cp target/classes com.pcsim.Main --mode stress --impl broken --iterations 300   # expect a FAIL
```

Per-layer teaching demos:

```bash
java -cp target/classes com.pcsim.Layer1Demo 4 20                      # 1 producer, 1 consumer
java -cp target/classes com.pcsim.Layer2Demo 4 4 4 100000             # N producers, M consumers
java -cp target/classes com.pcsim.Layer2Demo 2 8 8 200000 --broken   # watch notify() deadlock
java -cp target/classes com.pcsim.ShutdownDemo lock 8 4 4 25000       # poison-pill shutdown
```

## What each layer demonstrates

**Layer 1: correctness primitives.** `SyncBoundedBuffer` makes the buffer a
monitor: `put`/`take` are `synchronized`, so the "is there room? / is there an
item?" check and the insert/remove happen atomically. The guard is a `while`
loop, never `if`, because a thread returning from `wait()` has to re-acquire the
lock and re-test the condition. Another thread may have changed it in the
meantime, and the JVM also allows spurious wakeups.

**Layer 2: what scaling exposes.** Many producers and consumers need *no change*
to the correct buffer; the `while` + `notifyAll()` idiom was already right. What
scaling exposes is the cost of shortcuts. `BrokenNotifyBuffer` is identical except
it uses `notify()`. All producers and consumers wait in one shared wait set, so a
signal meant for a consumer can wake another producer instead; that producer
can't proceed and re-waits, the signal is lost, and under load the system
deadlocks. `--impl broken` reproduces it on demand.

**Layer 3: a better tool for signalling.** `LockBoundedBuffer` uses an explicit
`ReentrantLock` with *two* condition queues: producers wait on `notFull`,
consumers on `notEmpty`. Because each queue holds only one kind of waiter, it can
`signal()` exactly one correct thread instead of broadcasting, so there are no
wrong-waiter wakeups and no thundering herd. `BlockingQueueBuffer` shows the
practical answer: `ArrayBlockingQueue` already *is* this design, written and
tested by the JDK authors.

| Implementation | Signalling | Pros | Cons |
|---|---|---|---|
| `synchronized` + `wait`/`notifyAll` | one anonymous wait set, so it must broadcast | simplest, no imports, lock auto-released | wakes all waiters (wasteful); one condition only; no timed/interruptible lock acquisition |
| `ReentrantLock` + `Condition` | separate `notFull`/`notEmpty`, so it can target a `signal()` | precise wakeups; `tryLock`, timed & interruptible acquire; fairness option | must `unlock()` in `finally` (forget = stuck lock); more verbose |
| `ArrayBlockingQueue` | handled internally (same design as above) | correct, well tested, least code | you give up control of the exact policy and fine-grained observability, which is usually the right default in real code |

**Layer 4: clean shutdown.** The hard part is that consumers block in `take()`
on an empty buffer; after the last item, nothing wakes them. `ShutdownDemo` uses a
**poison pill**: once every producer has finished, it pushes one sentinel per
consumer through the *same* buffer. Because the sentinels travel the normal FIFO
path, every real item queued ahead of them is taken first (nothing is lost); one
pill per consumer means every consumer exits and none is stranded. It stays
deadlock-free because pills are inserted only after producers finish (so no real
item ends up behind a pill) and while consumers are still draining (so a pill
`put` can't block forever).

Interrupting the consumers is the other option. It is simpler, but it aborts a
thread parked in `take()` immediately, dropping any items still in the buffer.
That is the right tool for an *abortive* "stop now, discard remaining work"
shutdown, and the wrong tool when the requirement is "let all items finish." The
Lock and Queue buffers use interruptible waits, so an abortive interrupt shutdown
is still available when that is what you want.

## Verifying it actually works

A single green run of a concurrent program proves little, because races depend on
timing. `--mode stress` runs hundreds of iterations with small buffers and
lopsided producer/consumer counts (maximum contention and blocking) and, after
each one, asserts the only invariant that matters: `produced == consumed == items`,
with a watchdog for deadlock. All three correct implementations pass 300
randomized runs; `--impl broken` fails within a handful of iterations.
