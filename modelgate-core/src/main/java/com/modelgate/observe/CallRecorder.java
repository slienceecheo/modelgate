package com.modelgate.observe;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Buffers call records and writes them in batches.
 *
 * <p>The queue is bounded and {@code offer} never waits. When it is full a record is dropped and a counter is
 * incremented, because the alternative — blocking the request path until the database catches up — turns a
 * slow database into a slow gateway. Losing the occasional audit row is the cheaper failure.
 *
 * <p>Flushing is driven by a timer on a background thread, never by the request. Two hundred rows or half a
 * second, whichever comes first, is the batching the plan calls for; the defaults here are a 4096-entry queue
 * and a 500 ms interval.
 */
@Component
public class CallRecorder implements SmartLifecycle {

    private static final Logger LOG = LoggerFactory.getLogger(CallRecorder.class);
    private static final int DEFAULT_CAPACITY = 4096;
    private static final int MAX_BATCH = 200;

    private final CallRecordRepository repository;
    private final MetricsRecorder metrics;
    private final BlockingQueue<CallRecord> queue;
    private final long flushIntervalMillis;

    private final AtomicReference<reactor.core.Disposable> running = new AtomicReference<>();

    @org.springframework.beans.factory.annotation.Autowired
    public CallRecorder(CallRecordRepository repository, MetricsRecorder metrics) {
        this(repository, metrics, DEFAULT_CAPACITY, 500L);
    }

    CallRecorder(CallRecordRepository repository, MetricsRecorder metrics, int capacity, long flushIntervalMillis) {
        this.repository = repository;
        this.metrics = metrics;
        this.queue = new ArrayBlockingQueue<>(Math.max(1, capacity));
        this.flushIntervalMillis = flushIntervalMillis <= 0 ? 500L : flushIntervalMillis;
    }

    /** Queue a record. Never blocks: a full queue drops the record and is counted. */
    public void record(CallRecord record) {
        if (record == null) {
            return;
        }
        if (!queue.offer(record)) {
            metrics.recordCallRecordDropped();
        }
    }

    /** Write whatever is queued right now. Errors are logged and swallowed — a flush is not worth a request. */
    public void flushOnce() {
        try {
            List<CallRecord> batch = new ArrayList<>(MAX_BATCH);
            queue.drainTo(batch, MAX_BATCH);
            if (!batch.isEmpty()) {
                repository.insertBatch(batch);
            }
        } catch (RuntimeException e) {
            LOG.debug("call record flush failed: {}", e.toString());
        }
    }

    @Override
    public void start() {
        if (running.get() != null) {
            return;
        }
        // JDBC is blocking: run the flush on boundedElastic rather than the shared parallel scheduler that
        // Flux.interval defaults to, so a slow database cannot starve other timers.
        reactor.core.Disposable subscription =
                reactor.core.publisher.Flux.interval(Duration.ofMillis(flushIntervalMillis))
                        .flatMap(tick -> reactor.core.publisher.Flux.defer(() -> {
                            flushOnce();
                            return reactor.core.publisher.Flux.empty();
                        }))
                        .subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic())
                        .subscribe();
        running.set(subscription);
    }

    @Override
    public void stop() {
        reactor.core.Disposable subscription = running.getAndSet(null);
        if (subscription != null) {
            subscription.dispose();
        }
        // Best effort: write what is left so a graceful shutdown does not throw away queued records.
        flushOnce();
    }

    @Override
    public boolean isRunning() {
        reactor.core.Disposable subscription = running.get();
        return subscription != null && !subscription.isDisposed();
    }
}
