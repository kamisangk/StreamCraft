package com.streamcraft.service.pipeline.client;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.function.Function;

/** Separate job and vertex pools so workers waiting for nested reads cannot starve them. */
public final class RuntimeBatch {
    private final ThreadPoolExecutor workers;
    private final int parallelism;
    private final long budgetMillis;

    public RuntimeBatch(String name, int capacity, int parallelism, long budgetMillis) {
        this.parallelism = parallelism;
        this.budgetMillis = budgetMillis;
        this.workers = new ThreadPoolExecutor(capacity, capacity, 30, TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(capacity), runnable -> {
                    var thread = new Thread(runnable, name);
                    thread.setDaemon(true);
                    return thread;
                });
        workers.allowCoreThreadTimeOut(true);
    }

    public <T, R> List<R> collect(List<T> items, Function<T, R> query, Function<T, R> unavailable) {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(budgetMillis);
        var cursor = new AtomicInteger();
        var results = new AtomicReferenceArray<R>(items.size());
        var tasks = new ArrayList<Future<?>>();
        try {
            for (int i = 0; i < Math.min(parallelism, items.size()); i++) {
                try {
                    tasks.add(workers.submit(() -> {
                        while (!Thread.currentThread().isInterrupted() && System.nanoTime() < deadline) {
                            int index = cursor.getAndIncrement();
                            if (index >= items.size()) return;
                            try {
                                R result = query.apply(items.get(index));
                                if (System.nanoTime() < deadline) results.set(index, result);
                            } catch (RuntimeException ignored) {
                                // Only this item falls back. The worker can serve the next independent read.
                            }
                        }
                    }));
                } catch (RejectedExecutionException saturated) {
                    break;
                }
            }
            for (var task : tasks) task.get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        } catch (java.util.concurrent.TimeoutException expired) {
            // Consume just the completed items, including those behind a slow read.
        } catch (java.util.concurrent.ExecutionException failed) {
            throw new IllegalStateException("Runtime observation failed", failed.getCause());
        } finally {
            tasks.forEach(task -> task.cancel(true));
            workers.purge();
        }
        var ordered = new ArrayList<R>(items.size());
        for (int i = 0; i < items.size(); i++) {
            R result = results.get(i);
            ordered.add(result == null ? unavailable.apply(items.get(i)) : result);
        }
        return ordered;
    }
}
