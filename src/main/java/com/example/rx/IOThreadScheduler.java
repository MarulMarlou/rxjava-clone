package com.example.rx;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Пул задач с динамическим количеством потоков.
 */
public class IOThreadScheduler implements Scheduler {
    private static final ExecutorService executor = Executors.newCachedThreadPool();

    @Override
    public void execute(Runnable task) {
        executor.submit(task);
    }
}