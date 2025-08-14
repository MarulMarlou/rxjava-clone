package com.example.rx;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Пул задач с фиксированным количеством потоков.
 */
public class ComputationScheduler implements Scheduler {
    private static final int N = Runtime.getRuntime().availableProcessors();
    private static final ExecutorService executor = Executors.newFixedThreadPool(N);

    @Override
    public void execute(Runnable task) {
        executor.submit(task);
    }
}