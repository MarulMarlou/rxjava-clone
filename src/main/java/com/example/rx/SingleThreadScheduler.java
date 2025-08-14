package com.example.rx;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Единичный поток для последовательного выполнения.
 */
public class SingleThreadScheduler implements Scheduler {
    private static final ExecutorService executor = Executors.newSingleThreadExecutor();

    @Override
    public void execute(Runnable task) {
        executor.submit(task);
    }
}