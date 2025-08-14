package com.example.rx;

/**
 * Интерфейс для выполнения задач в определённом потоке или пуле.
 */
public interface Scheduler {
    /**
     * Запустить задачу на исполнение.
     * @param task задача
     */
    void execute(Runnable task);
}