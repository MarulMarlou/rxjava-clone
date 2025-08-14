package com.example.rx;

/**
 * Интерфейс для отмены подписки.
 */
public interface Disposable {
    /** Отменяет подписку. */
    void dispose();

    /** Проверяет, отменена ли подписка. */
    boolean isDisposed();
}