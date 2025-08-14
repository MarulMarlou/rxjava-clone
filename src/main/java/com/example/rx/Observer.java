package com.example.rx;

/**
 * Наблюдатель реактивного потока.
 * @param <T> тип элементов.
 */
public interface Observer<T> {
    /** Вызывается при каждом новом элементе. */
    void onNext(T item);

    /** Вызывается при ошибке в потоке. */
    void onError(Throwable t);

    /** Вызывается при завершении потока. */
    void onComplete();
}