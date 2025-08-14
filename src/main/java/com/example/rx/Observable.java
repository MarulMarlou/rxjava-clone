package com.example.rx;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

/**
 * Базовый класс для создания реактивного потока.
 * @param <T> тип элементов.
 */
public class Observable<T> {

    /** Интерфейс для эмиссии событий. */
    @FunctionalInterface
    public interface OnSubscribe<T> {
        void subscribe(Observer<T> observer);
    }

    private final OnSubscribe<T> onSubscribe;

    private Observable(OnSubscribe<T> onSubscribe) {
        this.onSubscribe = onSubscribe;
    }

    /**
     * Создаёт Observable из OnSubscribe-логики.
     */
    public static <T> Observable<T> create(OnSubscribe<T> onSubscribe) {
        return new Observable<>(onSubscribe);
    }

    /**
     * Подписка на поток с передачей интерфейса Observer.
     */
    public void subscribe(Observer<T> observer) {
        try {
            onSubscribe.subscribe(observer);
        } catch (Throwable t) {
            observer.onError(t);
        }
    }

    /**
     * Утилита: подписка с обработчиками onNext и onError.
     */
    public void subscribe(Consumer<T> onNext, Consumer<Throwable> onError, Runnable onComplete) {
        subscribe(new Observer<T>() {
            @Override
            public void onNext(T item) {
                onNext.accept(item);
            }

            @Override
            public void onError(Throwable t) {
                onError.accept(t);
            }

            @Override
            public void onComplete() {
                onComplete.run();
            }
        });
    }

    /**
     * Преобразует элементы потока с помощью mapper-функции.
     */
    public <R> Observable<R> map(java.util.function.Function<? super T, ? extends R> mapper) {
        return Observable.create(observer ->
                this.subscribe(
                        item -> {
                            R mapped;
                            try {
                                mapped = mapper.apply(item);
                            } catch (Throwable ex) {
                                observer.onError(ex);
                                return;
                            }
                            observer.onNext(mapped);
                        },
                        observer::onError,
                        observer::onComplete
                ));
    }

    /**
     * Фильтрует элементы потока по предикату.
     */
    public Observable<T> filter(java.util.function.Predicate<? super T> predicate) {
        return Observable.create(observer ->
                this.subscribe(
                        item -> {
                            boolean pass;
                            try {
                                pass = predicate.test(item);
                            } catch (Throwable ex) {
                                observer.onError(ex);
                                return;
                            }
                            if (pass) {
                                observer.onNext(item);
                            }
                        },
                        observer::onError,
                        observer::onComplete
                )
        );
    }

    /**
     * Подписка происходит в потоке указанного Scheduler.
     */
    public Observable<T> subscribeOn(Scheduler scheduler) {
        return Observable.create(observer ->
                scheduler.execute(() -> this.subscribe(observer))
        );
    }

    /**
     * Обработка onNext/onError/onComplete происходит в потоке указанного Scheduler.
     */
    public Observable<T> observeOn(Scheduler scheduler) {
        return Observable.create(observer ->
                this.subscribe(new Observer<T>() {
                    @Override
                    public void onNext(T item) {
                        scheduler.execute(() -> observer.onNext(item));
                    }

                    @Override
                    public void onError(Throwable t) {
                        scheduler.execute(() -> observer.onError(t));
                    }

                    @Override
                    public void onComplete() {
                        scheduler.execute(observer::onComplete);
                    }
                })
        );
    }

    @SuppressWarnings("unchecked")
    public Disposable subscribeWith(Observer<? super T> observer) {
        AtomicBoolean disposed = new AtomicBoolean(false);
        Observer<T> safeObserver = new Observer<T>() {
            @Override
            public void onNext(T item) {
                if (!disposed.get()) observer.onNext(item);
            }
            @Override
            public void onError(Throwable t) {
                if (!disposed.get()) observer.onError(t);
            }
            @Override
            public void onComplete() {
                if (!disposed.get()) observer.onComplete();
            }
        };

        try {
            onSubscribe.subscribe(safeObserver);
        } catch (Throwable t) {
            safeObserver.onError(t);
        }

        return new Disposable() {
            @Override public void dispose() { disposed.set(true); }
            @Override public boolean isDisposed() { return disposed.get(); }
        };
    }



    /**
     * Преобразует каждый элемент в новый Observable и объединяет потоки.
     */
    public <R> Observable<R> flatMap(java.util.function.Function<? super T, Observable<? extends R>> mapper) {
        return Observable.create(observer -> {
            this.subscribeWith(new Observer<T>() {
                final java.util.concurrent.atomic.AtomicInteger active = new java.util.concurrent.atomic.AtomicInteger(1);
                final java.util.concurrent.atomic.AtomicBoolean errorEmitted = new java.util.concurrent.atomic.AtomicBoolean(false);

                @Override
                public void onNext(T item) {
                    Observable<? extends R> inner;
                    try {
                        inner = mapper.apply(item);
                    } catch (Throwable ex) {
                        onError(ex);
                        return;
                    }
                    active.incrementAndGet();
                    // Исправление: создаём Observer<? extends R> через анонимный класс
                    inner.subscribeWith(new Observer<Object>() {
                        @Override
                        public void onNext(Object r) {
                            if (!errorEmitted.get()) observer.onNext((R) r);
                        }
                        @Override
                        public void onError(Throwable t) {
                            if (errorEmitted.compareAndSet(false, true)) {
                                observer.onError(t);
                            }
                        }
                        @Override
                        public void onComplete() {
                            if (active.decrementAndGet() == 0 && !errorEmitted.get()) {
                                observer.onComplete();
                            }
                        }
                    });
                }

                @Override
                public void onError(Throwable t) {
                    if (errorEmitted.compareAndSet(false, true)) {
                        observer.onError(t);
                    }
                }

                @Override
                public void onComplete() {
                    if (active.decrementAndGet() == 0 && !errorEmitted.get()) {
                        observer.onComplete();
                    }
                }
            });
        });
    }
}