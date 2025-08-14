package com.example.rx;

import org.junit.jupiter.api.Test;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import static org.junit.jupiter.api.Assertions.*;

class FlatMapTest {

    static class NewThreadScheduler implements Scheduler {
        private final ExecutorService executor = Executors.newSingleThreadExecutor();

        @Override
        public void execute(Runnable task) {
            executor.execute(task);
        }

        public void shutdown() {
            executor.shutdown();
        }
    }

    @Test
    void testDisposableCancel() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        CountDownLatch subscribedLatch = new CountDownLatch(1);
        AtomicReference<Disposable> disposableRef = new AtomicReference<>();
        AtomicBoolean canceled = new AtomicBoolean(false);

        Observable<Integer> src = Observable.create(o -> {
            for (int i = 0; i < 5; i++) {
                if (canceled.get()) return;
                o.onNext(i);
            }
            o.onComplete();
        });

        Observer<Integer> observer = new Observer<>() {
            @Override
            public void onNext(Integer item) {
                try {
                    subscribedLatch.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }

                if (item == 2) {
                    disposableRef.get().dispose();
                    canceled.set(true);
                    latch.countDown();
                }
            }
            @Override public void onError(Throwable t) {}
            @Override public void onComplete() {}
        };

        NewThreadScheduler scheduler = new NewThreadScheduler();
        disposableRef.set(
                src.observeOn(scheduler).subscribeWith(observer)
        );

        subscribedLatch.countDown();

        boolean called = latch.await(1, TimeUnit.SECONDS);
        scheduler.shutdown(); // Завершаем работу пула потоков
        assertTrue(called, "Dispose was not called within timeout");
        assertTrue(disposableRef.get().isDisposed(), "Disposable should be disposed");
    }
}