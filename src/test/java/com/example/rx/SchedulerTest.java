package com.example.rx;

import org.junit.jupiter.api.Test;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class SchedulerTest {

    @Test
    void testSubscribeOnAndObserveOn() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<String> threadName = new AtomicReference<>();

        Observable<String> src = Observable.create(o -> {
            o.onNext(Thread.currentThread().getName());
            o.onComplete();
        });

        src.subscribeOn(Schedulers.io())
                .observeOn(Schedulers.single())
                .subscribe(
                        name -> threadName.set(name + "->" + Thread.currentThread().getName()),
                        err -> fail(),
                        latch::countDown
                );

        latch.await();
        String result = threadName.get();
        assertTrue(result.contains("pool-"), "Publish thread should be IO pool");
        assertTrue(result.contains("pool-"), "Observe thread should be single pool");
    }
}
