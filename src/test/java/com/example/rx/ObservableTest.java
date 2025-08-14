package com.example.rx;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;
import java.util.ArrayList;
import java.util.List;

class ObservableTest {

    @Test
    void testSimpleOnNextAndComplete() {
        List<Integer> received = new ArrayList<>();
        boolean[] completed = {false};

        Observable<Integer> obs = Observable.create(o -> {
            o.onNext(10);
            o.onNext(20);
            o.onComplete();
        });

        obs.subscribe(
                received::add,
                err -> fail("No error expected"),
                () -> completed[0] = true
        );

        assertEquals(List.of(10, 20), received);
        assertTrue(completed[0]);
    }

    @Test
    void testOnError() {
        RuntimeException ex = new RuntimeException("failure");
        Throwable[] error = {null};

        Observable<Object> obs = Observable.create(o -> {
            throw ex;
        });

        obs.subscribe(
                item -> fail("No items"),
                err -> error[0] = err,
                () -> fail("Should not complete")
        );

        assertSame(ex, error[0]);
    }
}
