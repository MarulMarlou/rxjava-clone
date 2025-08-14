package com.example.rx;

import org.junit.jupiter.api.Test;
import java.util.ArrayList;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;

class OperatorTest {

    @Test
    void testMapOperator() {
        List<String> out = new ArrayList<>();
        Observable<Integer> src = Observable.create(o -> {
            o.onNext(1);
            o.onNext(2);
            o.onComplete();
        });

        src.map(i -> "x" + (i * 2))
                .subscribe(out::add, err -> fail(), () -> {});

        assertEquals(List.of("x2", "x4"), out);
    }

    @Test
    void testFilterOperator() {
        List<Integer> out = new ArrayList<>();
        Observable<Integer> src = Observable.create(o -> {
            for (int i = 1; i <= 5; i++) o.onNext(i);
            o.onComplete();
        });

        src.filter(i -> i % 2 == 0)
                .subscribe(out::add, err -> fail(), () -> {});

        assertEquals(List.of(2, 4), out);
    }
}
