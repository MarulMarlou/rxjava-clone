package com.example;

import com.example.rx.Observable;
import com.example.rx.Schedulers;

public class App 
{
    public static void main(String[] args) {
        Observable<Integer> source = Observable.create(observer -> {
            for (int i = 1; i <= 5; i++) {
                observer.onNext(i);
            }
            observer.onComplete();
        });

        source
                .subscribeOn(Schedulers.io())
                .filter(i -> i % 2 == 1)
                .map(i -> "Item: " + i)
                .observeOn(Schedulers.single())
                .subscribe(
                        System.out::println,
                        err -> System.err.println("ERROR: " + err),
                        () -> System.out.println("Completed")
                );

        // Ждём, чтобы фоновые задачи завершились
        try {
            Thread.sleep(500);
        } catch (InterruptedException ignored) {}
    }
}
