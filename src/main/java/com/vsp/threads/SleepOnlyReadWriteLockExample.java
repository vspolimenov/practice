package com.vsp.threads;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

public class SleepOnlyReadWriteLockExample {
    private final Map<String, String> map = new HashMap<>();
    private final ReadWriteLock lock = new ReentrantReadWriteLock();

    public void put(String key, String value) {
        lock.writeLock().lock();
        try {
            map.put(key, value);
            System.out.println("[" + System.currentTimeMillis() + "] " +
                    Thread.currentThread().getName() + " wrote: " + key + " = " + value);
        } finally {
            lock.writeLock().unlock();
        }
    }

    public String get(String key) {
        lock.readLock().lock();
        try {
            return map.get(key);
        } finally {
            lock.readLock().unlock();
        }
    }

    private void startReaders(String phase, int count) {
        System.out.println("=== PHASE " + phase + ": Starting " + count + " readers for " +
                1000 + "ms (should read " +
                (map.containsKey("key1") ? "newValue" : "null") + ") ===");

        for (int num = 0; num < count; num++) {
            new Thread(() -> {
                try {
                    long startTime = System.currentTimeMillis();
                    while (System.currentTimeMillis() - startTime < 1000) {
                        String value = get("key1");
                        System.out.println("[" + System.currentTimeMillis() + "] " +
                                Thread.currentThread().getName() + " read: " +
                                value + " (phase: " + phase + ")");
                        System.out.flush();
                        Thread.sleep(150);
                    }
                } catch (InterruptedException e) {
                    System.out.println(Thread.currentThread().getName() + " interrupted");
                }
            }, "Reader-" + phase + "-" + num).start();
        }
    }

    public static void main(String[] args) throws InterruptedException {
        SleepOnlyReadWriteLockExample example = new SleepOnlyReadWriteLockExample();

        example.startReaders("1", 3);
        Thread.sleep(1200);
        System.out.println("=== Phase 1 completed (stopping readers) ===");

        System.out.println("=== PHASE 2: Writer writing new value ===");
        example.put("key1", "newValue");
        System.out.println("=== Writer completed ===");

        example.startReaders("3", 5);
        Thread.sleep(1200);
        System.out.println("=== Phase 3 completed ===");

        System.out.println("=== BONUS: Second Writer (will block until all readers finish) ===");
        new Thread(() -> {
            try {
                Thread.sleep(200);
                example.put("key1", "updatedValue");
            } catch (InterruptedException e) { /* ignore */ }
        }, "SecondWriter").start();

        Thread.sleep(500);
        System.out.println("=== Final value in map: " + example.get("key1") + " ===");
        System.out.println("=== All Phases Completed Successfully (Sleep version) ===");
    }
}