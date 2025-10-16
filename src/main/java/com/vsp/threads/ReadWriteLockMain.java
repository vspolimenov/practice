package com.vsp.threads;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

public class ReadWriteLockMain {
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

    private void startReaders(String phase, int count, CountDownLatch latch) {
        for (int num = 0; num < count; num++) {
            new Thread(() -> {
                try {
                    for (int j = 0; j < 2; j++) {
                        String value = get("key1");
                        System.out.println("[" + System.currentTimeMillis() + "] " +
                                Thread.currentThread().getName() + " read: " +
                                value + " (phase: " + phase + ", iteration " + j + ")");
                        System.out.flush();
                        Thread.sleep(100);
                    }
                } catch (InterruptedException e) {
                    System.out.println(Thread.currentThread().getName() + " interrupted");
                } finally {
                    latch.countDown();
                }
            }, "Reader-" + phase + "-" + num).start();
        }
    }

    public static void main(String[] args) throws InterruptedException {
        ReadWriteLockMain example = new ReadWriteLockMain();

        System.out.println("=== PHASE 1: Starting initial readers (should read null) ===");
        CountDownLatch phase1Latch = new CountDownLatch(3);
        example.startReaders("Phase1", 3, phase1Latch);
        phase1Latch.await();  // Изчакай Phase 1 да завърши
        System.out.println("=== Phase 1 completed ===");

        System.out.println("=== PHASE 2: Writer writing new value ===");
        example.put("key1", "newValue");
        System.out.println("=== Writer completed ===");

        System.out.println("=== PHASE 3: Starting 5 new readers (should read newValue) ===");
        CountDownLatch phase3Latch = new CountDownLatch(5);
        example.startReaders("Phase3", 5, phase3Latch);
        phase3Latch.await();  // Изчакай новите Reader-и
        System.out.println("=== All Phases Completed Successfully ===");
    }
}