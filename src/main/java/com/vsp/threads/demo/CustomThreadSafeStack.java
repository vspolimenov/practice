package com.vsp.threads.demo;
import java.util.ArrayList;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.TimeUnit;

public class CustomThreadSafeStack<T> {
    private final ArrayList<T> items = new ArrayList<>();
    private final int CAPACITY;
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition notEmpty = lock.newCondition();
    private final Condition notFull = lock.newCondition();

    private int pushCount = 0;
    private int popCount = 0;
    private volatile boolean shutdown = false;

    public CustomThreadSafeStack(int capacity) {
        this.CAPACITY = capacity;
    }

    public void push(T item) {
        if (shutdown) return;

        lock.lock();
        try {
            while (items.size() == CAPACITY && !shutdown) {
                System.out.println("[" + Thread.currentThread().getName() + "] Stack FULL. Waiting...");
                try {
                    if (!notFull.await(1, TimeUnit.SECONDS)) {
                        if (shutdown) return;
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }

            if (shutdown) return;

            items.add(item);
            pushCount++;

            System.out.println("[" + Thread.currentThread().getName() + "] PUSHED: " + item
                    + " (size: " + items.size() + ")");

            notEmpty.signalAll();

        } finally {
            lock.unlock();
        }
    }

    public T pop() {
        if (shutdown) return null;

        lock.lock();
        try {
            while (items.isEmpty() && !shutdown) {
                System.out.println("[" + Thread.currentThread().getName() + "] Stack EMPTY. Waiting...");
                try {
                    if (!notEmpty.await(1, TimeUnit.SECONDS)) {
                        if (shutdown) return null;
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return null;
                }
            }

            if (shutdown || items.isEmpty()) return null;

            T item = items.removeLast();  // LIFO
            popCount++;

            System.out.println("[" + Thread.currentThread().getName() + "] POPPED: " + item
                    + " (size: " + items.size() + ")");

            notFull.signalAll();
            return item;

        } finally {
            lock.unlock();
        }
    }

    public int size() {
        lock.lock();
        try {
            return items.size();
        } finally {
            lock.unlock();
        }
    }

    public void shutdown() {
        shutdown = true;
        lock.lock();
        try {
            notEmpty.signalAll();
            notFull.signalAll();
        } finally {
            lock.unlock();
        }
    }

    public int getPushCount() {
        return pushCount;
    }

    public int getPopCount() {
        return popCount;
    }

}