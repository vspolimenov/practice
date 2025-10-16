package com.vsp.threads;
import java.util.ArrayList;
import java.util.List;
import java.util.Stack;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

public class ReentrantLockWithCondition {
    private final Stack<String> stack = new Stack<>();
    private final int CAPACITY = 5;
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition stackEmptyCondition = lock.newCondition();
    private final Condition stackFullCondition = lock.newCondition();

    private int pushCount = 0;
    private int popCount = 0;
    private volatile boolean shutdown = false;

    public void pushToStack(String item) {
        if (shutdown) return;
        lock.lock();
        try {
            while (stack.size() == CAPACITY && !shutdown) {
                System.out.println("[" + Thread.currentThread().getName() + "] Stack is FULL. Waiting... (size: " + stack.size() + ")");
                try {
                    if (!stackFullCondition.await(1, TimeUnit.SECONDS)) {
                        if (shutdown) return;
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
            if (shutdown) return;

            stack.push(item);
            pushCount++;
            System.out.println("[" + Thread.currentThread().getName() + "] PUSHED: " + item + " (size: " + stack.size() + ", total pushes: " + pushCount + ")");
            stackEmptyCondition.signalAll();
        } finally {
            lock.unlock();
        }
    }

    public String popFromStack() {
        if (shutdown) return null;
        lock.lock();
        try {
            while (stack.isEmpty() && !shutdown) {
                System.out.println("[" + Thread.currentThread().getName() + "] Stack is EMPTY. Waiting... (size: " + 0 + ")");
                try {
                    if (!stackEmptyCondition.await(1, TimeUnit.SECONDS)) {
                        if (shutdown) return null;
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return null;
                }
            }
            if (shutdown || stack.isEmpty()) return null;

            String item = stack.pop();
            popCount++;
            System.out.println("[" + Thread.currentThread().getName() + "] POPPED: " + item + " (size: " + stack.size() + ", total pops: " + popCount + ")");
            stackFullCondition.signalAll();
            return item;
        } finally {
            lock.unlock();
        }
    }

    public int getStackSize() {
        lock.lock();
        try {
            return stack.size();
        } finally {
            lock.unlock();
        }
    }

    public void shutdown() {
        shutdown = true;
        System.out.println("=== Initiating shutdown ===");

        lock.lock();
        try {
            stackEmptyCondition.signalAll();
            stackFullCondition.signalAll();
        } finally {
            lock.unlock();
        }
    }

    public static void main(String[] args) {
        ReentrantLockWithCondition example = new ReentrantLockWithCondition();
        List<Thread> allThreads = new ArrayList<>();

        System.out.println("=== Starting Producer-Consumer Demo with Proper Shutdown ===");
        System.out.println("Stack capacity: " + example.CAPACITY);
        System.out.println("3 Producers and 2 Consumers will run for 10 seconds\n");

        for (int i = 0; i < 3; i++) {
            final int producerId = i;
            Thread producer = new Thread(() -> {
                while (!Thread.currentThread().isInterrupted() && !example.shutdown) {
                    try {
                        String item = "Item-" + producerId + "-" + System.currentTimeMillis();
                        example.pushToStack(item);
                        Thread.sleep(300 + (int)(Math.random() * 400));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        System.out.println("Producer-" + producerId + " interrupted and shutting down");
                        break;
                    }
                }
                System.out.println("Producer-" + producerId + " finished");
            }, "Producer-" + producerId);

            producer.start();
            allThreads.add(producer);
        }

        for (int i = 0; i < 2; i++) {
            Thread consumer = getConsumer(i, example);
            allThreads.add(consumer);
        }

        try {
            Thread.sleep(10000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        example.shutdown();

        System.out.println("\n=== Interrupting all threads ===");
        for (Thread thread : allThreads) {
            if (thread.isAlive()) {
                thread.interrupt();
            }
        }

        System.out.println("=== Waiting for threads to finish (max 3s) ===");
        boolean allFinished = false;
        long startWait = System.currentTimeMillis();

        while (!allFinished && (System.currentTimeMillis() - startWait < 3000)) {
            allFinished = true;
            for (Thread thread : allThreads) {
                if (thread.isAlive()) {
                    allFinished = false;
                    break;
                }
            }
            if (!allFinished) {
                try { Thread.sleep(200); } catch (InterruptedException e) { /* ignore */ }
            }
        }

        System.out.println("\n=== Final Statistics ===");
        System.out.println("  Stack size: " + example.getStackSize());
        System.out.println("  Total pushes: " + example.pushCount);
        System.out.println("  Total pops: " + example.popCount);
        System.out.println("  Remaining items: " + example.getStackSize());

        if (!example.stack.isEmpty()) {
            System.out.println("Remaining items in stack:");
            example.stack.forEach(item -> System.out.println("  " + item));
        }

        System.out.println("=== Demo completed successfully! All threads stopped. ===");

        int aliveThreads = 0;
        for (Thread thread : allThreads) {
            if (thread.isAlive()) {
                aliveThreads++;
                System.out.println("WARNING: Thread " + thread.getName() + " is still alive!");
            }
        }
        if (aliveThreads == 0) {
            System.out.println("✓ All threads terminated properly.");
        }
    }

    private static Thread getConsumer(int i, ReentrantLockWithCondition example) {
        final int consumerId = i;
        Thread consumer = new Thread(() -> {
            while (!Thread.currentThread().isInterrupted() && !example.shutdown) {
                try {
                    String item = example.popFromStack();
                    if (item != null) {
                        Thread.sleep(500 + (int)(Math.random() * 300));
                    } else {
                        break;
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    System.out.println("Consumer-" + consumerId + " interrupted and shutting down");
                    break;
                }
            }
            System.out.println("Consumer-" + consumerId + " finished");
        }, "Consumer-" + consumerId);

        consumer.start();
        return consumer;
    }
}