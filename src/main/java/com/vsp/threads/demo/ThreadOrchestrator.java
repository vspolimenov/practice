package com.vsp.threads.demo;

import java.util.ArrayList;
import java.util.List;

class ThreadOrchestrator {
    private final List<BaseWorkerThread> workerThreads = new ArrayList<>();
    private final CustomThreadSafeStack<String> stack;

    public ThreadOrchestrator(int capacity) {
        this.stack = new CustomThreadSafeStack<>(capacity);
    }

    public void startProducers(int count, long baseDelayMs) {
        for (int i = 0; i < count; i++) {
            CustomProducerThread producer = new CustomProducerThread(stack, i, baseDelayMs);
            producer.start();
            workerThreads.add(producer);
            System.out.println("Started " + producer.getName());
        }
    }

    public void startConsumers(int count, long workDelayMs, long processingDelayMs) {
        for (int i = 0; i < count; i++) {
            CustomConsumerThread consumer = new CustomConsumerThread(stack, i, workDelayMs, processingDelayMs);
            consumer.start();
            workerThreads.add(consumer);
            System.out.println("Started " + consumer.getName());
        }
    }

    public void shutdownAll() {
        System.out.println("\n=== Initiating graceful shutdown ===");
        stack.shutdown();

        for (BaseWorkerThread thread : workerThreads) {
            thread.initiateShutdown();
        }
    }

    public void awaitTermination(long timeoutSeconds) {
        System.out.println("=== Waiting for termination (max " + timeoutSeconds + "s) ===");
        long startTime = System.currentTimeMillis();
        long timeoutMs = timeoutSeconds * 1000;

        while (System.currentTimeMillis() - startTime < timeoutMs) {
            boolean allDone = true;
            for (BaseWorkerThread thread : workerThreads) {
                if (thread.isAlive()) {
                    allDone = false;
                    break;
                }
            }

            if (allDone) {
                System.out.println("✓ All threads terminated successfully!");
                return;
            }

            try {
                Thread.sleep(500);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }

        System.out.println("⚠ Some threads may still be running (timeout reached)");
    }

    public void printStatistics() {
        System.out.println("\n=== FINAL STATISTICS ===");
        System.out.println("Stack size: " + stack.size());
        System.out.println("Total pushes: " + stack.getPushCount());
        System.out.println("Total pops: " + stack.getPopCount());

        long totalWork = 0;
        for (BaseWorkerThread thread : workerThreads) {
            totalWork += thread.getWorkCount();
            System.out.println("  " + thread.getName() + ": " + thread.getWorkCount() + " operations");
        }
        System.out.println("Total operations across all threads: " + totalWork);
    }
}
