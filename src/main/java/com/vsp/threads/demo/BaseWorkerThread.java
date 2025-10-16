package com.vsp.threads.demo;

import java.util.concurrent.atomic.AtomicBoolean;

abstract class BaseWorkerThread extends Thread {
    protected final AtomicBoolean shutdown = new AtomicBoolean(false);
    protected long workCount = 0;
    protected final String namePrefix;
    protected final long baseDelayMs;

    public BaseWorkerThread(String namePrefix, long baseDelayMs) {
        this.namePrefix = namePrefix;
        this.baseDelayMs = baseDelayMs;
        setName(namePrefix + "-" + System.currentTimeMillis());
    }

    public void initiateShutdown() {
        shutdown.set(true);
        interrupt();
    }

    public boolean isShutdownRequested() {
        return shutdown.get() || Thread.currentThread().isInterrupted();
    }

    public long getWorkCount() {
        return workCount;
    }

    protected abstract void performWork() throws InterruptedException;

    @Override
    public void run() {
        System.out.println("[" + getName() + "] Started");
        try {
            while (!isShutdownRequested()) {
                performWork();
                workCount++;

                long delay = baseDelayMs + (long) (Math.random() * baseDelayMs);
                if (!isShutdownRequested()) {
                    Thread.sleep(delay);
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            System.out.println("[" + getName() + "] Interrupted during work");
        } catch (Exception e) {
            System.err.println("[" + getName() + "] Unexpected error: " + e.getMessage());
            e.printStackTrace();
        } finally {
            cleanup();
            System.out.println("[" + getName() + "] Stopped. Total work: " + workCount);
        }
    }

    protected void cleanup() {
        System.out.println("[" + getName() + "] Performing cleanup...");
    }
}
