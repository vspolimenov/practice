package com.vsp.threads.demo;

class CustomConsumerThread extends BaseWorkerThread {
    private final CustomThreadSafeStack<String> stack;
    private final long processingDelayMs;

    public CustomConsumerThread(CustomThreadSafeStack<String>  stack, int consumerId, long workDelayMs, long processingDelayMs) {
        super("Consumer", workDelayMs);
        this.stack = stack;
        this.processingDelayMs = processingDelayMs;
    }

    @Override
    protected void performWork() throws InterruptedException {
        if (isShutdownRequested()) return;

        String item = stack.pop();
        if (item != null) {
            System.out.println("[" + getName() + "] Processing: " + item);
            Thread.sleep(processingDelayMs + (long) (Math.random() * 200));
            System.out.println("[" + getName() + "] Completed processing: " + item);
        } else {
            System.out.println("[" + getName() + "] No items available. Waiting...");
            Thread.sleep(100);
        }
    }

    @Override
    protected void cleanup() {
        super.cleanup();
        System.out.println("[" + getName() + "] Finalizing any pending processing...");
    }
}
