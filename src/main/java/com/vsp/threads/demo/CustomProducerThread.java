package com.vsp.threads.demo;

class CustomProducerThread extends BaseWorkerThread {
    private final CustomThreadSafeStack<String> stack;
    private final int producerId;

    public CustomProducerThread(CustomThreadSafeStack<String> stack, int producerId, long baseDelayMs) {
        super("Producer", baseDelayMs);
        this.stack = stack;
        this.producerId = producerId;
    }

    @Override
    protected void performWork() {
        if (isShutdownRequested()) return;

        String item = "Item-P" + producerId + "-" + System.currentTimeMillis();
        stack.push(item);

        if (stack.size() == 0) {
            System.out.println("[" + getName() + "] Stack is EMPTY. Waiting for consumers...");
        } else if (stack.size() == stack.getClass().getDeclaredFields().length - 3) {
            System.out.println("[" + getName() + "] Stack is FULL. Waiting for consumers...");
        }
    }

    @Override
    protected void cleanup() {
        super.cleanup();
        System.out.println("[" + getName() + "] Flushing any pending items...");
    }
}
