package com.vsp.threads.demo;

public class CustomThreadDemo {
    public static void main(String[] args) {
        ThreadOrchestrator orchestrator = new ThreadOrchestrator(5);

        System.out.println("=== Custom Thread Implementation Demo ===");
        System.out.println("Starting 3 Producers and 2 Consumers with custom Thread classes\n");

        orchestrator.startProducers(3, 300);
        orchestrator.startConsumers(2, 400, 500);

        try {
            Thread.sleep(8000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        orchestrator.shutdownAll();
        orchestrator.awaitTermination(3);
        orchestrator.printStatistics();

        System.out.println("\n=== Demo completed! Custom threads work perfectly! ===");
    }
}