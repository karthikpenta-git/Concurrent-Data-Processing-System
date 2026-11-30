
import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Level;
import java.util.logging.Logger;

public class DataProcessingSystem {

    private static final Logger LOGGER =
            Logger.getLogger(DataProcessingSystem.class.getName());

    private static final int WORKER_COUNT = 3;
    private static final int TASK_COUNT = 10;

    private static final String STOP = "STOP";

    private static final BlockingQueue<String> taskQueue =
            new LinkedBlockingQueue<>();

    private static final List<String> results =
            new ArrayList<>();

    private static final AtomicInteger completedTasks =
            new AtomicInteger(0);

    public static void main(String[] args) {

        ExecutorService executor =
                Executors.newFixedThreadPool(WORKER_COUNT);

        try {
            // Add tasks to the shared queue.
            for (int i = 1; i <= TASK_COUNT; i++) {
                taskQueue.add("Task-" + i);
            }

            // Add one termination signal for each worker.
            for (int i = 0; i < WORKER_COUNT; i++) {
                taskQueue.add(STOP);
            }

            // Start worker threads.
            for (int i = 1; i <= WORKER_COUNT; i++) {
                final int workerId = i;

                executor.submit(() -> processTasks(workerId));
            }

        } finally {
            executor.shutdown();
        }

        try {
            // Wait for all workers to finish.
            if (!executor.awaitTermination(30, TimeUnit.SECONDS)) {
                executor.shutdownNow();
                LOGGER.warning("Workers did not finish within the timeout.");
            }

        } catch (InterruptedException e) {
            LOGGER.log(Level.SEVERE, "Main thread interrupted.", e);
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }

        // Save results after all workers finish.
        saveResults();

        System.out.println("\nTotal tasks processed: "
                + completedTasks.get());

        System.out.println("Results saved to results.txt");
    }

    private static void processTasks(int workerId) {

        LOGGER.info("Worker " + workerId + " started.");

        try {
            while (true) {

                String task = taskQueue.take();

                // Stop when the worker receives its termination signal.
                if (STOP.equals(task)) {
                    break;
                }

                try {
                    String result = processTask(task);

                    // Protect the shared results list.
                    synchronized (results) {
                        results.add(result);
                    }

                    completedTasks.incrementAndGet();

                    LOGGER.info("Worker " + workerId
                            + " completed " + task);

                } catch (RuntimeException e) {
                    LOGGER.log(Level.SEVERE,
                            "Worker " + workerId
                                    + " failed to process " + task, e);
                }
            }

        } catch (InterruptedException e) {
            LOGGER.log(Level.WARNING,
                    "Worker " + workerId + " interrupted.", e);

            Thread.currentThread().interrupt();

        } finally {
            LOGGER.info("Worker " + workerId + " finished.");
        }
    }

    private static String processTask(String task) {

        try {
            // Simulate computational work.
            Thread.sleep(1000);

            return task + " processed successfully";

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();

            throw new RuntimeException(
                    "Task processing was interrupted.", e);
        }
    }

    private static void saveResults() {

        try (BufferedWriter writer =
                     Files.newBufferedWriter(Path.of("results.txt"))) {

            synchronized (results) {
                for (String result : results) {
                    writer.write(result);
                    writer.newLine();
                }
            }

        } catch (IOException e) {
            LOGGER.log(Level.SEVERE,
                    "Error writing results to file.", e);
        }
    }
}
