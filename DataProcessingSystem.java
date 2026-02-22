import java.io.*;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.*;

/**
 * Data Processing System - Java Implementation
 * Demonstrates multi-threaded task processing with shared queue,
 * synchronization, and comprehensive error handling.
 */
public class DataProcessingSystem {

    // ─── Logger Setup ────────────────────────────────────────────────────────
    private static final Logger logger = Logger.getLogger(DataProcessingSystem.class.getName());

    static {
        try {
            LogManager.getLogManager().reset();
            ConsoleHandler ch = new ConsoleHandler();
            ch.setFormatter(new SimpleFormatter() {
                private static final String FORMAT = "[%1$tF %1$tT] [%2$s] %3$s %n";
                @Override
                public String format(LogRecord record) {
                    return String.format(FORMAT,
                            new Date(record.getMillis()),
                            record.getLevel().getLocalizedName(),
                            record.getMessage());
                }
            });
            ch.setLevel(Level.ALL);
            logger.addHandler(ch);
            logger.setLevel(Level.ALL);
        } catch (Exception e) {
            System.err.println("Logger setup failed: " + e.getMessage());
        }
    }

    // ─── Task Model ───────────────────────────────────────────────────────────
    static class Task {
        private final int id;
        private final String type;
        private final String payload;
        private final int complexity; // simulated work ms

        public Task(int id, String type, String payload, int complexity) {
            this.id = id;
            this.type = type;
            this.payload = payload;
            this.complexity = complexity;
        }

        public int getId()          { return id; }
        public String getType()     { return type; }
        public String getPayload()  { return payload; }
        public int getComplexity()  { return complexity; }

        @Override
        public String toString() {
            return String.format("Task{id=%d, type=%s, complexity=%dms}", id, type, complexity);
        }
    }

    // ─── Task Result Model ────────────────────────────────────────────────────
    static class TaskResult {
        private final int taskId;
        private final int workerId;
        private final String output;
        private final long processingTimeMs;
        private final LocalDateTime timestamp;

        public TaskResult(int taskId, int workerId, String output, long processingTimeMs) {
            this.taskId = taskId;
            this.workerId = workerId;
            this.output = output;
            this.processingTimeMs = processingTimeMs;
            this.timestamp = LocalDateTime.now();
        }

        @Override
        public String toString() {
            return String.format("Result{taskId=%d, workerId=%d, time=%dms, ts=%s, output=%s}",
                    taskId, workerId, processingTimeMs,
                    timestamp.format(DateTimeFormatter.ofPattern("HH:mm:ss.SSS")), output);
        }
    }

    // ─── Shared Task Queue ────────────────────────────────────────────────────
    static class SharedTaskQueue {
        private final BlockingQueue<Task> queue;
        private volatile boolean closed = false;
        private final AtomicInteger totalAdded = new AtomicInteger(0);
        private final AtomicInteger totalConsumed = new AtomicInteger(0);

        public SharedTaskQueue(int capacity) {
            this.queue = new LinkedBlockingQueue<>(capacity);
        }

        /**
         * Add a task to the queue. Blocks if the queue is full.
         */
        public void addTask(Task task) throws InterruptedException {
            if (closed) {
                throw new IllegalStateException("Queue is closed; cannot add task " + task.getId());
            }
            queue.put(task);
            totalAdded.incrementAndGet();
            logger.fine("Queued: " + task);
        }

        /**
         * Retrieve the next task, waiting up to timeoutMs milliseconds.
         * Returns null on timeout or if the queue is drained and closed.
         */
        public Task getTask(long timeoutMs) throws InterruptedException {
            Task task = queue.poll(timeoutMs, TimeUnit.MILLISECONDS);
            if (task != null) {
                totalConsumed.incrementAndGet();
            }
            return task;
        }

        /** Signal that no more tasks will be added. */
        public void close() {
            closed = true;
        }

        public boolean isClosed()   { return closed; }
        public boolean isEmpty()    { return queue.isEmpty(); }
        public int size()           { return queue.size(); }
        public int getTotalAdded()  { return totalAdded.get(); }
        public int getTotalConsumed() { return totalConsumed.get(); }
    }

    // ─── Shared Results Store ─────────────────────────────────────────────────
    static class SharedResultsStore {
        private final List<TaskResult> results = new ArrayList<>();
        private final Object lock = new Object();
        private final String outputFile;
        private final AtomicInteger errorCount = new AtomicInteger(0);

        public SharedResultsStore(String outputFile) {
            this.outputFile = outputFile;
        }

        /** Thread-safe write of one result to memory and file. */
        public void addResult(TaskResult result) {
            synchronized (lock) {
                results.add(result);
                appendToFile(result);
            }
        }

        private void appendToFile(TaskResult result) {
            try (FileWriter fw = new FileWriter(outputFile, true);
                 BufferedWriter bw = new BufferedWriter(fw)) {
                bw.write(result.toString());
                bw.newLine();
            } catch (IOException e) {
                errorCount.incrementAndGet();
                logger.warning("File write error for task " + result.taskId + ": " + e.getMessage());
            }
        }

        public List<TaskResult> getResults() {
            synchronized (lock) {
                return Collections.unmodifiableList(new ArrayList<>(results));
            }
        }

        public int size()           { return results.size(); }
        public int getErrorCount()  { return errorCount.get(); }
    }

    // ─── Worker Thread ────────────────────────────────────────────────────────
    static class Worker implements Runnable {
        private final int id;
        private final SharedTaskQueue taskQueue;
        private final SharedResultsStore resultsStore;
        private final AtomicInteger processedCount = new AtomicInteger(0);
        private volatile boolean running = true;

        public Worker(int id, SharedTaskQueue taskQueue, SharedResultsStore resultsStore) {
            this.id = id;
            this.taskQueue = taskQueue;
            this.resultsStore = resultsStore;
        }

        @Override
        public void run() {
            logger.info(String.format("Worker-%d started", id));

            while (running) {
                try {
                    // Poll with timeout so we can check closed + empty condition
                    Task task = taskQueue.getTask(500);

                    if (task == null) {
                        // No task available within timeout
                        if (taskQueue.isClosed() && taskQueue.isEmpty()) {
                            logger.info(String.format("Worker-%d: queue drained, exiting", id));
                            break;
                        }
                        continue; // try again
                    }

                    TaskResult result = processTask(task);
                    resultsStore.addResult(result);
                    processedCount.incrementAndGet();

                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    logger.warning(String.format("Worker-%d interrupted: %s", id, e.getMessage()));
                    break;
                } catch (Exception e) {
                    logger.severe(String.format("Worker-%d encountered unexpected error: %s", id, e.getMessage()));
                }
            }

            logger.info(String.format("Worker-%d finished. Tasks processed: %d", id, processedCount.get()));
        }

        private TaskResult processTask(Task task) throws InterruptedException {
            logger.fine(String.format("Worker-%d processing %s", id, task));
            long start = System.currentTimeMillis();

            // Simulate computational work
            Thread.sleep(task.getComplexity());

            String output = switch (task.getType()) {
                case "TRANSFORM" -> "TRANSFORMED[" + task.getPayload().toUpperCase() + "]";
                case "AGGREGATE" -> "AGGREGATED[sum=" + task.getPayload().length() + "]";
                case "VALIDATE"  -> "VALIDATED[" + (task.getPayload().length() > 3 ? "OK" : "FAIL") + "]";
                case "ENCRYPT"   -> "ENCRYPTED[" + Integer.toHexString(task.getPayload().hashCode()) + "]";
                default          -> "PROCESSED[" + task.getPayload() + "]";
            };

            long elapsed = System.currentTimeMillis() - start;
            return new TaskResult(task.getId(), id, output, elapsed);
        }

        public void stop()              { running = false; }
        public int getProcessedCount()  { return processedCount.get(); }
    }

    // ─── Main ─────────────────────────────────────────────────────────────────
    public static void main(String[] args) {
        final int NUM_WORKERS  = 4;
        final int NUM_TASKS    = 20;
        final int QUEUE_CAP    = 10;
        final String OUT_FILE  = "results.txt";

        logger.info("=== Data Processing System Starting ===");
        logger.info(String.format("Workers: %d | Tasks: %d | Queue capacity: %d", NUM_WORKERS, NUM_TASKS, QUEUE_CAP));

        // Initialise shared resources
        SharedTaskQueue    taskQueue    = new SharedTaskQueue(QUEUE_CAP);
        SharedResultsStore resultsStore = new SharedResultsStore(OUT_FILE);

        // Initialise output file
        try (FileWriter fw = new FileWriter(OUT_FILE, false)) {
            fw.write("# Data Processing System - Results\n");
            fw.write("# Started: " + LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")) + "\n");
        } catch (IOException e) {
            logger.severe("Cannot initialise output file: " + e.getMessage());
            return;
        }

        // Create and start workers via ExecutorService
        List<Worker> workers = new ArrayList<>();
        ExecutorService executor = Executors.newFixedThreadPool(NUM_WORKERS);
        for (int i = 1; i <= NUM_WORKERS; i++) {
            Worker w = new Worker(i, taskQueue, resultsStore);
            workers.add(w);
            executor.submit(w);
        }

        // Generate and enqueue tasks
        String[] types   = {"TRANSFORM", "AGGREGATE", "VALIDATE", "ENCRYPT", "GENERIC"};
        String[] payloads = {"hello", "world", "data", "stream", "pipeline",
                             "concurrent", "thread", "queue", "worker", "result"};
        Random rng = new Random(42);

        for (int i = 1; i <= NUM_TASKS; i++) {
            Task task = new Task(
                    i,
                    types[rng.nextInt(types.length)],
                    payloads[rng.nextInt(payloads.length)],
                    50 + rng.nextInt(200)  // 50–250 ms simulated work
            );
            try {
                taskQueue.addTask(task);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                logger.severe("Producer interrupted while adding task " + i);
                break;
            } catch (IllegalStateException e) {
                logger.severe("Cannot enqueue task: " + e.getMessage());
            }
        }

        // Signal no more tasks
        taskQueue.close();
        logger.info("All tasks enqueued. Queue closed. Waiting for workers…");

        // Graceful shutdown
        executor.shutdown();
        try {
            if (!executor.awaitTermination(30, TimeUnit.SECONDS)) {
                logger.warning("Workers did not finish within timeout; forcing shutdown.");
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            executor.shutdownNow();
            logger.severe("Main thread interrupted during shutdown: " + e.getMessage());
        }

        // Summary
        logger.info("=== Processing Complete ===");
        logger.info(String.format("Tasks added:     %d", taskQueue.getTotalAdded()));
        logger.info(String.format("Tasks consumed:  %d", taskQueue.getTotalConsumed()));
        logger.info(String.format("Results stored:  %d", resultsStore.size()));
        logger.info(String.format("File I/O errors: %d", resultsStore.getErrorCount()));
        logger.info("Output written to: " + OUT_FILE);

        // Print summary of results
        System.out.println("\n--- Sample Results (first 5) ---");
        resultsStore.getResults().stream().limit(5).forEach(r -> System.out.println("  " + r));

        // Per-worker stats
        System.out.println("\n--- Worker Statistics ---");
        workers.forEach(w -> System.out.printf("  Worker-%d processed %d tasks%n",
                workers.indexOf(w) + 1, w.getProcessedCount()));
    }
}