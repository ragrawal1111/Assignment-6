import java.io.IOException;
import java.util.Random;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.logging.ConsoleHandler;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.logging.SimpleFormatter;

/**
 * DataProcessingSystem.java
 * Main class for the Multi-threaded Data Processing System.
 * Demonstrates concurrent processing using ExecutorService, ReentrantLock,
 * and proper exception handling in Java.
 * 
 * @author Rajiv
 * @version 1.0
 */
public class DataProcessingSystem {
    private static final Logger LOGGER = Logger.getLogger(DataProcessingSystem.class.getName());
    
    // Configuration constants
    private static final int NUM_WORKERS = 4;
    private static final int QUEUE_CAPACITY = 100;
    private static final int NUM_TASKS = 20;
    private static final String OUTPUT_FILE = "results.csv";
    
    private final SharedQueue taskQueue;
    private final SharedResultsWriter resultsWriter;
    private final ExecutorService executorService;
    
    /**
     * Creates a new DataProcessingSystem with the specified number of workers.
     * 
     * @param numWorkers Number of worker threads to create
     * @throws IOException if results file cannot be created
     */
    public DataProcessingSystem(int numWorkers) throws IOException {
        this.taskQueue = new SharedQueue(QUEUE_CAPACITY);
        this.resultsWriter = new SharedResultsWriter(OUTPUT_FILE);
        this.executorService = Executors.newFixedThreadPool(numWorkers);
        
        LOGGER.info("DataProcessingSystem initialized with " + numWorkers + " workers");
    }
    
    /**
     * Starts the worker threads.
     * 
     * @param numWorkers Number of workers to start
     */
    public void startWorkers(int numWorkers) {
        System.out.println("\n========== STARTING WORKERS ==========");
        for (int i = 1; i <= numWorkers; i++) {
            String workerName = "Worker-" + i;
            Worker worker = new Worker(workerName, taskQueue, resultsWriter);
            executorService.submit(worker);
            LOGGER.info("Started " + workerName);
        }
        System.out.println("Started " + numWorkers + " worker threads");
        System.out.println("=======================================\n");
    }
    
    /**
     * Generates and adds sample tasks to the queue.
     * 
     * @param numTasks Number of tasks to generate
     */
    public void generateTasks(int numTasks) {
        System.out.println("\n========== GENERATING TASKS ===========");
        Random random = new Random();
        
        for (int i = 1; i <= numTasks; i++) {
            try {
                // Random processing time between 500ms and 2000ms
                int processingTime = 500 + random.nextInt(1500);
                String data = "DataItem-" + i;
                
                Task task = new Task(i, data, processingTime);
                
                if (taskQueue.addTask(task)) {
                    System.out.println("Added: " + task);
                } else {
                    LOGGER.warning("Failed to add task " + i);
                }
                
                // Small delay between adding tasks
                Thread.sleep(50);
                
            } catch (InterruptedException e) {
                LOGGER.warning("Task generation interrupted at task " + i);
                Thread.currentThread().interrupt();
                break;
            }
        }
        
        System.out.println("Generated " + numTasks + " tasks");
        System.out.println("=======================================\n");
    }
    
    /**
     * Initiates graceful shutdown of the system.
     * 
     * @param timeoutSeconds Maximum time to wait for shutdown
     */
    public void shutdown(int timeoutSeconds) {
        System.out.println("\n========== INITIATING SHUTDOWN =========");
        
        // Signal queue shutdown - workers will terminate when queue is empty
        taskQueue.shutdown();
        
        // Shutdown executor service
        executorService.shutdown();
        
        try {
            // Wait for workers to complete
            System.out.println("Waiting for workers to complete...");
            if (!executorService.awaitTermination(timeoutSeconds, TimeUnit.SECONDS)) {
                LOGGER.warning("Workers did not complete within timeout, forcing shutdown");
                executorService.shutdownNow();
                
                // Wait a bit more for forced shutdown
                if (!executorService.awaitTermination(5, TimeUnit.SECONDS)) {
                    LOGGER.severe("Some workers did not terminate");
                }
            }
        } catch (InterruptedException e) {
            LOGGER.severe("Shutdown interrupted: " + e.getMessage());
            executorService.shutdownNow();
            Thread.currentThread().interrupt();
        }
        
        // Close results writer
        resultsWriter.close();
        
        System.out.println("Shutdown complete");
        System.out.println("========================================\n");
    }
    
    /**
     * Prints a summary of the processing results.
     */
    public void printResults() {
        resultsWriter.printSummary();
    }
    
    /**
     * Configures the logging system.
     */
    private static void configureLogging() {
        // Get the root logger
        Logger rootLogger = Logger.getLogger("");
        
        // Remove default handlers
        for (var handler : rootLogger.getHandlers()) {
            rootLogger.removeHandler(handler);
        }
        
        // Create console handler with custom format
        ConsoleHandler consoleHandler = new ConsoleHandler();
        consoleHandler.setLevel(Level.INFO);
        consoleHandler.setFormatter(new SimpleFormatter());
        
        rootLogger.addHandler(consoleHandler);
        rootLogger.setLevel(Level.INFO);
    }
    
    /**
     * Main entry point for the Data Processing System.
     * 
     * @param args Command line arguments (not used)
     */
    public static void main(String[] args) {
        configureLogging();
        
        System.out.println("╔══════════════════════════════════════════════════════════╗");
        System.out.println("║     MULTI-THREADED DATA PROCESSING SYSTEM - JAVA         ║");
        System.out.println("║     Demonstrating Concurrency and Exception Handling     ║");
        System.out.println("╚══════════════════════════════════════════════════════════╝");
        System.out.println();
        System.out.println("Configuration:");
        System.out.println("  - Number of Workers: " + NUM_WORKERS);
        System.out.println("  - Queue Capacity: " + QUEUE_CAPACITY);
        System.out.println("  - Number of Tasks: " + NUM_TASKS);
        System.out.println("  - Output File: " + OUTPUT_FILE);
        System.out.println();
        
        DataProcessingSystem system = null;
        
        try {
            // Create the system
            system = new DataProcessingSystem(NUM_WORKERS);
            
            // Start worker threads
            system.startWorkers(NUM_WORKERS);
            
            // Generate tasks
            system.generateTasks(NUM_TASKS);
            
            // Allow some time for processing
            System.out.println("Processing...\n");
            Thread.sleep(2000);
            
            // Shutdown and wait for completion
            system.shutdown(60);
            
            // Print results summary
            system.printResults();
            
            System.out.println("Program completed successfully!");
            
        } catch (IOException e) {
            LOGGER.severe("Failed to initialize system - IO Error: " + e.getMessage());
            System.err.println("ERROR: Could not create results file: " + e.getMessage());
        } catch (InterruptedException e) {
            LOGGER.severe("Main thread interrupted: " + e.getMessage());
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            LOGGER.severe("Unexpected error: " + e.getMessage());
            e.printStackTrace();
        }
    }
}
