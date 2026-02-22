import java.util.logging.Logger;

/**
 * Worker.java
 * Worker thread that retrieves tasks from shared queue, processes them,
 * and writes results to shared results writer.
 * 
 * @author Rajiv
 * @version 1.0
 */
public class Worker implements Runnable {
    private static final Logger LOGGER = Logger.getLogger(Worker.class.getName());
    
    private final String name;
    private final SharedQueue taskQueue;
    private final SharedResultsWriter resultsWriter;
    private int tasksProcessed;

    /**
     * Creates a new Worker with the specified parameters.
     * 
     * @param name          Unique name for this worker
     * @param taskQueue     Shared queue to retrieve tasks from
     * @param resultsWriter Shared results writer to save results to
     */
    public Worker(String name, SharedQueue taskQueue, SharedResultsWriter resultsWriter) {
        this.name = name;
        this.taskQueue = taskQueue;
        this.resultsWriter = resultsWriter;
        this.tasksProcessed = 0;
    }

    /**
     * Main run method for the worker thread.
     * Continuously retrieves and processes tasks until queue is shutdown and empty.
     */
    @Override
    public void run() {
        LOGGER.info(name + " started");
        System.out.println("[" + name + "] Worker started");

        try {
            while (true) {
                Task task = null;
                
                try {
                    // Retrieve task from queue (blocking operation)
                    task = taskQueue.getTask();
                    
                    // Check for termination condition
                    if (task == null) {
                        LOGGER.info(name + " received null task - terminating");
                        break;
                    }
                    
                    // Process the task
                    processTask(task);
                    
                } catch (InterruptedException e) {
                    LOGGER.warning(name + " was interrupted while waiting for task");
                    Thread.currentThread().interrupt();
                    break;
                } catch (Exception e) {
                    LOGGER.severe(name + " encountered error processing task: " + e.getMessage());
                    System.err.println("[" + name + "] Error: " + e.getMessage());
                }
            }
        } finally {
            LOGGER.info(name + " completed. Total tasks processed: " + tasksProcessed);
            System.out.println("[" + name + "] Worker completed. Tasks processed: " + tasksProcessed);
        }
    }

    /**
     * Processes a single task and writes the result.
     * 
     * @param task The task to process
     */
    private void processTask(Task task) {
        long startTime = System.currentTimeMillis();
        
        LOGGER.info(name + " processing " + task);
        System.out.println("[" + name + "] Processing Task " + task.getId() + "...");

        try {
            // Simulate computational work with delay
            Thread.sleep(task.getProcessingTime());
            
            // Create result (simulate data processing)
            String processedData = processData(task.getData());
            long duration = System.currentTimeMillis() - startTime;
            
            // Create and save result
            TaskResult result = new TaskResult(
                task.getId(),
                name,
                processedData,
                duration
            );
            
            resultsWriter.addResult(result);
            tasksProcessed++;
            
            System.out.println("[" + name + "] Completed Task " + task.getId() + 
                             " (Duration: " + duration + "ms)");
            
        } catch (InterruptedException e) {
            LOGGER.warning(name + " was interrupted while processing task " + task.getId());
            Thread.currentThread().interrupt();
            throw new RuntimeException("Task processing interrupted", e);
        }
    }

    /**
     * Simulates data processing by transforming the input data.
     * 
     * @param data Input data to process
     * @return Processed data string
     */
    private String processData(String data) {
        // Simulate some data transformation
        return "Processed: " + data.toUpperCase() + " [by " + name + "]";
    }

    /**
     * Returns the name of this worker.
     * 
     * @return Worker name
     */
    public String getName() {
        return name;
    }

    /**
     * Returns the number of tasks processed by this worker.
     * 
     * @return Number of tasks processed
     */
    public int getTasksProcessed() {
        return tasksProcessed;
    }
}
