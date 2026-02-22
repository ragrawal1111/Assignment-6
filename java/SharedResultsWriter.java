import java.io.BufferedWriter;
import java.io.FileWriter;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.logging.Logger;

/**
 * SharedResultsWriter.java
 * Thread-safe results storage that writes to both memory and file.
 * Uses synchronized blocks for thread safety.
 * 
 * @author Rajiv
 * @version 1.0
 */
public class SharedResultsWriter implements AutoCloseable {
    private static final Logger LOGGER = Logger.getLogger(SharedResultsWriter.class.getName());
    
    private final List<TaskResult> results;
    private final BufferedWriter fileWriter;
    private final String outputFilePath;
    private final Object writeLock = new Object();

    /**
     * Creates a SharedResultsWriter that writes to the specified file.
     * 
     * @param outputFilePath Path to the output file
     * @throws IOException if the file cannot be created or opened
     */
    public SharedResultsWriter(String outputFilePath) throws IOException {
        this.results = Collections.synchronizedList(new ArrayList<>());
        this.outputFilePath = outputFilePath;
        
        try {
            this.fileWriter = new BufferedWriter(new FileWriter(outputFilePath, false));
            // Write CSV header
            fileWriter.write("TaskId,WorkerName,Result,ProcessingDuration,Timestamp");
            fileWriter.newLine();
            fileWriter.flush();
            LOGGER.info("Results file created: " + outputFilePath);
        } catch (IOException e) {
            LOGGER.severe("Failed to create results file: " + e.getMessage());
            throw e;
        }
    }

    /**
     * Adds a result to the shared results list and writes to file.
     * Thread-safe operation using synchronized block.
     * 
     * @param result The TaskResult to add
     */
    public void addResult(TaskResult result) {
        synchronized (writeLock) {
            try {
                // Add to in-memory list
                results.add(result);
                
                // Write to file
                fileWriter.write(result.toCsvString());
                fileWriter.newLine();
                fileWriter.flush();
                
                LOGGER.info("Result for Task " + result.getTaskId() + " saved by " + result.getWorkerName());
            } catch (IOException e) {
                LOGGER.severe("Error writing result to file: " + e.getMessage());
                // Still keep in memory even if file write fails
            }
        }
    }

    /**
     * Returns a copy of all results.
     * 
     * @return List of all TaskResults
     */
    public List<TaskResult> getAllResults() {
        synchronized (writeLock) {
            return new ArrayList<>(results);
        }
    }

    /**
     * Returns the number of results stored.
     * 
     * @return Number of results
     */
    public int getResultCount() {
        return results.size();
    }

    /**
     * Returns the output file path.
     * 
     * @return Path to the output file
     */
    public String getOutputFilePath() {
        return outputFilePath;
    }

    /**
     * Closes the file writer and releases resources.
     */
    @Override
    public void close() {
        synchronized (writeLock) {
            try {
                if (fileWriter != null) {
                    fileWriter.close();
                    LOGGER.info("Results file closed. Total results: " + results.size());
                }
            } catch (IOException e) {
                LOGGER.severe("Error closing results file: " + e.getMessage());
            }
        }
    }

    /**
     * Prints a summary of all results to the console.
     */
    public void printSummary() {
        System.out.println("\n========== RESULTS SUMMARY ==========");
        System.out.println("Total tasks processed: " + results.size());
        System.out.println("Output file: " + outputFilePath);
        System.out.println("\nDetailed Results:");
        System.out.println("----------------------------------");
        for (TaskResult result : results) {
            System.out.println(result);
        }
        System.out.println("======================================\n");
    }
}
