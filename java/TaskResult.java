/**
 * TaskResult.java
 * Represents the result of a processed task.
 * 
 * @author Rajiv
 * @version 1.0
 */
public class TaskResult {
    private final int taskId;
    private final String workerName;
    private final String result;
    private final long processingDuration;
    private final long timestamp;

    /**
     * Creates a new TaskResult with the specified parameters.
     * 
     * @param taskId             ID of the processed task
     * @param workerName         Name of the worker that processed the task
     * @param result             Result data from processing
     * @param processingDuration Time taken to process in milliseconds
     */
    public TaskResult(int taskId, String workerName, String result, long processingDuration) {
        this.taskId = taskId;
        this.workerName = workerName;
        this.result = result;
        this.processingDuration = processingDuration;
        this.timestamp = System.currentTimeMillis();
    }

    public int getTaskId() {
        return taskId;
    }

    public String getWorkerName() {
        return workerName;
    }

    public String getResult() {
        return result;
    }

    public long getProcessingDuration() {
        return processingDuration;
    }

    public long getTimestamp() {
        return timestamp;
    }

    @Override
    public String toString() {
        return String.format("TaskResult{taskId=%d, worker='%s', result='%s', duration=%dms, timestamp=%d}",
                taskId, workerName, result, processingDuration, timestamp);
    }

    /**
     * Returns a CSV-formatted string of the result.
     * 
     * @return CSV representation of the result
     */
    public String toCsvString() {
        return String.format("%d,%s,%s,%d,%d", taskId, workerName, result, processingDuration, timestamp);
    }
}
