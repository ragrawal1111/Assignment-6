/**
 * Task.java
 * Represents a task to be processed by worker threads.
 * 
 * @author Rajiv
 * @version 1.0
 */
public class Task {
    private final int id;
    private final String data;
    private final int processingTime; // in milliseconds

    /**
     * Creates a new Task with the specified parameters.
     * 
     * @param id              Unique identifier for the task
     * @param data            Data to be processed
     * @param processingTime  Simulated processing time in milliseconds
     */
    public Task(int id, String data, int processingTime) {
        this.id = id;
        this.data = data;
        this.processingTime = processingTime;
    }

    public int getId() {
        return id;
    }

    public String getData() {
        return data;
    }

    public int getProcessingTime() {
        return processingTime;
    }

    @Override
    public String toString() {
        return "Task{id=" + id + ", data='" + data + "', processingTime=" + processingTime + "ms}";
    }
}
