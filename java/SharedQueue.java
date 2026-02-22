import java.util.LinkedList;
import java.util.Queue;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.logging.Logger;

/**
 * SharedQueue.java
 * Thread-safe queue implementation using ReentrantLock for synchronization.
 * Provides safe access for multiple worker threads to add and retrieve tasks.
 * 
 * @author Rajiv
 * @version 1.0
 */
public class SharedQueue {
    private static final Logger LOGGER = Logger.getLogger(SharedQueue.class.getName());
    
    private final Queue<Task> queue;
    private final ReentrantLock lock;
    private final Condition notEmpty;
    private final int capacity;
    private volatile boolean isShutdown;

    /**
     * Creates a SharedQueue with the specified capacity.
     * 
     * @param capacity Maximum number of tasks the queue can hold
     */
    public SharedQueue(int capacity) {
        this.queue = new LinkedList<>();
        this.lock = new ReentrantLock();
        this.notEmpty = lock.newCondition();
        this.capacity = capacity;
        this.isShutdown = false;
    }

    /**
     * Adds a task to the queue. Thread-safe operation using ReentrantLock.
     * 
     * @param task The task to add to the queue
     * @return true if task was added successfully, false if queue is full or shutdown
     */
    public boolean addTask(Task task) {
        lock.lock();
        try {
            if (isShutdown) {
                LOGGER.warning("Cannot add task - queue is shutdown");
                return false;
            }
            if (queue.size() >= capacity) {
                LOGGER.warning("Cannot add task - queue is at capacity (" + capacity + ")");
                return false;
            }
            queue.offer(task);
            LOGGER.info("Task " + task.getId() + " added to queue. Queue size: " + queue.size());
            notEmpty.signalAll(); // Wake up waiting workers
            return true;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Retrieves and removes a task from the queue. Blocks if queue is empty.
     * Thread-safe operation using ReentrantLock.
     * 
     * @return The next task in the queue, or null if queue is shutdown and empty
     * @throws InterruptedException if the thread is interrupted while waiting
     */
    public Task getTask() throws InterruptedException {
        lock.lock();
        try {
            // Wait while queue is empty and not shutdown
            while (queue.isEmpty() && !isShutdown) {
                LOGGER.fine("Queue is empty, worker waiting...");
                notEmpty.await();
            }
            
            // Check if we should return null (shutdown with empty queue)
            if (queue.isEmpty() && isShutdown) {
                return null;
            }
            
            Task task = queue.poll();
            if (task != null) {
                LOGGER.info("Task " + task.getId() + " retrieved from queue. Remaining: " + queue.size());
            }
            return task;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Returns the current number of tasks in the queue.
     * 
     * @return Number of tasks in the queue
     */
    public int size() {
        lock.lock();
        try {
            return queue.size();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Checks if the queue is empty.
     * 
     * @return true if the queue is empty
     */
    public boolean isEmpty() {
        lock.lock();
        try {
            return queue.isEmpty();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Initiates shutdown of the queue. No new tasks can be added.
     * Signals all waiting workers to check for shutdown condition.
     */
    public void shutdown() {
        lock.lock();
        try {
            isShutdown = true;
            LOGGER.info("Queue shutdown initiated");
            notEmpty.signalAll(); // Wake up all waiting workers
        } finally {
            lock.unlock();
        }
    }

    /**
     * Checks if the queue is in shutdown state.
     * 
     * @return true if shutdown has been called
     */
    public boolean isShutdown() {
        return isShutdown;
    }
}
