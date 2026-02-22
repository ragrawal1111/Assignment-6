# Multi-threaded Data Processing System

## Assignment 6: Advanced Programming Languages (MSCS-632-A01)

This project demonstrates a multi-threaded data processing system implemented in both **Java** and **Go**. The system uses multiple worker threads to process tasks from a shared queue concurrently.

---

## Project Structure

```
Assignment 6/
├── java/
│   ├── Task.java                 # Task model class
│   ├── TaskResult.java           # Result model class
│   ├── SharedQueue.java          # Thread-safe queue with ReentrantLock
│   ├── SharedResultsWriter.java  # Thread-safe results writer
│   ├── Worker.java               # Worker thread implementation
│   └── DataProcessingSystem.java # Main entry point
├── go/
│   ├── go.mod                    # Go module file
│   └── main.go                   # Complete Go implementation
└── README.md                     # This file
```

---

## Requirements

### Java
- Java Development Kit (JDK) 11 or higher
- No external dependencies required

### Go
- Go 1.21 or higher
- No external dependencies required

---

## Running the Java Implementation

Navigate to the `java` directory and run:

```bash
# Compile all Java files
javac *.java

# Run the main program
java DataProcessingSystem
```

### Expected Output
The program will:
1. Create 4 worker threads
2. Generate 20 tasks with random processing times
3. Workers process tasks concurrently
4. Results are saved to `results.csv`
5. A summary is displayed at the end

---

## Running the Go Implementation

Navigate to the `go` directory and run:

```bash
# Run directly
go run main.go

# Or compile and run
go build -o dataprocessing
./dataprocessing
```

---

## Key Features

### 1. Shared Resource Queue
- **Java**: Uses `ReentrantLock` with `Condition` for thread-safe access
- **Go**: Uses buffered channels as a concurrency-safe queue

### 2. Worker Threads
- **Java**: Implements `Runnable` interface, managed by `ExecutorService`
- **Go**: Uses goroutines launched as concurrent functions

### 3. Concurrency Management
- **Java**: 
  - `ReentrantLock` for mutual exclusion
  - `Condition` variables for wait/signal
  - `synchronized` blocks for results writer
- **Go**: 
  - Channels for task distribution and results collection
  - `sync.Mutex` for shared state protection
  - `sync.WaitGroup` for worker coordination

### 4. Exception/Error Handling
- **Java**: 
  - `try-catch` blocks for `InterruptedException`, `IOException`
  - Graceful degradation on file write failures
- **Go**: 
  - Error return values checked after operations
  - `defer` statements for resource cleanup
  - `recover()` for panic handling

### 5. Logging
- Both implementations log:
  - Worker start/completion
  - Task processing start/completion
  - Errors and exceptions
  - Queue operations

---

## Configuration

Both implementations use the following default settings (modifiable in code):

| Setting | Value |
|---------|-------|
| Number of Workers | 4 |
| Queue Capacity | 100 |
| Number of Tasks | 20 |
| Output File | results.csv |

---

## Output File Format (results.csv)

```csv
TaskId,WorkerName,Result,ProcessingDuration,Timestamp
1,Worker-2,Processed: DATAITEM-1 [by Worker-2],691,1771773499032
2,Worker-1,Processed: DATAITEM-2 [by Worker-1],691,1771773499089
...
```

---

## Author
Rajiv

## Course
MSCS-632-A01: Advanced Programming Languages  
Spring 2026
