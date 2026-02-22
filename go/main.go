// Package main implements a Multi-threaded Data Processing System in Go.
// This demonstrates Go's concurrency model using goroutines and channels,
// along with proper error handling and graceful shutdown.
//
// Author: Rajiv
// Version: 1.0
package main

import (
	"encoding/csv"
	"fmt"
	"log"
	"math/rand"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Configuration constants
const (
	NumWorkers    = 4
	QueueCapacity = 100
	NumTasks      = 20
	OutputFile    = "results.csv"
)

// Task represents a unit of work to be processed by workers.
type Task struct {
	ID             int
	Data           string
	ProcessingTime time.Duration
}

// String returns a string representation of the Task.
func (t Task) String() string {
	return fmt.Sprintf("Task{id=%d, data='%s', processingTime=%v}", t.ID, t.Data, t.ProcessingTime)
}

// TaskResult represents the result of processing a task.
type TaskResult struct {
	TaskID             int
	WorkerName         string
	Result             string
	ProcessingDuration time.Duration
	Timestamp          time.Time
}

// String returns a string representation of the TaskResult.
func (r TaskResult) String() string {
	return fmt.Sprintf("TaskResult{taskId=%d, worker='%s', result='%s', duration=%v}",
		r.TaskID, r.WorkerName, r.Result, r.ProcessingDuration)
}

// ToCsvRow returns a CSV row representation of the TaskResult.
func (r TaskResult) ToCsvRow() []string {
	return []string{
		strconv.Itoa(r.TaskID),
		r.WorkerName,
		r.Result,
		strconv.FormatInt(r.ProcessingDuration.Milliseconds(), 10),
		strconv.FormatInt(r.Timestamp.UnixMilli(), 10),
	}
}

// SharedResultsWriter manages thread-safe writing of results to memory and file.
type SharedResultsWriter struct {
	results    []TaskResult
	mu         sync.Mutex
	file       *os.File
	csvWriter  *csv.Writer
	outputPath string
}

// NewSharedResultsWriter creates a new SharedResultsWriter.
func NewSharedResultsWriter(outputPath string) (*SharedResultsWriter, error) {
	file, err := os.Create(outputPath)
	if err != nil {
		return nil, fmt.Errorf("failed to create results file: %w", err)
	}

	csvWriter := csv.NewWriter(file)

	// Write CSV header
	header := []string{"TaskId", "WorkerName", "Result", "ProcessingDuration", "Timestamp"}
	if err := csvWriter.Write(header); err != nil {
		file.Close()
		return nil, fmt.Errorf("failed to write CSV header: %w", err)
	}
	csvWriter.Flush()

	log.Printf("Results file created: %s", outputPath)

	return &SharedResultsWriter{
		results:    make([]TaskResult, 0),
		file:       file,
		csvWriter:  csvWriter,
		outputPath: outputPath,
	}, nil
}

// AddResult adds a result to the shared results storage.
func (w *SharedResultsWriter) AddResult(result TaskResult) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	// Add to in-memory list
	w.results = append(w.results, result)

	// Write to CSV file
	if err := w.csvWriter.Write(result.ToCsvRow()); err != nil {
		log.Printf("Error writing result to file: %v", err)
		return err
	}
	w.csvWriter.Flush()

	log.Printf("Result for Task %d saved by %s", result.TaskID, result.WorkerName)
	return nil
}

// GetAllResults returns a copy of all results.
func (w *SharedResultsWriter) GetAllResults() []TaskResult {
	w.mu.Lock()
	defer w.mu.Unlock()

	results := make([]TaskResult, len(w.results))
	copy(results, w.results)
	return results
}

// GetResultCount returns the number of results stored.
func (w *SharedResultsWriter) GetResultCount() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.results)
}

// Close closes the file writer and releases resources.
func (w *SharedResultsWriter) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.csvWriter != nil {
		w.csvWriter.Flush()
	}

	if w.file != nil {
		if err := w.file.Close(); err != nil {
			log.Printf("Error closing results file: %v", err)
			return err
		}
		log.Printf("Results file closed. Total results: %d", len(w.results))
	}

	return nil
}

// PrintSummary prints a summary of all results to the console.
func (w *SharedResultsWriter) PrintSummary() {
	w.mu.Lock()
	defer w.mu.Unlock()

	fmt.Println("\n========== RESULTS SUMMARY ==========")
	fmt.Printf("Total tasks processed: %d\n", len(w.results))
	fmt.Printf("Output file: %s\n", w.outputPath)
	fmt.Println("\nDetailed Results:")
	fmt.Println("----------------------------------")
	for _, result := range w.results {
		fmt.Println(result)
	}
	fmt.Println("======================================")
}

// Worker represents a worker that processes tasks from a channel.
type Worker struct {
	name           string
	taskChan       <-chan Task
	resultsChan    chan<- TaskResult
	wg             *sync.WaitGroup
	tasksProcessed int
}

// NewWorker creates a new Worker.
func NewWorker(name string, taskChan <-chan Task, resultsChan chan<- TaskResult, wg *sync.WaitGroup) *Worker {
	return &Worker{
		name:           name,
		taskChan:       taskChan,
		resultsChan:    resultsChan,
		wg:             wg,
		tasksProcessed: 0,
	}
}

// Start begins the worker's processing loop.
func (w *Worker) Start() {
	defer w.wg.Done()

	log.Printf("%s started", w.name)
	fmt.Printf("[%s] Worker started\n", w.name)

	// Process tasks until channel is closed
	for task := range w.taskChan {
		w.processTask(task)
	}

	log.Printf("%s completed. Total tasks processed: %d", w.name, w.tasksProcessed)
	fmt.Printf("[%s] Worker completed. Tasks processed: %d\n", w.name, w.tasksProcessed)
}

// processTask processes a single task.
func (w *Worker) processTask(task Task) {
	startTime := time.Now()

	log.Printf("%s processing %v", w.name, task)
	fmt.Printf("[%s] Processing Task %d...\n", w.name, task.ID)

	// Simulate computational work with delay
	time.Sleep(task.ProcessingTime)

	// Create result (simulate data processing)
	processedData := w.processData(task.Data)
	duration := time.Since(startTime)

	// Create result
	result := TaskResult{
		TaskID:             task.ID,
		WorkerName:         w.name,
		Result:             processedData,
		ProcessingDuration: duration,
		Timestamp:          time.Now(),
	}

	// Send result to channel
	w.resultsChan <- result
	w.tasksProcessed++

	fmt.Printf("[%s] Completed Task %d (Duration: %v)\n", w.name, task.ID, duration)
}

// processData simulates data processing by transforming the input data.
func (w *Worker) processData(data string) string {
	return fmt.Sprintf("Processed: %s [by %s]", strings.ToUpper(data), w.name)
}

// DataProcessingSystem manages the entire data processing workflow.
type DataProcessingSystem struct {
	numWorkers    int
	taskChan      chan Task
	resultsChan   chan TaskResult
	resultsWriter *SharedResultsWriter
	wg            sync.WaitGroup
	resultsWg     sync.WaitGroup
}

// NewDataProcessingSystem creates a new DataProcessingSystem.
func NewDataProcessingSystem(numWorkers int, outputFile string) (*DataProcessingSystem, error) {
	resultsWriter, err := NewSharedResultsWriter(outputFile)
	if err != nil {
		return nil, fmt.Errorf("failed to create results writer: %w", err)
	}

	return &DataProcessingSystem{
		numWorkers:    numWorkers,
		taskChan:      make(chan Task, QueueCapacity),
		resultsChan:   make(chan TaskResult, QueueCapacity),
		resultsWriter: resultsWriter,
	}, nil
}

// StartResultsCollector starts a goroutine to collect results.
func (dps *DataProcessingSystem) StartResultsCollector() {
	dps.resultsWg.Add(1)
	go func() {
		defer dps.resultsWg.Done()
		for result := range dps.resultsChan {
			if err := dps.resultsWriter.AddResult(result); err != nil {
				log.Printf("Error saving result: %v", err)
			}
		}
		log.Println("Results collector stopped")
	}()
}

// StartWorkers starts the worker goroutines.
func (dps *DataProcessingSystem) StartWorkers() {
	fmt.Println("\n========== STARTING WORKERS ==========")

	for i := 1; i <= dps.numWorkers; i++ {
		dps.wg.Add(1)
		workerName := fmt.Sprintf("Worker-%d", i)
		worker := NewWorker(workerName, dps.taskChan, dps.resultsChan, &dps.wg)
		go worker.Start()
		log.Printf("Started %s", workerName)
	}

	fmt.Printf("Started %d worker goroutines\n", dps.numWorkers)
	fmt.Println("=======================================")
}

// GenerateTasks generates and sends tasks to the task channel.
func (dps *DataProcessingSystem) GenerateTasks(numTasks int) {
	fmt.Println("\n========== GENERATING TASKS ===========")
	rand.Seed(time.Now().UnixNano())

	for i := 1; i <= numTasks; i++ {
		// Random processing time between 500ms and 2000ms
		processingTime := time.Duration(500+rand.Intn(1500)) * time.Millisecond
		data := fmt.Sprintf("DataItem-%d", i)

		task := Task{
			ID:             i,
			Data:           data,
			ProcessingTime: processingTime,
		}

		fmt.Printf("Added: %v\n", task)
		dps.taskChan <- task

		// Small delay between adding tasks
		time.Sleep(50 * time.Millisecond)
	}

	fmt.Printf("Generated %d tasks\n", numTasks)
	fmt.Println("=======================================")
}

// Shutdown initiates graceful shutdown of the system.
func (dps *DataProcessingSystem) Shutdown() {
	fmt.Println("\n========== INITIATING SHUTDOWN =========")

	// Close task channel to signal workers to stop
	close(dps.taskChan)
	log.Println("Task channel closed")

	// Wait for all workers to complete
	fmt.Println("Waiting for workers to complete...")
	dps.wg.Wait()
	log.Println("All workers completed")

	// Close results channel
	close(dps.resultsChan)
	log.Println("Results channel closed")

	// Wait for results collector to finish
	dps.resultsWg.Wait()
	log.Println("Results collector completed")

	// Close results writer
	if err := dps.resultsWriter.Close(); err != nil {
		log.Printf("Error closing results writer: %v", err)
	}

	fmt.Println("Shutdown complete")
	fmt.Println("========================================")
}

// PrintResults prints a summary of the processing results.
func (dps *DataProcessingSystem) PrintResults() {
	dps.resultsWriter.PrintSummary()
}

func main() {
	// Configure logging
	log.SetFlags(log.Ldate | log.Ltime | log.Lmicroseconds)
	log.SetPrefix("[LOG] ")

	fmt.Println("╔══════════════════════════════════════════════════════════╗")
	fmt.Println("║      MULTI-THREADED DATA PROCESSING SYSTEM - GO          ║")
	fmt.Println("║      Demonstrating Goroutines, Channels, and Errors      ║")
	fmt.Println("╚══════════════════════════════════════════════════════════╝")
	fmt.Println()
	fmt.Println("Configuration:")
	fmt.Printf("  - Number of Workers: %d\n", NumWorkers)
	fmt.Printf("  - Queue Capacity: %d\n", QueueCapacity)
	fmt.Printf("  - Number of Tasks: %d\n", NumTasks)
	fmt.Printf("  - Output File: %s\n", OutputFile)
	fmt.Println()

	// Create the system with error handling
	system, err := NewDataProcessingSystem(NumWorkers, OutputFile)
	if err != nil {
		log.Fatalf("Failed to initialize system: %v", err)
	}

	// Use defer to ensure cleanup happens even on panic
	defer func() {
		if r := recover(); r != nil {
			log.Printf("Recovered from panic: %v", r)
			system.Shutdown()
		}
	}()

	// Start the results collector goroutine
	system.StartResultsCollector()

	// Start worker goroutines
	system.StartWorkers()

	// Generate tasks
	system.GenerateTasks(NumTasks)

	// Allow some time for processing
	fmt.Println("\nProcessing...")
	time.Sleep(2 * time.Second)

	// Shutdown and wait for completion
	system.Shutdown()

	// Print results summary
	system.PrintResults()

	fmt.Println("\nProgram completed successfully!")
}
