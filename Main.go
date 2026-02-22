// Data Processing System — Go Implementation
// Demonstrates goroutines, channels, WaitGroups, and idiomatic Go error handling.
package main

import (
	"bufio"
	"fmt"
	"log"
	"math/rand"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// ─── Logger ──────────────────────────────────────────────────────────────────

var logger = log.New(os.Stdout, "", log.Ldate|log.Ltime|log.Lmicroseconds)

func logInfo(format string, v ...any) {
	logger.Printf("[INFO ] "+format, v...)
}

func logWarn(format string, v ...any) {
	logger.Printf("[WARN ] "+format, v...)
}

func logError(format string, v ...any) {
	logger.Printf("[ERROR] "+format, v...)
}

// ─── Task ─────────────────────────────────────────────────────────────────────

// TaskType represents the category of processing to apply.
type TaskType string

const (
	Transform TaskType = "TRANSFORM"
	Aggregate TaskType = "AGGREGATE"
	Validate  TaskType = "VALIDATE"
	Encrypt   TaskType = "ENCRYPT"
	Generic   TaskType = "GENERIC"
)

// Task holds all data needed to perform one unit of work.
type Task struct {
	ID         int
	Type       TaskType
	Payload    string
	Complexity time.Duration // simulated work duration
}

func (t Task) String() string {
	return fmt.Sprintf("Task{id=%d, type=%s, complexity=%v}", t.ID, t.Type, t.Complexity)
}

// ─── TaskResult ───────────────────────────────────────────────────────────────

// TaskResult captures the outcome of processing one Task.
type TaskResult struct {
	TaskID         int
	WorkerID       int
	Output         string
	ProcessingTime time.Duration
	Timestamp      time.Time
}

func (r TaskResult) String() string {
	return fmt.Sprintf("Result{taskId=%d, workerId=%d, time=%v, ts=%s, output=%s}",
		r.TaskID, r.WorkerID, r.ProcessingTime,
		r.Timestamp.Format("15:04:05.000"), r.Output)
}

// ─── SharedResultsStore ───────────────────────────────────────────────────────

// SharedResultsStore accumulates TaskResults from concurrent workers
// and persists them to a file.
type SharedResultsStore struct {
	mu         sync.Mutex
	results    []TaskResult
	file       *os.File
	writer     *bufio.Writer
	errorCount int64 // accessed atomically
}

// NewSharedResultsStore opens (or creates) the output file and returns the store.
func NewSharedResultsStore(path string) (*SharedResultsStore, error) {
	f, err := os.Create(path)
	if err != nil {
		return nil, fmt.Errorf("open output file %q: %w", path, err)
	}
	w := bufio.NewWriter(f)
	_, _ = fmt.Fprintf(w, "# Data Processing System — Results\n")
	_, _ = fmt.Fprintf(w, "# Started: %s\n", time.Now().Format("2006-01-02 15:04:05"))
	if err := w.Flush(); err != nil {
		return nil, fmt.Errorf("flush header: %w", err)
	}
	return &SharedResultsStore{file: f, writer: w}, nil
}

// AddResult appends a TaskResult to memory and flushes it to disk.
func (s *SharedResultsStore) AddResult(r TaskResult) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.results = append(s.results, r)

	if _, err := fmt.Fprintln(s.writer, r.String()); err != nil {
		atomic.AddInt64(&s.errorCount, 1)
		logError("write result to file: %v", err)
		return
	}
	if err := s.writer.Flush(); err != nil {
		atomic.AddInt64(&s.errorCount, 1)
		logError("flush results file: %v", err)
	}
}

// Close flushes any buffered data and closes the underlying file.
func (s *SharedResultsStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.writer.Flush(); err != nil {
		return fmt.Errorf("final flush: %w", err)
	}
	return s.file.Close()
}

// Snapshot returns a copy of all results collected so far.
func (s *SharedResultsStore) Snapshot() []TaskResult {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := make([]TaskResult, len(s.results))
	copy(cp, s.results)
	return cp
}

// ─── Worker ───────────────────────────────────────────────────────────────────

// processTask simulates computational work and returns a TaskResult.
func processTask(workerID int, t Task) (TaskResult, error) {
	start := time.Now()

	// Simulate computational delay
	time.Sleep(t.Complexity)

	var output string
	switch t.Type {
	case Transform:
		output = "TRANSFORMED[" + strings.ToUpper(t.Payload) + "]"
	case Aggregate:
		output = fmt.Sprintf("AGGREGATED[sum=%d]", len(t.Payload))
	case Validate:
		status := "FAIL"
		if len(t.Payload) > 3 {
			status = "OK"
		}
		output = "VALIDATED[" + status + "]"
	case Encrypt:
		h := 0
		for _, c := range t.Payload {
			h = h*31 + int(c)
		}
		output = fmt.Sprintf("ENCRYPTED[%x]", h&0xffffffff)
	default:
		output = "PROCESSED[" + t.Payload + "]"
	}

	return TaskResult{
		TaskID:         t.ID,
		WorkerID:       workerID,
		Output:         output,
		ProcessingTime: time.Since(start),
		Timestamp:      time.Now(),
	}, nil
}

// worker reads tasks from taskCh, processes them, and sends results to resultCh.
// It decrements wg when it exits.
func worker(id int, taskCh <-chan Task, resultCh chan<- TaskResult, wg *sync.WaitGroup) {
	defer wg.Done()
	logInfo("Worker-%d started", id)

	processed := 0
	for t := range taskCh {
		logInfo("Worker-%d processing %s", id, t)
		result, err := processTask(id, t)
		if err != nil {
			logError("Worker-%d failed on task %d: %v", id, t.ID, err)
			continue
		}
		resultCh <- result
		processed++
	}

	logInfo("Worker-%d finished. Tasks processed: %d", id, processed)
}

// resultCollector drains resultCh into the SharedResultsStore until the channel closes.
func resultCollector(resultCh <-chan TaskResult, store *SharedResultsStore, done chan<- struct{}) {
	for r := range resultCh {
		store.AddResult(r)
		logInfo("Stored %s", r)
	}
	close(done)
}

// ─── Main ─────────────────────────────────────────────────────────────────────

func main() {
	const (
		numWorkers = 4
		numTasks   = 20
		queueSize  = 10
		outputFile = "results.txt"
	)

	logInfo("=== Data Processing System Starting ===")
	logInfo("Workers: %d | Tasks: %d | Queue size: %d", numWorkers, numTasks, queueSize)

	// Initialise shared results store
	store, err := NewSharedResultsStore(outputFile)
	if err != nil {
		logError("Cannot create results store: %v", err)
		os.Exit(1)
	}
	defer func() {
		if err := store.Close(); err != nil {
			logError("Closing results store: %v", err)
		}
	}()

	// Create channels
	taskCh   := make(chan Task, queueSize)       // buffered — acts as the shared queue
	resultCh := make(chan TaskResult, numWorkers) // buffered result channel

	// Start workers
	var wg sync.WaitGroup
	for i := 1; i <= numWorkers; i++ {
		wg.Add(1)
		go worker(i, taskCh, resultCh, &wg)
	}

	// Start result collector in a separate goroutine
	collectorDone := make(chan struct{})
	go resultCollector(resultCh, store, collectorDone)

	// Generate and send tasks
	taskTypes := []TaskType{Transform, Aggregate, Validate, Encrypt, Generic}
	payloads  := []string{"hello", "world", "data", "stream", "pipeline",
	                       "concurrent", "goroutine", "channel", "worker", "result"}
	rng := rand.New(rand.NewSource(42))

	for i := 1; i <= numTasks; i++ {
		t := Task{
			ID:         i,
			Type:       taskTypes[rng.Intn(len(taskTypes))],
			Payload:    payloads[rng.Intn(len(payloads))],
			Complexity: time.Duration(50+rng.Intn(200)) * time.Millisecond,
		}
		logInfo("Enqueuing %s", t)
		taskCh <- t // blocks if buffer is full — natural backpressure
	}

	// Close task channel: workers will exit when they drain it
	close(taskCh)
	logInfo("All tasks enqueued. Waiting for workers to finish…")

	// Wait for all workers, then close result channel
	wg.Wait()
	close(resultCh)

	// Wait for collector to finish persisting all results
	<-collectorDone

	// Print summary
	results := store.Snapshot()
	logInfo("=== Processing Complete ===")
	logInfo("Results stored:  %d", len(results))
	logInfo("File I/O errors: %d", atomic.LoadInt64(&store.errorCount))
	logInfo("Output written to: %s", outputFile)

	fmt.Println("\n--- Sample Results (first 5) ---")
	for i, r := range results {
		if i >= 5 {
			break
		}
		fmt.Println(" ", r)
	}
}