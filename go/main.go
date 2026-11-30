
package main

import (
	"fmt"
	"log"
	"os"
	"sync"
	"time"
)

const (
	workerCount = 3
	taskCount   = 10
)

type Task struct {
	ID int
}

type Result struct {
	TaskID    int
	WorkerID  int
	Processed string
}

func worker(
	workerID int,
	tasks <-chan Task,
	results chan<- Result,
	wg *sync.WaitGroup,
) {
	defer wg.Done()

	log.Printf("Worker %d started", workerID)

	for task := range tasks {
		log.Printf("Worker %d processing Task-%d",
			workerID, task.ID)

		result, err := processTask(task, workerID)
		if err != nil {
			log.Printf("Worker %d encountered an error: %v",
				workerID, err)
			continue
		}

		results <- result

		log.Printf("Worker %d completed Task-%d",
			workerID, task.ID)
	}

	log.Printf("Worker %d finished", workerID)
}

func processTask(task Task, workerID int) (Result, error) {
	if task.ID <= 0 {
		return Result{}, fmt.Errorf(
			"invalid task ID: %d", task.ID)
	}

	// Simulate computational work.
	time.Sleep(500 * time.Millisecond)

	return Result{
		TaskID:    task.ID,
		WorkerID:  workerID,
		Processed: fmt.Sprintf("Task-%d processed", task.ID),
	}, nil
}

func saveResults(results []Result) error {
	file, err := os.Create("results.txt")
	if err != nil {
		return fmt.Errorf("creating results file: %w", err)
	}
	defer file.Close()

	for _, result := range results {
		_, err := fmt.Fprintf(
			file,
			"Task-%d processed by Worker-%d: %s\n",
			result.TaskID,
			result.WorkerID,
			result.Processed,
		)

		if err != nil {
			return fmt.Errorf("writing results: %w", err)
		}
	}

	return nil
}

func main() {
	log.SetFlags(log.Ltime)

	tasks := make(chan Task, taskCount)
	results := make(chan Result, taskCount)

	var wg sync.WaitGroup

	// Start worker goroutines.
	for i := 1; i <= workerCount; i++ {
		wg.Add(1)
		go worker(i, tasks, results, &wg)
	}

	// Add tasks to the shared channel.
	for i := 1; i <= taskCount; i++ {
		tasks <- Task{ID: i}
	}

	// Close the task channel to signal completion.
	close(tasks)

	// Wait for every worker to finish.
	wg.Wait()

	// No more results will be produced.
	close(results)

	// Collect results safely.
	var allResults []Result

	for result := range results {
		allResults = append(allResults, result)
	}

	// Save results to the output file.
	if err := saveResults(allResults); err != nil {
		log.Printf("Error saving results: %v", err)
		return
	}

	fmt.Printf("\nTotal tasks processed: %d\n", len(allResults))
	fmt.Println("Results saved to results.txt")
}
