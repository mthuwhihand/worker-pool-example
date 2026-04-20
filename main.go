package main

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

type Job struct {
	ID    string
	Value int
}

type Result struct {
	JobID  string
	Output int
	Error  error
}

type Processor interface {
	Submit(ctx context.Context, job Job) error
	Results() <-chan Result
	Shutdown(ctx context.Context) error
}

type processor struct {
	jobs    chan Job
	results chan Result

	ctx    context.Context
	cancel context.CancelFunc

	wg   sync.WaitGroup
	once sync.Once
}

// Constructor
func NewProcessor(workerCount int, buffer int) Processor {
	ctx, cancel := context.WithCancel(context.Background())

	p := &processor{
		jobs:    make(chan Job, buffer),
		results: make(chan Result, buffer),
		ctx:     ctx,
		cancel:  cancel,
	}

	// start workers
	for i := 0; i < workerCount; i++ {
		p.wg.Add(1)
		go p.worker(i)
	}

	return p
}

// Worker - drain all jobs channel before shutdown
func (p *processor) worker(id int) {
	defer p.wg.Done()

	fmt.Printf("[WORKER] Start worker %d\n", id)

	for job := range p.jobs {
		res := p.process(job)

		// send result but still respect context (force-shutdown)
		select {
		case p.results <- res:
		case <-p.ctx.Done():
			fmt.Printf("[WORKER] Stop worker %d (forced)\n", id)
			return
		}
	}

	fmt.Printf("[WORKER] Stop worker %d\n", id)
}

// Business logic
func (p *processor) process(job Job) Result {
	time.Sleep(JOB_PROCESS_TIME)

	if job.Value < 0 {
		return Result{
			JobID: job.ID,
			Error: errors.New("negative value"),
		}
	}

	return Result{
		JobID:  job.ID,
		Output: job.Value * 2,
	}
}

// Submit
func (p *processor) Submit(ctx context.Context, job Job) error {
	select {
	case p.jobs <- job:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-p.ctx.Done():
		return errors.New("processor shutting down")
	}
}

// Results
func (p *processor) Results() <-chan Result {
	return p.results
}

// Shutdown gracefully drains remaining jobs then stops workers.
func (p *processor) Shutdown(ctx context.Context) error {
	// close jobs channel to make worker drain then exit (only once)
	p.once.Do(func() {
		close(p.jobs)
	})

	// define for signal
	done := make(chan struct{})

	go func() {
		p.wg.Wait() // waiting for all worker are done
		close(done) // trigger close channel done
	}()

	select {
	case <-done: // catch close channel done
		// all workers are done → close results
		fmt.Println("[SHUTDOWN] all workers are done !")
		close(p.results)
		p.cancel()
		return nil

	case <-ctx.Done():
		// force-shutdown: cancel context to make worker exit immediately
		fmt.Println("[SHUTDOWN] force-shutdown !")
		p.cancel()

		<-done // waiting for all worker are done

		close(p.results)
		return ctx.Err()
	}
}

const (
	WORKER_COUNT = 3
	BUFFER       = 10
	JOB_COUNT    = 5

	JOB_PROCESS_TIME = 100 * time.Millisecond

	// SHUTDOWN_TIMEOUT = 5 * time.Second
	// SHUTDOWN_TIMEOUT = 100 * time.Millisecond
	SHUTDOWN_TIMEOUT = 200 * time.Millisecond
)

// Demo
func main() {
	p := NewProcessor(WORKER_COUNT, BUFFER)

	// submit jobs
	// each context for each job
	for i := 1; i <= JOB_COUNT; i++ {
		job := Job{
			ID:    fmt.Sprintf("job-%d", i),
			Value: i,
		}
		_ = p.Submit(context.Background(), job)
	}

	// add error job
	_ = p.Submit(context.Background(), Job{
		ID:    "job-error",
		Value: -1,
	})

	// read result async - waiting for reader to finish
	var readerWg sync.WaitGroup
	readerWg.Add(1)
	go func() {
		// fmt.Println("-------------")
		// fmt.Println("[READER] Results: ")
		defer readerWg.Done()
		for res := range p.Results() {
			if res.Error != nil {
				fmt.Printf("[READER] Job[%s] ERROR: %v\n", res.JobID, res.Error)
			} else {
				fmt.Printf("[READER] Job[%s] OK: %v\n", res.JobID, res.Output)
			}
		}
		// fmt.Println("-------------")
	}()

	// shutdown graceful with timeout
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), SHUTDOWN_TIMEOUT)
	defer shutdownCancel()

	if err := p.Shutdown(shutdownCtx); err != nil {
		fmt.Println("Shutdown error:", err)
	}

	// waiting for reader to read all results
	readerWg.Wait()

	fmt.Println("Done")
}
