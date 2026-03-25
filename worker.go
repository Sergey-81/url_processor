package main

import (
	"fmt"
	"math/rand"
	"sync"
	"time"
)

// WorkerPool представляет пул воркеров
type WorkerPool struct {
	numWorkers int
	jobs       chan Job
	results    chan Result
	wg         sync.WaitGroup
}

// NewWorkerPool создает новый пул воркеров
func NewWorkerPool(numWorkers int, bufferSize int) *WorkerPool {
	return &WorkerPool{
		numWorkers: numWorkers,
		jobs:       make(chan Job, bufferSize),
		results:    make(chan Result, bufferSize),
	}
}

// Start запускает воркеров
func (wp *WorkerPool) Start() {
	for i := 1; i <= wp.numWorkers; i++ {
		wp.wg.Add(1)
		go wp.runWorker(i)
	}
}

// runWorker запускает одного воркера
func (wp *WorkerPool) runWorker(id int) {
	defer wp.wg.Done()
	
	for job := range wp.jobs {
		// Имитация обработки
		duration := time.Duration(rand.Intn(400)+100) * time.Millisecond
		time.Sleep(duration)
		
		status := "OK"
		var err error
		if rand.Intn(100) < 5 {
			status = "ERROR"
			err = fmt.Errorf("error processing %s", job.URL)
		}
		
		wp.results <- Result{
			JobID:    job.ID,
			URL:      job.URL,
			Status:   status,
			Duration: duration,
			Error:    err,
		}
		
		fmt.Printf("[Worker %d] %s -> %s (%v)\n", id, job.URL, status, duration)
	}
}

// AddJob добавляет задание в очередь
func (wp *WorkerPool) AddJob(job Job) {
	wp.jobs <- job
}

// CloseJobs закрывает канал заданий
func (wp *WorkerPool) CloseJobs() {
	close(wp.jobs)
}

// WaitAndClose ожидает завершения всех воркеров и закрывает канал результатов
func (wp *WorkerPool) WaitAndClose() {
	wp.wg.Wait()
	close(wp.results)
}

// Results возвращает канал результатов
func (wp *WorkerPool) Results() <-chan Result {
	return wp.results
}