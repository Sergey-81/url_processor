package main

import (
	"fmt"
	"math/rand"
	"sync"
	"time"
)

// ProcessorConfig конфигурация обработчика
type ProcessorConfig struct {
	NumWorkers    int
	RandomSeed    int64
	ErrorRate     int // процент ошибок (0-100)
	MinDelayMs    int
	MaxDelayMs    int
	BufferSize    int
}

// DefaultConfig возвращает конфигурацию по умолчанию
func DefaultConfig() ProcessorConfig {
	return ProcessorConfig{
		NumWorkers: 5,
		RandomSeed: time.Now().UnixNano(),
		ErrorRate:  5,
		MinDelayMs: 100,
		MaxDelayMs: 500,
		BufferSize: 10,
	}
}

// NewProcessor создает новый процессор URL
func NewProcessor(config ProcessorConfig) *Processor {
	rand.Seed(config.RandomSeed)
	
	return &Processor{
		config: config,
	}
}

// Processor основной процессор URL
type Processor struct {
	config ProcessorConfig
}

// Process обрабатывает список URL и возвращает результаты
func (p *Processor) Process(urls []string) ([]Result, error) {
	jobs := make(chan Job, p.config.BufferSize)
	results := make(chan Result, p.config.BufferSize)
	
	var wg sync.WaitGroup
	
	// Запускаем воркеров
	for i := 1; i <= p.config.NumWorkers; i++ {
		wg.Add(1)
		go p.worker(i, jobs, results, &wg)
	}
	
	// Отправляем задания
	go func() {
		for i, url := range urls {
			jobs <- Job{ID: i + 1, URL: url}
		}
		close(jobs)
	}()
	
	// Закрываем канал результатов после завершения всех воркеров
	go func() {
		wg.Wait()
		close(results)
	}()
	
	// Собираем результаты
	var allResults []Result
	for result := range results {
		allResults = append(allResults, result)
	}
	
	return allResults, nil
}

// worker обрабатывает задания
func (p *Processor) worker(id int, jobs <-chan Job, results chan<- Result, wg *sync.WaitGroup) {
	defer wg.Done()
	
	for job := range jobs {
		// Генерируем случайную задержку
		delay := rand.Intn(p.config.MaxDelayMs-p.config.MinDelayMs+1) + p.config.MinDelayMs
		duration := time.Duration(delay) * time.Millisecond
		time.Sleep(duration)
		
		// Имитируем ошибки
		status := "OK"
		var err error
		if rand.Intn(100) < p.config.ErrorRate {
			status = "ERROR"
			err = fmt.Errorf("simulated error for %s", job.URL)
		}
		
		results <- Result{
			JobID:    job.ID,
			URL:      job.URL,
			Status:   status,
			Duration: duration,
			Error:    err,
		}
		
		fmt.Printf("[Worker %d] Обработан: %s (%v) - %s\n", id, job.URL, duration, status)
	}
}