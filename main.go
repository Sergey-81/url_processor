package main

import (
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"time"
)

// Job представляет задание на обработку URL
type Job struct {
	ID  int
	URL string
}

// Result представляет результат обработки URL
type Result struct {
	JobID    int
	URL      string
	Status   string
	Duration time.Duration
	Error    error
}

// worker обрабатывает задания из канала jobs и отправляет результаты в канал results
func worker(id int, jobs <-chan Job, results chan<- Result, wg *sync.WaitGroup) {
	defer wg.Done()

	for job := range jobs {
		// Имитация HTTP-запроса со случайной задержкой
		duration := time.Duration(rand.Intn(500)+100) * time.Millisecond
		time.Sleep(duration)

		// Имитация возможной ошибки (например, 5% шанс ошибки)
		status := "OK"
		var err error
		if rand.Intn(100) < 5 {
			status = "ERROR"
			err = fmt.Errorf("simulated network error for %s", job.URL)
		}

		result := Result{
			JobID:    job.ID,
			URL:      job.URL,
			Status:   status,
			Duration: duration,
			Error:    err,
		}

		results <- result
		fmt.Printf("[Worker %d] Обработан URL: %s (за %v) - %s\n", id, job.URL, duration, status)
	}
}

// startWorkers запускает пул воркеров и возвращает каналы для заданий и результатов
func startWorkers(numWorkers int) (chan<- Job, chan Result, *sync.WaitGroup) {
	jobs := make(chan Job, numWorkers*2)
	results := make(chan Result, numWorkers*2)
	wg := &sync.WaitGroup{}

	// Запускаем воркеров
	for i := 1; i <= numWorkers; i++ {
		wg.Add(1)
		go worker(i, jobs, results, wg)
	}

	return jobs, results, wg
}

// processURLs запускает обработку списка URL с заданным количеством воркеров
func processURLs(urls []string, numWorkers int) ([]Result, error) {
	jobsChan, resultsChan, wg := startWorkers(numWorkers)

	// Создаем горутину для отправки заданий
	go func() {
		for i, url := range urls {
			jobsChan <- Job{ID: i + 1, URL: url}
		}
		close(jobsChan)
	}()

	// Горутина для закрытия канала результатов после завершения всех воркеров
	go func() {
		wg.Wait()
		close(resultsChan)
	}()

	// Сбор результатов
	var allResults []Result
	for result := range resultsChan {
		allResults = append(allResults, result)
	}

	return allResults, nil
}

// printReport выводит итоговый отчет
func printReport(results []Result, totalTime time.Duration) {
	fmt.Println("\n" + strings.Repeat("=", 70))
	fmt.Println("                         ИТОГОВЫЙ ОТЧЕТ")
	fmt.Println(strings.Repeat("=", 70))

	fmt.Printf("\n%-5s | %-50s | %-10s | %-12s\n", "ID", "URL", "STATUS", "DURATION")
	fmt.Println(strings.Repeat("-", 85))

	var successCount int
	var totalDuration time.Duration

	for _, r := range results {
		status := r.Status
		if r.Error != nil {
			status = "ERROR"
		}
		fmt.Printf("%-5d | %-50s | %-10s | %-12v\n",
			r.JobID, truncateURL(r.URL, 50), status, r.Duration)

		if r.Status == "OK" {
			successCount++
			totalDuration += r.Duration
		}
	}

	fmt.Println(strings.Repeat("-", 85))

	// Статистика
	avgDuration := time.Duration(0)
	if successCount > 0 {
		avgDuration = totalDuration / time.Duration(successCount)
	}

	fmt.Printf("\n📊 СТАТИСТИКА:\n")
	fmt.Printf("   Всего заданий: %d\n", len(results))
	fmt.Printf("   Успешно: %d\n", successCount)
	fmt.Printf("   Ошибок: %d\n", len(results)-successCount)
	fmt.Printf("   Общее время обработки: %v\n", totalTime)
	fmt.Printf("   Среднее время успешного запроса: %v\n", avgDuration)

	fmt.Println("\n" + strings.Repeat("=", 70))
}

// truncateURL обрезает URL до указанной длины
func truncateURL(url string, maxLen int) string {
	if len(url) <= maxLen {
		return url
	}
	return url[:maxLen-3] + "..."
}

func main() {
	rand.Seed(time.Now().UnixNano())

	// Список URL для обработки
	urls := []string{
		"https://example.com",
		"https://google.com",
		"https://github.com",
		"https://stackoverflow.com",
		"https://golang.org",
		"https://pkg.go.dev",
		"https://play.golang.org",
		"https://blog.golang.org",
		"https://github.com/golang/go",
		"https://github.com/gorilla/mux",
		"https://github.com/gin-gonic/gin",
		"https://github.com/labstack/echo",
		"https://github.com/gofiber/fiber",
		"https://github.com/urfave/cli",
		"https://github.com/spf13/cobra",
	}

	fmt.Printf("🚀 Запуск обработки %d URL с 5 воркерами...\n", len(urls))
	fmt.Println(strings.Repeat("-", 70))

	startTime := time.Now()

	// Обрабатываем URL
	results, err := processURLs(urls, 5)
	if err != nil {
		fmt.Printf("Ошибка: %v\n", err)
		return
	}

	elapsedTime := time.Since(startTime)

	// Выводим отчет
	printReport(results, elapsedTime)
}