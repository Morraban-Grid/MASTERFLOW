// Command producer streams synthetic retail transactions into Apache Kafka.
//
// It runs a pool of concurrent workers (goroutines), each one publishing JSON
// events, and exposes Prometheus metrics on /metrics.
package main

import (
	"context"
	"encoding/json"
	"log"
	"math/rand"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/segmentio/kafka-go"
)

// Transaction is the event schema consumed by the Spark Bronze job.
type Transaction struct {
	EventID         string    `json:"event_id"`
	CustomerID      int       `json:"customer_id"`
	ProductID       string    `json:"product_id"`
	ProductCategory string    `json:"product_category"`
	Quantity        int       `json:"quantity"`
	Price           float64   `json:"price"`
	DiscountApplied float64   `json:"discount_applied"`
	PaymentMethod   string    `json:"payment_method"`
	StoreLocation   string    `json:"store_location"`
	TransactionDate time.Time `json:"transaction_date"`
}

var (
	categories = []string{"Electronics", "Clothing", "Home", "Toys", "Groceries"}
	payments   = []string{"Credit Card", "Debit Card", "Cash", "PayPal"}
	locations  = []string{"New York", "Madrid", "Lima", "Berlin", "Tokyo"}

	published = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "masterflow_producer_messages_total", Help: "Messages delivered to Kafka."})
	failed = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "masterflow_producer_errors_total", Help: "Messages that failed to be delivered."})
	latency = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name: "masterflow_producer_write_seconds", Help: "Kafka write latency.",
		Buckets: prometheus.DefBuckets})
)

func getenv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func getenvInt(key string, fallback int) int {
	if v, err := strconv.Atoi(os.Getenv(key)); err == nil && v > 0 {
		return v
	}
	return fallback
}

// newTransaction builds a random transaction. A small share is intentionally
// dirty (invalid discount) so the Silver layer has something to clean.
func newTransaction(r *rand.Rand) Transaction {
	discount := float64(r.Intn(31))
	if r.Intn(20) == 0 {
		discount = 150
	}
	return Transaction{
		EventID:         uuid.NewString(),
		CustomerID:      1 + r.Intn(5000),
		ProductID:       "P" + strconv.Itoa(1000+r.Intn(500)),
		ProductCategory: categories[r.Intn(len(categories))],
		Quantity:        1 + r.Intn(5),
		Price:           float64(500+r.Intn(50000)) / 100,
		DiscountApplied: discount,
		PaymentMethod:   payments[r.Intn(len(payments))],
		StoreLocation:   locations[r.Intn(len(locations))],
		TransactionDate: time.Now().UTC(),
	}
}

func worker(ctx context.Context, wg *sync.WaitGroup, w *kafka.Writer, interval time.Duration) {
	defer wg.Done()
	r := rand.New(rand.NewSource(time.Now().UnixNano()))
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			tx := newTransaction(r)
			payload, err := json.Marshal(tx)
			if err != nil {
				failed.Inc()
				continue
			}
			start := time.Now()
			err = w.WriteMessages(ctx, kafka.Message{Key: []byte(tx.EventID), Value: payload})
			latency.Observe(time.Since(start).Seconds())
			if err != nil {
				failed.Inc()
				log.Printf("write failed: %v", err)
				continue
			}
			published.Inc()
		}
	}
}

func main() {
	brokers := strings.Split(getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"), ",")
	topic := getenv("KAFKA_TOPIC", "retail.transactions")
	workers := getenvInt("PRODUCER_WORKERS", 4)
	interval := time.Duration(getenvInt("PRODUCER_INTERVAL_MS", 200)) * time.Millisecond

	prometheus.MustRegister(published, failed, latency)
	http.Handle("/metrics", promhttp.Handler())
	srv := &http.Server{Addr: ":" + getenv("METRICS_PORT", "2112"), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := srv.ListenAndServe(); err != http.ErrServerClosed {
			log.Fatalf("metrics server: %v", err)
		}
	}()

	writer := &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Topic:        topic,
		Balancer:     &kafka.Hash{},
		RequiredAcks: kafka.RequireAll, // reliable delivery
		BatchTimeout: 50 * time.Millisecond,
	}
	defer writer.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go worker(ctx, &wg, writer, interval)
	}
	log.Printf("producer started: %d workers -> %s (%s)", workers, topic, strings.Join(brokers, ","))

	<-ctx.Done()
	wg.Wait()
	_ = srv.Shutdown(context.Background())
	log.Println("producer stopped")
}
