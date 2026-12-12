// Command producer streams synthetic retail transactions into Apache Kafka.
//
// It runs a pool of concurrent workers (goroutines), each one publishing JSON
// events (contract v1), and exposes Prometheus metrics on /metrics.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/segmentio/kafka-go"

	"github.com/Morraban-Grid/masterflow-grid/producers/go/internal/event"
)

const (
	topicPartitions  = 3
	topicRetentionMs = "604800000" // 7 days
)

var (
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

func getenvRate(key string, fallback float64) float64 {
	if v, err := strconv.ParseFloat(os.Getenv(key), 64); err == nil && v >= 0 && v <= 1 {
		return v
	}
	return fallback
}

// ensureTopic creates the topic explicitly (EVT-07), retrying until Kafka is ready.
// Creating an existing topic is not an error.
func ensureTopic(ctx context.Context, broker, topic string) error {
	var lastErr error
	for attempt := 0; attempt < 30; attempt++ {
		if lastErr = createTopic(broker, topic); lastErr == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
	return fmt.Errorf("create topic %q: %w", topic, lastErr)
}

func createTopic(broker, topic string) error {
	conn, err := kafka.Dial("tcp", broker)
	if err != nil {
		return err
	}
	defer conn.Close()

	controller, err := conn.Controller()
	if err != nil {
		return err
	}
	ctrl, err := kafka.Dial("tcp", net.JoinHostPort(controller.Host, strconv.Itoa(controller.Port)))
	if err != nil {
		return err
	}
	defer ctrl.Close()

	return ctrl.CreateTopics(kafka.TopicConfig{
		Topic:             topic,
		NumPartitions:     topicPartitions,
		ReplicationFactor: 1,
		ConfigEntries:     []kafka.ConfigEntry{{ConfigName: "retention.ms", ConfigValue: topicRetentionMs}},
	})
}

// worker publishes events until ctx is cancelled. Writes use their own bounded
// context so that an in-flight message is flushed during shutdown (EVT-05).
func worker(ctx context.Context, wg *sync.WaitGroup, w *kafka.Writer, gen *event.Generator, interval time.Duration) {
	defer wg.Done()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			tx := gen.Next()
			payload, err := json.Marshal(tx)
			if err != nil {
				failed.Inc()
				continue
			}
			writeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			start := time.Now()
			err = w.WriteMessages(writeCtx, kafka.Message{Key: []byte(tx.EventID), Value: payload})
			cancel()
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
	dirtyRate := getenvRate("PRODUCER_DIRTY_RATE", 0.05)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	prometheus.MustRegister(published, failed, latency)
	http.Handle("/metrics", promhttp.Handler())
	srv := &http.Server{Addr: ":" + getenv("METRICS_PORT", "2112"), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("metrics server: %v", err)
		}
	}()

	if err := ensureTopic(ctx, brokers[0], topic); err != nil {
		log.Fatalf("topic setup: %v", err)
	}

	writer := &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Topic:        topic,
		Balancer:     &kafka.Hash{},
		RequiredAcks: kafka.RequireAll, // EVT-02: acks=all
		BatchTimeout: 50 * time.Millisecond,
	}

	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		gen := event.NewGenerator(time.Now().UnixNano()+int64(i), dirtyRate)
		go worker(ctx, &wg, writer, gen, interval)
	}
	log.Printf("producer started: %d workers -> %s (%s), dirty rate %.2f",
		workers, topic, strings.Join(brokers, ","), dirtyRate)

	<-ctx.Done()
	wg.Wait()
	if err := writer.Close(); err != nil {
		log.Printf("writer close: %v", err)
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
	log.Println("producer stopped")
}
