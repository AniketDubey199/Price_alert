package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/AniketDubey199/internals/consumers"
	"github.com/AniketDubey199/internals/db"
	"github.com/AniketDubey199/internals/queue"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/joho/godotenv"
	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {

	if err := godotenv.Load(); err != nil {
		log.Println("No .env file found")
	}
	host := os.Getenv("POSTGRES_HOST")
	if host == "" {
		host = "localhost"
	}
	constring := fmt.Sprintf("postgres://%s:%s@%s:5432/%s?sslmode=disable",
		os.Getenv("POSTGRES_USER"),
		os.Getenv("POSTGRES_PASS"),
		host,
		os.Getenv("POSTGRES_DB"))
	pool, err := pgxpool.New(context.Background(), constring)
	if err != nil {
		log.Fatal(err.Error())
	}
	if err := pool.Ping(context.Background()); err != nil {
		log.Fatalf("Cannot connect to postgres: %v", err)
	}
	defer pool.Close()
	queries := db.New(pool)
	cfg := consumers.LoadConfig()
	kafka, err := kgo.NewClient(
		kgo.ConsumerGroup("history-writer"),
		kgo.SeedBrokers(cfg.KafkaBroker),
		kgo.DisableAutoCommit(),
		kgo.ConsumeTopics("price.checked"),
	)
	if err != nil {
		log.Fatalf("cannot connect to kafka : %v", err)
	}
	pingCtx, cancelPing := context.WithTimeout(context.Background(), 5*time.Second)
	if err := kafka.Ping(pingCtx); err != nil {
		log.Fatalf("Cannot ping to kafka: %v", err)
	}
	cancelPing()
	defer kafka.Close()
	cnsm := consumers.NewConsumer(queries, kafka, cfg)
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	queue, err := queue.NewClient(ctx, cfg.RedisAddr)
	if err != nil {
		log.Fatal("Cannot connect to redis")
	}
	defer queue.Close()
	alertkafka, err := kgo.NewClient(
		kgo.ConsumerGroup("alert-evaluator"),
		kgo.SeedBrokers(cfg.KafkaBroker),
		kgo.DisableAutoCommit(),
		kgo.AllowAutoTopicCreation(),
		kgo.ConsumeTopics("price.checked"),
	)
	if err != nil {
		log.Fatalf("cannot connect to kafka : %v", err)
	}
	defer alertkafka.Close()
	var wg sync.WaitGroup
	wg.Add(1)
	alert := consumers.NewAlert(queue, alertkafka, cfg)
	go func() {
		alert.AlertEvaluator(ctx)
		wg.Done()
	}()
	cnsm.FetchHistory(ctx)
	wg.Wait()
}
