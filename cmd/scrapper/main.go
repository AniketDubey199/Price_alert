package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/AniketDubey199/internals/db"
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
		log.Println(err.Error())
		return
	}
	if err := pool.Ping(context.Background()); err != nil {
		log.Fatalf("Connot connect to postgres: %v", err)
	}
	defer pool.Close()
	queries := db.New(pool)

	broker := os.Getenv("KAFKA_BROKERS")
	kafka, err := kgo.NewClient(
		kgo.SeedBrokers(broker),
		kgo.AllowAutoTopicCreation(),
		kgo.DefaultProduceTopic("price.checked"),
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

	log.Println("Scrapper Running")
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	<-ctx.Done()
	kfkctx, _ := context.WithTimeout(context.Background(), 5*time.Second)
	kafka.Flush(kfkctx)
}
