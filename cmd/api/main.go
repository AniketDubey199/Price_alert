package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/AniketDubey199/internals/db"
	"github.com/AniketDubey199/internals/handler"
	"github.com/AniketDubey199/internals/queue"
	"github.com/AniketDubey199/internals/routes"
	"github.com/go-playground/validator/v10"
	"github.com/gofiber/fiber/v3"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/joho/godotenv"
)

func main() {
	if err := godotenv.Load(); err != nil {
		log.Println("No .env file found")
	}
	host := os.Getenv("POSTGRES_HOST")
	if host == "" {
		host = "localhost"
	}
	ctx := context.Background()
	// pgxpool setup
	connstr := fmt.Sprintf("postgres://%s:%s@%s:5432/%s?sslmode=disable",
		os.Getenv("POSTGRES_USER"),
		os.Getenv("POSTGRES_PASS"),
		host,
		os.Getenv("POSTGRES_DB"),
	)
	pool, err := pgxpool.New(ctx, connstr)
	if err != nil {
		log.Println(err.Error())
		return
	}
	if err := pool.Ping(context.Background()); err != nil {
		log.Fatalf("Unable to ping Postgres: %v", err)
	}
	defer pool.Close()
	queries := db.New(pool)

	// redis setup
	addredis := os.Getenv("REDIS_URI")
	if addredis == "" {
		addredis = "localhost:6379"
	}
	redisClient, err := queue.NewClient(ctx, addredis)
	if err != nil {
		log.Println("Cannot connect to redis")
	}
	defer redisClient.Close()

	// fiber setup
	app := fiber.New()
	validate := validator.New()
	jobhandler := handler.NewJobHandler(queries, validate)
	routes.RouteHandling(app, jobhandler)

	log.Println("Producer API listening on :8080")

	app.Listen(":" + os.Getenv("API_PORT"))

	defer pool.Close()
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	<-ctx.Done()
}
