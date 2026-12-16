package scraper

import (
	"os"
	"strconv"
	"time"
)

type Config struct {
	Scraper_workers       int
	Scraper_batch_size    int
	Scraper_poll_interval time.Duration
	Http_timeout          time.Duration
}

func LoadConfig() *Config {
	cnf := &Config{
		Scraper_workers:       envInt("SCRAPER_WORKERS", 3),
		Scraper_batch_size:    envInt("SCRAPER_BATCH_SIZE", 1),
		Scraper_poll_interval: envDuration("SCRAPER_POLL_INTERVAL", 10*time.Second),
		Http_timeout:          envDuration("HTTP_TIMEOUT", 5*time.Second),
	}
	return cnf
}

func envInt(key string, def int) int {
	val, err := strconv.Atoi(os.Getenv(key))
	if err != nil || val == 0 {
		return def
	}
	return val
}

func envDuration(key string, val time.Duration) time.Duration {
	t, err := time.ParseDuration(os.Getenv(key))
	if err != nil || t == 0 {
		return val
	}
	return t
}
