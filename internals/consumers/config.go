package consumers

import (
	"fmt"
	"os"
	"time"
)

type Config struct {
	DatabaseUrl   string
	RedisAddr     string
	KafkaBroker   string
	AlertWindow   time.Duration
	BatchSize     int
	FlushInterval time.Duration
}

func LoadConfig() *Config {
	cfg := &Config{
		DatabaseUrl:   envadd("POSTGRES_USER", "POSTGRES_PASS", "POSTGRES_DB"),
		RedisAddr:     os.Getenv("REDIS_URI"),
		KafkaBroker:   os.Getenv("KAFKA_BROKERS"),
		AlertWindow:   envtime("ALERT_COOLDOWN_SEC"),
		BatchSize:     10,
		FlushInterval: 5 * time.Second,
	}
	return cfg
}
func envadd(user string, pass string, db string) string {
	envvar := fmt.Sprintf("postgres://%s:%s@localhost:5432/%s?sslmode=disable",
		os.Getenv(user),
		os.Getenv(pass),
		os.Getenv(db),
	)
	return envvar
}

func envtime(key string) time.Duration {
	cooldown, err := time.ParseDuration(os.Getenv(key))
	if err != nil {
		return 3600 * time.Second
	}
	return cooldown
}
