package consumers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"time"

	"github.com/AniketDubey199/internals/events"
	"github.com/AniketDubey199/internals/queue"
	"github.com/twmb/franz-go/pkg/kgo"
)

type Alert struct {
	queue *queue.Client
	kafka *kgo.Client
	cfg   *Config
}

func NewAlert(queue *queue.Client, kafka *kgo.Client, cfg *Config) *Alert {
	return &Alert{
		queue: queue,
		kafka: kafka,
		cfg:   cfg,
	}
}

func (a *Alert) AlertEvaluator(ctx context.Context) error {
	var buffer []*kgo.Record
	lastFlush := time.Now()
	for ctx.Err() == nil {
		if n := a.cfg.BatchSize - len(buffer); n > 0 {
			pollCtx, cancel := context.WithTimeout(ctx, a.cfg.FlushInterval)
			fetches := a.kafka.PollRecords(pollCtx, n) // jab tak records aa rahe tab tak chalta rahega aur maximum n records uthayega
			cancel()
			if fetches.IsClientClosed() {
				break // broker ne task bhejna band kiya toh band kar do
			}
			for _, fe := range fetches.Errors() {
				if !errors.Is(fe.Err, context.DeadlineExceeded) && !errors.Is(fe.Err, context.Canceled) {
					slog.ErrorContext(ctx, "poll error", "err", fe.Err)
				}
			}
			buffer = append(buffer, fetches.Records()...)
		} else {
			select {
			case <-ctx.Done():
			case <-time.After(a.cfg.FlushInterval):
			}
		}
		if ctx.Err() == nil && len(buffer) > 0 &&
			(len(buffer) >= a.cfg.BatchSize || time.Since(lastFlush) >= a.cfg.FlushInterval) {

		}
	}
}

func parseEvent(rec *kgo.Record) (events.PriceChecked, error) {
	var ev events.PriceChecked
	if err := json.Unmarshal(rec.Value, &ev); err != nil {
		return ev, fmt.Errorf("unmarshal: %w", err)
	}
	p := ev.ScrapedPrice
	if math.IsNaN(p) || p <= 0 || p > 99999999.99 {
		return ev, fmt.Errorf("invalid scraped_price %v", p)
	}
}
