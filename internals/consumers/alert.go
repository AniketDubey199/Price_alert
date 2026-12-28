package consumers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"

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
	for ctx.Err() == nil {
		pollCtx, cancel := context.WithTimeout(ctx, a.cfg.FlushInterval)
		fetches := a.kafka.PollRecords(pollCtx, a.cfg.BatchSize) // jab tak records aa rahe tab tak chalta rahega aur maximum n records uthayega
		cancel()
		if fetches.IsClientClosed() {
			break // broker ne task bhejna band kiya toh band kar do
		}
		for _, fe := range fetches.Errors() {
			if !errors.Is(fe.Err, context.DeadlineExceeded) && !errors.Is(fe.Err, context.Canceled) {
				slog.ErrorContext(ctx, "poll error", "err", fe.Err)
			}
		}
		var topic string
		var partition int32
		for _, rec := range fetches.Records() {
			commit, err := a.processRecord(ctx, rec)
			if err != nil {
				slog.ErrorContext(ctx, "...", "partition", rec.Partition, "offset", rec.Offset, "err", err)
				break
			}
			if commit == true {
				if rec.Topic == topic && rec.Partition == partition {
					continue
				}
				a.kafka.CommitRecords(ctx, rec)
			}
			if commit == false {
				topic = rec.Topic
				partition = rec.Partition
			}
		}
	}
	return ctx.Err()
}

func (a *Alert) processRecord(ctx context.Context, rec *kgo.Record) (bool, error) {
	ev, err := parseEvent(rec)
	if err != nil {
		slog.Error("cannot parse the rec")
		return true, nil
	}
	key := "alert:cooldown:" + ev.WatchId
	if ev.ScrapedPrice > ev.TargetPrice {
		if err := a.queue.DeleteAlert(ctx, key); err != nil {
			return false, err
		}
		return true, nil
	}

	acquired, token, err := a.queue.CooldownClaim(ctx, key, a.cfg.AlertWindow)
	if err != nil {
		return false, err
	}
	if !acquired {
		return true, nil
	}

	var alert events.AlertsTriggered
	alert.WatchID = ev.WatchId
	alert.Url = ev.Url
	alert.UserEmail = ev.UserEmail
	alert.Telegram_Chat_Id = ev.Telegram_Chat_Id
	alert.TargetPrice = ev.TargetPrice
	alert.TriggeredAt = ev.CheckedAt
	alert.TriggeredPrice = ev.ScrapedPrice
	val, err := json.Marshal(alert)
	if err != nil {
		a.queue.CoolDownRelease(ctx, key, token)
		return false, err
	}
	var newrec kgo.Record
	newrec.Topic = "alert.triggered"
	newrec.Key = []byte(ev.WatchId)
	newrec.Value = val

	err = a.kafka.ProduceSync(ctx, &newrec).FirstErr()
	kafkactx := context.WithoutCancel(ctx)
	if err != nil {
		a.queue.CoolDownRelease(kafkactx, key, token)
		return false, err
	}
	return true, nil
}

func parseEvent(rec *kgo.Record) (events.PriceChecked, error) {
	var ev events.PriceChecked
	if err := json.Unmarshal(rec.Value, &ev); err != nil {
		return ev, fmt.Errorf("unmarshal: %w", err)
	}
	p := ev.ScrapedPrice
	if math.IsNaN(p) || p <= 0 || p > 99999999.99 {
		return ev, errors.New("Scraped price is not valid")
	}
	t := ev.TargetPrice
	if math.IsNaN(t) || t <= 0 || t > 99999999.99 {
		return ev, errors.New("Target price is not valid")
	}
	if ev.WatchId == "" {
		return ev, errors.New("Watch id is not valid")
	}
	return ev, nil
}
