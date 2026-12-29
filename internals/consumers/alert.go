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
type Fault struct {
	topic     string
	partition int32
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
		faults := make(map[Fault]kgo.EpochOffset)
		var toCommit []*kgo.Record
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
		for _, rec := range fetches.Records() {
			f := Fault{topic: rec.Topic, partition: rec.Partition}
			if _, ok := faults[f]; ok {
				continue
			}
			commit, err := a.processRecord(ctx, rec)
			if commit {
				toCommit = append(toCommit, rec)
			}
			if !commit {
				faults[f] = kgo.EpochOffset{
					Offset: rec.Offset,
					Epoch:  rec.LeaderEpoch,
				}
			}
			if err != nil {
				slog.ErrorContext(ctx, "Cannot process records", "partition", rec.Partition, "offset", rec.Offset, "err", err)
			}
		}
		if len(toCommit) > 0 {
			if err := a.kafka.CommitRecords(ctx, toCommit...); err != nil {
				slog.ErrorContext(ctx, "Cannot commit Records: ", "err", err)
			}
		}
		if len(faults) > 0 {
			rewind := make(map[string]map[int32]kgo.EpochOffset)
			for key, value := range faults {
				if rewind[key.topic] == nil {
					temp := make(map[int32]kgo.EpochOffset)
					rewind[key.topic] = temp
				}
				rewind[key.topic][key.partition] = value
			}
			a.kafka.SetOffsets(rewind)
			select {
			case <-ctx.Done():
			case <-time.After(5 * time.Second):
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
	cooldownctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	val, err := json.Marshal(alert)
	if err != nil {
		_, newerr := a.queue.CoolDownRelease(cooldownctx, key, token)
		if newerr != nil {
			slog.Error("Marshal failed")
			return false, newerr
		}
		return false, err
	}
	var newrec kgo.Record
	newrec.Topic = "alert.triggered"
	newrec.Key = []byte(ev.WatchId)
	newrec.Value = val

	err = a.kafka.ProduceSync(ctx, &newrec).FirstErr()
	kafkactx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	if err != nil {
		_, newerr := a.queue.CoolDownRelease(kafkactx, key, token)
		if newerr != nil {
			slog.Error("Marshal failed")
			return false, newerr
		}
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
