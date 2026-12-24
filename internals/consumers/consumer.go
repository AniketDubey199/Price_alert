package consumers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"time"

	"github.com/AniketDubey199/internals/db"
	"github.com/AniketDubey199/internals/events"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/twmb/franz-go/pkg/kgo"
)

type Consumers struct {
	db    *db.Queries
	kafka *kgo.Client
	cfg   *Config
}

func NewConsumer(db *db.Queries, kafka *kgo.Client, cfg *Config) *Consumers {
	return &Consumers{
		db:    db,
		kafka: kafka,
		cfg:   cfg,
	}
}
func (e *Consumers) FetchHistory(ctx context.Context) error {
	var buf []*kgo.Record
	lastFlush := time.Now()

	for ctx.Err() == nil {
		if n := e.cfg.BatchSize - len(buf); n > 0 {
			pollCtx, cancel := context.WithTimeout(ctx, e.cfg.FlushInterval)
			fetches := e.kafka.PollRecords(pollCtx, n)
			cancel()
			if fetches.IsClientClosed() {
				break
			}
			for _, fe := range fetches.Errors() {
				if !errors.Is(fe.Err, context.DeadlineExceeded) && !errors.Is(fe.Err, context.Canceled) {
					slog.ErrorContext(ctx, "poll error", "err", fe.Err)
				}
			}
			buf = append(buf, fetches.Records()...)
		} else { // batch full because flush is failing: back off
			select {
			case <-ctx.Done():
			case <-time.After(e.cfg.FlushInterval):
			}
		}

		if ctx.Err() == nil && len(buf) > 0 &&
			(len(buf) >= e.cfg.BatchSize || time.Since(lastFlush) >= e.cfg.FlushInterval) {
			if err := e.process(ctx, buf); err != nil {
				slog.ErrorContext(ctx, "flush failed, will retry", "err", err)
				continue
			}
			buf, lastFlush = buf[:0], time.Now()
		}
	}

	if len(buf) > 0 {
		sCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		if err := e.process(sCtx, buf); err != nil {
			slog.ErrorContext(sCtx, "shutdown flush failed", "err", err)
		}
	}
	return ctx.Err()
}

func (e *Consumers) process(ctx context.Context, recs []*kgo.Record) error {
	if rows := e.buildRows(ctx, recs); len(rows) > 0 {
		if err := e.flushDB(ctx, rows); err != nil {
			return err
		}
	}
	if err := e.kafka.CommitRecords(ctx, recs...); err != nil {
		slog.ErrorContext(ctx, "commit failed", "err", err)
	}
	return nil
}

func (e *Consumers) buildRows(ctx context.Context, recs []*kgo.Record) []db.InsertPriceHistoryParams {
	rows := make([]db.InsertPriceHistoryParams, 0, len(recs))
	for _, rec := range recs {
		row, err := e.GetDataFromRecords(rec)
		if err != nil { // poison pill: committed along with the batch
			slog.WarnContext(ctx, "skipping bad record", "partition", rec.Partition, "offset", rec.Offset, "err", err)
			continue
		}
		rows = append(rows, row)
	}
	return rows
}

func (e *Consumers) flushDB(ctx context.Context, rows []db.InsertPriceHistoryParams) error {
	_, err := e.db.InsertPriceHistory(ctx, rows)
	if err == nil || isTransientDBError(err) {
		return err // transient errors are retried by the main loop
	}
	for _, row := range rows { // isolate the bad row
		if _, err := e.db.InsertPriceHistory(ctx, []db.InsertPriceHistoryParams{row}); err != nil {
			if isTransientDBError(err) {
				return err
			}
			slog.ErrorContext(ctx, "dropping row", "watch_id", row.WatchID, "err", err)
		}
	}
	return nil
}

func (e *Consumers) GetDataFromRecords(rec *kgo.Record) (row db.InsertPriceHistoryParams, err error) {
	var ev events.PriceChecked
	if err = json.Unmarshal(rec.Value, &ev); err != nil {
		return row, fmt.Errorf("unmarshal: %w", err)
	}

	p := ev.ScrapedPrice
	if math.IsNaN(p) || p <= 0 || p > 99999999.99 {
		return row, fmt.Errorf("invalid scraped_price %v", p)
	}
	if ev.CheckedAt.IsZero() {
		return row, errors.New("checked_at is zero")
	}

	if err = row.WatchID.Scan(ev.WatchId); err != nil {
		return row, fmt.Errorf("watch_id %q: %w", ev.WatchId, err)
	}
	if err = row.Price.Scan(fmt.Sprintf("%.2f", p)); err != nil {
		return row, fmt.Errorf("price: %w", err)
	}
	row.CheckedAt = pgtype.Timestamptz{Time: ev.CheckedAt, Valid: true}
	return row, nil
}

func isTransientDBError(err error) bool {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && len(pgErr.Code) == 5 {
		class := pgErr.Code[:2]
		return class != "22" && class != "23" // bad data / constraint violation
	}
	return true
}
