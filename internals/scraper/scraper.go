package scraper

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/AniketDubey199/internals/db"
	"github.com/AniketDubey199/internals/events"
	"github.com/PuerkitoBio/goquery"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/twmb/franz-go/pkg/kgo"
)

var priceRe = regexp.MustCompile(`[\d]+(?:[.,]\d+)?`)

type Scraper struct {
	queries *db.Queries
	kafka   *kgo.Client
	client  *http.Client
	cfg     *Config
}

func NewScraper(queries *db.Queries, kafka *kgo.Client, client *http.Client, cfg *Config) *Scraper {
	if cfg == nil {
		log.Fatal("config is empty")
	}
	if client == nil {
		client = &http.Client{}
	}
	client.Timeout = cfg.Http_timeout
	return &Scraper{
		queries: queries,
		kafka:   kafka,
		client:  client,
		cfg:     cfg,
	}
}

func (s *Scraper) Run(ctx context.Context) {
	var wg sync.WaitGroup
	ticker := time.NewTicker(s.cfg.Scraper_poll_interval)
	defer ticker.Stop()
	jobs := make(chan db.Watch, s.cfg.Scraper_batch_size)
	for i := 1; i <= s.cfg.Scraper_workers; i++ { // consumer should be first because if channel fills then the deadlock may arrise
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.Worker(ctx, jobs)
		}()
	}
	s.claimAndDispatch(ctx, jobs)
run:
	for {
		select {
		case <-ctx.Done():
			log.Println("Shutting jobs")
			close(jobs)
			break run
		case <-ticker.C:
			s.claimAndDispatch(ctx, jobs)
		}
	}
	wg.Wait()
}

func (s *Scraper) Worker(ctx context.Context, jobs <-chan db.Watch) {
	// log.Printf("[Worker %d] Ready")
	for job := range jobs {
		s.processWatch(ctx, job)
	}
}

func (s *Scraper) processWatch(ctx context.Context, job db.Watch) {
	val, err := s.fetchPrice(ctx, job.Url, job.CssSelector, job.ID)
	if err != nil {
		fmt.Println("Some error in fetching price")
		return
	}
	var CurrentPrice pgtype.Numeric
	if err := CurrentPrice.Scan(strconv.FormatFloat(val, 'f', 2, 64)); err != nil {
		fmt.Println("Cannot convert the targetprice")
		return
	}
	currprice, err := CurrentPrice.Float64Value()
	if err != nil {
		fmt.Println("Cannot convert to float64")
		return
	}
	if currprice.Valid == false {
		fmt.Println("currpice is empty")
		return
	}
	targetprice, err := job.TargetPrice.Float64Value()
	if err != nil {
		fmt.Println("Cannot convert to float64")
		return
	}
	if targetprice.Valid == false {
		fmt.Println("Targetprice is empty")
		return
	}

	if err := s.queries.UpdateWatchCurrentPrice(ctx, db.UpdateWatchCurrentPriceParams{
		ID:           job.ID,
		CurrentPrice: CurrentPrice,
	}); err != nil {
		fmt.Println("Cannot update the watches")
		return
	}
	event := events.PriceChecked{
		EventId:          uuid.NewString(),
		WatchId:          job.ID.String(),
		Telegram_Chat_Id: job.TelegramChatID.String,
		TargetPrice:      targetprice.Float64,
		CheckedAt:        time.Now().UTC(),
		ScrapedPrice:     currprice.Float64,
		UserEmail:        job.UserEmail,
		Url:              job.Url,
	}

	bytes, err := json.Marshal(event)
	if err != nil {
		fmt.Println("Cannot marshal the json value")
		return
	}
	records := &kgo.Record{
		Key:   []byte(job.ID.String()),
		Value: bytes,
	}
	if err := s.kafka.ProduceSync(ctx, records).FirstErr(); err != nil {
		fmt.Println("Cannot produce to the kafka")
		return
	}

}

func (s *Scraper) fetchPrice(ctx context.Context, joburl string, jobselector string, jobId pgtype.UUID) (float64, error) {
	newctx, cancel := context.WithTimeout(ctx, s.cfg.Http_timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(newctx, http.MethodGet, joburl, nil)
	if err != nil {
		return 0, err
	}
	req.Header.Set("User-Agent", "kafka-header")
	resp, err := s.client.Do(req)
	if err != nil {
		return 0, fmt.Errorf("Error in response body")
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return 0, fmt.Errorf("Error in response body : %v", resp.StatusCode)
	}

	doc, err := goquery.NewDocumentFromReader(resp.Body)
	if err != nil {
		return 0, fmt.Errorf("Cannot collect from resp body")
	}
	sel := doc.Find(jobselector)
	if sel.Length() == 0 {
		return 0, fmt.Errorf("No data present")
	}
	str := sel.First().Text()
	val, err := parsePrice(str)
	if err != nil {
		return 0, err
	}
	return val, nil
}

func parsePrice(raw string) (float64, error) {
	raw = strings.TrimSpace(raw)
	match := strings.ReplaceAll(raw, ",", "")
	match = priceRe.FindString(match)
	if match == "" {
		return 0, fmt.Errorf("no numeric value found %q", raw)
	}
	val, err := strconv.ParseFloat(match, 64)

	if err != nil {
		return 0, fmt.Errorf("invalid price %q: %w", raw, err)
	}
	if val <= 0 {
		return 0, fmt.Errorf("price must be > 0, got %v", val)
	}
	return val, nil

}

func (s *Scraper) claimAndDispatch(ctx context.Context, jobs chan<- db.Watch) {
	newctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	watches, err := s.queries.ClaimDueWatches(newctx, int32(s.cfg.Scraper_batch_size))
	if err != nil {
		log.Printf("Cannot claim watches")
		return
	}
	for _, w := range watches {
		select {
		case jobs <- w:
		case <-ctx.Done():
			return
		}
	}
}
