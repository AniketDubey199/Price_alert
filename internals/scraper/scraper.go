package scraper

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/AniketDubey199/internals/db"
	"github.com/PuerkitoBio/goquery"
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
	for {
		select {
		case <-ctx.Done():
			log.Println("Shutting jobs")
			close(jobs)
			return
		case <-ticker.C:
			ClaimDueWatches()
		}
		for i := 1; i <= s.cfg.Scraper_workers; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				s.Worker(ctx, jobs)
			}()
		}
		wg.Wait()
	}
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

	if err := s.queries.UpdateWatchCurrentPrice(ctx, db.UpdateWatchCurrentPriceParams{
		ID:           job.ID,
		CurrentPrice: CurrentPrice,
	}); err != nil {
		fmt.Println("Cannot update the watches")
		return
	}
}

func (s *Scraper) fetchPrice(ctx context.Context, joburl string, jobselector string, jobID pgtype.UUID) (float64, error) {
	newctx, cancel := context.WithTimeout(ctx, s.cfg.Http_timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(newctx, http.MethodGet, joburl, nil)
	if err != nil {
		return 0, fmt.Errorf(err.Error())
	}
	req.Header.Set("User-Agent", "kafka-header")
	resp, err := s.client.Do(req)
	if err != nil {
		return 0, fmt.Errorf("Error in response body")
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return 0, fmt.Errorf("Error in response body : %v", resp.StatusCode)
	}
	defer resp.Body.Close()

	doc, err := goquery.NewDocumentFromReader(resp.Body)
	if err != nil {
		return 0, fmt.Errorf(err.Error())
	}
	sel := doc.Find(jobselector)
	if sel.Length() == 0 {
		return 0, fmt.Errorf(err.Error())
	}
	str := sel.First().Text()
	val, err := parsePrice(str)
	if err != nil {
		return 0, fmt.Errorf(err.Error())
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
