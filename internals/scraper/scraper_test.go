package scraper

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

type Testing struct {
	Name    string
	Input   string
	Want    float64
	WantErr bool
}

func TestParsePrice(t *testing.T) {
	testCase := []Testing{
		{
			Name:    "plain integer",
			Input:   "100",
			Want:    100,
			WantErr: false,
		},
		{
			Name:    "zero integer",
			Input:   "0",
			WantErr: true,
		},
		{
			Name:    "text around price",
			Input:   "Price: $29.95 (incl. tax)",
			Want:    29.95,
			WantErr: false,
		},
		{
			Name:    "European style",
			Input:   "1.299,99",
			Want:    1299.99,
			WantErr: false,
		},
	}
	for _, test := range testCase {
		t.Run(test.Name, func(t *testing.T) {
			got, err := parsePrice(test.Input)
			if (err != nil) != test.WantErr {
				t.Fatalf("There was some error with %q and error is %v expected %v", test.Input, err, test.WantErr)
			}
			if test.WantErr {
				return
			}
			if got != test.Want {
				t.Errorf("Expected %v but got %v", test.Want, got)
			}
		})
	}
}

type TestFetch struct {
	TestName   string
	StatusCode int
	Body       string
	Selector   string
	Want       float64
	WantErr    bool
}

func TestFetchPrice(t *testing.T) {
	testcase := []TestFetch{
		{
			TestName:   "StatusOK",
			Body:       `<span class="price">$199.99</span>`,
			StatusCode: 200,
			Selector:   ".price",
			Want:       199.99,
			WantErr:    false,
		},
		{
			TestName:   "StatusNotFound",
			Body:       `<span class="price">$199.99</span>`,
			StatusCode: 404,
			Selector:   ".price",
			Want:       199.99,
			WantErr:    true,
		},
		{
			TestName:   "MissingSelector",
			Body:       `<span class="price">$199.99</span>`,
			StatusCode: 200,
			Selector:   "",
			Want:       199.99,
			WantErr:    true,
		},
		{
			TestName:   "MultipleMatchesUsesFirst",
			Body:       `<span class="price">$199.99</span> <span class="price">$80.99</span>`,
			StatusCode: 200,
			Selector:   ".price",
			Want:       199.99,
			WantErr:    false,
		},
	}
	for _, tc := range testcase {
		t.Run(tc.TestName, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/html")
				w.WriteHeader(tc.StatusCode)
				w.Write([]byte(tc.Body))
			}))
			defer srv.Close()
			scrp := &Scraper{
				client: srv.Client(),
				cfg: &Config{
					Http_timeout: 5 * time.Second,
				},
			}
			got, err := scrp.fetchPrice(t.Context(), srv.URL, tc.Selector)
			if (err != nil) != tc.WantErr {
				t.Fatalf("There was some error with %q and error is %v expected %v", tc.TestName, err, tc.WantErr)
			}
			if tc.WantErr {
				return
			}
			if got != tc.Want {
				t.Errorf("Expected %v but got %v", tc.Want, got)
			}
		})
	}

}
