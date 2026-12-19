package scraper

import (
	"testing"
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
