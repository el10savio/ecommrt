package postgres

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseTimestamp(t *testing.T) {
	tests := []struct {
		name      string
		input     string
		wantNil   bool
		wantYear  int
		wantMonth time.Month
		wantDay   int
		wantHour  int
		wantMin   int
		wantSec   int
	}{
		{
			name:      "valid timestamp",
			input:     "2017-10-02 10:56:33",
			wantYear:  2017,
			wantMonth: time.October,
			wantDay:   2,
			wantHour:  10,
			wantMin:   56,
			wantSec:   33,
		},
		{name: "empty string", input: "", wantNil: true},
		{name: "plain text", input: "not-a-date", wantNil: true},
		{name: "slash-separated date", input: "2017/10/02", wantNil: true},
		{name: "time only", input: "10:56:33", wantNil: true},
		{name: "ISO 8601 with timezone", input: "2017-10-02T10:56:33Z", wantNil: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := parseTimestamp(tt.input)

			if tt.wantNil {
				assert.Nil(t, got)
				return
			}

			require.NotNil(t, got)
			assert.Equal(t, tt.wantYear, got.Year(), "year")
			assert.Equal(t, tt.wantMonth, got.Month(), "month")
			assert.Equal(t, tt.wantDay, got.Day(), "day")
			assert.Equal(t, tt.wantHour, got.Hour(), "hour")
			assert.Equal(t, tt.wantMin, got.Minute(), "minute")
			assert.Equal(t, tt.wantSec, got.Second(), "second")
		})
	}
}
