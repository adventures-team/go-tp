package queueconfig

import (
	"testing"
	"time"
)

func TestDeferTime(t *testing.T) {
	tests := []struct {
		name     string
		instance map[string]string
		wantMin  time.Duration
		wantMax  time.Duration // включительно
	}{
		{
			name:    "defaults",
			wantMin: DefaultDeferTime,
			wantMax: DefaultDeferTime + DefaultDeferTimeJitter - 1,
		},
		{
			name:     "jitter",
			instance: map[string]string{"/12345/defer_time": "10s", "/defer_time_jitter": "2s"},
			wantMin:  10 * time.Second,
			wantMax:  12*time.Second - 1,
		},
		{
			name:     "zero jitter",
			instance: map[string]string{"/defer_time": "10", "/defer_time_jitter": "0"},
			wantMin:  10 * time.Second,
			wantMax:  10 * time.Second,
		},
		{
			name:     "negative jitter",
			instance: map[string]string{"/defer_time": "10s", "/defer_time_jitter": "-1s"},
			wantMin:  10 * time.Second,
			wantMax:  10*time.Second + DefaultDeferTimeJitter - 1,
		},
		{
			name:     "invalid jitter",
			instance: map[string]string{"/defer_time": "10s", "/defer_time_jitter": "1x"},
			wantMin:  10 * time.Second,
			wantMax:  10*time.Second + DefaultDeferTimeJitter - 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conf := newTestConfig(nil, tt.instance)

			for range 100 {
				if got := conf.DeferTime(t.Context(), testQueueID); got < tt.wantMin || got > tt.wantMax {
					t.Fatalf("DeferTime() = %v, want in [%v, %v]", got, tt.wantMin, tt.wantMax)
				}
			}
		})
	}
}
