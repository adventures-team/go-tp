package queueconfig

import (
	"errors"
	"testing"
	"time"
)

func TestRetryJitter(t *testing.T) {
	tests := []struct {
		name       string
		global     map[string]string
		instance   map[string]string
		firstDelay time.Duration
		want       time.Duration
	}{
		{
			name:       "default - 20% of the first delay",
			firstDelay: 5 * time.Second,
			want:       time.Second,
		},
		{
			name:       "default for a negative first delay",
			firstDelay: -5 * time.Second,
			want:       0,
		},
		{
			name:       "global",
			global:     map[string]string{"/retry1_jitter": "2s"},
			firstDelay: 5 * time.Second,
			want:       2 * time.Second,
		},
		{
			name:       "instance overrides global",
			global:     map[string]string{"/retry1_jitter": "2s"},
			instance:   map[string]string{"/retry1_jitter": "3"},
			firstDelay: 5 * time.Second,
			want:       3 * time.Second,
		},
		{
			name:       "queue overrides instance",
			instance:   map[string]string{"/retry1_jitter": "3s", "/12345/retry1_jitter": "500ms"},
			firstDelay: 5 * time.Second,
			want:       500 * time.Millisecond,
		},
		{
			name:       "zero - no jitter",
			instance:   map[string]string{"/retry1_jitter": "0"},
			firstDelay: 5 * time.Second,
			want:       0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := newTestConfig(tt.global, tt.instance).RetryJitter(testQueueID, "1", tt.firstDelay)
			if err != nil {
				t.Fatalf("RetryJitter(): unexpected error %v", err)
			}

			if got != tt.want {
				t.Errorf("RetryJitter() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestRetryJitterErrors(t *testing.T) {
	tests := []struct {
		value   string
		wantErr error // причина ошибки (errors.Is); nil - любая
	}{
		{value: "-1s", wantErr: ErrNegative},
		{value: "1x"},
	}

	for _, tt := range tests {
		t.Run(tt.value, func(t *testing.T) {
			conf := newTestConfig(nil, map[string]string{"/12345/retry1_jitter": tt.value})

			_, err := conf.RetryJitter(testQueueID, "1", 5*time.Second)

			var confErr *ConfError
			if !errors.As(err, &confErr) {
				t.Fatalf("RetryJitter(%q): err = %v, want *ConfError", tt.value, err)
			}

			if tt.wantErr != nil && !errors.Is(err, tt.wantErr) {
				t.Errorf("RetryJitter(%q): err = %v, want %v", tt.value, err, tt.wantErr)
			}
		})
	}
}
