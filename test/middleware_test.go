//go:build !integration

package tptest

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	advmetricsset "github.com/adventures-team/go-adv-metrics/set"

	"github.com/adventures-team/go-tp"
	"github.com/adventures-team/go-tp/queueconfig"
	"github.com/adventures-team/go-tp/queuedclient"
	mockevent "github.com/adventures-team/go-tp/test/mock/event"
	mockonlineconf "github.com/adventures-team/go-tp/test/mock/onlineconf"
	mockqueue "github.com/adventures-team/go-tp/test/mock/queue"
)

func TestWithRetry(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)

	t.Run("success", func(t *testing.T) {
		ev := mockevent.NewMockRetryableEvent(ctrl)

		ev.EXPECT().NeedRetry().Return(false)

		err := tp.WithRetry(func(context.Context, []tp.RetryableEvent) error { return nil },
			tp.OnRetry(func(tp.RetryableEvent) { t.Fatal("OnRetry shouldn't be called") }),
			tp.OnRetryExhausted(func(tp.RetryableEvent) { t.Fatal("OnRetryExhausted shouldn't be called") }))(t.Context(), []tp.RetryableEvent{ev})

		require.NoError(t, err, "handler shouldn't return an error")
	})

	t.Run("retry (default defer)", func(t *testing.T) {
		ev := mockevent.NewMockRetryableEvent(ctrl)
		q := mockqueue.NewMockQueue(ctrl)

		ev.EXPECT().NeedRetry().Return(true)
		ev.EXPECT().IsDone().Return(false)
		ev.EXPECT().Queue().AnyTimes().Return(q)
		ev.EXPECT().QueueID().Return(12345)
		ev.EXPECT().GetRetryCount().Return(2)
		ev.EXPECT().IncRetryCount()
		ev.EXPECT().HasCustomDefer().Return(false)

		q.EXPECT().Config().Return(newTestWithRetryConf(ctrl, "0"))
		q.EXPECT().MetricsSet().AnyTimes().Return(advmetricsset.Set{})
		q.EXPECT().Replace(gomock.Any(), ev, gomock.Any()).DoAndReturn(func(_ context.Context, _ tp.Event, opts ...queuedclient.PublishOption) error {
			var gotOpt, wantOpt queuedclient.PublishOptions

			for _, f := range opts {
				f(&gotOpt)
			}

			queuedclient.PublishInitialDelay(5 * time.Second)(&wantOpt)

			if gotOpt != wantOpt {
				return errors.New("Replace: initial delay of 5 seconds wasn't set")
			}

			return nil
		})

		onRetry := 0

		err := tp.WithRetry(func(context.Context, []tp.RetryableEvent) error { return nil },
			tp.OnRetry(func(tp.RetryableEvent) { onRetry++ }),
			tp.OnRetryExhausted(func(tp.RetryableEvent) { t.Fatal("OnRetryExhausted shouldn't be called") }))(t.Context(), []tp.RetryableEvent{ev})

		require.NoError(t, err, "handler shouldn't return an error")
		require.Equal(t, onRetry, 1, "OnRetry should be called exactly once")
	})

	t.Run("retry (custom defer)", func(t *testing.T) {
		ev := mockevent.NewMockRetryableEvent(ctrl)
		q := mockqueue.NewMockQueue(ctrl)

		ev.EXPECT().NeedRetry().Return(true)
		ev.EXPECT().IsDone().Return(false)
		ev.EXPECT().Queue().AnyTimes().Return(q)
		ev.EXPECT().QueueID().Return(12345)
		ev.EXPECT().GetRetryCount().Return(2)
		ev.EXPECT().IncRetryCount()
		ev.EXPECT().HasCustomDefer().Return(true)

		q.EXPECT().Config().Return(newTestWithRetryConf(ctrl, "0"))
		q.EXPECT().MetricsSet().AnyTimes().Return(advmetricsset.Set{})
		q.EXPECT().Replace(gomock.Any(), ev).Return(nil)

		onRetry := 0

		err := tp.WithRetry(func(context.Context, []tp.RetryableEvent) error { return nil },
			tp.OnRetry(func(tp.RetryableEvent) { onRetry++ }),
			tp.OnRetryExhausted(func(tp.RetryableEvent) { t.Fatal("OnRetryExhausted shouldn't be called") }))(t.Context(), []tp.RetryableEvent{ev})

		require.NoError(t, err, "handler shouldn't return an error")
		require.Equal(t, onRetry, 1, "OnRetry should be called exactly once")
	})

	t.Run("exhausted", func(t *testing.T) {
		ev := mockevent.NewMockRetryableEvent(ctrl)
		q := mockqueue.NewMockQueue(ctrl)

		ev.EXPECT().NeedRetry().Return(true)
		ev.EXPECT().IsDone().Return(false)
		ev.EXPECT().Queue().AnyTimes().Return(q)
		ev.EXPECT().QueueID().Return(12345)
		ev.EXPECT().GetRetryCount().Return(3)
		ev.EXPECT().Done()

		q.EXPECT().Config().Return(newTestWithRetryConf(ctrl, "0"))
		q.EXPECT().MetricsSet().AnyTimes().Return(advmetricsset.Set{})

		exhausted := 0

		err := tp.WithRetry(func(context.Context, []tp.RetryableEvent) error { return nil },
			tp.OnRetry(func(tp.RetryableEvent) { t.Fatal("OnRetry shouldn't be called") }),
			tp.OnRetryExhausted(func(tp.RetryableEvent) { exhausted++ }))(t.Context(), []tp.RetryableEvent{ev})

		require.NoError(t, err, "handler shouldn't return an error")
		require.Equal(t, exhausted, 1, "OnRetryExhausted should be called exactly once")
	})

	t.Run("retry (jitter)", func(t *testing.T) {
		tests := []struct {
			name     string
			jitter   string        // retry_jitter, "" - не задан
			maxDelay time.Duration // задержка - в [retry_delay, maxDelay)
		}{
			{name: "default", maxDelay: 6 * time.Second}, // 20% от retry_delay 5s
			{name: "configured", jitter: "2s", maxDelay: 7 * time.Second},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				const eventsCount = 20

				q := mockqueue.NewMockQueue(ctrl)
				events := make([]tp.RetryableEvent, 0, eventsCount)

				for range eventsCount {
					ev := mockevent.NewMockRetryableEvent(ctrl)

					ev.EXPECT().NeedRetry().Return(true)
					ev.EXPECT().IsDone().Return(false)
					ev.EXPECT().Queue().AnyTimes().Return(q)
					ev.EXPECT().QueueID().Return(12345).AnyTimes()
					ev.EXPECT().GetRetryCount().Return(0)
					ev.EXPECT().IncRetryCount()
					ev.EXPECT().HasCustomDefer().Return(false)

					events = append(events, ev)
				}

				delays := make(map[time.Duration]struct{}, eventsCount)

				q.EXPECT().Config().Return(newTestWithRetryConf(ctrl, tt.jitter))
				q.EXPECT().MetricsSet().AnyTimes().Return(advmetricsset.Set{})
				q.EXPECT().Replace(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, _ tp.Event, opts ...queuedclient.PublishOption) error {
					delay, ok := publishDelay(opts)
					if !ok || delay < 5*time.Second || delay >= tt.maxDelay {
						return fmt.Errorf("replace: delay %v (set: %t), want in [5s, %v)", delay, ok, tt.maxDelay)
					}

					delays[delay] = struct{}{}

					return nil
				}).Times(eventsCount)

				err := tp.WithRetry(func(context.Context, []tp.RetryableEvent) error { return nil })(t.Context(), events)

				require.NoError(t, err, "handler shouldn't return an error")
				require.Greater(t, len(delays), 1, "events of one batch should get different delays")
			})
		}
	})
}

// newTestWithRetryConf возвращает конфиг очереди 12345 для WithRetry: задержка const 5s, лимит 3 повтора.
// jitter - значение retry_jitter; "" - не задано (действует значение по умолчанию).
func newTestWithRetryConf(ctrl *gomock.Controller, jitter string) *queueconfig.Config {
	oconf := mockonlineconf.NewMockOnlineConfWithSubtree(ctrl)
	gconf := mockonlineconf.NewMockOnlineConf(ctrl)
	iconf := mockonlineconf.NewMockOnlineConf(ctrl)

	oconf.EXPECT().Subtree("/tp/go").Return(gconf)
	oconf.EXPECT().Subtree("/tp/go/test").Return(iconf)
	iconf.EXPECT().GetStringIfExists("/12345/retry_type").Return("const", true)
	iconf.EXPECT().GetIntErr("/12345/retry_limit").Return(3, nil)
	iconf.EXPECT().GetStringIfExists("/12345/retry_delay").Return("5s", true)

	if jitter != "" {
		iconf.EXPECT().GetStringIfExists("/12345/retry_jitter").Return(jitter, true)
	} else {
		iconf.EXPECT().GetStringIfExists("/12345/retry_jitter").Return("", false)
		iconf.EXPECT().GetStringIfExists("/retry_jitter").Return("", false)
		gconf.EXPECT().GetStringIfExists("/retry_jitter").Return("", false)
	}

	return queueconfig.New(oconf, "test")
}

// publishDelay возвращает задержку, установленную опциями Replace ([queuedclient.PublishInitialDelay]), и
// признак её установки. Поля PublishOptions не экспортированы, а с retry_jitter задержка случайна и точным
// сравнением опций не проверяется - поэтому поля читаются через reflect.
func publishDelay(opts []queuedclient.PublishOption) (time.Duration, bool) {
	var o queuedclient.PublishOptions

	for _, f := range opts {
		f(&o)
	}

	v := reflect.ValueOf(o)

	return time.Duration(v.FieldByName("initialDelay").Int()), v.FieldByName("needDelay").Bool()
}
