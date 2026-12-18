//go:build integration

package tptest

import (
	"context"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"

	advslog "github.com/adventures-team/go-adv-slog"
	"github.com/adventures-team/go-queuedproto/addons"

	"github.com/adventures-team/go-tp"
	"github.com/adventures-team/go-tp/queuedclient"
)

//adv:iproto:
type retryEvent struct {
	tp.BaseEvent
	addons.Retryable
}

func (retryEvent) Version() uint8 {
	return 1
}

func (retryEvent) QueueID() uint16 {
	return testRetryEventQueueID
}

var _ tp.Event = &retryEvent{}

func TestAddonsRetry(t *testing.T) {
	setTestLogTime()

	qm := tp.InitProcessor(
		newMockConf(t, testRetryEventQueueID),
		tp.WithInstanceName(testInstanceName),
		tp.WithLogger(advslog.InitTest(t)),
	)

	slog.Info("test starting", "pid", os.Getpid())

	handler := &retryEventHandler{
		stopper: qm,
	}

	err := tp.Register(qm.Queue, tp.WithRetry(handler.handle))
	if err != nil {
		advslog.Fatal("Queue.Register", advslog.Err(err))
	}

	ctx := context.Background()

	eventID, err := qm.Publish(ctx, &retryEvent{}, queuedclient.PublishActivationTime(time.Now().Add(time.Second)))
	if err != nil {
		slog.Error("Publish", advslog.Err(err))
		panic(err)
	}

	slog.Info("published", "event_id", eventID)

	/*
		go func() { // keep queued busy
			for {
				eventID, err := qm.Publish(ctx, &retryEvent{}) //, queuedclient.PublishInitialDelay(time.Hour))
				if err != nil {
					slog.Error("qm.Publish", advslog.Err(err))
				}

				qm.Client().Delete(ctx, testRetryEventQueueID, []queuedproto.EventID{eventID})
				time.Sleep(time.Second)
			}
		}()
	*/

	qm.Run()

	// 5 повторов с задержками exp (1s + 500ms * 2^n: 1.5s, 2s, 3s, 5s, 9s, в queued - в целых секундах)
	// занимают не меньше ~16s, если задержки не перебиваются дефером по умолчанию (defer_time = 1s)
	// в конце обработки пачки
	if span := handler.span(); span < 12*time.Second {
		t.Errorf("5 retries took %v, want >= 12s: retry delays are overridden", span)
	}
}

type retryEventHandler struct {
	stopper interface{ Stop() }

	mu          sync.Mutex
	first, last time.Time // время первой и последней обработки события
}

func (h *retryEventHandler) handle(ctx context.Context, events []retryEvent) error {
	h.mu.Lock()

	if h.first.IsZero() {
		h.first = time.Now()
	}

	h.last = time.Now()
	h.mu.Unlock()

	needStop := false

	for _, event := range events {
		count := event.GetRetryCount()
		advslog.Ctx(ctx).Info("retrying", "event_id", event.EventID, "retry_count", count)

		if count < 5 {
			event.Retry()
		} else {
			event.Done()

			needStop = true
		}
	}

	if needStop {
		h.stopper.Stop()
	}

	return nil
}

// span возвращает время от первой до последней обработки события.
func (h *retryEventHandler) span() time.Duration {
	h.mu.Lock()
	defer h.mu.Unlock()

	return h.last.Sub(h.first)
}
