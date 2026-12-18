package tp

import (
	"context"
	"testing"
	"time"

	"github.com/adventures-team/go-queuedproto"

	"github.com/adventures-team/go-tp/queuedclient"
)

// replaceTestEvent - событие для теста Replace (с пустым маршалером).
type replaceTestEvent struct {
	BaseEvent
}

func (replaceTestEvent) MarshalIProto(buf []byte) ([]byte, error) { return buf, nil }
func (replaceTestEvent) Version() VersionType                     { return 1 }
func (replaceTestEvent) QueueID() QueueIDType                     { return 12345 }

// replaceTestClient - QueuedClient для теста Replace: как [queuedclient.QueuedClient], сообщает об
// установке времени срабатывания, если оно задано опциями. Остальные методы тесту не нужны
// (встроенный интерфейс - nil).
type replaceTestClient struct {
	QueuedClient
}

func (replaceTestClient) Replace(_ context.Context, _ uint16, _ queuedproto.EventID, _ []byte, opts ...queuedclient.PublishOption) (bool, error) {
	return len(opts) > 0, nil
}

func TestReplaceCustomDefer(t *testing.T) {
	q := &queueImpl{client: replaceTestClient{}}
	delay := []queuedclient.PublishOption{queuedclient.PublishInitialDelay(5 * time.Second)}

	tests := []struct {
		name  string
		event Event
		opts  []queuedclient.PublishOption
		want  bool // HasCustomDefer после Replace
	}{
		// так события получают обработчики (см. Register): флаги у копии события общие с оригиналом
		{name: "by value", event: replaceTestEvent{BaseEvent: NewBaseEvent()}, opts: delay, want: true},
		{name: "by pointer", event: &replaceTestEvent{BaseEvent: NewBaseEvent()}, opts: delay, want: true},
		{name: "no delay", event: replaceTestEvent{BaseEvent: NewBaseEvent()}},
		// событие создано, а не получено из очереди (флагов нет): не паника
		{name: "not from the queue", event: &replaceTestEvent{}, opts: delay},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := q.Replace(t.Context(), tt.event, tt.opts...); err != nil {
				t.Fatalf("Replace(): unexpected error %v", err)
			}

			if got := tt.event.HasCustomDefer(); got != tt.want {
				t.Errorf("HasCustomDefer() after Replace() = %t, want %t", got, tt.want)
			}
		})
	}
}
