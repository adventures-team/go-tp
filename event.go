package tp

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	advmetricsset "github.com/adventures-team/go-adv-metrics/set"
	"github.com/adventures-team/go-iproto"
	"github.com/adventures-team/go-queuedproto"

	"github.com/adventures-team/go-tp/queuedclient"
)

const (
	evIsDeleted      uint32 = 1 << iota // события с этим флагом удаляются балком методом eventList.commit
	evHasCustomDefer                    // проставляется для событий, которым вручную был задан кастомный дефер. их не обрабатывает eventList.commit
)

type (
	// Event - интерфейс обработчика очереди. Структура обработчика должна встраивать тип BaseEvent.
	//
	// Нужно определить два метода - Version и QueueID, остальные унаследуются от встроенного BaseEvent.
	Event interface {
		// Marshaler используется для кодирования события при отправке. Должен быть
		// реализован/сгенерён для типа события.
		// Если не реализовать/сгенерить Unmarshaler, обрабатываться такие события
		// не будут (их не получится зарегистрировать вызовом [Register]),
		// доступна будет только отправка (Publish)
		iproto.Marshaler

		// Version нужно определить для типа события.
		Version() VersionType

		// QueueID нужно определить для типа события.
		QueueID() QueueIDType

		// Shard принимает количество шардов, и должен возвращать номер
		// шарда queued, в который будет отправлено событие. Обычно
		// для этого используется ID события.
		//
		// В BaseEvent определён метод Shard, совместимый с перловой реализацией.
		// Тип события может переопределить метод шардирования.
		Shard(shardNum uint) uint

		// GetEventID возвращает ID события.
		//
		// Определён в BaseEvent.
		GetEventID() queuedproto.EventID

		// Queue возвращает интерфейс [Queue] для работы с API очередей.
		//
		// Определён в BaseEvent.
		Queue() Queue

		// Defer откладывает следующую активацию события на указзанную задержку.
		// Выполняется сразу, а не в конце обработки пачки событий (как это
		// происходит при вызове Done, или при дефолтном дефере).
		//
		// Определён в BaseEvent.
		Defer(context.Context, time.Duration) error

		// HasCustomDefer возвращает признак, был ли вызван метод [Defer] явно.
		//
		// Определён в BaseEvent.
		HasCustomDefer() bool

		// Done помечает событие успешно обработанным. Такие события удаляются из очереди
		// в конце цикла обработки пачки событий, полученных из очереди (под пачкой имеются
		// ввиду все события из одной очереди, включая все их версии - т.е. потенциально
		// больше, чем размер слайса, переданного обработчику). Удаление выполняется
		// одним запросом.
		//
		// Определён в BaseEvent.
		Done()

		// IsDone возвращает признак успешного выполнения события.
		//
		// Определён в BaseEvent.
		IsDone() bool
	}

	// BaseEvent - базовый тип события, должен встраиваться в пользовательские типы событий.
	BaseEvent struct {
		eventInternal `iproto:"-" json:"-"`
	}

	eventInternal struct {
		queuedproto.EventID            // состоит из ID события (ID), и номера шарда (Shard). поддерживает интерфейс fmt.Stringer
		list                *eventList // список всех событий, полученных одной пачкой (т.е. разные версии для той же очереди)
		flags               *atomic.Uint32
	}
)

// NewBaseEvent - для использования в тестах. Возвращает проинициализированный BaseEvent, в котором будут работать флаги (в частности, метод Done).
// Для отправки инициализировать событие не нужно, функция предусмотрена только для тестов, которым нужно проверить установку Done.
func NewBaseEvent() BaseEvent {
	return BaseEvent{
		eventInternal: eventInternal{
			flags: new(atomic.Uint32),
		},
	}
}

type baseEventGetter interface {
	getBaseEvent() *BaseEvent
}

// customDeferSetter - событие со встроенным BaseEvent, переданное как по указателю, так и по значению
// (обработчики получают события по значению, см. [Register]): в отличие от getBaseEvent (pointer receiver),
// setHasCustomDefer (value receiver) есть в наборе методов обоих.
type customDeferSetter interface {
	setHasCustomDefer()
}

func (bev *BaseEvent) getBaseEvent() *BaseEvent {
	return bev
}

// GetEventID - возвращает ID события.
// Код, работающий с конкретным событием (не через интерфейс) может обращаться к полу EventID напрямую.
func (bev BaseEvent) GetEventID() queuedproto.EventID { //nolint:unused
	return bev.EventID
}

// Done помечает событие обработанным.
//
// События удаляются не сразу, а по завершении цикла обработки всех событий, полученных за один запрос из queued.
// В случае возникновения паник (в т.ч. необработанных), удаление все равно должно произойти до выхода из tp.Queue.Work
func (bev BaseEvent) Done() {
	if bev.flags != nil {
		oldFlags := bev.flags.Load()
		newFlags := oldFlags | evIsDeleted

		if !bev.flags.CompareAndSwap(oldFlags, newFlags) {
			bev.Done()
		}
	}
}

// IsDone - вызывался ли метод Done для события.
func (bev BaseEvent) IsDone() bool {
	if bev.flags == nil {
		return false
	}

	return bev.flags.Load()&evIsDeleted != 0
}

// HasCustomDefer - установлено ли явно время повторной активации вызовом методов [BaseEvent.Defer] или [Queue.Replace]
func (bev BaseEvent) HasCustomDefer() bool {
	if bev.flags == nil {
		return false
	}

	return bev.flags.Load()&evHasCustomDefer != 0
}

// setHasCustomDefer помечает, что время повторной активации задано явно (и снимает пометку Done): такие
// события не откладываются дефером по умолчанию в eventList.commit. Флаги общие у всех копий события;
// у событий, полученных не из очереди (флагов нет), ничего не делает.
func (bev BaseEvent) setHasCustomDefer() {
	if bev.flags == nil {
		return
	}

	oldFlags := bev.flags.Load()
	newFlags := oldFlags&^evIsDeleted | evHasCustomDefer

	if !bev.flags.CompareAndSwap(oldFlags, newFlags) {
		bev.setHasCustomDefer()
	}
}

// Defer устанавливает задержку события.
//
// Время задержки устанавливается сразу же. По завершении цикла обработки событиям, для которых не был вызван метод Done
// либо Defer, проставляется задержка по умолчанию.
//
// Если событие было помечено как выполненное при помощи Done, а потом был вызван Defer, пометка на удаление снимается.
func (bev BaseEvent) Defer(ctx context.Context, delay time.Duration) error {
	if err := bev.list.queue.Client().Defer(ctx, bev.list.queueID, delay, []queuedproto.EventID{bev.EventID}); err != nil {
		return err
	}

	bev.setHasCustomDefer()

	return nil
}

// Queue возвращает интерфейс API очередей.
func (bev BaseEvent) Queue() Queue {
	return bev.list.queue
}

// Shard распределяет события по шардам в зависимости от хеша от ID события.
// Совместимо с перлом (алгоритм хеширования - crc от строкового десятичного
// представления eventID, распределение по шардам - остаток от деления).
func (bev BaseEvent) Shard(shardNum uint) uint {
	return CalcShard(bev.EventID.ID, shardNum)
}

// CalcShard - см. [queuedclient.CalcShard].
func CalcShard(eventID uint64, shardNum uint) uint {
	return queuedclient.CalcShard(eventID, shardNum)
}

// MarshalIProto - не поддерживается. Тип BaseEvent не предназначен для передачи по протоколу
func (BaseEvent) MarshalIProto(incompatible) {}

// UnmarshalIProto - не поддерживается. Тип BaseEvent не предназначен для передачи по протоколу
func (BaseEvent) UnmarshalIProto(incompatible) {}

// MarshalAddon - не поддерживается. Тип BaseEvent не предназначен для передачи по протоколу
func (BaseEvent) MarshalAddon(incompatible) {}

// UnmarshalAddon - не поддерживается. Тип BaseEvent не предназначен для передачи по протоколу
func (BaseEvent) UnmarshalAddon(incompatible) {}

// AddonID - не поддерживается. Тип BaseEvent не предназначен для передачи по протоколу
func (BaseEvent) AddonID(incompatible) {}

func (BaseEvent) MarshalerDisabled(incompatible) {} //nolint:unused

// eventList - список событий, прилетающих из queued для одной очереди.
// TODO подумать про перенос в internal, чтобы не путать разработчиков. Сущность внутренняя.
type eventList struct {
	queueID         QueueIDType
	baseEvents      []*BaseEvent        // указатели на кишки внутри всех событий, полученных для этой очереди за раз от queued
	eventsByVersion [MaxVersion + 1]any // слайсы конкретных типов юзерского события, сгруппированные по версиям
	queue           Queue
}

// commit удаляет события, для которых был вызван метод Done, а также проставляет дефолтный дефер (defer_time из конфига)
// всем событиям из списка, которые не были удалены, и для которых не был вызван метод Defer с кастомным временем.
func (evl *eventList) commit(ctx context.Context, stat *Stat) error {
	deleteEventIDs := make([]queuedproto.EventID, 0, len(evl.baseEvents))
	deferEventIDs := make([]queuedproto.EventID, 0, len(evl.baseEvents))
	totalDeferred := uint32(0)

	for _, ev := range evl.baseEvents {
		if ev.flags == nil {
			return fmt.Errorf("internal error: event %v was not received from the queue", ev.EventID)
		}

		flags := ev.flags.Load()
		if flags&evIsDeleted != 0 {
			deleteEventIDs = append(deleteEventIDs, ev.EventID)
		} else {
			if flags&evHasCustomDefer == 0 {
				deferEventIDs = append(deferEventIDs, ev.EventID)
			}

			totalDeferred++
		}
	}

	stat.processed.Add(uint32(len(evl.baseEvents)))
	stat.errors.Add(totalDeferred) // суммарное кол-во отложенных событий (явно+неявно)

	if ms := evl.queue.MetricsSet(); (ms != advmetricsset.Set{}) {
		ms.Name("tp_events_done").Int("queue_id", int(evl.queueID)).GetOrCreateCounter().Add(len(deleteEventIDs))
		ms.Name("tp_events_deferred").Int("queue_id", int(evl.queueID)).GetOrCreateCounter().Add(len(deferEventIDs))
		ms.Name("tp_events_explicitly_deferred").Int("queue_id", int(evl.queueID)).GetOrCreateCounter().Add(int(totalDeferred) - len(deferEventIDs))
	}

	if err := evl.queue.Client().Delete(ctx, evl.queueID, deleteEventIDs); err != nil {
		return err
	}

	return evl.queue.Client().Defer(ctx, evl.queueID, 0, deferEventIDs)
}
