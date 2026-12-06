// Package event decouples side effects from the action that produces
// them. A handler that places an order dispatches OrderPlaced; listeners
// for that event send the receipt, update analytics and write the audit
// entry. The handler imports none of them.
//
//	// subscriptions, once at startup
//	bus := event.New()
//	bus.On(func(ctx context.Context, e OrderPlaced) error {
//		return mail.SendReceipt(ctx, e.OrderID)
//	})
//
//	// in the handler, after the order row is written
//	return bus.Dispatch(ctx, OrderPlaced{OrderID: id})
//
// Listeners are matched by the type of the event, or by an interface the
// event implements: a listener for Auditable receives every event with an
// AuditEntry method. They run one after another, in subscription order.
//
// Inside a transaction (db.WithTx) the dispatch runs after the commit and is
// dropped on rollback, so a listener never sees rows the world cannot.
//
// A Bus is a plain value: create one in Setup and hand it to the domain, or
// use Default when one per process is enough (tests then need bus.Reset).
package event

import (
	"context"
	"fmt"
	"reflect"
	"runtime/debug"
	"sync"

	"github.com/smallnest/matex/pkg/core/db"
	"github.com/smallnest/matex/pkg/core/obs"
	"github.com/smallnest/matex/pkg/core/task"
)

// Listener handles one event type.
type Listener[T any] func(ctx context.Context, e T) error

// Option customizes a subscription.
type Option func(*subscription)

// Async runs the listener in the background: Dispatch returns before it
// finishes and its error is logged instead of returned. Use it for slow
// side effects that must not fail the request.
func Async() Option { return func(s *subscription) { s.async = true } }

// Bus holds subscriptions and dispatches events.
type Bus struct {
	mu   sync.RWMutex
	subs []*subscription
}

// New returns an empty bus.
func New() *Bus { return &Bus{} }

// Default is the process-wide bus. A service with one event topology may
// use it; tests reset it with Default.Reset.
var Default = New()

// subscription is one listener and the event type it accepts.
type subscription struct {
	typ   reflect.Type // the listener's parameter: the event type or an interface
	call  func(ctx context.Context, e any) error
	async bool
}

// On subscribes l to events of type T, or to every event stored in the
// interface T. It returns a handle that removes the subscription.
func On[T any](b *Bus, l Listener[T], opts ...Option) (cancel func()) {
	if l == nil {
		panic("event: nil listener")
	}
	s := &subscription{
		typ: reflect.TypeFor[T](),
		call: func(ctx context.Context, e any) error {
			typed, ok := e.(T)
			if !ok {
				return fmt.Errorf("event: %T is not a %v", e, reflect.TypeFor[T]())
			}
			return l(ctx, typed)
		},
	}
	for _, o := range opts {
		o(s)
	}

	b.mu.Lock()
	b.subs = append(b.subs, s)
	b.mu.Unlock()

	return func() { b.remove(s) }
}

// On subscribes l on the bus b.
func (b *Bus) On[T any](l Listener[T], opts ...Option) func() { return On(b, l, opts...) }

// OnDefault subscribes l on Default.
func OnDefault[T any](l Listener[T], opts ...Option) func() { return On(Default, l, opts...) }

// DispatchDefault dispatches e on Default.
func DispatchDefault[T any](ctx context.Context, e T) error { return Dispatch(Default, ctx, e) }

func (b *Bus) remove(s *subscription) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for i, cur := range b.subs {
		if cur == s {
			b.subs = append(b.subs[:i], b.subs[i+1:]...)
			return
		}
	}
}

// Reset removes every subscription. Tests call it in cleanup.
func (b *Bus) Reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.subs = nil
}

// HasListeners reports whether anything subscribes to T. A dispatcher can
// skip building a slow-to-produce event nobody listens to.
func HasListeners[T any](b *Bus) bool { return len(b.matching(reflect.TypeFor[T]())) > 0 }

// Dispatch notifies every listener that accepts e, in subscription order,
// and returns once they are done. Inside a transaction it runs after the
// commit (see the package comment).
//
// A failing listener stops the remaining ones and its error is returned.
func Dispatch[T any](b *Bus, ctx context.Context, e T) error {
	et := reflect.TypeOf(e)
	if et == nil {
		et = reflect.TypeFor[T]()
	}
	subs := b.matching(et)
	if len(subs) == 0 {
		return nil
	}
	return db.AfterCommit(ctx, func(ctx context.Context) error {
		return deliver(ctx, subs, e)
	})
}

// Dispatch notifies this bus's listeners of e.
func (b *Bus) Dispatch[T any](ctx context.Context, e T) error { return Dispatch(b, ctx, e) }

// deliver calls the listeners in order; async ones go to the background
// drainer.
func deliver[T any](ctx context.Context, subs []*subscription, e T) error {
	for _, s := range subs {
		if s.async {
			s := s
			task.Background(ctx, func(ctx context.Context) error { return invoke(ctx, s, e) })
			continue
		}
		if err := invoke(ctx, s, e); err != nil {
			return err
		}
	}
	return nil
}

// invoke calls one listener, turning a panic into an error with stack.
func invoke[T any](ctx context.Context, s *subscription, e T) (err error) {
	defer func() {
		if p := recover(); p != nil {
			stack := debug.Stack()
			if !s.async {
				obs.Error(ctx, "event listener panicked", "event", s.typ.String(), "panic", p, "stack", string(stack))
			}
			err = fmt.Errorf("event: listener for %v panicked: %v\n%s", s.typ, p, stack)
		}
	}()
	return s.call(ctx, any(e))
}

// matching returns the listeners that accept an event of the given type.
func (b *Bus) matching(eventType reflect.Type) []*subscription {
	b.mu.RLock()
	defer b.mu.RUnlock()
	var out []*subscription
	for _, s := range b.subs {
		if accepts(s.typ, eventType) {
			out = append(out, s)
		}
	}
	return out
}

// accepts reports whether a listener of type listen takes the event of
// type eventType: either it is that type, or it is an interface the event
// implements.
func accepts(listen, eventType reflect.Type) bool {
	if listen == eventType {
		return true
	}
	return listen.Kind() == reflect.Interface && eventType.Implements(listen)
}
