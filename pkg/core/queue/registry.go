package queue

import (
	"reflect"
	"sync"

	"github.com/smallnest/matex/pkg/core/errs"
	"github.com/smallnest/matex/pkg/core/jsonx"
)

// Register makes jobs of type T runnable by the worker under name. A
// worker cannot construct a job type from a string, so every job that is
// dispatched from another process must be registered in the worker
// process:
//
//	queue.Register[SendMail]("SendMail")
//
// name must equal the job's JobName. Registering the same name twice, or
// after jobs are being claimed (Work, RunOnce), panics: it is a wiring
// mistake that no retry fixes.
func Register[T Job](name string) {
	if name == "" {
		panic("queue: Register with an empty name")
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if registry.frozen {
		panic("queue: Register(" + name + ") after the worker started")
	}
	if registry.factories == nil {
		registry.factories = map[string]func() Job{}
	}
	if _, ok := registry.factories[name]; ok {
		panic("queue: job " + name + " registered twice")
	}
	t := reflect.TypeFor[T]()
	if t.Kind() == reflect.Interface {
		panic("queue: Register type must be a concrete struct or pointer to struct")
	}
	elem := t
	if t.Kind() == reflect.Pointer {
		elem = t.Elem()
		if elem.Kind() == reflect.Pointer || elem.Kind() == reflect.Interface {
			panic("queue: Register pointer type must point to a concrete value")
		}
	}
	registry.factories[name] = func() Job {
		return reflect.New(elem).Interface().(Job)
	}
}

var registry struct {
	mu        sync.Mutex
	factories map[string]func() Job
	frozen    bool
}

func lookupJob(name string) (Job, bool) {
	registry.mu.Lock()
	registry.frozen = true
	f, ok := registry.factories[name]
	registry.mu.Unlock()
	if !ok {
		return nil, false
	}
	return f(), true
}

// resolve builds the job stored under name from its payload.
func (q *Queue) resolve(name string, payload jsonx.Value) (Job, error) {
	job, ok := lookupJob(name)
	if !ok {
		return nil, errs.NotFound(40402, "queue: job type %q is not registered in this process (queue.Register)", name)
	}
	if err := jsonx.Unmarshal(payload, job, jsonx.Duration); err != nil {
		return nil, errs.Invalid(40002, "queue: decode %s: %v", name, err)
	}
	return job, nil
}
