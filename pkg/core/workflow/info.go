package workflow

import (
	"time"

	"github.com/smallnest/matex/pkg/core/jsonx"
)

// Info is a snapshot of a run, as Info and List return it.
type Info struct {
	ID         string            `json:"id"`
	Workflow   string            `json:"workflow"`
	Status     Status            `json:"status"`
	Input      jsonx.Value       `json:"input,omitempty"`  // nil once purged
	Output     jsonx.Value       `json:"output,omitempty"` // set once completed
	Error      string            `json:"error,omitempty"`
	Attributes map[string]string `json:"attributes"`
	Purged     bool              `json:"purged,omitempty"`
	Step       string            `json:"step,omitempty"` // the step last reached
	WaitingOn  string            `json:"-"`              // the wait a suspended run waits on
	CreatedAt  time.Time         `json:"created_at"`
	UpdatedAt  time.Time         `json:"updated_at"`
	DueAt      time.Time         `json:"due_at,omitzero"`
	FinishedAt time.Time         `json:"finished_at,omitzero"`
	Steps      []StepInfo        `json:"steps"`
}

// StepInfo describes one journal entry.
type StepInfo struct {
	Kind       Kind      `json:"kind"`
	Name       string    `json:"name"`
	Status     Status    `json:"status"`
	Tries      int       `json:"tries"`
	Output     string    `json:"output,omitempty"`
	Error      string    `json:"error,omitempty"`
	WakeAt     time.Time `json:"wake_at,omitzero"` // sleep end or next retry
	CreatedAt  time.Time `json:"created_at"`
	FinishedAt time.Time `json:"finished_at,omitzero"`
}

func buildInfo(rec RunRecord, entries []Entry) Info {
	in := Info{
		ID: rec.ID, Workflow: rec.Workflow, Status: rec.Status, Error: rec.Error,
		Attributes: cloneAttrs(rec.Attributes), Purged: rec.Purged,
		CreatedAt: rec.CreatedAt, UpdatedAt: rec.UpdatedAt, FinishedAt: rec.FinishedAt,
		Steps: make([]StepInfo, len(entries)),
	}
	if rec.Input != "" {
		in.Input = jsonx.Value(rec.Input)
	}
	if rec.Output != "" {
		in.Output = jsonx.Value(rec.Output)
	}
	if !rec.Status.Ended() {
		in.DueAt = rec.DueAt
	}
	for i, e := range entries {
		in.Steps[i] = StepInfo{
			Kind: e.Kind, Name: e.Name, Status: e.Status, Tries: e.Tries,
			Output: e.Output, Error: e.Error, WakeAt: e.WakeAt,
			CreatedAt: e.CreatedAt, FinishedAt: e.FinishedAt,
		}
	}
	if len(entries) > 0 {
		last := entries[len(entries)-1]
		in.Step = last.Name
		if (last.Status == StepSleep || last.Status == StepWaiting) && (rec.Status == Waiting || rec.Status == Sleeping) {
			in.WaitingOn = last.Name
		}
	}
	return in
}
