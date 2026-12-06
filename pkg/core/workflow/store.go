package workflow

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync/atomic"
	"time"
)

// Status is the lifecycle state of a run or journal entry.
type Status string

const (
	// Pending: startable, not yet claimed by a worker.
	Pending Status = "pending"
	// Running: claimed by an advance right now.
	Running Status = "running"
	// Sleeping: suspended until DueAt (a sleep or a retry backoff).
	Sleeping Status = "sleeping"
	// Waiting: suspended until Runner.Resume answers a Wait.
	Waiting Status = "waiting"
	// Completed: Handle returned nil, or completed after Suspend resumes.
	Completed Status = "completed"
	// Failed: Handle returned an error, broke a replay rule, or a step ran out of tries.
	Failed Status = "failed"
	// Cancelled: stopped by Runner.Cancel.
	Cancelled Status = "cancelled"
)

// Ended reports whether s is terminal: the run will not advance again.
func (s Status) Ended() bool { return s == Completed || s == Failed || s == Cancelled }

const (
	StepDone    Status = "done"
	StepFailed  Status = "failed"
	StepPending Status = "pending"  // a step that has not ended (running, or between retries)
	StepSleep   Status = "sleeping" // the run sleeps until this entry's WakeAt
	StepWaiting Status = "waiting"  // the run waits on this entry for a Resume
)

// Kind distinguishes the three kinds of journal entries a run records.
type Kind string

const (
	KindStep  Kind = "step"
	KindSleep Kind = "sleep"
	KindWait  Kind = "wait"
)

// ErrLeaseLost is returned by a fenced write when the advance no longer holds
// the run: it was cancelled, or another worker took over after the lease ran out.
var ErrLeaseLost = errors.New("workflow: advance lost its lease")

// ErrNotFound is returned by Find when no run has the ID.
var ErrNotFound = errors.New("workflow: run not found")

// leaseDuration is how long a claim keeps other workers out. A worker renews
// it while a step runs.
const leaseDuration = time.Minute

// RunRecord is one persisted run without its journal.
type RunRecord struct {
	ID         string
	Workflow   string
	Status     Status
	Input      string // JSON of the workflow struct; "" once purged
	Output     string // JSON of the Handle return value, once completed
	Error      string
	Key        string // StartOnce deduplication key, released when the run ends
	Connection string // recorded from OnConnection; unused by the runner
	Queue      string // recorded from OnQueue; unused by the runner
	DueAt      time.Time
	LockedTill time.Time
	LeaseToken string
	Attributes map[string]string
	Purge      bool
	Purged     bool // payload data was deleted when the run finished
	CreatedAt  time.Time
	UpdatedAt  time.Time
	FinishedAt time.Time
}

// matched reports whether r satisfies f's status, workflow, and attributes.
func (f Filter) matched(r *RunRecord) bool {
	if f.Status != "" && r.Status != f.Status || f.Workflow != "" && r.Workflow != f.Workflow {
		return false
	}
	for k, v := range f.Attributes {
		if got, ok := r.Attributes[k]; !ok || got != v {
			return false
		}
	}
	return true
}

// Entry is one line of a run's journal.
type Entry struct {
	Kind       Kind
	Idx        int // 0-based position in the journal; steps are reached in this order
	Name       string
	Key        string // code/value compatibility key for replay checks
	WakeAt     time.Time
	Status     Status
	Tries      int
	Output     string
	Error      string
	NextTryAt  time.Time
	CreatedAt  time.Time
	FinishedAt time.Time
}

// WaitRow is a wait entry recorded when a run suspends on Wait or Suspend.
type WaitRow struct {
	Idx    int
	Name   string
	Kind   Kind
	WakeAt time.Time
}

// NewRun is what Store.Create persists.
type NewRun struct {
	RunRecord
}

// ClaimKind reports what Store.Claim did.
type ClaimKind int

const (
	// Claimed: the caller holds the run for leaseDuration.
	Claimed ClaimKind = iota
	// NotDue: the run is locked by someone else, or not due yet.
	NotDue
	// Ended: the run does not exist or already finished.
	Ended
)

// Claim is the result of Store.Claim.
type Claim struct {
	Kind       ClaimKind
	LeaseToken string
	Run        RunRecord
	Entries    []Entry
}

// Outcome is how an advance ended, applied by Store.Release.
type Outcome struct {
	Status     Status // Completed, Failed, Sleeping, or Waiting
	Output     string // JSON, completed only
	Error      string // failure message
	WaitName   string // non-empty when Status == Waiting
	Attributes map[string]string
}

// Filter selects the runs Store.List returns.
type Filter struct {
	Status     Status
	Workflow   string
	Attributes map[string]string
	Limit      int
}

// Store persists runs and journals. All mutations during an advance carry the
// immutable lease token issued by Claim and return ErrLeaseLost without writing
// when the claim is no longer active.
type Store interface {
	Create(ctx context.Context, run NewRun) (id string, existing bool, err error)
	Claim(ctx context.Context, id string, now, lockedTill time.Time) (Claim, error)
	Record(ctx context.Context, id, leaseToken string, now time.Time, e Entry) error
	Wait(ctx context.Context, id, leaseToken string, w WaitRow, now time.Time) (value string, ok bool, err error)
	Resume(ctx context.Context, id, name, value string, now time.Time) (bool, error)
	Renew(ctx context.Context, id, leaseToken string, until, now time.Time) error
	Release(ctx context.Context, id, leaseToken string, o Outcome, dueAt, now time.Time) (bool, error)
	Find(ctx context.Context, id string) (*RunRecord, error)
	Entries(ctx context.Context, id string) ([]Entry, error)
	List(ctx context.Context, f Filter) ([]RunRecord, error)
	ListDue(ctx context.Context, now time.Time) ([]RunRecord, error)
	Cancel(ctx context.Context, id, reason string, now time.Time) (bool, error)
	Prune(ctx context.Context, before time.Time) (int, error)
}

var idSeq atomic.Uint64

func runID(now time.Time) string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	ms := uint64(now.UnixMilli())
	b[0] = byte(ms >> 40)
	b[1] = byte(ms >> 32)
	b[2] = byte(ms >> 24)
	b[3] = byte(ms >> 16)
	b[4] = byte(ms >> 8)
	b[5] = byte(ms)
	seq := idSeq.Add(1)
	b[6] = 0x70 | byte((seq>>24)&0x0f)
	b[7] = byte((seq >> 16) & 0xff)
	b[8] = 0x80 | byte((seq>>10)&0x3f)
	b[9] = byte((seq >> 2) & 0xff)
	b[10] = (byte(seq&0x03) << 6) | (b[10] & 0x3f)
	return hex.EncodeToString(b[:])
}

func newToken() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func dueRec(r RunRecord, now time.Time) bool {
	if r.Status.Ended() {
		return false
	}
	locked := !r.LockedTill.IsZero() && r.LockedTill.After(now)
	switch r.Status {
	case Pending, Sleeping:
		return !locked && (r.DueAt.IsZero() || !r.DueAt.After(now))
	case Waiting:
		return !locked && !r.DueAt.IsZero() && !r.DueAt.After(now)
	case Running:
		return !r.LockedTill.IsZero() && !r.LockedTill.After(now)
	default:
		return false
	}
}

func (r *RunRecord) endRun(o Outcome, now time.Time) {
	r.Status, r.Output, r.Error = o.Status, o.Output, o.Error
	if o.Status == Failed {
		r.Output = ""
	}
	r.Key = ""
	r.DueAt, r.LockedTill, r.LeaseToken, r.FinishedAt, r.UpdatedAt = time.Time{}, time.Time{}, "", now, now
	if r.Purge {
		r.forget()
	}
	if o.Attributes != nil {
		r.Attributes = cloneAttrs(o.Attributes)
	}
}

func (r *RunRecord) cancel(reason string, now time.Time) {
	r.Status, r.Key = Cancelled, ""
	r.DueAt, r.LockedTill, r.LeaseToken, r.FinishedAt, r.UpdatedAt = time.Time{}, time.Time{}, "", now, now
	if r.Purge {
		r.forget()
	}
	r.Error = reason
}

func (r *RunRecord) forget() {
	r.Input, r.Output, r.Purged = "", "", true
}

func clearStepOutputs(entries []Entry) {
	for i := range entries {
		entries[i].Output = ""
	}
}

func cloneAttrs(m map[string]string) map[string]string {
	if m == nil {
		return map[string]string{}
	}
	return maps.Clone(m)
}

func sortNewestFirst(runs []RunRecord) {
	slices.SortFunc(runs, func(a, b RunRecord) int {
		if c := b.CreatedAt.Compare(a.CreatedAt); c != 0 {
			return c
		}
		return -slices.Compare([]string{a.ID}, []string{b.ID})
	})
}

func wrapStoreErr(op string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("workflow: %s: %w", op, err)
}
