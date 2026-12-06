package workflow

import (
	"context"
	"slices"
	"sync"
	"time"
)

type memResume struct {
	id        string
	name      string
	value     string
	createdAt time.Time
}

type memRun struct {
	rec     RunRecord
	entries []Entry
	resumes []memResume
}

// MemoryStore keeps runs in memory. Use NewDBStore in production.
type MemoryStore struct {
	mu         sync.Mutex
	runs       map[string]*memRun
	activeKeys map[string]string
}

// NewMemoryStore returns an empty in-memory store.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		runs:       map[string]*memRun{},
		activeKeys: map[string]string{},
	}
}

func (s *MemoryStore) Create(_ context.Context, run NewRun) (string, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if run.Key != "" {
		if existingID, ok := s.activeKeys[run.Key]; ok {
			if mr, exists := s.runs[existingID]; exists && !mr.rec.Status.Ended() {
				return existingID, true, nil
			}
			delete(s.activeKeys, run.Key)
		}
	}
	rec := run.RunRecord
	rec.Attributes = cloneAttrs(rec.Attributes)
	rec.LeaseToken = ""
	rec.LockedTill = time.Time{}
	if rec.Status == "" {
		rec.Status = Pending
	}
	s.runs[rec.ID] = &memRun{rec: rec}
	if rec.Key != "" && !rec.Status.Ended() {
		s.activeKeys[rec.Key] = rec.ID
	}
	return rec.ID, false, nil
}

func (s *MemoryStore) Claim(_ context.Context, id string, now, lockedTill time.Time) (Claim, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	mr, ok := s.runs[id]
	if !ok || mr.rec.Status.Ended() {
		return Claim{Kind: Ended}, nil
	}
	if !dueRec(mr.rec, now) {
		return Claim{Kind: NotDue}, nil
	}
	tok := newToken()
	mr.rec.Status = Running
	mr.rec.LeaseToken = tok
	mr.rec.LockedTill = lockedTill
	mr.rec.UpdatedAt = now
	recCopy := mr.rec
	recCopy.Attributes = cloneAttrs(mr.rec.Attributes)
	return Claim{
		Kind:       Claimed,
		LeaseToken: tok,
		Run:        recCopy,
		Entries:    slices.Clone(mr.entries),
	}, nil
}

func (s *MemoryStore) Record(_ context.Context, id, leaseToken string, now time.Time, e Entry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	mr, ok := s.runs[id]
	if !ok || mr.rec.Status.Ended() || mr.rec.LeaseToken == "" || mr.rec.LeaseToken != leaseToken {
		return ErrLeaseLost
	}
	mr.rec.UpdatedAt = now
	upsertMemEntry(&mr.entries, e)
	return nil
}

func upsertMemEntry(entries *[]Entry, e Entry) {
	for i := range *entries {
		if (*entries)[i].Idx == e.Idx {
			(*entries)[i] = e
			return
		}
	}
	*entries = append(*entries, e)
	slices.SortFunc(*entries, func(a, b Entry) int { return a.Idx - b.Idx })
}

func (s *MemoryStore) Wait(_ context.Context, id, leaseToken string, w WaitRow, now time.Time) (string, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	mr, ok := s.runs[id]
	if !ok || mr.rec.Status.Ended() || mr.rec.LeaseToken == "" || mr.rec.LeaseToken != leaseToken {
		return "", false, ErrLeaseLost
	}
	mr.rec.UpdatedAt = now
	for i, res := range mr.resumes {
		if res.name == w.Name {
			mr.resumes = slices.Delete(mr.resumes, i, i+1)
			upsertMemEntry(&mr.entries, Entry{
				Kind: w.Kind, Idx: w.Idx, Name: w.Name,
				Status: StepDone, Output: res.value,
				CreatedAt: now, FinishedAt: now,
			})
			return res.value, true, nil
		}
	}
	upsertMemEntry(&mr.entries, Entry{
		Kind: w.Kind, Idx: w.Idx, Name: w.Name,
		Status: StepWaiting, CreatedAt: now,
	})
	return "", false, nil
}

func (s *MemoryStore) Resume(_ context.Context, id, name, value string, now time.Time) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	mr, ok := s.runs[id]
	if !ok || mr.rec.Status.Ended() {
		return false, nil
	}
	var openWait string
	for _, e := range mr.entries {
		if e.Status == StepWaiting && e.Kind == KindWait {
			openWait = e.Name
		}
		if e.Name == name && !(e.Kind == KindWait && e.Status == StepWaiting) {
			return false, nil
		}
	}
	if openWait != "" && openWait != name {
		return false, nil
	}
	mr.resumes = append(mr.resumes, memResume{
		id: newToken(), name: name, value: value, createdAt: now,
	})
	if mr.rec.Status == Waiting && openWait == name {
		mr.rec.DueAt = now
		mr.rec.UpdatedAt = now
	}
	return true, nil
}

func (s *MemoryStore) Renew(_ context.Context, id, leaseToken string, until, now time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	mr, ok := s.runs[id]
	if !ok || mr.rec.Status.Ended() || mr.rec.LeaseToken == "" || mr.rec.LeaseToken != leaseToken {
		return ErrLeaseLost
	}
	mr.rec.LockedTill = until
	mr.rec.UpdatedAt = now
	return nil
}

func (s *MemoryStore) Release(_ context.Context, id, leaseToken string, o Outcome, dueAt, now time.Time) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	mr, ok := s.runs[id]
	if !ok || mr.rec.Status.Ended() || mr.rec.LeaseToken == "" || mr.rec.LeaseToken != leaseToken {
		return false, nil
	}
	if o.Attributes != nil {
		mr.rec.Attributes = cloneAttrs(o.Attributes)
	}
	if o.Status.Ended() {
		if mr.rec.Key != "" {
			delete(s.activeKeys, mr.rec.Key)
		}
		mr.rec.endRun(o, now)
		if mr.rec.Purge {
			clearStepOutputs(mr.entries)
		}
		return true, nil
	}
	if o.Status == Waiting && o.WaitName != "" {
		for _, res := range mr.resumes {
			if res.name == o.WaitName {
				dueAt = now
				break
			}
		}
	}
	mr.rec.Status = o.Status
	mr.rec.DueAt = dueAt
	mr.rec.LockedTill = time.Time{}
	mr.rec.LeaseToken = ""
	mr.rec.UpdatedAt = now
	return true, nil
}

func (s *MemoryStore) Find(_ context.Context, id string) (*RunRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	mr, ok := s.runs[id]
	if !ok {
		return nil, ErrNotFound
	}
	rec := mr.rec
	rec.Attributes = cloneAttrs(mr.rec.Attributes)
	return &rec, nil
}

func (s *MemoryStore) Entries(_ context.Context, id string) ([]Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	mr, ok := s.runs[id]
	if !ok {
		return nil, ErrNotFound
	}
	return slices.Clone(mr.entries), nil
}

func (s *MemoryStore) List(_ context.Context, f Filter) ([]RunRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []RunRecord
	for _, mr := range s.runs {
		if f.matched(&mr.rec) {
			rec := mr.rec
			rec.Attributes = cloneAttrs(mr.rec.Attributes)
			out = append(out, rec)
		}
	}
	sortNewestFirst(out)
	if f.Limit > 0 && len(out) > f.Limit {
		out = out[:f.Limit]
	}
	return out, nil
}

func (s *MemoryStore) ListDue(_ context.Context, now time.Time) ([]RunRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []RunRecord
	for _, mr := range s.runs {
		if dueRec(mr.rec, now) {
			rec := mr.rec
			rec.Attributes = cloneAttrs(mr.rec.Attributes)
			out = append(out, rec)
		}
	}
	return out, nil
}

func (s *MemoryStore) Cancel(_ context.Context, id, reason string, now time.Time) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	mr, ok := s.runs[id]
	if !ok || mr.rec.Status.Ended() {
		return false, nil
	}
	if mr.rec.Key != "" {
		delete(s.activeKeys, mr.rec.Key)
	}
	mr.rec.cancel(reason, now)
	if mr.rec.Purge {
		clearStepOutputs(mr.entries)
	}
	return true, nil
}

func (s *MemoryStore) Prune(_ context.Context, before time.Time) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	deleted := 0
	for id, mr := range s.runs {
		if mr.rec.Status.Ended() && !mr.rec.FinishedAt.IsZero() && mr.rec.FinishedAt.Before(before) {
			if mr.rec.Key != "" {
				delete(s.activeKeys, mr.rec.Key)
			}
			delete(s.runs, id)
			deleted++
		}
	}
	return deleted, nil
}
