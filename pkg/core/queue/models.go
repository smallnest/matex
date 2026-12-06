package queue

import (
	"context"
	"time"
)

// Status is the state of a row in the jobs table.
type Status string

const (
	// StatusPending: due now (available_at <= now) or at a later time.
	StatusPending Status = "pending"
	// StatusReserved: a worker is running it. If that worker dies, the
	// row becomes visible again once its claim lease expires.
	StatusReserved Status = "reserved"
)

// ReservedJob is a job row claimed by a worker, as Work reports it.
type ReservedJob struct {
	ID       string
	Name     string
	Queue    string
	Attempts int // including the current attempt
	Status   Status
}

// FailedJob is a row of failed_jobs.
type FailedJob struct {
	ID        int64
	JobID     string // the jobs.id it came from
	Queue     string
	Name      string // job type name
	Payload   string // job JSON
	Exception string // error text, with the panic stack for a panic
	Attempts  int    // attempts made
	FailedAt  time.Time
}

// batchRow is a row of job_batches.
type batchRow struct {
	ID         string `db:"id"`
	Name       string `db:"name"`
	Total      int    `db:"total"`
	Pending    int    `db:"pending"`
	Failed     int    `db:"failed"`
	Cancelled  bool   `db:"cancelled"`
	FinishedAt int64  `db:"finished_at"` // 0 = not finished
	CreatedAt  int64  `db:"created_at"`
}

func (r batchRow) toBatch() *Batch {
	b := &Batch{ID: r.ID, Name: r.Name, Total: r.Total, pending: r.Pending, Failed: r.Failed, Cancelled: r.Cancelled}
	if r.FinishedAt > 0 {
		t := time.Unix(0, r.FinishedAt)
		b.finishedAt = &t
	}
	return b
}

// countBy returns how many rows of one status sit on queue.
func (q *Queue) count(ctx context.Context, queue string, status Status) (int64, error) {
	return q.db.QueryScalar[int64](ctx,
		`SELECT COUNT(*) FROM jobs WHERE queue = ? AND status = ?`, queue, string(status))
}
