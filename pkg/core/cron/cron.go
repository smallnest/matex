// Package cron runs scheduled jobs in a deployment with more than one replica,
// without running each job once per replica.
//
// Every instance ticks. Before a job runs, the instance tries to take a redis
// lock named after the job: the one that gets it runs the job, the others skip
// that slot. With no redis configured (a single replica, a test) jobs simply
// run — which is the right behaviour for one process and the wrong one for a
// fleet.
//
// A job is scheduled exactly one of three ways:
//
//   - Interval: a fixed cadence, e.g. every 5 minutes.
//
//   - Schedule: a cron expression, e.g. "0 9 * * *" — the standard 5-field syntax
//     plus descriptors such as "@every 5m" or "@daily". Times follow the
//     scheduler's local timezone, like host cron.
//
//   - At or Delay: a one-shot run, at an absolute time or a delay after the
//     scheduler starts. A one-shot runs at most once: its claim uses a bounded
//     24h TTL so a replica waking late cannot re-run it without leaking keys forever.
//
//     rc, _ := env.Redis()
//     sched := cron.New(cron.Config{Redis: rc, Timeout: time.Minute})
//     sched.Add(
//     cron.Job{Name: "expire-orders", Interval: 5 * time.Minute, Run: s.expireOrders},
//     cron.Job{Name: "daily-report", Schedule: "0 9 * * *", Run: s.dailyReport},
//     cron.Job{Name: "notify", Delay: 10 * time.Minute, Run: s.notify},
//     )
//     env.Block("cron", sched.Run) // verticle drives it and stops it on shutdown
package cron

import (
	"context"
	"fmt"
	"runtime/debug"
	"strconv"
	"sync"
	"time"

	robfig "github.com/robfig/cron/v3"

	"github.com/smallnest/matex/pkg/core/obs"
	"github.com/smallnest/matex/pkg/core/redis"
)

const oneShotClaimTTL = 24 * time.Hour

// Config configures a Scheduler.
type Config struct {
	// Redis enables leader election across instances. nil runs every job in
	// this process unconditionally.
	Redis *redis.Client
	// Prefix namespaces the lock keys.
	Prefix string
	// Timeout bounds a single run. Zero means the run is bounded only by the
	// scheduler's context.
	Timeout time.Duration
}

func (c Config) withDefaults() Config {
	if c.Prefix == "" {
		c.Prefix = "cron:"
	}
	return c
}

var cronParser = robfig.NewParser(
	robfig.Minute | robfig.Hour | robfig.Dom | robfig.Month | robfig.Dow | robfig.Descriptor,
)

// Job is one scheduled task. Exactly one of Interval, Schedule, At or Delay must
// be set; Add panics otherwise.
type Job struct {
	// Name identifies the job: it is the lock key and the log field, so keep
	// it stable and unique across the service.
	Name string
	// Interval schedules a recurring run at a fixed cadence. It doubles as
	// the claim TTL, so a run must finish well within it — a job that
	// overruns its interval can be started by another instance while it is
	// still going.
	Interval time.Duration
	// Schedule schedules a recurring run on a cron expression ("0 9 * * *").
	// It accepts the standard 5-field syntax plus the @every/@daily family of
	// descriptors. Parsed at Add, so an invalid expression fails startup.
	// Missed fires are not back-filled: after a long run the next run is the
	// next fire strictly after now, like host cron.
	Schedule string
	// At schedules a one-shot run at an absolute time. A one-shot whose time
	// has already passed runs immediately at start.
	At time.Time
	// Delay schedules a one-shot run that long after the scheduler starts.
	// Mutually exclusive with At.
	Delay time.Duration
	// RunOnStart runs the job immediately at startup instead of waiting out
	// the first interval. It applies to Interval jobs only.
	RunOnStart bool
	// Run does the work. ctx is cancelled when the scheduler shuts down.
	Run func(ctx context.Context) error

	schedule robfig.Schedule
}

func (j Job) schedules() int {
	var n int
	if j.Interval > 0 {
		n++
	}
	if j.Schedule != "" {
		n++
	}
	if !j.At.IsZero() {
		n++
	}
	if j.Delay > 0 {
		n++
	}
	return n
}

// Scheduler runs a set of jobs.
type Scheduler struct {
	cfg  Config
	jobs []Job
}

// New creates a scheduler.
func New(cfg Config) *Scheduler {
	return &Scheduler{cfg: cfg.withDefaults()}
}

// Add registers jobs. It panics on an invalid job — a misconfigured scheduler
// should fail at startup, not silently skip work for weeks.
func (s *Scheduler) Add(jobs ...Job) {
	seen := make(map[string]struct{}, len(s.jobs)+len(jobs))
	for _, existing := range s.jobs {
		seen[existing.Name] = struct{}{}
	}
	for _, j := range jobs {
		if j.Name == "" {
			panic("cron: job Name is required")
		}
		if _, dup := seen[j.Name]; dup {
			panic(fmt.Sprintf("cron: duplicate job Name %q", j.Name))
		}
		seen[j.Name] = struct{}{}
		if j.Run == nil {
			panic(fmt.Sprintf("cron: job %q Run is required", j.Name))
		}
		if j.Interval < 0 || j.Delay < 0 {
			panic(fmt.Sprintf("cron: job %q has negative duration", j.Name))
		}
		if j.schedules() != 1 {
			panic(fmt.Sprintf("cron: job %q must set exactly one of Interval, Schedule, At or Delay", j.Name))
		}
		if j.RunOnStart && j.Interval == 0 {
			panic(fmt.Sprintf("cron: job %q RunOnStart applies to Interval jobs only", j.Name))
		}
		if j.Schedule != "" {
			sched, err := cronParser.Parse(j.Schedule)
			if err != nil {
				panic(fmt.Sprintf("cron: job %q invalid Schedule %q: %v", j.Name, j.Schedule, err))
			}
			j.schedule = sched
		}
		s.jobs = append(s.jobs, j)
	}
}

// Jobs returns the registered jobs.
func (s *Scheduler) Jobs() []Job { return s.jobs }

// Run starts every job and blocks until ctx is done, then waits for the
// in-flight runs to return. Pass it to verticle.Env.Block so shutdown stops
// the jobs before the resources they use are closed.
func (s *Scheduler) Run(ctx context.Context) error {
	var wg sync.WaitGroup
	for _, j := range s.jobs {
		wg.Go(func() {
			s.loop(ctx, j)
		})
	}
	<-ctx.Done()
	wg.Wait()
	return nil
}

func (s *Scheduler) loop(ctx context.Context, j Job) {
	switch {
	case j.Interval > 0:
		s.loopInterval(ctx, j)
	case j.schedule != nil:
		s.loopCron(ctx, j)
	default:
		s.loopOnce(ctx, j)
	}
}

func (s *Scheduler) loopInterval(ctx context.Context, j Job) {
	if j.RunOnStart {
		s.runOnce(ctx, j, j.Interval)
	}
	ticker := time.NewTicker(j.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.runOnce(ctx, j, j.Interval)
		}
	}
}

func (s *Scheduler) loopCron(ctx context.Context, j Job) {
	timer := time.NewTimer(0)
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	defer timer.Stop()

	for {
		now := time.Now()
		fire := j.schedule.Next(now)
		if fire.IsZero() {
			obs.Error(ctx, "cron schedule returned zero next time", "job", j.Name)
			return
		}
		wait := fire.Sub(now)
		if wait < 0 {
			wait = 0
		}
		timer.Reset(wait)
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}

		next := j.schedule.Next(fire)
		hold := next.Sub(fire)
		if hold <= 0 {
			hold = time.Minute
		}
		slotKey := s.cfg.Prefix + j.Name + ":" + strconv.FormatInt(fire.UnixNano(), 10)
		s.runSlot(ctx, j, hold, slotKey)
	}
}

func (s *Scheduler) loopOnce(ctx context.Context, j Job) {
	wait := j.Delay
	if !j.At.IsZero() {
		wait = time.Until(j.At)
	}
	if wait > 0 {
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
	s.runOnce(ctx, j, 0)
}

func (s *Scheduler) runOnce(ctx context.Context, j Job, hold time.Duration) {
	s.runSlot(ctx, j, hold, s.cfg.Prefix+j.Name)
}

func (s *Scheduler) runSlot(ctx context.Context, j Job, hold time.Duration, key string) {
	if s.cfg.Redis != nil {
		ttl := hold
		if ttl <= 0 {
			ttl = oneShotClaimTTL
		}
		claimCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		ok, err := s.cfg.Redis.Claim(claimCtx, key, ttl)
		cancel()
		if err != nil {
			obs.Error(ctx, "cron lock failed", "job", j.Name, "err", err)
			return
		}
		if !ok {
			return
		}
	}

	runCtx := ctx
	if s.cfg.Timeout > 0 {
		var cancel context.CancelFunc
		runCtx, cancel = context.WithTimeout(ctx, s.cfg.Timeout)
		defer cancel()
	}

	defer func() {
		if r := recover(); r != nil {
			obs.Error(runCtx, "cron job panicked", "job", j.Name, "panic", r, "stack", string(debug.Stack()))
		}
	}()
	if err := j.Run(runCtx); err != nil {
		obs.Error(runCtx, "cron job failed", "job", j.Name, "err", err)
	}
}
