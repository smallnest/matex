// Command clock shows why time comes from the context: an expiry decision
// that is 24 hours away runs in microseconds in a test.
//
//	clock.Now(ctx)                       // time.Now() unless a clock is attached
//	ctx = clock.WithFake(ctx, fake)      // a test freezes time
//	fake.Advance(25 * time.Hour)         // and moves it by hand
//
// The package never sleeps to test time-dependent code; the decision is a
// pure function of ctx.
package main

import (
	"context"
	"flag"
	"fmt"
	"net/http"
	"os"
	"time"

	"github.com/smallnest/matex/pkg/core/clock"
	"github.com/smallnest/matex/pkg/core/httpx"
	"github.com/smallnest/matex/pkg/core/verticle"
)

// Session is what a login creates: it expires 24 hours after it starts.
type Session struct {
	StartedAt time.Time
	TTL       time.Duration
}

// Expired decides with the clock on ctx, not time.Now, so the order is
// "on creation", "an hour later", "a day later" the test's choice.
func (s *Session) Expired(ctx context.Context) bool {
	return clock.Now(ctx).After(s.StartedAt.Add(s.TTL))
}

type clockService struct{}

func (s *clockService) Name() string { return "clock" }

func (s *clockService) Setup(context.Context, *verticle.Env) error { return nil }

func (s *clockService) BuildRouter(srv *httpx.Server) error {
	session := &Session{StartedAt: clock.Now(context.Background()), TTL: 24 * time.Hour}
	srv.Handle("GET", "/api/v1/session", func(ctx context.Context, _ *http.Request) (any, error) {
		return map[string]any{
			"started_at": session.StartedAt.Format(time.RFC3339),
			"expired":    session.Expired(ctx),
			"now":        clock.Now(ctx).Format(time.RFC3339),
		}, nil
	})
	return nil
}

func main() {
	conf := flag.String("conf", "examples/clock/config.yaml", "config file")
	flag.Parse()

	if err := verticle.Run(context.Background(), &clockService{}, verticle.WithConf(*conf)); err != nil {
		fmt.Fprintln(os.Stderr, "fatal:", err)
		os.Exit(1)
	}
}
