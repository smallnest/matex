// Command validate shows typed input validation: a struct with rules,
// bound from a JSON body, answering 422 with per-field errors.
package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"time"

	"github.com/smallnest/matex/pkg/core/errs"
	"github.com/smallnest/matex/pkg/core/httpx"
	"github.com/smallnest/matex/pkg/core/validate"
)

type NewUser struct {
	Name  string  `json:"name"`
	Email string  `json:"email" transform:"lowercase"`
	Age   int     `json:"age"`
	Bio   *string `json:"bio"`
}

func (f *NewUser) Rules() validate.Rules {
	return validate.For(f,
		validate.FieldOf(&f.Name, validate.Required, validate.Max(64)),
		validate.FieldOf(&f.Email, validate.Required, validate.Email),
		validate.FieldOf(&f.Age, validate.Required, validate.Min(18), validate.Max(120)),
		validate.FieldOf(&f.Bio, validate.Max(500)),
	)
}

func newServer() *httpx.Server {
	srv := httpx.New(httpx.Config{Addr: ":8081", Timeout: 5 * time.Second})
	srv.Handle("POST", "/api/v1/users", func(_ context.Context, r *http.Request) (any, error) {
		in, err := validate.Bind[NewUser](r)
		if err != nil {
			return nil, err
		}
		return map[string]any{"name": in.Name, "email": in.Email, "age": in.Age}, nil
	})
	return srv
}

func main() {
	srv := newServer()

	for _, body := range []string{
		`{"name":"Ada","email":"Ada@Example.COM","age":36}`,
		`{"name":"","email":"nope","age":12}`,
	} {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/users", strings.NewReader(body))
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		fmt.Printf("%s\n  -> %d %s\n", body, rec.Code, strings.TrimSpace(rec.Body.String()))
	}

	// Outside HTTP, validate a struct directly — a job or a command does this.
	err := validate.Validate(context.Background(), &NewUser{Name: "Ada", Email: "ada@example.com", Age: 30})
	status := http.StatusOK
	if err != nil {
		status, _, _ = errs.Status(err)
	}
	fmt.Printf("validate.Validate(valid user): err=%v status=%d\n", err, status)
}
