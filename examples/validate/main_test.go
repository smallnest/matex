package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/smallnest/matex/pkg/core/jsonx"
	"github.com/smallnest/matex/pkg/core/validate"
)

func TestCreateUserValidation(t *testing.T) {
	h := newServer().Handler()

	// Valid request normalizes email and returns 200.
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/users",
		strings.NewReader(`{"name":"Ada","email":"Ada@Example.COM","age":36}`)))
	if rec.Code != http.StatusOK {
		t.Fatalf("valid user: code=%d body=%s", rec.Code, rec.Body.String())
	}
	var env struct {
		Code int `json:"code"`
		Data struct {
			Name  string `json:"name"`
			Email string `json:"email"`
			Age   int    `json:"age"`
		} `json:"data"`
	}
	if err := jsonx.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatal(err)
	}
	if env.Data.Email != "ada@example.com" || env.Data.Name != "Ada" || env.Data.Age != 36 {
		t.Fatalf("data = %+v", env.Data)
	}

	// Invalid request returns 422 with per-field errors.
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/users",
		strings.NewReader(`{"name":"","email":"nope","age":12}`)))
	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("invalid user: code=%d want 422 body=%s", rec.Code, rec.Body.String())
	}
	var errEnv struct {
		Code int                 `json:"code"`
		Data map[string][]string `json:"data"`
	}
	if err := jsonx.Unmarshal(rec.Body.Bytes(), &errEnv); err != nil {
		t.Fatal(err)
	}
	if len(errEnv.Data["name"]) == 0 || len(errEnv.Data["email"]) == 0 || len(errEnv.Data["age"]) == 0 {
		t.Fatalf("missing field details: %+v", errEnv.Data)
	}

	// Malformed JSON returns 400.
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/users", strings.NewReader(`{bad`)))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("malformed json: code=%d want 400", rec.Code)
	}
}

func TestValidateDirect(t *testing.T) {
	if err := validate.Validate(context.Background(), &NewUser{Name: "Ada", Email: "ada@example.com", Age: 30}); err != nil {
		t.Fatalf("Validate valid user: %v", err)
	}
	if err := validate.Validate(context.Background(), &NewUser{Name: "", Email: "bad", Age: 10}); err == nil {
		t.Fatal("Validate accepted invalid user")
	}
}
