package verticle

import (
	"testing"

	"github.com/smallnest/matex/pkg/core/obs"
)

type sampleDep struct{ name string }

func TestProvideFromRequireAbsentAndPresent(t *testing.T) {
	e := &Env{Metrics: obs.NewMetrics()}
	if _, err := Require[*sampleDep](e); err == nil {
		t.Fatal("Require on empty Env must fail")
	}
	if got, ok := From[*sampleDep](e); ok || got != nil {
		t.Fatalf("From on empty Env = (%v, %v), want (nil, false)", got, ok)
	}

	want := &sampleDep{name: "primary"}
	Provide(e, want)
	got, err := Require[*sampleDep](e)
	if err != nil {
		t.Fatalf("Require: %v", err)
	}
	if got != want {
		t.Fatalf("Require returned %v, want %v", got, want)
	}
	if v, ok := From[*sampleDep](e); !ok || v != want {
		t.Fatalf("From = (%v, %v), want (%v, true)", v, ok, want)
	}
}

func TestFromNilEnv(t *testing.T) {
	if _, ok := From[*sampleDep](nil); ok {
		t.Fatal("From(nil) must return false")
	}
	if _, err := Require[*sampleDep](nil); err == nil {
		t.Fatal("Require(nil) must return error")
	}
}
