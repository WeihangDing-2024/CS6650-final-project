package platform

import (
	"testing"
	"time"
)

// exitCode replaces exit for one test and returns where the code is recorded.
func exitCode(t *testing.T) *int {
	code := -1
	exit = func(c int) { code = c }
	t.Cleanup(func() { exit = osExit })
	return &code
}

var osExit = exit

func TestEnvDuration(t *testing.T) {
	code := exitCode(t)
	t.Setenv("T_DUR", "")
	if d := EnvDuration("T_DUR", time.Second); d != time.Second || *code != -1 {
		t.Fatalf("unset: %v, exit %d", d, *code)
	}
	t.Setenv("T_DUR", "250ms")
	if d := EnvDuration("T_DUR", time.Second); d != 250*time.Millisecond || *code != -1 {
		t.Fatalf("valid: %v, exit %d", d, *code)
	}
	t.Setenv("T_DUR", "2") // no unit
	EnvDuration("T_DUR", time.Second)
	if *code != 1 {
		t.Fatalf("a value that does not parse must exit 1, got %d", *code)
	}
}

func TestEnvInt(t *testing.T) {
	code := exitCode(t)
	t.Setenv("T_INT", "")
	if n := EnvInt("T_INT", 7); n != 7 || *code != -1 {
		t.Fatalf("unset: %d, exit %d", n, *code)
	}
	t.Setenv("T_INT", "42")
	if n := EnvInt("T_INT", 7); n != 42 || *code != -1 {
		t.Fatalf("valid: %d, exit %d", n, *code)
	}
	t.Setenv("T_INT", "20x")
	EnvInt("T_INT", 7)
	if *code != 1 {
		t.Fatalf("a value that does not parse must exit 1, got %d", *code)
	}
}
