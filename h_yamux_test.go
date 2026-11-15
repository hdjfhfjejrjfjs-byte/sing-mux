package mux

import (
	"math"
	"runtime/debug"
	"testing"

	"github.com/hashicorp/yamux"
)

// A yamux stream's window may grow past the 256 KB it starts with, so a fast download through a
// stream does not stop every 256 KB for a window update; under a memory limit or in low-memory
// mode it stays at 256 KB.
func TestH_YamuxStreamWindow(t *testing.T) {
	defaultWindow := yamux.DefaultConfig().MaxStreamWindowSize
	defer debug.SetMemoryLimit(debug.SetMemoryLimit(math.MaxInt64))
	config := yaMuxConfig()
	if config.MaxStreamWindowSize != 1<<20 {
		t.Fatalf("without a memory limit the window may grow to %d", config.MaxStreamWindowSize)
	}
	if err := yamux.VerifyConfig(config); err != nil {
		t.Fatal(err)
	}
	debug.SetMemoryLimit(37 << 20) // what libbox sets in an iOS network extension
	if window := yaMuxConfig().MaxStreamWindowSize; window != defaultWindow {
		t.Fatalf("under a memory limit the window may grow to %d", window)
	}
	debug.SetMemoryLimit(math.MaxInt64)
	defer func(lowMemory func() bool) { hLowMemory = lowMemory }(hLowMemory)
	hLowMemory = func() bool { return true }
	if window := yaMuxConfig().MaxStreamWindowSize; window != defaultWindow {
		t.Fatalf("in low-memory mode the window may grow to %d", window)
	}
}
