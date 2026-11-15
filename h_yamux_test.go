package mux

import (
	"testing"

	"github.com/hashicorp/yamux"
)

// A yamux stream's window may grow past the 256 KB it starts with, so a fast download through a
// stream does not stop every 256 KB for a window update.
func TestH_YamuxStreamWindowGrows(t *testing.T) {
	config := yaMuxConfig()
	if config.MaxStreamWindowSize != hYamuxStreamWindow || hYamuxStreamWindow <= yamux.DefaultConfig().MaxStreamWindowSize {
		t.Fatalf("the stream window may grow to %d", config.MaxStreamWindowSize)
	}
	if err := yamux.VerifyConfig(config); err != nil {
		t.Fatal(err)
	}
}
