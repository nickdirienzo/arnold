package arnold

import (
	"context"
	"os/exec"
	"time"
)

// AppleScript receives opaque argv, never interpolated script text. Launchd
// runs Arnold on the operator's Mac. The durable private signal in SQLite
// remains available if the desktop notification service is unavailable.
func desktopSignal(binary, reference, action string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	const script = "on run argv\n display notification (item 1 of argv) with title \"Arnold needs operator attention\"\nend run"
	cmd := exec.CommandContext(ctx, binary, "-e", script, "--", reference+" — "+action)
	cmd.Env = []string{}
	return cmd.Run()
}
