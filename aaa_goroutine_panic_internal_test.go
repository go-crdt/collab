//go:build !js

package collab

import (
	"context"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

// Two guards are held only by a panic in a goroutine the guarded code starts:
// server.go:743 (a join whose document cannot be opened) and rejoin.go:180 (a
// rejoin attempt whose attach fails). With either gone the next line hands a nil
// to a goroutine, which dies with a nil dereference that no recover in a test
// can reach, so the whole test binary falls and the sweep can only say "caught
// by PANIC". A test cannot recover what it did not start, so each scenario runs
// in a child process of the test binary, and the parent asserts on the child's
// exit status. The failure is then a line the parent printed, not a crash.
//
// Read the verdict of a sweep over these two with `go test -json`: the plain
// output cannot say which test printed a line the child's report is quoted in.

const childEnv = "COLLAB_GOROUTINE_PANIC_CHILD"

// inChild reports whether this is the child process running the scenario of the
// named test (a subtest is named with its slash); in the parent it runs that
// child and asserts it ended cleanly, and reports false so the caller returns.
func inChild(t *testing.T, name string) bool {
	t.Helper()
	if os.Getenv(childEnv) == name {
		return true
	}
	parts := strings.Split(name, "/")
	for i, p := range parts {
		parts[i] = "^" + p + "$"
	}
	cmd := exec.Command(os.Args[0], "-test.run="+strings.Join(parts, "/"), "-test.count=1", "-test.timeout=60s")
	cmd.Env = append(os.Environ(), childEnv+"="+name)
	out, err := cmd.CombinedOutput()
	if err != nil {
		// The child's report is evidence, not this test's verdict, so it is
		// indented, its own verdict lines are left out, and "panic:" is
		// respelled: this process did not panic, and a reader of the output that
		// finds the word cannot tell whose it is.
		var kept []string
		for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
			if l := strings.TrimSpace(line); strings.HasPrefix(l, "---") || strings.HasPrefix(l, "FAIL") || strings.HasPrefix(l, "===") {
				continue
			}
			kept = append(kept, strings.ReplaceAll(line, "panic:", "panicked with"))
		}
		t.Errorf("the scenario of %s did not run to the end (%v); its output:\n    %s",
			name, err, strings.Join(kept, "\n    "))
	}
	return false
}

// settle gives a goroutine started past a removed guard the time to die, so that
// the child's exit status tells.
func settle() { time.Sleep(300 * time.Millisecond) }

// server.go:743. A join the server cannot open a document for ends the session
// with an error before anything is started for it. With the guard gone the
// session goes on with no document and no subscriber, and the goroutine that
// pumps the subscriber's queue dereferences nil.
func TestAJoinWithoutADocumentStartsNothingForIt(t *testing.T) {
	if !inChild(t, "TestAJoinWithoutADocumentStartsNothingForIt") {
		return
	}
	srv := NewServer(Config{Store: loadFailsStore{NewMemoryStore()}})
	t.Cleanup(func() { _ = srv.Close(context.Background()) })
	c := &scriptedCarrier{ctx: promptCtx(t), hangsUp: true, in: []scripted{
		{kind: kindJoin, msg: joinMsg{Document: "doc", Site: 1}},
	}}
	if err := srv.session(c); err == nil {
		t.Fatal("a session for a document the store cannot read ended without an error")
	}
	settle()
}
