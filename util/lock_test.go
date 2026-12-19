package main

import (
	"bufio"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/fredli74/hashbox/pkg/lockablefile"
)

// Helper process: holds the store lock until stdin closes, or runs hashbox-util with the arguments after "--".
func TestUtilHelperProcess(t *testing.T) {
	data := os.Getenv("HASHBOX_UTIL_DATA")
	switch os.Getenv("HASHBOX_UTIL_HELPER") {
	case "hold":
		defer lockablefile.LockStore(data).Close()
		fmt.Println("locked")
		_, _ = io.Copy(io.Discard, os.Stdin)
	case "run":
		os.Args = append([]string{"hashbox-util", "-data=" + data}, flag.Args()...)
		main()
	default:
		t.Skip("helper process")
	}
}

func utilHelper(mode, dir string, args ...string) *exec.Cmd {
	cmd := exec.Command(os.Args[0], append([]string{"-test.run=^TestUtilHelperProcess$", "--"}, args...)...)
	cmd.Env = append(os.Environ(), "HASHBOX_UTIL_HELPER="+mode, "HASHBOX_UTIL_DATA="+dir)
	return cmd
}

func TestWriteCommandsRefuseLockedStore(t *testing.T) {
	dir := t.TempDir()
	holder := utilHelper("hold", dir)
	stdin, err := holder.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := holder.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := holder.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		// closing stdin releases the holder, which must then exit cleanly
		if err := stdin.Close(); err != nil {
			t.Error(err)
		}
		if err := holder.Wait(); err != nil {
			t.Error(err)
		}
	})
	if scanner := bufio.NewScanner(stdout); !scanner.Scan() || scanner.Text() != "locked" {
		t.Fatalf("holder did not lock: %v", scanner.Err())
	}

	for _, args := range [][]string{
		{"delete-account", "a"},
		{"move-dataset", "a", "d", "b"},
		{"delete-dataset", "a", "d"},
		{"delete-state", "a", "d", "00"},
		{"purge-states", "a", "d"},
		{"rebuild-db"},
	} {
		if out, _ := utilHelper("run", dir, args...).CombinedOutput(); !strings.Contains(string(out), "locked by another process") {
			t.Errorf("%s ran on a locked store:\n%s", args[0], out)
		}
	}
}
