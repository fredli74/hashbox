package main

import (
	"bufio"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/fredli74/hashbox/pkg/lockablefile"
)

// Helper process: holds the -pid lock until stdin closes, or runs hashback with the arguments
// after "--".
func TestHashbackHelperProcess(t *testing.T) {
	lockPath := os.Getenv("HASHBACK_LOCK")
	switch os.Getenv("HASHBACK_HELPER") {
	case "hold":
		l, err := lockablefile.OpenFile(lockPath, os.O_RDWR|os.O_CREATE, 0o666)
		if err != nil {
			t.Fatal(err)
		}
		defer l.Close()
		if !l.TryLock() {
			t.Fatal("lock already held")
		}
		fmt.Println("locked")
		_, _ = io.Copy(io.Discard, os.Stdin)
	case "run":
		os.Args = append([]string{"hashback"}, flag.Args()...)
		main()
	default:
		t.Skip("helper process")
	}
}

func hashbackHelper(mode, dir string, args ...string) *exec.Cmd {
	cmd := exec.Command(os.Args[0], append([]string{"-test.run=^TestHashbackHelperProcess$", "--"}, args...)...)
	cmd.Env = append(os.Environ(), "HASHBACK_HELPER="+mode, "HASHBACK_LOCK="+filepath.Join(dir, "backup.lck"), "HOME="+dir)
	return cmd
}

func TestStoreSkipsWhileAnotherBackupHoldsTheLock(t *testing.T) {
	dir := t.TempDir()
	holder := hashbackHelper("hold", dir)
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

	out, err := hashbackHelper("run", dir, "-user=u", "-password=p", "-server=127.0.0.1:1", "-pid="+filepath.Join(dir, "backup.lck"), "store", "dataset", dir).CombinedOutput()
	if err != nil || !strings.Contains(string(out), "is locked by another backup") {
		t.Fatalf("store ran beside a backup holding the lock: %v\n%s", err, out)
	}
}

// The walk skips the -pid lock file also when it reaches it through a symlink, where no ignore
// pattern on its path matches: reading it would drop the lock.
func TestStoreSkipsLockFileThroughSymlink(t *testing.T) {
	dir := t.TempDir()
	lockPath := filepath.Join(dir, "backup.lck")
	lockFile, err := lockablefile.OpenFile(lockPath, os.O_RDWR|os.O_CREATE, 0o666)
	if err != nil {
		t.Fatal(err)
	}
	defer lockFile.Close()
	if err := os.Symlink(dir, filepath.Join(dir, "link")); err != nil {
		t.Skip("cannot create a symlink:", err)
	}
	session := &BackupSession{}
	if session.lockInfo, err = lockFile.Stat(); err != nil {
		t.Fatal(err)
	}
	entry, err := session.storePath(filepath.Join(dir, "link", "backup.lck"), false)
	if entry != nil || err != nil {
		t.Fatalf("storePath read the lock file: %v, %v", entry, err)
	}
}
