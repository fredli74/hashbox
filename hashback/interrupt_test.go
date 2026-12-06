package main

import (
	"testing"

	"github.com/fredli74/hashbox/pkg/core"
)

// An interrupt from the signal handler races the session's own use of its client without a data race,
// and the session's Close then raises the exit.
func TestInterruptRacingSession(t *testing.T) {
	session := NewBackupSession()
	session.AccessKey = &core.Byte128{}
	session.BackupKey = &core.Byte128{}
	session.Connect() // no ServerString, the client does not dial
	interrupted := make(chan struct{})
	go func() {
		defer close(interrupted)
		session.interrupt()
	}()
	for running := true; running; {
		select {
		case <-interrupted:
			running = false
		default:
			session.Client.GetStats()
		}
	}
	defer func() {
		if e, ok := recover().(exitError); !ok || e.code != 2 {
			t.Errorf("Close after an interrupt raised %v, not the exit", e)
		}
	}()
	session.Close(true)
}
