package main

import (
	"path/filepath"
	"testing"

	"github.com/vhive-serverless/vhive/snapshotting"
)

func TestCleanSnapshotRemainsAvailableUntilLastUser(t *testing.T) {
	previousManager, previousCleaning := snapMgr, cleaning
	t.Cleanup(func() { snapMgr, cleaning = previousManager, previousCleaning })
	enabled := true
	cleaning = &enabled
	snapMgr = snapshotting.NewSnapshotManager(filepath.Join(t.TempDir(), "snapshots"), nil,
		false, false, true, false, false, false, 4096, 0, snapshotting.SecurityModeNone,
		1, false, true, "")
	const revision = "benchmark-0"
	if _, err := snapMgr.InitSnapshot(revision, ""); err != nil {
		t.Fatal(err)
	}
	if err := snapMgr.CommitSnapshot(revision); err != nil {
		t.Fatal(err)
	}

	first := retainCleanSnapshot(revision)
	second := retainCleanSnapshot(revision)
	first()
	if _, err := snapMgr.AcquireSnapshot(revision); err != nil {
		t.Fatalf("snapshot removed while another invocation retained it: %v", err)
	}
	second()
	if _, err := snapMgr.AcquireSnapshot(revision); err == nil {
		t.Fatal("snapshot still available after its last user released it")
	}
}
