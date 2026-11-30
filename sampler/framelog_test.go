package sampler

import (
	"os"
	"path/filepath"
	"testing"
)

func TestFrameLogDetectsAndRepairsTruncatedTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "samples.mfr")
	log, err := OpenFrameLog(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := log.Append(FrameClock, map[string]any{"epoch": 1}); err != nil {
		t.Fatal(err)
	}
	valid := log.Position().Offset
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
	file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o640)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = file.Write([]byte("MFR2\x02"))
	file.Close()
	if _, err := OpenFrameLog(path); err == nil {
		t.Fatal("expected truncated tail error")
	}
	repaired, err := RepairFrameLog(path)
	if err != nil {
		t.Fatal(err)
	}
	if repaired != valid {
		t.Fatalf("repair offset %d, want %d", repaired, valid)
	}
	frames, _, err := ReadFrames(path, 0)
	if err != nil || len(frames) != 1 {
		t.Fatalf("frames=%d err=%v", len(frames), err)
	}
}

func TestFrameLogRejectsChecksumMutation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "samples.mfr")
	log, err := OpenFrameLog(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := log.Append(FrameSample, map[string]any{"value": "original"}); err != nil {
		t.Fatal(err)
	}
	log.Close()
	payload, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	payload[len(payload)-2] ^= 0xff
	if err := os.WriteFile(path, payload, 0o640); err != nil {
		t.Fatal(err)
	}
	if _, _, err := ReadFrames(path, 0); err == nil {
		t.Fatal("expected checksum failure")
	}
}
