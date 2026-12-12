package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Josepavese/videosluice/capability"
	"github.com/Josepavese/videosluice/config"
)

func TestConfigCheckValidatesLikeTheBroker(t *testing.T) {
	directory := t.TempDir()
	valid := filepath.Join(directory, "broker.json")
	writeFixtureConfig(t, valid, false)
	var out, errOut bytes.Buffer
	if code := run([]string{"config", "check", "--config", valid}, &out, &errOut); code != 0 {
		t.Fatalf("valid config rejected: %s", out.String()+errOut.String())
	}
	envelope := decodeEnvelope(t, out.Bytes())
	var summary map[string]any
	if err := json.Unmarshal(envelope.Summary, &summary); err != nil {
		t.Fatal(err)
	}
	if summary["schema_version"].(float64) == 0 {
		t.Fatalf("summary misses the schema version: %v", summary)
	}
	if envelope.Omitted == nil || envelope.Omitted.Total != 3 ||
		!strings.Contains(envelope.Omitted.Continue, "--section sources") {
		t.Fatalf("sections are not declared: %+v", envelope.Omitted)
	}

	out.Reset()
	if code := run([]string{"config", "check", "--config", valid, "--section", "runtime"}, &out, &errOut); code != 0 {
		t.Fatalf("runtime section failed: %s", errOut.String())
	}
	scoped := decodeEnvelope(t, out.Bytes())
	if scoped.Omitted != nil || !strings.Contains(string(scoped.Detail), "frame_watchdog_seconds") {
		t.Fatalf("runtime section is not complete: %s", scoped.Detail)
	}

	out.Reset()
	if code := run([]string{"config", "check", "--config", valid, "--section", "bogus"}, &out, &errOut); code != 1 {
		t.Fatalf("unknown section was not refused: %d", code)
	}
	if failed := decodeEnvelope(t, out.Bytes()); failed.Error == nil || failed.Error.Code != "unknown_section" {
		t.Fatalf("section refusal is not machine readable: %+v", failed.Error)
	}

	invalid := filepath.Join(directory, "invalid.json")
	writeFixtureConfig(t, invalid, true)
	out.Reset()
	if code := run([]string{"config", "check", "--config", invalid}, &out, &errOut); code != 1 {
		t.Fatalf("invalid config was accepted: %d", code)
	}
	failed := decodeEnvelope(t, out.Bytes())
	if failed.OK || failed.Error == nil || failed.Error.Code != "config_invalid" || len(failed.Detail) != 0 {
		t.Fatalf("invalid config is not a machine-readable refusal: %+v", failed)
	}
}

func TestCapabilitiesDiscoverAggregatesInventory(t *testing.T) {
	previous := discoverCapabilities
	discoverCapabilities = func(ctx context.Context, options capability.DiscoverOptions) capability.Inventory {
		return capability.Inventory{
			Schema: capability.Schema, DiscoveredAt: time.Now().UTC(),
			Components: []capability.Component{
				{ID: "vpu-jpu", Backend: "hobot", Hardware: true, Available: true, State: "attested",
					Operations: []capability.Operation{{Stage: "decode"}}},
				{ID: "sw-resize", Backend: "cpu", Hardware: false, Available: true, State: "candidate"},
			},
		}
	}
	t.Cleanup(func() { discoverCapabilities = previous })
	var out, errOut bytes.Buffer
	if code := run([]string{"capabilities", "discover"}, &out, &errOut); code != 0 {
		t.Fatalf("discovery failed: %s", errOut.String())
	}
	envelope := decodeEnvelope(t, out.Bytes())
	var summary map[string]any
	if err := json.Unmarshal(envelope.Summary, &summary); err != nil {
		t.Fatal(err)
	}
	counts := summary["counts"].(map[string]any)
	if counts["total"].(float64) != 2 || counts["hardware"].(float64) != 1 {
		t.Fatalf("counts are wrong: %v", counts)
	}
	if envelope.Omitted == nil || envelope.Omitted.Total != 2 ||
		!strings.Contains(envelope.Omitted.Continue, "--component") {
		t.Fatalf("component records are not declared: %+v", envelope.Omitted)
	}

	out.Reset()
	if code := run([]string{"capabilities", "discover", "--component", "vpu-jpu"}, &out, &errOut); code != 0 {
		t.Fatalf("component drill failed: %s", errOut.String())
	}
	scoped := decodeEnvelope(t, out.Bytes())
	if scoped.Omitted != nil || !strings.Contains(string(scoped.Detail), `"stage":"decode"`) {
		t.Fatalf("component detail is not complete: %s", scoped.Detail)
	}

	out.Reset()
	if code := run([]string{"capabilities", "discover", "--component", "missing"}, &out, &errOut); code != 1 {
		t.Fatalf("unknown component was not refused: %d", code)
	}
	if failed := decodeEnvelope(t, out.Bytes()); failed.Error == nil || failed.Error.Code != "unknown_component" {
		t.Fatalf("component refusal is not machine readable: %+v", failed.Error)
	}

	out.Reset()
	if code := run([]string{"capabilities", "discover", "--probe-timeout", "2m"}, &out, &errOut); code != 1 {
		t.Fatalf("unbounded probe timeout was accepted: %d", code)
	}
}

func TestGuardInspectReportsTheLatchExactlyAsTheBroker(t *testing.T) {
	state := t.TempDir()
	var out, errOut bytes.Buffer
	if code := run([]string{"guard", "inspect", "--state-directory", state}, &out, &errOut); code != 0 {
		t.Fatalf("empty state failed: %s", errOut.String())
	}
	envelope := decodeEnvelope(t, out.Bytes())
	var summary map[string]any
	if err := json.Unmarshal(envelope.Summary, &summary); err != nil {
		t.Fatal(err)
	}
	if summary["active"] != false {
		t.Fatalf("absent guard is not a positive fact: %v", summary)
	}

	camera := filepath.Join(state, "camera")
	if err := os.MkdirAll(camera, 0o750); err != nil {
		t.Fatal(err)
	}
	body := `{"schema":"video-broker.frame-cleanup-guard.v1","incident_id":"7-3","reason":"provider_release_unconfirmed","created_at":"2026-12-12T10:00:00Z","boot_id":"00000000-0000-0000-0000-000000000001"}`
	if err := os.WriteFile(filepath.Join(camera, "frame-cleanup-guard.json"), []byte(body), 0o640); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	if code := run([]string{"guard", "inspect", "--state-directory", state}, &out, &errOut); code != 0 {
		t.Fatalf("latched guard inspection failed: %s", errOut.String())
	}
	envelope = decodeEnvelope(t, out.Bytes())
	payload := string(envelope.Summary)
	for _, expected := range []string{"\"active\":true", "7-3", "provider_release_unconfirmed", "guard_sha256", "recover_capture_guard.py"} {
		if !strings.Contains(payload, expected) {
			t.Fatalf("guard summary misses %q: %s", expected, payload)
		}
	}

	if err := os.WriteFile(filepath.Join(camera, "frame-cleanup-guard.json"), []byte("invalid"), 0o640); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	if code := run([]string{"guard", "inspect", "--state-directory", state}, &out, &errOut); code != 1 {
		t.Fatalf("invalid guard was accepted: %d", code)
	}
	if failed := decodeEnvelope(t, out.Bytes()); failed.Error == nil || failed.Error.Code != "guard_invalid" {
		t.Fatalf("invalid guard is not a machine-readable refusal: %+v", failed.Error)
	}
}

func TestInstallInspectReadsAndVerifiesTheInstalledRelease(t *testing.T) {
	home := t.TempDir()
	release := filepath.Join(home, "current")
	if err := os.MkdirAll(release, 0o755); err != nil {
		t.Fatal(err)
	}
	files := map[string]string{}
	for _, name := range []string{"videosluice", "bin/video-ingest-gst"} {
		body := []byte("payload of " + name)
		target := filepath.Join(release, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(target, body, 0o755); err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256(body)
		files[name] = hex.EncodeToString(sum[:])
	}
	manifest := map[string]any{
		"schema": "videosluice.release.v1", "version": "0.1.10",
		"source_commit": "8f758a85ac2426c38a632225f9a28142e96df516",
		"os":            "linux", "arch": "amd64", "variant": "portable", "files": files,
	}
	body, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(release, "release.json"), body, 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("VIDEOSLUICE_HOME", home)

	var out, errOut bytes.Buffer
	if code := run([]string{"install", "inspect"}, &out, &errOut); code != 0 {
		t.Fatalf("install inspect failed: %s", errOut.String())
	}
	envelope := decodeEnvelope(t, out.Bytes())
	payload := string(envelope.Summary)
	if !strings.Contains(payload, "0.1.10") || !strings.Contains(payload, "8f758a85ac2426c38a632225f9a28142e96df516") {
		t.Fatalf("release identity is missing: %s", payload)
	}
	if envelope.Omitted == nil || envelope.Omitted.Total != 2 || !strings.Contains(envelope.Omitted.Continue, "--files") {
		t.Fatalf("file manifest is not declared: %+v", envelope.Omitted)
	}

	out.Reset()
	if code := run([]string{"install", "inspect", "--files"}, &out, &errOut); code != 0 {
		t.Fatalf("file listing failed: %s", errOut.String())
	}
	if scoped := decodeEnvelope(t, out.Bytes()); !strings.Contains(string(scoped.Detail), "video-ingest-gst") {
		t.Fatalf("file manifest is not complete: %s", scoped.Detail)
	}

	out.Reset()
	if code := run([]string{"install", "inspect", "--verify"}, &out, &errOut); code != 0 {
		t.Fatalf("verification failed: %s", errOut.String())
	}
	verified := decodeEnvelope(t, out.Bytes())
	if !strings.Contains(string(verified.Summary), `"mismatched":0`) {
		t.Fatalf("clean payload not verified: %s", verified.Summary)
	}

	if err := os.WriteFile(filepath.Join(release, "videosluice"), []byte("tampered"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(release, "bin", "video-ingest-gst")); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	if code := run([]string{"install", "inspect", "--verify"}, &out, &errOut); code != 0 {
		t.Fatalf("broken payload not reported: %s", out.String())
	}
	broken := decodeEnvelope(t, out.Bytes())
	mismatches := string(broken.Detail)
	for _, expected := range []string{"digest_mismatch", "missing", "videosluice", "video-ingest-gst"} {
		if !strings.Contains(mismatches, expected) {
			t.Fatalf("mismatch report misses %q: %s", expected, mismatches)
		}
	}

	out.Reset()
	if code := run([]string{"install", "inspect", "--home", filepath.Join(t.TempDir(), "empty")}, &out, &errOut); code != 1 {
		t.Fatalf("empty home was not an error: %d", code)
	}
}

func writeFixtureConfig(t *testing.T, path string, invalid bool) {
	t.Helper()
	cfg := config.Config{
		SchemaVersion: config.SchemaVersion,
		Sources: map[string]config.SourceConfig{
			"front": {Identity: "front", Transport: "v4l2_uvc", Device: "/dev/video0",
				Format: "mjpeg", Width: 1280, Height: 720, FPS: 30},
		},
		Streams: map[string]config.StreamConfig{
			"live": {Type: "live", SourceRef: "front", Codec: "h264", Width: 1280, Height: 720, FPS: 30,
				Socket: "/run/videosluice/live.sock"},
		},
		Runtime: config.RuntimeConfig{
			FrameWatchdogSeconds: 10, StateDirectory: "/var/lib/videosluice",
			RuntimeDirectory: "/run/videosluice",
			Status:           config.StatusConfig{Socket: "/run/videosluice/status.sock", Interval: 5},
			Governor: config.GovernorConfig{Enabled: true, PollSeconds: 5, ThermalSoftC: 75, ThermalHardC: 85,
				StatePath: "/var/lib/videosluice/governor.json"},
		},
	}
	if invalid {
		source := cfg.Sources["front"]
		source.Transport = "impossible-transport"
		cfg.Sources["front"] = source
	}
	body, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, body, 0o644); err != nil {
		t.Fatal(err)
	}
}
