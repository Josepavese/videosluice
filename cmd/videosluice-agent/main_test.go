package main

import (
	"bytes"
	"encoding/json"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	videobroker "github.com/Josepavese/videosluice"
	"github.com/Josepavese/videosluice/agentwire"
	"github.com/Josepavese/videosluice/routing"
)

func TestHelpAndSkillCoverTheSurface(t *testing.T) {
	var out, errOut bytes.Buffer
	if code := run(nil, &out, &errOut); code != 0 || !strings.Contains(out.String(), "COMMAND GROUPS") {
		t.Fatalf("bare invocation does not orient: code=%d err=%s", code, errOut.String())
	}
	for _, target := range [][]string{{"help"}, {"help", "status"}, {"help", "status", "get"}} {
		out.Reset()
		if code := run(append([]string{"help"}, target[1:]...), &out, &errOut); code != 0 {
			t.Fatalf("help %v failed: %s", target, errOut.String())
		}
		if !strings.Contains(out.String(), "CONTRACT") && len(target) == 3 {
			t.Fatalf("capability help %v misses its contract", target)
		}
	}
	out.Reset()
	if code := run([]string{"help", "missing"}, &out, &errOut); code != 2 {
		t.Fatalf("unknown help target was accepted: %d", code)
	}
	out.Reset()
	if code := run([]string{"skill"}, &out, &errOut); code != 0 || !strings.Contains(out.String(), "# VideoSluice") {
		t.Fatalf("skill is not printed: code=%d", code)
	}
	out.Reset()
	if code := run([]string{"skill", "path"}, &out, &errOut); code != 0 || strings.TrimSpace(out.String()) != "skills/videosluice-agent/SKILL.md" {
		t.Fatalf("skill path is wrong: %q", out.String())
	}
	out.Reset()
	if code := run([]string{"skill", "bogus"}, &out, &errOut); code != 2 {
		t.Fatalf("unknown skill mode was accepted: %d", code)
	}
}

func TestParameterContractIsEnforced(t *testing.T) {
	var out, errOut bytes.Buffer
	// Surface misuse (unknown command or parameter shape) is refused before
	// any capability runs; a value-level refusal of a documented parameter is
	// a machine-readable command failure, never a silent acceptance.
	refusals := [][]string{
		{"status", "get"},
		{"status", "get", "--status-socket", "/x.sock", "--unknown", "1"},
		{"status", "get", "--status-socket", "/x.sock", "--status-socket", "/y.sock"},
		{"unknown", "verb"},
	}
	for _, args := range refusals {
		if code := run(args, &out, &errOut); code != 2 {
			t.Fatalf("arguments %v were not refused: code=%d out=%s", args, code, out.String())
		}
	}
	out.Reset()
	if code := run([]string{"status", "get", "--status-socket", "relative.sock"}, &out, &errOut); code != 1 {
		t.Fatalf("relative socket path was not a machine-readable refusal: code=%d out=%s", code, out.String())
	}
	failed := decodeEnvelope(t, out.Bytes())
	if failed.OK || failed.Error == nil || !strings.Contains(failed.Error.Message, "absolute") {
		t.Fatalf("path refusal is not machine readable: %+v", failed.Error)
	}
}

func TestStatusGetAggregatesAndDeclaresEveryReduction(t *testing.T) {
	status := fixtureStatus()
	socket := serveOnce(t, func(connection net.Conn) {
		_ = json.NewEncoder(connection).Encode(status)
	})
	var out, errOut bytes.Buffer
	if code := run([]string{"status", "get", "--status-socket", socket}, &out, &errOut); code != 0 {
		t.Fatalf("status get failed: code=%d err=%s", code, errOut.String())
	}
	envelope := decodeEnvelope(t, out.Bytes())
	if envelope.Schema != agentwire.EnvelopeSchema || !envelope.OK || envelope.Command != "status.get" {
		t.Fatalf("unexpected envelope: %+v", envelope)
	}
	var summary map[string]any
	if err := json.Unmarshal(envelope.Summary, &summary); err != nil {
		t.Fatal(err)
	}
	if summary["state"] != "degraded" {
		t.Fatalf("aggregate state is wrong: %v", summary["state"])
	}
	attention, _ := json.Marshal(summary["attention"])
	if !strings.Contains(string(attention), "frame cleanup guard active incident=1-2") {
		t.Fatalf("guard is not surfaced in the aggregate: %s", attention)
	}
	if envelope.Omitted == nil || envelope.Omitted.Total != 3 || envelope.Omitted.Shown != 0 ||
		len(envelope.Omitted.Targets) != 3 || !strings.Contains(envelope.Omitted.Continue, "--source front") {
		t.Fatalf("reduction is not declared: %+v", envelope.Omitted)
	}
	if envelope.Omitted.Targets[0] != "--source front" || envelope.Omitted.Targets[2] != "--stream live" {
		t.Fatalf("reduction targets are not exact: %v", envelope.Omitted.Targets)
	}

	out.Reset()
	if code := run([]string{"status", "get", "--status-socket", socket, "--source", "front"}, &out, &errOut); code != 0 {
		t.Fatalf("source drill failed: %s", errOut.String())
	}
	scoped := decodeEnvelope(t, out.Bytes())
	if scoped.Omitted != nil || !strings.Contains(string(scoped.Detail), "camera runtime attestation") {
		t.Fatalf("scoped detail is not complete: omitted=%+v detail=%s", scoped.Omitted, scoped.Detail)
	}

	out.Reset()
	if code := run([]string{"status", "get", "--status-socket", socket, "--source", "missing"}, &out, &errOut); code != 1 {
		t.Fatalf("unknown source was not an error: code=%d", code)
	}
	failed := decodeEnvelope(t, out.Bytes())
	if failed.OK || failed.Error == nil || failed.Error.Code != "unknown_source" ||
		!strings.Contains(failed.Error.Detail, "front") {
		t.Fatalf("refusal is not machine readable: %+v", failed.Error)
	}
}

func TestStatusGetRefusesUnreachableSocket(t *testing.T) {
	var out, errOut bytes.Buffer
	missing := filepath.Join(t.TempDir(), "missing.sock")
	if code := run([]string{"status", "get", "--status-socket", missing}, &out, &errOut); code != 1 {
		t.Fatalf("unreachable socket was not an error: code=%d out=%s", code, out.String())
	}
	envelope := decodeEnvelope(t, out.Bytes())
	if envelope.OK || envelope.Error == nil || envelope.Error.Code != "status_unavailable" {
		t.Fatalf("failure is not machine readable: %+v", envelope)
	}
}

func TestRoutingReadAggregatesCatalogAndDeclaresOptions(t *testing.T) {
	socket := serveOnce(t, func(connection net.Conn) {
		request := routing.ControlRequest{}
		_ = json.NewDecoder(connection).Decode(&request)
		_ = json.NewEncoder(connection).Encode(routing.ControlResponse{
			Schema: routing.ControlSchema, RequestID: request.RequestID, OK: true,
			Catalog: &routing.ControlCatalog{
				Revision: "rev-7", Sources: []string{"front"},
				Streams: map[string]routing.ControlStreamCatalog{
					"live":    {Type: "live", Options: map[string]routing.ControlStreamOption{"live-balanced": {SourceRef: "front", Width: 1280, Height: 720, FPS: 30}}},
					"archive": {Type: "archive", Options: map[string]routing.ControlStreamOption{"archive-sd": {SourceRef: "front", Width: 640, Height: 360, FPS: 15}}},
				},
			},
			Plan: &routing.Plan{Revision: 3, CatalogRevision: "rev-7",
				Selections: map[string]string{"live": "live-balanced", "archive": "archive-sd"}},
			Runtime: map[string]routing.ControlStreamRuntime{
				"live": {SourceRef: "front", Generation: 9, Available: true, State: "running", TargetFPS: 30, ObservedFPS: 29.8},
			},
		})
	})
	var out, errOut bytes.Buffer
	if code := run([]string{"routing", "read", "--routing-control-socket", socket}, &out, &errOut); code != 0 {
		t.Fatalf("routing read failed: %s", errOut.String())
	}
	envelope := decodeEnvelope(t, out.Bytes())
	var summary map[string]any
	if err := json.Unmarshal(envelope.Summary, &summary); err != nil {
		t.Fatal(err)
	}
	catalog, _ := summary["catalog"].(map[string]any)
	if catalog["revision"] != "rev-7" || catalog["stream_options"].(float64) != 2 {
		t.Fatalf("catalog aggregate is wrong: %v", catalog)
	}
	if envelope.Omitted == nil || envelope.Omitted.Total != 2 || envelope.Omitted.Targets[0] != "--stream archive" {
		t.Fatalf("option catalogs are not declared: %+v", envelope.Omitted)
	}

	out.Reset()
	if code := run([]string{"routing", "read", "--routing-control-socket", socket, "--stream", "live"}, &out, &errOut); code != 0 {
		t.Fatalf("stream drill failed: %s", errOut.String())
	}
	scoped := decodeEnvelope(t, out.Bytes())
	if scoped.Omitted != nil || !strings.Contains(string(scoped.Detail), "live-balanced") {
		t.Fatalf("scoped catalog is not complete: omitted=%+v", scoped.Omitted)
	}
}

func TestStatusSummaryBoundedFieldsAndExplicitAge(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	status := fixtureStatus()
	status.Streams["live"] = videobroker.StreamStatus{
		Type: "live", SourceRef: "front", Clients: 1, Frames: 1200,
		LastFrameAt: now.Add(-2 * time.Second),
		Performance: videobroker.StreamPerformance{State: "on_target"},
	}
	summary := statusSummaryOf(status, now)
	if len(summary.Streams) != 1 || summary.Streams[0].LastFrameAgeMS != 2000 {
		t.Fatalf("stream digest is wrong: %+v", summary.Streams)
	}
	if summary.SourcesByState["degraded"] != 1 || summary.SourcesByState["running"] != 1 {
		t.Fatalf("source aggregation is wrong: %v", summary.SourcesByState)
	}
}

func fixtureStatus() videobroker.Status {
	return videobroker.Status{
		Schema: "video-broker.status.v5", ObservedAt: time.Now().UTC(), State: "degraded",
		LastError: "camera runtime attestation is incomplete",
		Sources: map[string]videobroker.SourceStatus{
			"front": {
				State: "degraded", LastError: "camera runtime attestation is incomplete",
				FrameCleanupGuard: &videobroker.FrameCleanupGuardStatus{
					IncidentID: "1-2", Reason: "provider_release_unconfirmed",
					GuardPath:   "/state/camera/frame-cleanup-guard.json",
					Remediation: "stop every capture owner and verify quiescence, then run tools/recover_capture_guard.py",
				},
			},
			"side": {State: "running"},
		},
		Streams: map[string]videobroker.StreamStatus{
			"live": {Type: "live", SourceRef: "front", Clients: 1, Frames: 1200,
				Performance: videobroker.StreamPerformance{State: "on_target"}},
		},
	}
}

func serveOnce(t *testing.T, handler func(net.Conn)) string {
	t.Helper()
	socket := filepath.Join(t.TempDir(), "fixture.sock")
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			connection, err := listener.Accept()
			if err != nil {
				return
			}
			_ = connection.SetDeadline(time.Now().Add(5 * time.Second))
			handler(connection)
			_ = connection.Close()
		}
	}()
	t.Cleanup(func() { _ = listener.Close(); <-done })
	return socket
}

func decodeEnvelope(t *testing.T, payload []byte) agentwire.Envelope {
	t.Helper()
	var envelope agentwire.Envelope
	if err := json.Unmarshal(payload, &envelope); err != nil {
		t.Fatalf("output is not an envelope: %v\n%s", err, payload)
	}
	return envelope
}
