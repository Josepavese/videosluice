package broker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestFrameCleanupGuardSurvivesRuntimeRestart(t *testing.T) {
	state := t.TempDir()
	if guard, err := loadFrameCleanupGuard(state); err != nil || guard != nil {
		t.Fatal(err, guard)
	}
	persistFrameCleanupGuard(state, "incident-7", errors.New("provider release failed"))
	if _, err := loadFrameCleanupGuard(state); !errors.Is(err, errFrameCleanupGuardActive) {
		t.Fatalf("release failure did not survive restart: %v", err)
	}
	guard, guardErr := loadFrameCleanupGuard(state)
	restarted := &videoBrokerRuntime{frameCleanupErr: guardErr, frameCleanupGuard: guard}
	if err := restarted.ensureChildLocked(context.Background()); !errors.Is(err, errFrameCleanupGuardActive) {
		t.Fatalf("restart admitted hardware behind persisted guard: %v", err)
	}
	path := frameCleanupGuardPath(state)
	if info, err := os.Stat(path); err != nil || info.Mode().Perm() != 0o640 {
		t.Fatalf("guard not durably written with restricted mode: %v %v", info, err)
	}
	if err := os.WriteFile(path, []byte("invalid"), 0o640); err != nil {
		t.Fatal(err)
	}
	if _, err := loadFrameCleanupGuard(state); err == nil {
		t.Fatal("corrupt guard was treated as a clean release")
	}
}

func TestFrameCleanupTimeoutHoldsUntilOriginalRetirementConfirms(t *testing.T) {
	state := t.TempDir()
	persistFrameCleanupGuard(state, "incident-8", context.DeadlineExceeded)
	path := filepath.Join(state, "camera", "frame-cleanup-guard.json")
	if _, err := loadFrameCleanupGuard(state); !errors.Is(err, errFrameCleanupGuardActive) {
		t.Fatalf("pending release was lost across restart: %v", err)
	}
	if err := clearPendingFrameCleanupGuard(state, "incident-8"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("confirmed release did not remove pending guard: %v", err)
	}
}

func TestCleanupCompletionCannotClearDifferentOrTerminalGuard(t *testing.T) {
	for _, scenario := range []string{"other_incident", "terminal_failure", "invalid"} {
		t.Run(scenario, func(t *testing.T) {
			state := t.TempDir()
			failure := error(context.DeadlineExceeded)
			if scenario == "terminal_failure" {
				failure = errors.New("SDK release not confirmed")
			}
			persistFrameCleanupGuard(state, "incident-9", failure)
			path := frameCleanupGuardPath(state)
			incident := "incident-9"
			if scenario == "other_incident" {
				incident = "incident-8"
			}
			if scenario == "invalid" {
				if err := os.WriteFile(path, []byte("invalid"), 0o640); err != nil {
					t.Fatal(err)
				}
			}
			before, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if err := clearPendingFrameCleanupGuard(state, incident); !errors.Is(err, errFrameCleanupGuardActive) {
				t.Fatalf("unsafe completion allowed: %v", err)
			}
			after, err := os.ReadFile(path)
			if err != nil || string(before) != string(after) {
				t.Fatalf("unrelated guard modified: %v", err)
			}
		})
	}
}

// A frame source that fails its startup cleanup must not become an
// undiscoverable no-capture state: the failing retirement itself creates the
// guard, holds admission and publishes the exact recovery contract.
func TestStartupCleanupFailureLatchesGuardAndExposesRecovery(t *testing.T) {
	state := t.TempDir()
	failure := errors.New("sdk release receipt failed")
	capture := &captureStub{epoch: 7, closeErrs: []error{failure, failure, failure}}
	rt := &videoBrokerRuntime{plan: videoBrokerPlan{StateDirectory: state}, mediaEpoch: 7}
	if err := rt.retireStartupFramesLocked(capture, captureIncidentID(7)); !errors.Is(err, failure) {
		t.Fatalf("startup cleanup failure lost: %v", err)
	}
	if capture.retired != frameCleanupRetireAttempts {
		t.Fatalf("guard latched before the bounded retry budget: %d", capture.retired)
	}
	path := frameCleanupGuardPath(state)
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("startup cleanup failure did not create the guard: %v", err)
	}
	err := rt.ensureChildLocked(context.Background())
	if !errors.Is(err, errFrameCleanupGuardActive) || !errors.Is(err, failure) {
		t.Fatalf("startup latch did not hold admission with its cause: %v", err)
	}
	if message := err.Error(); !strings.Contains(message, path) ||
		!strings.Contains(message, frameCleanupRecoveryCommand) {
		t.Fatalf("admission failure names no guard path or recovery command: %s", message)
	}
	health := rt.healthSnapshot(time.Now())
	if health.State != "degraded" || health.LastError != rt.frameCleanupErr.Error() {
		t.Fatalf("guard not visible as the health condition: %+v", health)
	}
	guard := health.FrameCleanupGuard
	if guard == nil || guard.IncidentID != captureIncidentID(7) ||
		guard.Reason != "provider_release_unconfirmed" || guard.GuardPath != path ||
		guard.BootID == "" || !strings.Contains(guard.Remediation, frameCleanupRecoveryCommand) {
		t.Fatalf("guard status is not actionable: %+v", guard)
	}
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(body)
	if guard.GuardSHA256 != hex.EncodeToString(sum[:]) {
		t.Fatalf("published guard hash does not match the recoverable file: %s", guard.GuardSHA256)
	}
	wire, err := json.Marshal(SourceStatus{State: health.State, LastError: health.LastError, FrameCleanupGuard: guard})
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"frame_cleanup_guard", `"incident_id":"` + captureIncidentID(7) + `"`,
		`"guard_path":"` + path + `"`, `"guard_sha256":"` + guard.GuardSHA256 + `"`, `"remediation":`} {
		if !strings.Contains(string(wire), key) {
			t.Fatalf("status contract does not expose %s: %s", key, wire)
		}
	}
}

// A retirement that fails transiently and then proves the hardware release
// must not latch the guard: the release receipt of the same operation is the
// proof, and the next generation may proceed.
func TestStartupCleanupTransientFailureProvesReleaseWithoutGuard(t *testing.T) {
	state := t.TempDir()
	failure := errors.New("transient release failure")
	capture := &captureStub{epoch: 7, closeErrs: []error{failure, nil}}
	rt := &videoBrokerRuntime{plan: videoBrokerPlan{StateDirectory: state}, mediaEpoch: 7}
	if err := rt.retireStartupFramesLocked(capture, captureIncidentID(7)); err != nil {
		t.Fatalf("proven release still failed: %v", err)
	}
	if capture.retired != 2 {
		t.Fatalf("bounded retry did not prove the release: %d", capture.retired)
	}
	if rt.frameCleanupErr != nil || rt.frameCleanupGuard != nil {
		t.Fatal("a proven release latched the cleanup guard")
	}
	if guard, err := loadFrameCleanupGuard(state); err != nil || guard != nil {
		t.Fatalf("proven release left a restart guard: %v", err)
	}
}

// A timed-out startup retirement is not a proven failure: it stays observable
// as the pending original operation and is never replaced by a second release
// attempt inside the bounded retry.
func TestStartupCleanupTimeoutStaysPending(t *testing.T) {
	state := t.TempDir()
	capture := &captureStub{epoch: 3, closeErr: context.DeadlineExceeded}
	rt := &videoBrokerRuntime{plan: videoBrokerPlan{StateDirectory: state}, mediaEpoch: 3}
	if err := rt.retireStartupFramesLocked(capture, captureIncidentID(3)); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("startup cleanup timeout lost: %v", err)
	}
	if capture.retired != 1 {
		t.Fatalf("timed-out retirement was retried in place: %d", capture.retired)
	}
	if rt.pendingFrameCleanup != capture {
		t.Fatal("timed-out retirement is no longer observable")
	}
	guard, err := loadFrameCleanupGuard(state)
	if err == nil || guard == nil || guard.Reason != "cleanup_pending" ||
		!strings.Contains(guard.Remediation, "pending") {
		t.Fatalf("pending guard not published with its remedy: %+v %v", guard, err)
	}
}
