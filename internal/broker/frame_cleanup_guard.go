package broker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/Josepavese/videosluice/internal/source"
)

const frameCleanupGuardSchema = "video-broker.frame-cleanup-guard.v1"

// frameCleanupRecoveryCommand is the supported administrative recovery entry
// point for an archived guard incident. tools/README.md documents the exact
// embedding integration contract around it.
const frameCleanupRecoveryCommand = "tools/recover_capture_guard.py"

// The bounded safe retry of one retirement operation that completed without
// proving the hardware release. A later success proves the release and must
// not latch the guard; a persistent provider failure stays an error and the
// next generation must never claim release. A timed-out retirement is not
// retried here: it stays the pending original operation.
const (
	frameCleanupRetireAttempts       = 3
	frameCleanupRetireAttemptTimeout = time.Second
	frameCleanupRetireRetryDelay     = 250 * time.Millisecond
)

type frameCleanupGuard struct {
	Schema     string    `json:"schema"`
	IncidentID string    `json:"incident_id"`
	Reason     string    `json:"reason"`
	CreatedAt  time.Time `json:"created_at"`
	BootID     string    `json:"boot_id,omitempty"`
}

// FrameCleanupGuardStatus is the machine-visible description of a held frame
// cleanup: the latch identity and evidence plus the exact remediation. The
// embedding supervisor reads it through the status contract to fail fast and
// to recover without re-deriving guard values by hand. It is present only
// while capture admission is held.
type FrameCleanupGuardStatus struct {
	IncidentID  string    `json:"incident_id"`
	Reason      string    `json:"reason"`
	GuardPath   string    `json:"guard_path"`
	GuardSHA256 string    `json:"guard_sha256,omitempty"`
	BootID      string    `json:"boot_id,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
	Remediation string    `json:"remediation"`
}

func describeFrameCleanupGuard(incidentID, reason, guardPath, guardSHA, bootID string, createdAt time.Time) *FrameCleanupGuardStatus {
	guard := &FrameCleanupGuardStatus{
		IncidentID:  incidentID,
		Reason:      reason,
		GuardPath:   guardPath,
		GuardSHA256: guardSHA,
		BootID:      bootID,
		CreatedAt:   createdAt,
	}
	guard.Remediation = frameCleanupGuardRemediation(*guard)
	return guard
}

func frameCleanupGuardRemediation(guard FrameCleanupGuardStatus) string {
	if guard.GuardPath == "" {
		return "no persisted guard: the in-memory admission hold clears at the next service restart"
	}
	previousBoot := guard.BootID
	if previousBoot == "" {
		previousBoot = "<incident-boot-id-from-retained-evidence>"
	}
	recovery := fmt.Sprintf(
		"stop every capture owner and verify quiescence, confirm a hardware power cycle into a different boot, then run %s --guard %s --incident-id %s --expected-guard-sha256 %s --previous-boot-id %s --recovery-root <administrative-root> --state-owner-uid <state-owner-uid> --owner-executable <owner-executable>... --confirm-hardware-power-cycle",
		frameCleanupRecoveryCommand, guard.GuardPath, guard.IncidentID, guard.GuardSHA256, previousBoot)
	if guard.Reason == "cleanup_pending" {
		return "the original release is still pending and can confirm without intervention; only if it never confirms, " + recovery
	}
	return recovery
}

// frameCleanupGuardError holds capture admission after an unverified hardware
// release. It wraps both the guard sentinel and the cleanup cause so callers
// can classify either without parsing the actionable message.
type frameCleanupGuardError struct {
	guard FrameCleanupGuardStatus
	cause error
}

func (err *frameCleanupGuardError) Error() string {
	message := fmt.Sprintf("frame cleanup guard active incident=%s reason=%s guard_path=%s: hardware release not verified; %s",
		err.guard.IncidentID, err.guard.Reason, err.guard.GuardPath, err.guard.Remediation)
	if err.cause != nil {
		message += "; cause=" + err.cause.Error()
	}
	return message
}

func (err *frameCleanupGuardError) Unwrap() []error {
	if err.cause == nil {
		return []error{errFrameCleanupGuardActive}
	}
	return []error{errFrameCleanupGuardActive, err.cause}
}

func (guard *FrameCleanupGuardStatus) admissionError(cause error) error {
	return &frameCleanupGuardError{guard: *guard, cause: cause}
}

func frameCleanupGuardPath(stateDirectory string) string {
	root := strings.TrimSpace(stateDirectory)
	if root == "" || !filepath.IsAbs(root) {
		return ""
	}
	return filepath.Join(root, cameraStateDirectoryName, "frame-cleanup-guard.json")
}

// LoadFrameCleanupGuard returns the machine-visible status of the persisted
// guard under a state directory, exactly as the broker applies it at startup:
// identity, evidence and the exact remediation. A non-nil error holds
// admission for an active or invalid guard.
// An unconfirmed release, including a pending join, survives a service restart.
// A terminal provider failure is not auto-cleared by process restart, boot or
// mode change; only an independently verified hardware reset may remove it.
// The returned status is present exactly when admission is held by a guard.
func LoadFrameCleanupGuard(stateDirectory string) (*FrameCleanupGuardStatus, error) {
	path := frameCleanupGuardPath(stateDirectory)
	if path == "" {
		return nil, nil
	}
	body, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("frame cleanup guard cannot be read: %w", err)
	}
	var guard frameCleanupGuard
	if json.Unmarshal(body, &guard) != nil || guard.Schema != frameCleanupGuardSchema ||
		guard.IncidentID == "" || guard.CreatedAt.IsZero() {
		return nil, errors.New("frame cleanup guard is invalid and requires operator review")
	}
	sum := sha256.Sum256(body)
	status := describeFrameCleanupGuard(guard.IncidentID, guard.Reason, path,
		hex.EncodeToString(sum[:]), guard.BootID, guard.CreatedAt)
	return status, status.admissionError(nil)
}

var errFrameCleanupGuardActive = errors.New("hardware release not verified")

// persistFrameCleanupGuard records an unverified release. The returned status
// describes the hold even when the durable write fails: admission remains held
// either way and the failure is logged for the operator.
func persistFrameCleanupGuard(stateDirectory, incidentID string, failure error) (*FrameCleanupGuardStatus, error) {
	if failure == nil {
		return nil, nil
	}
	reason := "provider_release_unconfirmed"
	if errors.Is(failure, context.DeadlineExceeded) || errors.Is(failure, context.Canceled) {
		reason = "cleanup_pending"
	}
	createdAt := time.Now().UTC()
	bootID := ""
	if boot, err := os.ReadFile("/proc/sys/kernel/random/boot_id"); err == nil {
		bootID = strings.TrimSpace(string(boot))
	}
	guard := frameCleanupGuard{Schema: frameCleanupGuardSchema, IncidentID: incidentID,
		Reason: reason, CreatedAt: createdAt, BootID: bootID}
	body, marshalErr := json.Marshal(guard)
	guardSHA := ""
	if marshalErr == nil {
		// writeCameraStateDocument terminates the document with a newline; a
		// recovery request must hash the exact file bytes.
		sum := sha256.Sum256(append(body, '\n'))
		guardSHA = hex.EncodeToString(sum[:])
	}
	status := describeFrameCleanupGuard(incidentID, reason, frameCleanupGuardPath(stateDirectory),
		guardSHA, bootID, createdAt)
	if marshalErr != nil {
		return status, marshalErr
	}
	if status.GuardPath == "" {
		return status, nil
	}
	err := writeCameraStateDocument(status.GuardPath, body)
	if err != nil {
		log.Printf("[video-broker] event=frame_cleanup_guard_persist_failed incident_id=%s path=%s err=%v action=hold_admission", incidentID, status.GuardPath, err)
	} else {
		log.Printf("[video-broker] event=frame_cleanup_guard_persisted incident_id=%s path=%s action=hold_admission", incidentID, status.GuardPath)
	}
	return status, err
}

// Only the original retirement operation's successful result can remove a
// pending guard. A terminal SDK failure has no such path in the broker.
func clearPendingFrameCleanupGuard(stateDirectory, incidentID string) error {
	path := frameCleanupGuardPath(stateDirectory)
	if path == "" {
		return nil
	}
	body, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var guard frameCleanupGuard
	if json.Unmarshal(body, &guard) != nil || guard.Schema != frameCleanupGuardSchema ||
		guard.CreatedAt.IsZero() || incidentID == "" || guard.IncidentID != incidentID ||
		guard.Reason != "cleanup_pending" {
		return fmt.Errorf("cleanup completion does not match pending guard: %w", errFrameCleanupGuardActive)
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	directory, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer directory.Close()
	return directory.Sync()
}

// retireFrameSource retires one frame-source generation. A retirement that
// completes without proving the release is retried within the bounded budget:
// a later success proves the hardware release and must not latch the cleanup
// guard, while a persistent provider failure remains an error. A timed-out
// retirement returns immediately so it stays observable as the pending
// original operation instead of being replaced by a second release attempt.
func retireFrameSource(ctx context.Context, frames source.FrameCapture) error {
	var err error
	for attempt := 1; attempt <= frameCleanupRetireAttempts; attempt++ {
		if attempt > 1 {
			time.Sleep(frameCleanupRetireRetryDelay)
		}
		cleanupCtx, cancel := context.WithTimeout(ctx, frameCleanupRetireAttemptTimeout)
		err = frames.Retire(cleanupCtx)
		cancel()
		if err == nil || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			return err
		}
	}
	return err
}

// retireStartupFramesLocked retires a frame source that never transferred
// ownership before the next admission attempt. A bounded retirement retry can
// still prove a clean release; only a persistent failure latches the guard.
func (rt *videoBrokerRuntime) retireStartupFramesLocked(frames source.FrameCapture, incidentID string) error {
	err := retireFrameSource(context.Background(), frames)
	if err != nil {
		rt.holdFrameCleanupLocked(incidentID, frames, nil, err)
	}
	return err
}

// holdFrameCleanupLocked records an unverified hardware release: capture
// admission stays held, a timed-out retirement remains observable as the
// pending original operation, and the guard survives restarts until that
// operation confirms or an independently verified hardware reset archives the
// incident.
func (rt *videoBrokerRuntime) holdFrameCleanupLocked(incidentID string, frames source.FrameCapture, join <-chan struct{}, cause error) {
	if errors.Is(cause, context.DeadlineExceeded) || errors.Is(cause, context.Canceled) {
		rt.pendingFrameCleanup = frames
		if join != nil {
			rt.pendingFrameJoin = join
		}
	}
	guard, _ := persistFrameCleanupGuard(rt.plan.StateDirectory, incidentID, cause)
	rt.frameCleanupGuard = guard
	rt.frameCleanupErr = guard.admissionError(cause)
}
