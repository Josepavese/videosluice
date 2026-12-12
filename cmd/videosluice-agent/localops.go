package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	videobroker "github.com/Josepavese/videosluice"
	"github.com/Josepavese/videosluice/agentwire"
	"github.com/Josepavese/videosluice/capability"
	"github.com/Josepavese/videosluice/config"
)

// discoverCapabilities is the product discovery entry point; tests substitute
// a deterministic probe without hardware.
var discoverCapabilities = capability.Discover

func configCheck(params map[string]string) (agentwire.Envelope, error) {
	path := params["config"]
	// config.Load applies the same absolute-path rule, defaults and validation
	// the broker applies at startup: acceptance here is startup acceptance.
	cfg, err := config.Load(path)
	if err != nil {
		return agentwire.Fail("config.check", map[string]string{"config": path},
			&agentwire.CommandError{Code: "config_invalid", Message: err.Error()})
	}
	envelope, err := agentwire.NewEnvelope("config.check", configSummaryOf(cfg))
	if err != nil {
		return agentwire.Envelope{}, err
	}
	if section := params["section"]; section != "" {
		detail, ok := configSection(cfg, section)
		if !ok {
			return agentwire.Fail("config.check", map[string]string{"config": path},
				&agentwire.CommandError{Code: "unknown_section", Message: fmt.Sprintf("unknown section %q", section),
					Detail: "valid sections: sources, streams, runtime"})
		}
		return envelope.WithDetail(detail)
	}
	return envelope.WithOmission(agentwire.Omitted{
		Reason:   "complete normalized configuration sections (summary carries digests only)",
		Total:    3,
		Shown:    0,
		Targets:  []string{"--section sources", "--section streams", "--section runtime"},
		Continue: fmt.Sprintf("%s config check --config %s --section sources", invocation, path),
	})
}

type configSummary struct {
	SchemaVersion int                  `json:"schema_version"`
	Sources       []configSourceDigest `json:"sources"`
	Streams       []configStreamDigest `json:"streams"`
	Runtime       map[string]any       `json:"runtime"`
}

type configSourceDigest struct {
	ID        string `json:"id"`
	Identity  string `json:"identity"`
	Transport string `json:"transport"`
	Format    string `json:"format"`
	Geometry  string `json:"geometry"`
	FPS       int    `json:"fps"`
}

type configStreamDigest struct {
	ID       string `json:"id"`
	Type     string `json:"type"`
	Source   string `json:"source_ref"`
	Codec    string `json:"codec,omitempty"`
	Geometry string `json:"geometry"`
	FPS      int    `json:"fps"`
}

func configSummaryOf(cfg config.Config) configSummary {
	summary := configSummary{SchemaVersion: cfg.SchemaVersion}
	for id, source := range cfg.Sources {
		summary.Sources = append(summary.Sources, configSourceDigest{
			ID: id, Identity: source.Identity, Transport: source.Transport, Format: source.Format,
			Geometry: fmt.Sprintf("%dx%d", source.Width, source.Height), FPS: source.FPS,
		})
	}
	sort.Slice(summary.Sources, func(i, j int) bool { return summary.Sources[i].ID < summary.Sources[j].ID })
	for id, stream := range cfg.Streams {
		summary.Streams = append(summary.Streams, configStreamDigest{
			ID: id, Type: stream.Type, Source: stream.SourceRef, Codec: stream.Codec,
			Geometry: fmt.Sprintf("%dx%d", stream.Width, stream.Height), FPS: stream.FPS,
		})
	}
	sort.Slice(summary.Streams, func(i, j int) bool { return summary.Streams[i].ID < summary.Streams[j].ID })
	summary.Runtime = map[string]any{
		"frame_watchdog_seconds": cfg.Runtime.FrameWatchdogSeconds,
		"live_write_timeout_ms":  cfg.Runtime.LiveWriteTimeoutMS,
		"state_directory":        cfg.Runtime.StateDirectory,
		"runtime_directory":      cfg.Runtime.RuntimeDirectory,
		"engine_directory":       cfg.Runtime.EngineDirectory,
		"status_socket":          cfg.Runtime.Status.Socket,
		"status_interval_sec":    cfg.Runtime.Status.Interval,
		"governor": map[string]any{
			"enabled": cfg.Runtime.Governor.Enabled, "poll_seconds": cfg.Runtime.Governor.PollSeconds,
			"thermal_soft_c": cfg.Runtime.Governor.ThermalSoftC, "thermal_hard_c": cfg.Runtime.Governor.ThermalHardC,
			"bpu_threshold_percent": cfg.Runtime.Governor.BPUThreshold,
		},
	}
	return summary
}

func configSection(cfg config.Config, section string) (any, bool) {
	switch section {
	case "sources":
		return cfg.Sources, true
	case "streams":
		return cfg.Streams, true
	case "runtime":
		return cfg.Runtime, true
	}
	return nil, false
}

func capabilitiesDiscover(params map[string]string) (agentwire.Envelope, error) {
	timeout := 8 * time.Second
	if raw := params["probe-timeout"]; raw != "" {
		parsed, err := time.ParseDuration(raw)
		if err != nil || parsed <= 0 {
			return agentwire.Fail("capabilities.discover", nil,
				&agentwire.CommandError{Code: "invalid_parameter", Message: fmt.Sprintf("probe-timeout %q is not a positive duration", raw)})
		}
		if parsed > 60*time.Second {
			return agentwire.Fail("capabilities.discover", nil,
				&agentwire.CommandError{Code: "invalid_parameter", Message: "probe-timeout above 60s is refused"})
		}
		timeout = parsed
	}
	inventory := discoverCapabilities(context.Background(), capability.DiscoverOptions{
		EngineDirectory: capability.ResolveEngineDirectory(params["engine-directory"]),
		ProbeTimeout:    timeout,
	})
	envelope, err := agentwire.NewEnvelope("capabilities.discover", discoverySummaryOf(inventory))
	if err != nil {
		return agentwire.Envelope{}, err
	}
	if component := params["component"]; component != "" {
		for _, record := range inventory.Components {
			if record.ID == component {
				return envelope.WithDetail(record)
			}
		}
		ids := make([]string, 0, len(inventory.Components))
		for _, record := range inventory.Components {
			ids = append(ids, record.ID)
		}
		return agentwire.Fail("capabilities.discover", map[string]string{"component": component},
			&agentwire.CommandError{Code: "unknown_component", Message: fmt.Sprintf("unknown component %q", component),
				Detail: "valid IDs: " + strings.Join(ids, ", ")})
	}
	if len(inventory.Components) > 0 {
		targets := make([]string, 0, len(inventory.Components))
		for _, record := range inventory.Components {
			targets = append(targets, "--component "+record.ID)
		}
		envelope, err = envelope.WithOmission(agentwire.Omitted{
			Reason:   "complete component records (summary carries digests only)",
			Total:    len(targets),
			Shown:    0,
			Targets:  targets,
			Continue: fmt.Sprintf("%s capabilities discover --component %s", invocation, inventory.Components[0].ID),
		})
		if err != nil {
			return agentwire.Envelope{}, err
		}
	}
	return envelope, nil
}

type discoverySummary struct {
	Schema       string            `json:"schema"`
	DiscoveredAt time.Time         `json:"discovered_at"`
	Components   []discoveryDigest `json:"components"`
	Counts       map[string]int    `json:"counts"`
}

type discoveryDigest struct {
	ID        string `json:"id"`
	Backend   string `json:"backend"`
	Hardware  bool   `json:"hardware"`
	Available bool   `json:"available"`
	State     string `json:"state"`
}

func discoverySummaryOf(inventory capability.Inventory) discoverySummary {
	summary := discoverySummary{Schema: inventory.Schema, DiscoveredAt: inventory.DiscoveredAt,
		Counts: map[string]int{"total": len(inventory.Components), "available": 0, "hardware": 0}}
	for _, record := range inventory.Components {
		summary.Components = append(summary.Components, discoveryDigest{
			ID: record.ID, Backend: record.Backend, Hardware: record.Hardware,
			Available: record.Available, State: record.State,
		})
		if record.Available {
			summary.Counts["available"]++
		}
		if record.Hardware {
			summary.Counts["hardware"]++
		}
	}
	sort.Slice(summary.Components, func(i, j int) bool { return summary.Components[i].ID < summary.Components[j].ID })
	return summary
}

func guardInspect(params map[string]string) (agentwire.Envelope, error) {
	stateDirectory := params["state-directory"]
	guard, err := videobroker.LoadFrameCleanupGuard(stateDirectory)
	if guard == nil && err != nil {
		return agentwire.Fail("guard.inspect", map[string]string{"state_directory": stateDirectory},
			&agentwire.CommandError{Code: "guard_invalid", Message: err.Error()})
	}
	summary := map[string]any{"active": guard != nil, "guard": guard}
	// An inspection of a latched guard is a successful inspection: the latch
	// is the product state, and the envelope carries it complete.
	return agentwire.NewEnvelope("guard.inspect", summary)
}

func installInspect(params map[string]string) (agentwire.Envelope, error) {
	home := params["home"]
	if home == "" {
		home = defaultPALHome()
	}
	if !filepath.IsAbs(home) {
		return agentwire.Fail("install.inspect", map[string]string{"home": home},
			&agentwire.CommandError{Code: "invalid_parameter", Message: "home must be absolute"})
	}
	releaseDir := filepath.Join(home, "current")
	manifest, err := readReleaseManifest(releaseDir)
	if err != nil {
		return agentwire.Fail("install.inspect", map[string]string{"home": home},
			&agentwire.CommandError{Code: "install_unavailable", Message: err.Error()})
	}
	summary := installSummaryOf(home, releaseDir, manifest)
	envelope, err := agentwire.NewEnvelope("install.inspect", summary)
	if err != nil {
		return agentwire.Envelope{}, err
	}
	if params["verify"] == "true" {
		verified, mismatches := verifyReleasePayload(releaseDir, manifest)
		summary.Verification = &verifyDigest{Verified: verified, Mismatched: len(mismatches)}
		envelope, err = agentwire.NewEnvelope("install.inspect", summary)
		if err != nil {
			return agentwire.Envelope{}, err
		}
		shown := mismatches
		if len(shown) > 8 {
			shown = shown[:8]
		}
		if len(mismatches) > 0 {
			envelope, err = envelope.WithDetail(map[string]any{"mismatches": shown})
			if err != nil {
				return agentwire.Envelope{}, err
			}
		}
		if len(mismatches) > len(shown) {
			targets := make([]string, 0, len(mismatches)-len(shown))
			for _, mismatch := range mismatches[len(shown):] {
				targets = append(targets, mismatch.Path)
			}
			envelope, err = envelope.WithOmission(agentwire.Omitted{
				Reason: "payload mismatches beyond the reported list", Total: len(mismatches), Shown: len(shown),
				Targets: targets, Continue: fmt.Sprintf("%s install inspect --home %s --verify", invocation, home),
			})
			if err != nil {
				return agentwire.Envelope{}, err
			}
		}
		return envelope, nil
	}
	if params["files"] == "true" {
		return envelope.WithDetail(map[string]any{"files": manifest.Files})
	}
	if len(manifest.Files) > 0 {
		return envelope.WithOmission(agentwire.Omitted{
			Reason:   "complete payload file manifest (summary carries counts only)",
			Total:    len(manifest.Files),
			Shown:    0,
			Continue: fmt.Sprintf("%s install inspect --home %s --files", invocation, home),
		})
	}
	return envelope, nil
}

type releaseManifest struct {
	Schema       string            `json:"schema"`
	Version      string            `json:"version"`
	SourceCommit string            `json:"source_commit"`
	OS           string            `json:"os"`
	Arch         string            `json:"arch"`
	Variant      string            `json:"variant"`
	Files        map[string]string `json:"files"`
}

type installSummary struct {
	Release      map[string]any `json:"release"`
	Install      map[string]any `json:"install"`
	Verification *verifyDigest  `json:"verification,omitempty"`
}

type verifyDigest struct {
	Verified   int `json:"verified"`
	Mismatched int `json:"mismatched"`
}

type payloadMismatch struct {
	Path   string `json:"path"`
	Reason string `json:"reason"`
}

func installSummaryOf(home, releaseDir string, manifest releaseManifest) installSummary {
	bytes := int64(0)
	for path := range manifest.Files {
		if info, err := os.Stat(filepath.Join(releaseDir, filepath.FromSlash(path))); err == nil {
			bytes += info.Size()
		}
	}
	return installSummary{
		Release: map[string]any{
			"schema": manifest.Schema, "version": manifest.Version, "source_commit": manifest.SourceCommit,
			"os": manifest.OS, "arch": manifest.Arch, "variant": manifest.Variant, "files": len(manifest.Files),
		},
		Install: map[string]any{"home": home, "current": releaseDir, "payload_bytes": bytes},
	}
}

func readReleaseManifest(releaseDir string) (releaseManifest, error) {
	body, err := os.ReadFile(filepath.Join(releaseDir, "release.json"))
	if err != nil {
		return releaseManifest{}, fmt.Errorf("installed release manifest at %s: %w", releaseDir, err)
	}
	var manifest releaseManifest
	if err := json.Unmarshal(body, &manifest); err != nil {
		return releaseManifest{}, fmt.Errorf("installed release manifest at %s is invalid: %w", releaseDir, err)
	}
	if manifest.Schema != "videosluice.release.v1" {
		return releaseManifest{}, fmt.Errorf("installed release manifest schema %q, expected videosluice.release.v1", manifest.Schema)
	}
	return manifest, nil
}

func verifyReleasePayload(releaseDir string, manifest releaseManifest) (int, []payloadMismatch) {
	verified := 0
	mismatches := []payloadMismatch{}
	for path, expected := range manifest.Files {
		body, err := os.ReadFile(filepath.Join(releaseDir, filepath.FromSlash(path)))
		if err != nil {
			mismatches = append(mismatches, payloadMismatch{Path: path, Reason: "missing"})
			continue
		}
		sum := sha256.Sum256(body)
		if hex.EncodeToString(sum[:]) != expected {
			mismatches = append(mismatches, payloadMismatch{Path: path, Reason: "digest_mismatch"})
			continue
		}
		verified++
	}
	sort.Slice(mismatches, func(i, j int) bool { return mismatches[i].Path < mismatches[j].Path })
	return verified, mismatches
}

func defaultPALHome() string {
	if home := strings.TrimSpace(os.Getenv("VIDEOSLUICE_HOME")); home != "" {
		return home
	}
	if base := strings.TrimSpace(os.Getenv("XDG_DATA_HOME")); base != "" {
		return filepath.Join(base, "videosluice")
	}
	if home, err := os.UserHomeDir(); err == nil {
		return filepath.Join(home, ".local", "share", "videosluice")
	}
	return ""
}
