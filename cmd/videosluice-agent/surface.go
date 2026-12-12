package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"sort"
	"strings"
	"time"

	videobroker "github.com/Josepavese/videosluice"
	"github.com/Josepavese/videosluice/agentwire"
	"github.com/Josepavese/videosluice/routing"
)

const socketExchangeTimeout = 5 * time.Second

// execute binds one registry capability to its implementation over the
// product's public contracts. Implementations never reach into internals:
// the status socket and the routing control socket are the same machine
// surfaces the embedding supervisor and operators use.
func execute(name string, params map[string]string) (agentwire.Envelope, error) {
	switch name {
	case "status.get":
		return statusGet(params)
	case "routing.read":
		return routingRead(params)
	case "routing.preview":
		return routingPreview(params)
	case "routing.apply":
		return routingApply(params)
	case "routing.rollback":
		return routingRollback(params)
	case "routing.progress":
		return routingProgress(params)
	case "config.check":
		return configCheck(params)
	case "capabilities.discover":
		return capabilitiesDiscover(params)
	case "guard.inspect":
		return guardInspect(params)
	case "install.inspect":
		return installInspect(params)
	default:
		return agentwire.Envelope{}, fmt.Errorf("capability %s has no implementation", name)
	}
}

func statusGet(params map[string]string) (agentwire.Envelope, error) {
	socket, err := absoluteSocketPath(params["status-socket"])
	if err != nil {
		return agentwire.Envelope{}, err
	}
	status, err := readStatus(socket)
	if err != nil {
		return agentwire.Fail("status.get", map[string]string{"status_socket": socket},
			&agentwire.CommandError{Code: "status_unavailable", Message: err.Error()})
	}
	envelope, err := agentwire.NewEnvelope("status.get", summarizeStatus(status))
	if err != nil {
		return agentwire.Envelope{}, err
	}
	if source := params["source"]; source != "" {
		record, ok := status.Sources[source]
		if !ok {
			return agentwire.Fail("status.get", map[string]string{"status_socket": socket},
				&agentwire.CommandError{Code: "unknown_source", Message: fmt.Sprintf("unknown source %q", source),
					Detail: "valid IDs: " + strings.Join(sortedKeys(status.Sources), ", ")})
		}
		return envelope.WithDetail(record)
	}
	if stream := params["stream"]; stream != "" {
		record, ok := status.Streams[stream]
		if !ok {
			return agentwire.Fail("status.get", map[string]string{"status_socket": socket},
				&agentwire.CommandError{Code: "unknown_stream", Message: fmt.Sprintf("unknown stream %q", stream),
					Detail: "valid IDs: " + strings.Join(sortedKeys(status.Streams), ", ")})
		}
		return envelope.WithDetail(record)
	}
	// The aggregate carries digests only: declare every complete record the
	// response does not carry, with the exact identifiers and command.
	total := len(status.Sources) + len(status.Streams)
	if total > 0 {
		prefixed := make([]string, 0, total)
		for _, id := range sortedKeys(status.Sources) {
			prefixed = append(prefixed, "--source "+id)
		}
		for _, id := range sortedKeys(status.Streams) {
			prefixed = append(prefixed, "--stream "+id)
		}
		envelope, err = envelope.WithOmission(agentwire.Omitted{
			Reason:   "complete source and stream status records (summary carries digests only)",
			Total:    total,
			Shown:    0,
			Targets:  prefixed,
			Continue: fmt.Sprintf("%s status get --status-socket %s %s", invocation, socket, prefixed[0]),
		})
		if err != nil {
			return agentwire.Envelope{}, err
		}
	}
	return envelope, nil
}

type statusSummary struct {
	State             string                               `json:"state"`
	ObservedAt        time.Time                            `json:"observed_at"`
	LastError         string                               `json:"last_error,omitempty"`
	Sources           []sourceDigest                       `json:"sources"`
	SourcesByState    map[string]int                       `json:"sources_by_state"`
	Streams           []streamDigest                       `json:"streams"`
	FrameCleanupGuard *videobroker.FrameCleanupGuardStatus `json:"frame_cleanup_guard"`
	Attention         []string                             `json:"attention"`
}

type sourceDigest struct {
	ID    string `json:"id"`
	State string `json:"state"`
}

type streamDigest struct {
	ID             string `json:"id"`
	Type           string `json:"type"`
	Clients        int    `json:"clients"`
	Frames         uint64 `json:"frames"`
	Drops          uint64 `json:"drops"`
	Disconnects    uint64 `json:"disconnects"`
	LastFrameAgeMS int64  `json:"last_frame_age_ms,omitempty"`
	Performance    string `json:"performance"`
}

func statusSummaryOf(status videobroker.Status, now time.Time) statusSummary {
	summary := statusSummary{
		State:          status.State,
		ObservedAt:     status.ObservedAt,
		LastError:      status.LastError,
		SourcesByState: map[string]int{},
		Attention:      []string{},
	}
	for id, source := range status.Sources {
		summary.Sources = append(summary.Sources, sourceDigest{ID: id, State: source.State})
		summary.SourcesByState[source.State]++
		if source.State != "running" {
			summary.Attention = append(summary.Attention, fmt.Sprintf("source %s is %s", id, source.State))
		}
		if source.FrameCleanupGuard != nil {
			guard := *source.FrameCleanupGuard
			summary.FrameCleanupGuard = &guard
			summary.Attention = append(summary.Attention,
				fmt.Sprintf("frame cleanup guard active incident=%s: %s", guard.IncidentID, guard.Remediation))
		}
	}
	for id, stream := range status.Streams {
		digest := streamDigest{
			ID: id, Type: stream.Type, Clients: stream.Clients, Frames: stream.Frames,
			Drops: stream.Drops, Disconnects: stream.Disconnects,
			Performance: stream.Performance.State,
		}
		if !stream.LastFrameAt.IsZero() {
			digest.LastFrameAgeMS = now.Sub(stream.LastFrameAt).Milliseconds()
		}
		summary.Streams = append(summary.Streams, digest)
	}
	sort.Slice(summary.Sources, func(i, j int) bool { return summary.Sources[i].ID < summary.Sources[j].ID })
	sort.Slice(summary.Streams, func(i, j int) bool { return summary.Streams[i].ID < summary.Streams[j].ID })
	sort.Strings(summary.Attention)
	return summary
}

func summarizeStatus(status videobroker.Status) statusSummary {
	return statusSummaryOf(status, time.Now())
}

func readStatus(socket string) (videobroker.Status, error) {
	response, err := exchangeSocket(socket, nil)
	if err != nil {
		return videobroker.Status{}, fmt.Errorf("status socket %s: %w", socket, err)
	}
	var status videobroker.Status
	if err := json.Unmarshal(response, &status); err != nil {
		return videobroker.Status{}, fmt.Errorf("status socket %s returned an invalid %s document: %w",
			socket, status.Schema, err)
	}
	if status.Schema != "video-broker.status.v5" {
		return videobroker.Status{}, fmt.Errorf("status socket %s returned schema %q, expected video-broker.status.v5",
			socket, status.Schema)
	}
	return status, nil
}

func routingRead(params map[string]string) (agentwire.Envelope, error) {
	socket, err := absoluteSocketPath(params["routing-control-socket"])
	if err != nil {
		return agentwire.Envelope{}, err
	}
	response, err := routingExchange(socket, routing.ControlRequest{
		Schema: routing.ControlSchema, RequestID: "videosluice-agent-read", Action: routing.ControlActionRead,
	})
	if err != nil {
		return agentwire.Fail("routing.read", map[string]string{"routing_control_socket": socket},
			&agentwire.CommandError{Code: "routing_unavailable", Message: err.Error()})
	}
	if !response.OK {
		message := "routing read refused"
		detail := ""
		if response.Error != nil {
			message = response.Error.Message
			detail = fmt.Sprintf("code=%s phase=%s", response.Error.Code, response.Error.Phase)
		}
		return agentwire.Fail("routing.read", map[string]string{"routing_control_socket": socket},
			&agentwire.CommandError{Code: "routing_refused", Message: message, Detail: detail})
	}
	envelope, err := agentwire.NewEnvelope("routing.read", routingSummaryOf(response))
	if err != nil {
		return agentwire.Envelope{}, err
	}
	if stream := params["stream"]; stream != "" {
		if response.Catalog == nil {
			return agentwire.Fail("routing.read", map[string]string{"routing_control_socket": socket},
				&agentwire.CommandError{Code: "no_catalog", Message: "the control response carries no catalog"})
		}
		options, ok := response.Catalog.Streams[stream]
		if !ok {
			return agentwire.Fail("routing.read", map[string]string{"routing_control_socket": socket},
				&agentwire.CommandError{Code: "unknown_stream", Message: fmt.Sprintf("unknown stream %q", stream),
					Detail: "valid IDs: " + strings.Join(sortedKeys(response.Catalog.Streams), ", ")})
		}
		return envelope.WithDetail(map[string]any{"stream": stream, "catalog": options, "runtime": response.Runtime[stream]})
	}
	if response.Catalog != nil && len(response.Catalog.Streams) > 0 {
		targets := make([]string, 0, len(response.Catalog.Streams))
		for _, id := range sortedKeys(response.Catalog.Streams) {
			targets = append(targets, "--stream "+id)
		}
		envelope, err = envelope.WithOmission(agentwire.Omitted{
			Reason:   "complete stream option catalogs (summary carries counts only)",
			Total:    len(targets),
			Shown:    0,
			Targets:  targets,
			Continue: fmt.Sprintf("%s routing read --routing-control-socket %s %s", invocation, socket, targets[0]),
		})
		if err != nil {
			return agentwire.Envelope{}, err
		}
	}
	return envelope, nil
}

type routingSummary struct {
	Catalog map[string]any  `json:"catalog"`
	Plan    map[string]any  `json:"plan"`
	Runtime []runtimeDigest `json:"runtime"`
}

type runtimeDigest struct {
	Stream      string  `json:"stream"`
	SourceRef   string  `json:"source_ref"`
	Generation  uint64  `json:"generation"`
	Available   bool    `json:"available"`
	State       string  `json:"state"`
	TargetFPS   int     `json:"target_fps"`
	ObservedFPS float64 `json:"observed_fps"`
}

func routingSummaryOf(response routing.ControlResponse) routingSummary {
	summary := routingSummary{Catalog: map[string]any{}, Plan: map[string]any{}, Runtime: []runtimeDigest{}}
	if response.Catalog != nil {
		options := 0
		for _, stream := range response.Catalog.Streams {
			options += len(stream.Options)
		}
		summary.Catalog = map[string]any{
			"revision":       response.Catalog.Revision,
			"sources":        len(response.Catalog.Sources),
			"streams":        len(response.Catalog.Streams),
			"stream_options": options,
		}
	}
	if response.Plan != nil {
		summary.Plan = map[string]any{
			"revision":         response.Plan.Revision,
			"catalog_revision": response.Plan.CatalogRevision,
			"selections":       response.Plan.Selections,
		}
	}
	for stream, runtime := range response.Runtime {
		summary.Runtime = append(summary.Runtime, runtimeDigest{
			Stream: stream, SourceRef: runtime.SourceRef, Generation: runtime.Generation,
			Available: runtime.Available, State: runtime.State, TargetFPS: runtime.TargetFPS,
			ObservedFPS: runtime.ObservedFPS,
		})
	}
	sort.Slice(summary.Runtime, func(i, j int) bool { return summary.Runtime[i].Stream < summary.Runtime[j].Stream })
	return summary
}

func routingExchange(socket string, request routing.ControlRequest) (routing.ControlResponse, error) {
	payload, err := json.Marshal(request)
	if err != nil {
		return routing.ControlResponse{}, err
	}
	response, err := exchangeSocket(socket, payload)
	if err != nil {
		return routing.ControlResponse{}, fmt.Errorf("routing control socket %s: %w", socket, err)
	}
	var decoded routing.ControlResponse
	if err := json.Unmarshal(response, &decoded); err != nil {
		return routing.ControlResponse{}, fmt.Errorf("routing control socket %s returned an invalid document: %w", socket, err)
	}
	return decoded, nil
}

// exchangeSocket performs one bounded request/response over a unix socket.
// With no request payload it reads the socket's single document.
func exchangeSocket(socket string, request []byte) ([]byte, error) {
	connection, err := net.DialTimeout("unix", socket, socketExchangeTimeout)
	if err != nil {
		return nil, err
	}
	defer connection.Close()
	if err := connection.SetDeadline(time.Now().Add(socketExchangeTimeout)); err != nil {
		return nil, err
	}
	if request != nil {
		if _, err := connection.Write(append(request, '\n')); err != nil {
			return nil, err
		}
	}
	line, err := bufio.NewReader(connection).ReadBytes('\n')
	if len(line) == 0 {
		if err == nil {
			err = io.ErrUnexpectedEOF
		}
		return nil, err
	}
	// A single-document socket may close without a trailing newline.
	return line, nil
}

func absoluteSocketPath(path string) (string, error) {
	if path == "" {
		return "", errors.New("socket path is required")
	}
	if !filepath.IsAbs(path) {
		return "", fmt.Errorf("socket path %q must be absolute", path)
	}
	return path, nil
}

func sortedKeys[T any](values map[string]T) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}
