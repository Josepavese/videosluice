package broker

import (
	"context"
	"errors"
	"fmt"

	"github.com/Josepavese/videosluice/internal/source"
)

// The admitted frame domain supplies capture identity BEFORE command building.
// Broker delivery counters are not an authority for source capture epochs.
// A failed admission returns the still-owned generation alongside the error:
// the startup cleanup path retires it and latches the cleanup guard when the
// release cannot be proven, so no caller may drop the returned owner.
func prepareCaptureFrames(ctx context.Context, factory source.FrameCaptureFactory, plan *source.BrokerMuxPlan) (source.FrameCapture, error) {
	if factory == nil {
		return nil, nil
	}
	frames, err := factory(ctx, *plan)
	if err == source.ErrFrameCaptureNotRequested && frames == nil {
		return nil, nil // explicit encoded-only plan; no frame domain was acquired
	}
	if err == nil && (frames == nil || frames.SourceEpoch() == 0) {
		err = errors.New("frame source returned no admitted generation")
	}
	if err != nil {
		return frames, fmt.Errorf("frame source prepare: %w", err)
	}
	plan.MediaEpoch = frames.SourceEpoch()
	return frames, nil
}
