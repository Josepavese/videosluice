// Package agentskill holds the single copy of the VideoSluice agent skill.
// The file SKILL.md in this directory is both the canonical skill shipped in
// the release asset and the text compiled into the tool: one source, no
// drifting copies.
package agentskill

import _ "embed"

// Text is the complete agent skill for VideoSluice.
//
//go:embed SKILL.md
var Text string

// AssetPath is the canonical path of the skill file inside the release asset.
const AssetPath = "skills/videosluice-agent/SKILL.md"
