// Package execspec holds the execution contract that Zeus and Elysium share: the formats both
// sides read and write. It holds no execution code; that lives in Elysium.
//
// Subpackage flatoutput is the reader of today's flat output (keys "nodeId-/path[i]"), the
// flat-key view every result archive (archive v2, pkg/archive) gives its readers.
package execspec
