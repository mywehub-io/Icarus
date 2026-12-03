// Package execspec holds the execution contract that Zeus and Elysium share: the formats both
// sides read and write. It holds no execution code; that lives in Elysium.
//
// Subpackage flatoutput is the reader of today's flat output (keys "nodeId-/path[i]"), the
// archive v1 contract. Archive v2 (phase 7) adds its own reader beside it.
package execspec
