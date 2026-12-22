// Package flatoutput reads the flat output format (keys "<nodeId>-/<path>", "[i]" per
// iteration level) back into one node's nested output. Shared by Zeus (event values) and Elysium
// (prior segment outputs). Moved from pkg/resolver unchanged.
package flatoutput

import "strings"

// PriorOutputsFromFlat converts flat output (keys like "nodeId-/path") into
// per-node outputs map[nodeID]output so a downstream segment's subflow can seed its store and reference
// prior segment node IDs in field mappings.
func PriorOutputsFromFlat(flat map[string]interface{}) map[string]map[string]interface{} {
	if len(flat) == 0 {
		return nil
	}
	seen := make(map[string]bool)
	for k := range flat {
		if idx := strings.Index(k, "-/"); idx > 0 {
			seen[k[:idx]] = true
		}
	}
	if len(seen) == 0 {
		return nil
	}
	out := make(map[string]map[string]interface{}, len(seen))
	for nodeID := range seen {
		out[nodeID] = ExtractNodeData(flat, nodeID)
	}
	return out
}

// MaxArrayIndex is the largest array index a flat key may name. The reader allocates the array up to
// the index, so an index above it (or one with more digits than an int holds) is skipped like any other
// malformed index rather than allocating that much or panicking: ten million positions, far above any
// list the engine writes, and at most 160 MB for one array of interface values.
const MaxArrayIndex = 10_000_000

// parseIndex reads the digits between "[" and "]" of a flat key. It reports false for a non-digit, or
// for a value above MaxArrayIndex, stopping before the value can overflow. No digits read as 0, as the
// reader has always taken "[]".
func parseIndex(digits string) (int, bool) {
	index := 0
	for i := 0; i < len(digits); i++ {
		c := digits[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		index = index*10 + int(c-'0')
		if index > MaxArrayIndex {
			return 0, false
		}
	}
	return index, true
}

// FiredKey is the output key under which Elysium records the ports a node fired.
const FiredKey = "@fired"

// ExtractNodeData extracts and restructures data from flat output format.
// Converts flattened keys like "nodeId-/path" or "nodeId-/path[0]" to nested structure.
// When the only key for the node is "nodeId-/" (root key, path ""), returns that value as the node data
// (map as-is, or wrapped as map[""] for arrays) so stage-object and similar single-blob outputs are correct.
func ExtractNodeData(flatOutput map[string]interface{}, nodeID string) map[string]interface{} {
	// Root key "nodeId-/" (path "") holds the whole payload for single-output nodes (e.g. stage object).
	var rootValue interface{}
	// The node's fired set ("nodeId-/@fired", written by Elysium) sits beside the root key without making
	// it one of many: it is the engine's record of the ports the node fired, not a field.
	var firedSet interface{}
	hasFired := false

	// First pass: count the node's keys and find array sizes to pre-allocate
	var arraySizes map[string]int
	fields := 0

	for key, value := range flatOutput {
		pathWithIndex, ok := nodePath(key, nodeID)
		if !ok {
			continue
		}
		if pathWithIndex == "" {
			rootValue = value
			continue
		}
		if pathWithIndex == FiredKey {
			firedSet, hasFired = value, true
			continue
		}
		fields++

		// Detect array fields and track max index for pre-allocation
		bracketIdx := strings.IndexByte(pathWithIndex, '[')
		if bracketIdx <= 0 {
			continue
		}
		digits, _, closed := strings.Cut(pathWithIndex[bracketIdx+1:], "]")
		if !closed {
			continue
		}
		fieldName := pathWithIndex[:bracketIdx]
		if index, ok := parseIndex(digits); ok && index+1 > arraySizes[fieldName] {
			if arraySizes == nil {
				arraySizes = make(map[string]int)
			}
			arraySizes[fieldName] = index + 1
		}
	}

	// Only root key "nodeId-/": return payload as node data (map as-is, or under "" for array/scalar).
	if rootValue != nil && fields == 0 {
		out := map[string]interface{}{"": rootValue}
		if m, ok := rootValue.(map[string]interface{}); ok {
			out = m
		}
		if hasFired {
			cp := make(map[string]interface{}, len(out)+1)
			for k, v := range out {
				cp[k] = v
			}
			cp[FiredKey] = firedSet
			out = cp
		}
		return out
	}
	result := make(map[string]interface{})
	if hasFired {
		result[FiredKey] = firedSet
	}
	if fields == 0 {
		return result
	}

	// Pre-allocate arrays to avoid O(n²) resizing
	for fieldName, size := range arraySizes {
		result[fieldName] = make([]interface{}, size)
	}

	// Second pass: set values using pre-allocated arrays
	for key, value := range flatOutput {
		if path, ok := nodePath(key, nodeID); ok && path != FiredKey {
			setValueWithIndices(result, path, value)
		}
	}

	return result
}

// nodePath is what follows "nodeId-/" in one of the node's flat keys. ok is false for another key.
func nodePath(key, nodeID string) (path string, ok bool) {
	if len(key) < len(nodeID)+2 || key[len(nodeID)] != '-' || key[len(nodeID)+1] != '/' || key[:len(nodeID)] != nodeID {
		return "", false
	}
	return key[len(nodeID)+2:], true
}

// setValueWithIndices sets a value in a nested structure, handling array indices.
// Path format: "/data[0]/field" or "/field[0]" or "/field"
func setValueWithIndices(result map[string]interface{}, path string, value interface{}) {
	path = strings.TrimPrefix(path, "/")
	if path == "" {
		return
	}

	// No length cap: a path of any length is a real field (a 1,000-character key is valid JSON). Recursion
	// cannot run away: each recursive call below takes "name[i]" (at least 3 bytes) off the front of the
	// path, so the depth is at most len(path)/3 — the nesting the flattener already walked to build it.
	// Find the first [index] notation
	bracketIdx := strings.IndexByte(path, '[')

	if bracketIdx < 0 {
		// No index - simple nested path
		setNestedValue(result, path, value)
		return
	}

	// Safety: field name before bracket should not be empty
	if bracketIdx == 0 {
		return
	}

	// Extract the field name before the index
	fieldName := path[:bracketIdx]

	// Find the closing ]
	digits, remainingPath, closed := strings.Cut(path[bracketIdx+1:], "]")
	if !closed {
		// Malformed - skip
		return
	}

	index, ok := parseIndex(digits)
	if !ok {
		return // a malformed or out-of-range index: the key is skipped
	}

	// Get or create the array
	if result[fieldName] == nil {
		// Array wasn't pre-allocated, create it now (shouldn't happen often)
		result[fieldName] = make([]interface{}, index+1)
	}
	arr, ok := result[fieldName].([]interface{})
	if !ok {
		// Type conflict - overwrite
		result[fieldName] = make([]interface{}, index+1)
		arr = result[fieldName].([]interface{})
	}

	// Ensure array is large enough (only needed if pre-allocation missed this case)
	if index >= len(arr) {
		newArr := make([]interface{}, index+1)
		copy(newArr, arr)
		arr = newArr
		result[fieldName] = arr
	}

	// Check if there's more path after the index
	remainingPath = strings.TrimPrefix(remainingPath, "/")

	if remainingPath == "" {
		// No more path - set value directly
		arr[index] = value
		return
	}

	// Path like "data[0]/Actual_Termination_Date[0]" leaves remainingPath "Actual_Termination_Date[0]".
	// When that is a single segment "FieldName[index]" (redundant row index), set scalar on the item at arr[index].
	if strings.IndexByte(remainingPath, '/') < 0 {
		if idx := strings.Index(remainingPath, "["); idx > 0 {
			suffix := remainingPath[idx:]
			if len(suffix) >= 3 && suffix[len(suffix)-1] == ']' {
				// Ensure item at arr[index] is a map, then set scalar field on it
				if arr[index] == nil {
					arr[index] = make(map[string]interface{})
				}
				itemMap, ok := arr[index].(map[string]interface{})
				if !ok {
					itemMap = make(map[string]interface{})
					arr[index] = itemMap
				}
				itemMap[remainingPath[:idx]] = value
				return
			}
		}
	}

	// More path - recurse into object at this index
	if arr[index] == nil {
		arr[index] = make(map[string]interface{})
	}
	itemMap, ok := arr[index].(map[string]interface{})
	if !ok {
		itemMap = make(map[string]interface{})
		arr[index] = itemMap
	}
	setValueWithIndices(itemMap, remainingPath, value)
}

// setNestedValue sets a value in a nested map structure using a path like "payload" or "data/field",
// skipping empty steps. Creates intermediate maps as needed.
func setNestedValue(m map[string]interface{}, path string, value interface{}) {
	current := m
	for more := true; more; {
		var part string
		part, path, more = strings.Cut(path, "/")
		if part == "" {
			continue
		}
		if !more {
			// Last part - set the value
			current[part] = value
			return
		}
		// Intermediate part - descend into its map, making one if there is none or if the existing value
		// is not a map (a path conflict)
		next, ok := current[part].(map[string]interface{})
		if !ok || next == nil {
			next = make(map[string]interface{})
			current[part] = next
		}
		current = next
	}
}
