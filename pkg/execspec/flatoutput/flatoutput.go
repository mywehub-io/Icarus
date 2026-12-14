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
	result := make(map[string]interface{})
	prefix := nodeID + "-/"

	// Root key "nodeId-/" (path "") holds the whole payload for single-output nodes (e.g. stage object).
	var rootValue interface{}
	// The node's fired set ("nodeId-/@fired", written by Elysium) sits beside the root key without making
	// it one of many: it is the engine's record of the ports the node fired, not a field.
	var firedSet interface{}
	hasFired := false

	// First pass: collect all keys and determine array sizes to pre-allocate
	arraySizes := make(map[string]int)
	keysToProcess := make([]struct {
		path  string
		value interface{}
	}, 0, len(flatOutput)/2)

	for key, value := range flatOutput {
		if !strings.HasPrefix(key, prefix) {
			continue
		}

		pathWithIndex := key[len(prefix):]
		if pathWithIndex == "" {
			rootValue = value
			continue
		}
		if pathWithIndex == FiredKey {
			firedSet, hasFired = value, true
			continue
		}

		keysToProcess = append(keysToProcess, struct {
			path  string
			value interface{}
		}{pathWithIndex, value})

		// Detect array fields and track max index for pre-allocation (optimized)
		bracketIdx := -1
		for i := 0; i < len(pathWithIndex); i++ {
			if pathWithIndex[i] == '[' {
				bracketIdx = i
				break
			}
		}
		if bracketIdx > 0 {
			fieldName := pathWithIndex[:bracketIdx]
			// Find closing bracket
			closeBracketIdx := -1
			for i := bracketIdx + 1; i < len(pathWithIndex); i++ {
				if pathWithIndex[i] == ']' {
					closeBracketIdx = i
					break
				}
			}
			if closeBracketIdx > bracketIdx {
				if index, ok := parseIndex(pathWithIndex[bracketIdx+1 : closeBracketIdx]); ok && index+1 > arraySizes[fieldName] {
					arraySizes[fieldName] = index + 1
				}
			}
		}
	}

	// Only root key "nodeId-/": return payload as node data (map as-is, or under "" for array/scalar).
	if rootValue != nil && len(keysToProcess) == 0 {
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
	if hasFired {
		result[FiredKey] = firedSet
	}

	// Pre-allocate arrays to avoid O(n²) resizing
	for fieldName, size := range arraySizes {
		result[fieldName] = make([]interface{}, size)
	}

	// Second pass: set values using pre-allocated arrays
	for _, item := range keysToProcess {
		setValueWithIndices(result, item.path, item.value)
	}

	return result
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
	// Find the first [index] notation (manual search - faster than strings.Index)
	bracketIdx := -1
	for i := 0; i < len(path); i++ {
		if path[i] == '[' {
			bracketIdx = i
			break
		}
	}

	if bracketIdx < 0 {
		// No index - simple nested path
		setNestedValue(result, "/"+path, value)
		return
	}

	// Safety: field name before bracket should not be empty
	if bracketIdx == 0 {
		return
	}

	// Extract the field name before the index
	fieldName := path[:bracketIdx]

	// Find the closing ] (manual search)
	closeBracketIdx := -1
	for i := bracketIdx + 1; i < len(path); i++ {
		if path[i] == ']' {
			closeBracketIdx = i
			break
		}
	}
	if closeBracketIdx < 0 {
		// Malformed - skip
		return
	}

	index, ok := parseIndex(path[bracketIdx+1 : closeBracketIdx])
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
	remainingPath := path[closeBracketIdx+1:]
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

// setNestedValue sets a value in a nested map structure using a path like "/payload" or "/data/field".
// Creates intermediate maps as needed.
func setNestedValue(m map[string]interface{}, path string, value interface{}) {
	path = strings.TrimPrefix(path, "/")
	if path == "" {
		return
	}

	parts := strings.Split(path, "/")
	current := m

	for i, part := range parts {
		if part == "" {
			continue
		}

		if i == len(parts)-1 {
			// Last part - set the value
			current[part] = value
		} else {
			// Intermediate part - create nested map if needed
			if current[part] == nil {
				current[part] = make(map[string]interface{})
			}
			if nextMap, ok := current[part].(map[string]interface{}); ok {
				current = nextMap
			} else {
				// Path conflict - existing value is not a map, can't create nested structure
				// Overwrite with new map structure
				current[part] = make(map[string]interface{})
				current = current[part].(map[string]interface{})
			}
		}
	}
}
