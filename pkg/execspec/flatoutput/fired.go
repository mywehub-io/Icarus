package flatoutput

import "strings"

// EventFired reports whether nodeID's event port endpoint fired in a segment's flat output (its
// events payload), by plan v2's gate rule: the value read at the port is fired unless it is
// absent, null, false or the empty string.
//
// It is a copy of Zeus's rule (zeus/internal/application/services/workflow_execution_service.go,
// eventValueFromFlatOutput and the checks in checkEventTriggerConditions; zeus/internal/utils
// ExtractFromPath), so the segment engine's rows (workplans/segments-and-arrays contract §3.4) give
// the answer Zeus gives on the same output. A Zeus test compares the two.
func EventFired(flat map[string]interface{}, nodeID, endpoint string) bool {
	return truthy(eventValue(flat, nodeID, endpoint))
}

func truthy(v interface{}) bool {
	if v == nil {
		return false
	}
	if b, ok := v.(bool); ok && !b {
		return false
	}
	if s, ok := v.(string); ok && s == "" {
		return false
	}
	return true
}

func eventValue(flat map[string]interface{}, nodeID, endpoint string) interface{} {
	var v interface{}
	if fields := ExtractNodeData(flat, nodeID); fields != nil {
		v = extractFromPath(fields, endpoint)
	}
	if v == nil {
		v = scanEventValue(flat, nodeID, endpoint)
	}
	return v
}

func scanEventValue(flat map[string]interface{}, nodeID, endpoint string) interface{} {
	if len(flat) == 0 || endpoint == "" {
		return nil
	}
	suffix := strings.TrimPrefix(endpoint, "/")
	if suffix == "" {
		return nil
	}
	prefix := nodeID + "-/"
	terminal := "/" + suffix
	indexed := "/" + suffix + "["
	nested := "/" + suffix + "/"
	for key, val := range flat {
		if !strings.HasPrefix(key, prefix) {
			continue
		}
		p := "/" + key[len(prefix):]
		matched := p == terminal || strings.HasSuffix(p, terminal) || strings.HasSuffix(p, terminal+"]") ||
			strings.HasSuffix(p, "/"+suffix) || strings.Contains(p, indexed) || strings.Contains(p, nested)
		if !matched || !truthy(val) {
			continue
		}
		return val
	}
	return nil
}

func extractFromPath(fields map[string]interface{}, path string) interface{} {
	if fields == nil {
		return nil
	}
	path = strings.TrimPrefix(path, "/")
	if path == "" {
		return fields
	}
	if strings.Contains(path, "//") {
		parts := strings.SplitN(path, "//", 2)
		coll := strings.Trim(parts[0], "/")
		field := strings.Trim(parts[1], "/")
		if coll == "" || field == "" {
			return nil
		}
		items, ok := navigate(fields, coll).([]interface{})
		if !ok {
			return nil
		}
		out := make([]interface{}, len(items))
		any := false
		for i, it := range items {
			if m, ok := it.(map[string]interface{}); ok {
				if fv := navigate(m, field); fv != nil {
					out[i] = fv
					any = true
				}
			}
		}
		if !any {
			return nil
		}
		return out
	}
	return navigate(fields, path)
}

func navigate(data map[string]interface{}, path string) interface{} {
	if data == nil {
		return nil
	}
	var cur interface{} = data
	for _, part := range strings.Split(path, "/") {
		if part == "" {
			continue
		}
		m, ok := cur.(map[string]interface{})
		if !ok {
			return nil
		}
		if cur, ok = m[part]; !ok {
			return nil
		}
	}
	return cur
}
