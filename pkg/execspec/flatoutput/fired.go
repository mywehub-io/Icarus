package flatoutput

import "strings"

// EventFired reports whether nodeID's event port endpoint fired in a segment's flat output (its
// events payload).
//
// A condition branch port (endpoint "/true" or "/false", Simple Condition's two events) fired when
// the branch carries a value: anything but absent or null. The node writes null on the branch it did
// not take and its input on the one it took, so an empty string, false, 0 or {} carried by the taken
// branch is still a fired branch.
//
// Every other port fires by plan v2's gate rule: the value read at the port is fired unless it is
// absent, null, false or the empty string (a success envelope writes "error": false and
// "errorDescription": "" for an error event that did not fire).
//
// Zeus applies this same function to plan v2 outputs (zeus/internal/application/services,
// checkEventTriggerConditions), so the segment engine's rows and Zeus's gates agree.
func EventFired(flat map[string]interface{}, nodeID, endpoint string) bool {
	_, fired := EventValue(flat, nodeID, endpoint)
	return fired
}

// EventValue returns the value read at nodeID's event port endpoint and whether it fired, by
// EventFired's rule. The value is nil when nothing was found.
func EventValue(flat map[string]interface{}, nodeID, endpoint string) (interface{}, bool) {
	if IsBranchPort(endpoint) {
		v := eventValueBy(flat, nodeID, endpoint, present)
		return v, present(v)
	}
	v := eventValueBy(flat, nodeID, endpoint, truthy)
	return v, truthy(v)
}

// IsBranchPort reports whether endpoint is a condition branch port: "/true" or "/false".
func IsBranchPort(endpoint string) bool {
	e := strings.Trim(endpoint, "/")
	return e == "true" || e == "false"
}

func present(v interface{}) bool { return v != nil }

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

func eventValueBy(flat map[string]interface{}, nodeID, endpoint string, fired func(interface{}) bool) interface{} {
	var v interface{}
	if fields := ExtractNodeData(flat, nodeID); fields != nil {
		v = extractFromPath(fields, endpoint)
	}
	if v == nil {
		v = scanEventValue(flat, nodeID, endpoint, fired)
	}
	return v
}

func scanEventValue(flat map[string]interface{}, nodeID, endpoint string, fired func(interface{}) bool) interface{} {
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
		if !matched || !fired(val) {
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
