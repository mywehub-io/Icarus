package plan

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
)

// Canonical is the plan's canonical JSON: the plan marshalled, read back as generic JSON with
// numbers kept exact, and marshalled again, so every object (node configs included) has its keys
// sorted and no whitespace. PlanHash is cleared first, so the hash never covers itself.
func (p *SegmentPlan) Canonical() ([]byte, error) {
	c := *p
	c.PlanHash = ""
	raw, err := json.Marshal(&c)
	if err != nil {
		return nil, fmt.Errorf("plan: marshal: %w", err)
	}
	return CanonicalJSON(raw)
}

// Hash is "sha256:" and the hex digest of Canonical.
func (p *SegmentPlan) Hash() (string, error) {
	b, err := p.Canonical()
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(b)
	return "sha256:" + hex.EncodeToString(sum[:]), nil
}

// CanonicalJSON rewrites JSON with object keys sorted and no insignificant whitespace; numbers
// are kept as written.
func CanonicalJSON(raw []byte) ([]byte, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, fmt.Errorf("plan: canonical: %w", err)
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, fmt.Errorf("plan: canonical: %w", err)
	}
	return bytes.TrimRight(buf.Bytes(), "\n"), nil
}
