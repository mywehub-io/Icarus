package plainjson

// Cursor reads a document whose exact layout the caller knows, because this library wrote it. Each
// method reports false, and the caller then uses encoding/json, when the bytes are anything else.
type Cursor struct{ d decoder }

// NewCursor starts at the beginning of b.
func NewCursor(b []byte) Cursor { return Cursor{decoder{b: b}} }

// Literal reads exactly s.
func (c *Cursor) Literal(s string) bool { return c.d.word(s) }

// Text reads a string.
func (c *Cursor) Text() (string, bool) { return c.d.str() }

// SharedText reads a string likely to repeat in the document; repeats share one copy.
func (c *Cursor) SharedText() (string, bool) { return c.d.key() }

// Int reads an integer of up to 15 digits.
func (c *Cursor) Int() (int64, bool) {
	from := c.d.i
	c.d.i = scanNumber(c.d.b, from)
	f, ok := shortInt(c.d.b[from:c.d.i])
	return int64(f), ok
}

// AtEnd reports whether everything has been read.
func (c *Cursor) AtEnd() bool { return c.d.i == len(c.d.b) }
