package stream

// The renderer receives the original Markdown, including delimiters and the
// language info string. The lexer tracks delimiter runs solely to keep literal
// Markdown examples out of the enrichment pipeline.
type markdown struct {
	Leading       bool
	Indent        int
	Marker        rune
	MarkerCount   int
	MarkerAtStart bool
	Fence         rune
	FenceWidth    int
	Closing       bool
	InlineWidth   int
	Escaped       bool
}

func (m markdown) valid() bool {
	return m.Indent >= 0 && m.Indent <= 4 && (m.Marker == 0 || m.Marker == '`' || m.Marker == '~') &&
		(m.Fence == 0 || m.Fence == '`' || m.Fence == '~') && m.MarkerCount >= 0 && m.FenceWidth >= 0 && m.InlineWidth >= 0
}

func (m *markdown) endMarkers() {
	switch {
	case m.Fence != 0:
		// Only a delimiter of sufficient length, followed by whitespace
		// and the end of the line, can close the surrounding block.
		m.Closing = m.MarkerAtStart && m.Marker == m.Fence && m.MarkerCount >= m.FenceWidth
	case m.InlineWidth > 0:
		if m.Marker == '`' && m.MarkerCount == m.InlineWidth {
			m.InlineWidth = 0
		}
	case m.MarkerAtStart && m.MarkerCount >= 3:
		m.Fence, m.FenceWidth = m.Marker, m.MarkerCount
	case m.Marker == '`':
		m.InlineWidth = m.MarkerCount
	}
	m.Marker, m.MarkerCount, m.MarkerAtStart = 0, 0, false
}

func (m *markdown) consume(r rune) bool {
	if m.MarkerCount != 0 {
		if r == m.Marker {
			m.MarkerCount++
			return true
		}
		m.endMarkers()
	}
	protected := m.Fence != 0 || m.InlineWidth != 0
	if r == '\r' || r == '\n' {
		if m.Closing {
			m.Fence, m.FenceWidth = 0, 0
		}
		m.Leading, m.Indent, m.Closing, m.Escaped = true, 0, false, false
		return protected
	}
	if m.Closing && r != ' ' && r != '\t' {
		m.Closing = false
	}
	escaped := m.Escaped
	m.Escaped = !protected && !escaped && r == '\\'
	if (r == '`' || r == '~') && !escaped {
		m.Marker, m.MarkerCount, m.MarkerAtStart = r, 1, m.Leading && m.Indent <= 3
	}
	if m.Leading && r == ' ' && m.Indent < 4 {
		m.Indent++
	} else {
		m.Leading = false
	}
	return protected || escaped
}
