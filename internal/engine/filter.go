package engine

import "strings"

// Filter decides which events a webhook receives. Zero values match
// everything.
type Filter struct {
	// Keywords are matched (case-insensitively) against title + comment.
	// ALL listed keywords must appear (AND semantics).
	Keywords []string
	// Langs are wiki language codes ("en", "id", ...). ANY match passes
	// (OR semantics). Empty matches all languages.
	Langs []string
}

// ParseFilter builds a Filter from comma-separated UI input.
func ParseFilter(keywords, langs string) Filter {
	return Filter{Keywords: splitList(keywords), Langs: splitList(langs)}
}

func splitList(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(strings.ToLower(p)); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// Match reports whether ev passes this filter.
func (f Filter) Match(ev Event) bool {
	if len(f.Keywords) > 0 {
		hay := strings.ToLower(ev.Title + " " + ev.Comment)
		for _, kw := range f.Keywords {
			if !strings.Contains(hay, kw) {
				return false
			}
		}
	}
	if len(f.Langs) > 0 {
		found := false
		for _, l := range f.Langs {
			if strings.EqualFold(l, ev.Lang) {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

// Summary renders the filter as human-readable text for the UI.
func (f Filter) Summary() string {
	var parts []string
	if len(f.Keywords) > 0 {
		parts = append(parts, "keywords: "+strings.Join(f.Keywords, ", "))
	}
	if len(f.Langs) > 0 {
		parts = append(parts, "langs: "+strings.Join(f.Langs, ", "))
	}
	if len(parts) == 0 {
		return "all events"
	}
	return strings.Join(parts, " · ")
}
