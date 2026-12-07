package engine

import "testing"

func TestFilterEmptyMatchesAll(t *testing.T) {
	f := Filter{}
	if !f.Match(Event{Title: "anything", Lang: "de"}) {
		t.Fatal("empty filter rejected an event")
	}
}

func TestFilterKeywordsAND(t *testing.T) {
	f := ParseFilter("Alpha, Berlin", "")
	if !f.Match(Event{Title: "alpha berlin edit", Comment: ""}) {
		t.Fatal("both keywords present but rejected")
	}
	if f.Match(Event{Title: "alpha only"}) {
		t.Fatal("missing keyword accepted (want AND semantics)")
	}
	if f.Match(Event{Title: "X", Comment: "BERLIN mention"}) {
		t.Fatal("keyword in comment alone accepted (want both)")
	}
}

func TestFilterKeywordsCaseInsensitive(t *testing.T) {
	f := ParseFilter("  BERLIN , alpha ", "")
	if !f.Match(Event{Title: "Alpha Berlin"}) {
		t.Fatal("case-insensitive keyword match failed")
	}
}

func TestFilterLangsOR(t *testing.T) {
	f := ParseFilter("", "en, id")
	if !f.Match(Event{Lang: "en"}) {
		t.Fatal("en rejected")
	}
	if !f.Match(Event{Lang: "id"}) {
		t.Fatal("id rejected")
	}
	if f.Match(Event{Lang: "de"}) {
		t.Fatal("de accepted (want OR over listed langs)")
	}
	if !f.Match(Event{Lang: "EN"}) {
		t.Fatal("lang match not case-insensitive")
	}
}

func TestFilterCombined(t *testing.T) {
	f := ParseFilter("wiki", "en")
	if !f.Match(Event{Title: "wiki edit", Lang: "en"}) {
		t.Fatal("keyword+lang both matching rejected")
	}
	if f.Match(Event{Title: "wiki edit", Lang: "de"}) {
		t.Fatal("lang mismatch accepted")
	}
	if f.Match(Event{Title: "other edit", Lang: "en"}) {
		t.Fatal("keyword mismatch accepted")
	}
}

func TestParseFilterTrimsAndLowers(t *testing.T) {
	f := ParseFilter(" A , , B ", " EN ")
	if len(f.Keywords) != 2 || f.Keywords[0] != "a" || f.Keywords[1] != "b" {
		t.Fatalf("keywords = %v", f.Keywords)
	}
	if len(f.Langs) != 1 || f.Langs[0] != "en" {
		t.Fatalf("langs = %v", f.Langs)
	}
}

func TestFilterSummary(t *testing.T) {
	if got := (Filter{}).Summary(); got != "all events" {
		t.Errorf("empty summary = %q", got)
	}
	f := ParseFilter("x,y", "en")
	got := f.Summary()
	if got != "keywords: x, y · langs: en" {
		t.Errorf("summary = %q", got)
	}
}
