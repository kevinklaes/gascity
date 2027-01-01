package api

import (
	"fmt"
	"time"

	"github.com/gastownhall/gascity/internal/beads"
	"github.com/gastownhall/gascity/internal/storeref"
)

// statusStoreSilences returns a line for each bead store that has been silent
// for beads.StoreSilentAfter: the city's own first, then the rigs' by name. It
// reads only what the caches remember. suspendedRigs are left out, since their
// stores may be stopped. A city store that couldn't be opened counts from
// startedAt, when its controller tried.
func statusStoreSilences(st storeref.Stores, suspendedRigs map[string]bool, startedAt, now time.Time) []string {
	var lines []string
	add := func(name string, silence beads.StoreSilence) {
		if silence.Due(now) {
			lines = append(lines, fmt.Sprintf("%s: store silent since %s (%s)", name, beads.SilenceTimeText(silence.Since, now), silence.ErrorText()))
		}
	}
	if st.Work().Store == nil {
		add(beads.CityStoreName, beads.UnopenedStoreSilence(startedAt))
	} else if silence, silent := beads.SilenceOf(st.Work().Store); silent {
		add(beads.CityStoreName, silence)
	}
	for _, rig := range st.Rigs() {
		if suspendedRigs[rig.Name] {
			continue
		}
		if silence, silent := beads.SilenceOf(rig.Work.Store); silent {
			add("rig "+rig.Name, silence)
		}
	}
	return lines
}
