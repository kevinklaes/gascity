package main

import (
	"fmt"
	"io"
	"os"
	"time"

	"github.com/gastownhall/gascity/internal/api"
	"github.com/gastownhall/gascity/internal/beads"
)

// storeOutageQueryLimit bounds how long a status command waits for the
// supervisor, which answers from memory.
const storeOutageQueryLimit = 2 * time.Second

// announcedStoreOutages lists the stores that the supervisor has announced as
// silent, by the city's folder.
func announcedStoreOutages() map[string][]api.StoreOutage {
	var out map[string][]api.StoreOutage
	for _, outage := range beads.DefaultStoreWatch().Outages() {
		if !outage.Announced {
			continue
		}
		if out == nil {
			out = make(map[string][]api.StoreOutage)
		}
		out[outage.City] = append(out[outage.City], api.StoreOutage{
			Store: storeOutageName(outage), Path: outage.Store, Since: outage.Since, LastError: outage.LastError,
		})
	}
	return out
}

// cityStoreOutage is a silent store together with the name of its city.
type cityStoreOutage struct {
	City string `json:"city"`
	api.StoreOutage
}

// supervisorCities asks the supervisor for its cities. It returns none when the
// API is switched off, and an error when there is no answer in time.
func supervisorCities() ([]api.CityInfo, error) {
	if disabled, _ := classifyGCNoAPI(os.Getenv("GC_NO_API")); disabled {
		return nil, nil
	}
	baseURL, err := effectiveAPIBaseURLHook()
	if err != nil {
		return nil, fmt.Errorf("finding the supervisor's API: %w", err)
	}
	type answer struct {
		cities []api.CityInfo
		err    error
	}
	answers := make(chan answer, 1)
	go func() {
		cities, err := effectiveAPIClientFactory(baseURL).ListCities()
		answers <- answer{cities, err}
	}()
	select {
	case got := <-answers:
		if got.err != nil {
			return nil, fmt.Errorf("asking the supervisor: %w", got.err)
		}
		return got.cities, nil
	case <-time.After(storeOutageQueryLimit):
		return nil, fmt.Errorf("the supervisor did not answer within %s", storeOutageQueryLimit)
	}
}

// warnStoresNotChecked says that a status command could not ask about silent
// stores, so that its output isn't taken for "every store answers".
func warnStoresNotChecked(stderr io.Writer, command string, err error) {
	fmt.Fprintf(stderr, "%s: warning: silent stores not checked: %v\n", command, err) //nolint:errcheck // best-effort stderr
}

func supervisorStoreOutages() ([]cityStoreOutage, error) {
	cities, err := supervisorCities()
	if err != nil {
		return nil, err
	}
	var out []cityStoreOutage
	for _, city := range cities {
		for _, outage := range city.StoreOutages {
			out = append(out, cityStoreOutage{City: city.Name, StoreOutage: outage})
		}
	}
	return out, nil
}

// cityStoreOutages returns the silent stores of one city.
func cityStoreOutages(cityPath string) ([]api.StoreOutage, error) {
	if supervisorAliveHook() == 0 {
		return nil, nil
	}
	cities, err := supervisorCities()
	if err != nil {
		return nil, err
	}
	for _, city := range cities {
		if samePath(city.Path, cityPath) {
			return city.StoreOutages, nil
		}
	}
	return nil, nil
}

func cityStoreIsSilent(outages []api.StoreOutage) bool {
	for _, outage := range outages {
		if outage.Store == cityStoreName {
			return true
		}
	}
	return false
}

// addStoreOutages puts the outages into a status that was built without asking
// the supervisor. Without the city's store the rest of it is incomplete.
func addStoreOutages(snapshot *cityStatusSnapshot, outages []api.StoreOutage, store beads.Store) {
	snapshot.StoreOutages = outages
	if store == nil && cityStoreIsSilent(outages) {
		snapshot.Partial = true
		snapshot.PartialErrors = append(snapshot.PartialErrors, "bd does not answer for the city's store, so sessions and beads are not shown")
	}
}

// storeOutageLine is the text of one silent store in the status commands.
func storeOutageLine(prefix string, outage api.StoreOutage) string {
	return fmt.Sprintf("Store %s%s: bd has not answered since %s. Last error: %s",
		prefix, outage.Store, outage.Since.Local().Format("2006-01-02 15:04 MST"), outage.LastError)
}
