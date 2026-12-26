package main

import (
	"fmt"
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

// supervisorCities asks the supervisor for its cities. It returns nil when there
// is no answer in time or the API is switched off.
func supervisorCities() []api.CityInfo {
	if disabled, _ := classifyGCNoAPI(os.Getenv("GC_NO_API")); disabled {
		return nil
	}
	baseURL, err := effectiveAPIBaseURLHook()
	if err != nil {
		return nil
	}
	answer := make(chan []api.CityInfo, 1)
	go func() {
		cities, err := effectiveAPIClientFactory(baseURL).ListCities()
		if err != nil {
			cities = nil
		}
		answer <- cities
	}()
	select {
	case cities := <-answer:
		return cities
	case <-time.After(storeOutageQueryLimit):
		return nil
	}
}

func supervisorStoreOutages() []cityStoreOutage {
	var out []cityStoreOutage
	for _, city := range supervisorCities() {
		for _, outage := range city.StoreOutages {
			out = append(out, cityStoreOutage{City: city.Name, StoreOutage: outage})
		}
	}
	return out
}

// cityStoreOutages returns the silent stores of one city.
func cityStoreOutages(cityPath string) []api.StoreOutage {
	if supervisorAliveHook() == 0 {
		return nil
	}
	for _, city := range supervisorCities() {
		if samePath(city.Path, cityPath) {
			return city.StoreOutages
		}
	}
	return nil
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
