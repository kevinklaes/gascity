package molecule

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"testing"

	beadslib "github.com/steveyegge/beads"
	bdhttp "github.com/steveyegge/beads/backend/http"

	"github.com/gastownhall/gascity/internal/beadmeta"
	"github.com/gastownhall/gascity/internal/beads"
	"github.com/gastownhall/gascity/internal/beads/beadstest"
	"github.com/gastownhall/gascity/internal/beads/splittest"
)

// otherRunKey is the root key of a run that is no part of the launch under
// test. Each path's fake holds one, so a lookup that ignores the key shows.
const otherRunKey = "graphv2-root:other:wf"

// bdGraphRunner is a bd that writes the graph of every `bd create --graph` and
// then fails with err. FakeBd answers every other command.
type bdGraphRunner struct {
	t       *testing.T
	fake    *beadstest.FakeBd
	err     error
	creates int
}

func (r *bdGraphRunner) run(dir, name string, args ...string) ([]byte, error) {
	if len(args) < 3 || args[0] != "create" || args[1] != "--graph" {
		return r.fake.Run(dir, name, args...)
	}
	r.creates++
	raw, err := os.ReadFile(args[2])
	if err != nil {
		r.t.Fatal(err)
	}
	var plan beads.GraphApplyPlan
	if err := json.Unmarshal(raw, &plan); err != nil {
		r.t.Fatal(err)
	}
	ids := map[string]string{}
	for _, node := range plan.Nodes {
		metadata := maps.Clone(node.Metadata)
		if metadata == nil {
			metadata = map[string]string{}
		}
		for k, ref := range node.MetadataRefs {
			metadata[k] = ids[ref]
		}
		bead, err := r.fake.Seed(beads.Bead{Title: node.Title, Type: node.Type, Metadata: metadata})
		if err != nil {
			r.t.Fatal(err)
		}
		ids[node.Key] = bead.ID
	}
	for _, edge := range plan.Edges {
		if err := r.fake.SeedDep(ids[edge.FromKey], ids[edge.ToKey], edge.Type); err != nil {
			r.t.Fatal(err)
		}
	}
	return nil, r.err
}

// servedGraphTransport is a bd serve that writes every batch apply into cell
// and then answers as answer says. The cell serves the reads.
type servedGraphTransport struct {
	t       *testing.T
	cell    *splittest.ServedCell
	answer  func(*http.Request) (*http.Response, error)
	creates int
}

func servedAnswer(r *http.Request, status int, contentType, body string) *http.Response {
	return &http.Response{
		StatusCode: status, Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1,
		Header: http.Header{"Content-Type": {contentType}}, Body: io.NopCloser(strings.NewReader(body)),
		ContentLength: int64(len(body)), Request: r,
	}
}

func (s *servedGraphTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	switch r.URL.Path {
	case "/v0/beads/context":
		return s.context(r)
	case "/v0/beads/issues:batchApply":
		s.creates++
		s.write(r)
		return s.answer(r)
	default:
		return s.cell.RoundTrip(r)
	}
}

// context is the cell's handshake with the batch apply added.
func (s *servedGraphTransport) context(r *http.Request) (*http.Response, error) {
	resp, err := s.cell.RoundTrip(r)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close() //nolint:errcheck // in memory
	var handshake map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&handshake); err != nil {
		return nil, err
	}
	capabilities, _ := handshake["capabilities"].([]any)
	handshake["capabilities"] = append(capabilities, "issues.batchApply")
	raw, err := json.Marshal(handshake)
	if err != nil {
		return nil, err
	}
	return servedAnswer(r, http.StatusOK, "application/json", string(raw)), nil
}

func (s *servedGraphTransport) write(r *http.Request) {
	s.t.Helper()
	type ref struct{ ID, Key string }
	var request struct {
		Items []struct {
			Kind   string
			Create struct {
				Key, Title   string
				Metadata     map[string]string
				MetadataRefs map[string]ref `json:"metadata_refs"`
			}
			DepAdd struct {
				Source, Target ref
				Type           string
			} `json:"dep_add"`
		}
	}
	if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
		s.t.Errorf("decoding the batch apply: %v", err)
		return
	}
	ids := map[string]string{}
	resolve := func(r ref) string {
		if r.ID != "" {
			return r.ID
		}
		return ids[r.Key]
	}
	for _, item := range request.Items {
		switch item.Kind {
		case "create":
			metadata := maps.Clone(item.Create.Metadata)
			if metadata == nil {
				metadata = map[string]string{}
			}
			for k, ref := range item.Create.MetadataRefs {
				metadata[k] = resolve(ref)
			}
			raw, err := json.Marshal(metadata)
			if err != nil {
				s.t.Error(err)
				return
			}
			id := fmt.Sprintf("bd-%d", len(ids)+1)
			s.cell.Add(id, item.Create.Title, beadslib.StatusOpen, string(raw))
			ids[item.Create.Key] = id
		case "dep_add":
			s.cell.Dep(resolve(item.DepAdd.Source), resolve(item.DepAdd.Target), beadslib.DependencyType(item.DepAdd.Type))
		default:
			s.t.Errorf("unexpected batch apply item of kind %q", item.Kind)
		}
	}
}

func openServedGraphStore(t *testing.T, transport http.RoundTripper) beads.Store {
	t.Helper()
	t.Setenv(bdhttp.TokenEnv, "127.0.0.1=test-token")
	t.Setenv(bdhttp.TokenCommandEnv, "")
	base, err := url.Parse("http://127.0.0.1:1")
	if err != nil {
		t.Fatal(err)
	}
	storage, err := bdhttp.Open(context.Background(), bdhttp.Target{BaseURL: base, ExpectProjectID: "proj-1"},
		bdhttp.Options{HTTPClient: &http.Client{Transport: transport}})
	if err != nil {
		t.Fatalf("bdhttp.Open: %v", err)
	}
	store := beads.NewServedNativeDoltStoreOverStorageForTest(storage)
	t.Cleanup(func() { _ = store.CloseStore() })
	return store
}

// requireAdoptedOnPath launches on store, whose first create writes the graph
// and gives no usable answer, and checks that the launch adopts that one run.
func requireAdoptedOnPath(t *testing.T, store beads.Store, creates *int) *Result {
	t.Helper()
	enableGraphApplyForTest(t)
	clock := &settleClock{}
	result, err := Instantiate(context.Background(), beadstest.GraphMolecule(store), settleRecipe(), Options{Settle: clock.options()})
	if err != nil {
		t.Errorf("Instantiate: %v", err)
	}
	if *creates != 1 {
		t.Errorf("graph creates = %d, want 1", *creates)
	}
	roots, err := beads.HandlesFor(store).Live.List(beads.ListQuery{Metadata: map[string]string{
		beadmeta.Graphv2RootKeyMetadataKey: settleTestRootKey,
	}})
	if err != nil {
		t.Fatalf("listing the roots: %v", err)
	}
	if len(roots) != 1 {
		t.Fatalf("live roots = %d, want 1", len(roots))
	}
	if result == nil || result.RootID != roots[0].ID || result.Created != 3 {
		t.Fatalf("result = %+v, want root %s with 3 beads", result, roots[0].ID)
	}
	if clock.slept != 0 {
		t.Errorf("slept %s, want no wait for a graph that is there", clock.slept)
	}
	return result
}

func TestInstantiateAdoptsUnansweredGraphThroughBdStore(t *testing.T) {
	for name, createErr := range map[string]error{
		"503":     errors.New("exit status 1: graph create: applyBatch: bd serve at https://bd.example answered 503 busy: the store is busy"),
		"timeout": errors.New("timed out after 45s"),
	} {
		t.Run(name, func(t *testing.T) {
			bd := &bdGraphRunner{t: t, fake: beadstest.NewFakeBd(), err: createErr}
			if _, err := bd.fake.Seed(beads.Bead{Title: "other", Type: "task", Metadata: map[string]string{
				beadmeta.KindMetadataKey:           beadmeta.KindWorkflow,
				beadmeta.Graphv2RootKeyMetadataKey: otherRunKey,
			}}); err != nil {
				t.Fatal(err)
			}
			requireAdoptedOnPath(t, beads.NewBdStore(t.TempDir(), bd.run), &bd.creates)
		})
	}
}

func TestInstantiateAdoptsUnansweredGraphThroughInProcessStore(t *testing.T) {
	for name, answer := range map[string]func(*http.Request) (*http.Response, error){
		"503": func(r *http.Request) (*http.Response, error) {
			return servedAnswer(r, http.StatusServiceUnavailable, "application/problem+json",
				`{"status":503,"code":"busy","detail":"the store is busy"}`), nil
		},
		"timeout": func(*http.Request) (*http.Response, error) {
			return nil, context.DeadlineExceeded
		},
		"200 with an empty body": func(r *http.Request) (*http.Response, error) {
			return servedAnswer(r, http.StatusOK, "application/json", ""), nil
		},
	} {
		t.Run(name, func(t *testing.T) {
			cell := splittest.NewServedCell()
			cell.Add("bd-other", "other", beadslib.StatusOpen,
				fmt.Sprintf(`{%q:%q,%q:%q}`, beadmeta.KindMetadataKey, beadmeta.KindWorkflow, beadmeta.Graphv2RootKeyMetadataKey, otherRunKey))
			serve := &servedGraphTransport{t: t, cell: cell, answer: answer}
			requireAdoptedOnPath(t, openServedGraphStore(t, serve), &serve.creates)
		})
	}
}

// TestReconcileAnnouncesAdoptedGraph: the create of an adopted graph never
// answered, so nothing has announced its beads. The lookup must leave them out
// of the cache, or the reconcile would take them for known.
func TestReconcileAnnouncesAdoptedGraph(t *testing.T) {
	backing := &settleStore{t: t, MemStore: beads.NewMemStore(), answers: []settleAnswer{{nodes: -1, err: errSettleBusy}}}
	var created []string
	cache := beads.NewCachingStoreForTest(backing, func(eventType, beadID string, _ json.RawMessage) {
		if eventType == "bead.created" {
			created = append(created, beadID)
		}
	})
	if err := cache.Prime(context.Background()); err != nil {
		t.Fatalf("Prime: %v", err)
	}
	creates := 0
	backing.answers[0].afterWrite = func(map[string]string) { creates++ }
	result := requireAdoptedOnPath(t, cache, &creates)
	if len(created) != 0 {
		t.Fatalf("created events before the reconcile = %v, want none", created)
	}

	cache.ReconcileNowForTest()

	want := slices.Sorted(maps.Values(result.IDMapping))
	slices.Sort(created)
	if !slices.Equal(created, want) {
		t.Errorf("created events = %v, want one for each bead of the run, %v", created, want)
	}
}
