package beads

import (
	"errors"
	"sort"
	"strings"
)

// bdListIDChunk bounds the ids in one bd read. A bead server refuses more than
// 200 ids in one list request; 100 also keeps the request URL short.
const bdListIDChunk = 100

// bdListIDMaxLen is the longest id a bead server accepts as a filter value.
const bdListIDMaxLen = 255

// bdIDRead runs one leg of a lookup once. With sendIDs, the command names
// query.IDs; without it, bd reads everything else the query selects and only
// gc's own filter looks at the ids.
type bdIDRead func(query ListQuery, sendIDs bool) ([]Bead, error)

// listByIDs answers a query that has IDs through read, in chunks that bd
// accepts, so its cost follows the number of ids and not the size of the
// ledger. Ids that a command can't carry exactly share one read of everything.
//
// Every read is unlimited and the caller's sort and limit apply once, to all
// rows together. A read that fails ends the lookup without rows: the other
// chunks must not pass for a complete answer. Only a PartialResultError keeps
// its rows, and the result is then a PartialResultError too.
func listByIDs(op string, query ListQuery, read bdIDRead) ([]Bead, error) {
	sendable, odd := splitListIDs(query.IDs)

	var (
		found    []Bead
		partials []error
		reads    int
	)
	readIDs := func(ids []string, sendIDs bool) error {
		part := query
		part.IDs = ids
		part.Limit = 0
		rows, err := read(part, sendIDs)
		reads++
		if err != nil {
			var partial *PartialResultError
			if !errors.As(err, &partial) {
				return err
			}
			partials = append(partials, partial.Err)
		}
		found = append(found, rows...)
		return nil
	}

	for start := 0; start < len(sendable); start += bdListIDChunk {
		end := min(start+bdListIDChunk, len(sendable))
		if err := readIDs(sendable[start:end], true); err != nil {
			return nil, err
		}
	}
	if len(odd) > 0 {
		if err := readIDs(odd, false); err != nil {
			return nil, err
		}
	}

	if reads > 1 {
		sortBeadsInBDListOrder(found)
	}
	result := applyListQuery(found, query)
	if len(partials) > 0 {
		return result, &PartialResultError{Op: op, Err: errors.Join(partials...)}
	}
	return result, nil
}

// splitListIDs drops repeated and empty ids, and separates the ids a bd command
// can name from the odd ones it can't. No bead has an empty id.
func splitListIDs(ids []string) (sendable, odd []string) {
	seen := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		if id == "" {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		if bdCanSendID(id) {
			sendable = append(sendable, id)
		} else {
			odd = append(odd, id)
		}
	}
	return sendable, odd
}

// bdCanSendID reports whether both `bd list --id=…` and a quoted id in `bd
// query` ask for exactly this id. It is one rule for both, the stricter of the
// two:
//
//   - bd list splits the value on commas and trims spaces, and reads an empty
//     value as no filter at all.
//   - bd query ends a quoted value at `"`, unescapes `\`, and reads a trailing
//     `*` as a prefix match. bd 1.3.x reads the value as bytes, which garbles
//     non-ASCII text.
//   - A bead server refuses control characters and values over 255 characters.
//
// A leading "-" is fine: neither form lets bd read it as a flag.
func bdCanSendID(id string) bool {
	if id == "" || len(id) > bdListIDMaxLen {
		return false
	}
	if strings.TrimSpace(id) != id || strings.HasSuffix(id, "*") {
		return false
	}
	for i := 0; i < len(id); i++ {
		switch c := id[i]; {
		case c < ' ' || c > '~':
			return false
		case c == ',' || c == '"' || c == '\\':
			return false
		}
	}
	return true
}

// sortBeadsInBDListOrder puts rows from several reads in the order bd gives the
// rows of one: priority, then newest first, then id.
func sortBeadsInBDListOrder(items []Bead) {
	sort.Slice(items, func(i, j int) bool {
		a, b := items[i], items[j]
		if pa, pb := readySortPriority(a), readySortPriority(b); pa != pb {
			return pa < pb
		}
		if !a.CreatedAt.Equal(b.CreatedAt) {
			return a.CreatedAt.After(b.CreatedAt)
		}
		return a.ID < b.ID
	})
}
