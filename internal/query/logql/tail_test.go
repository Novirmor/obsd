package logql_test

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/novirmor/obsd/internal/query/logql"
	"github.com/novirmor/obsd/internal/testutil"
)

// A burst larger than one poll arrives whole and once. A tail that is too far
// behind skips to the present and says so.
func TestTailBurst(t *testing.T) {
	st := testutil.Store(t, nil)
	eng := logql.NewEngine(st, logql.Options{MaxLines: 5000, Timeout: time.Minute})
	now := time.Now().Truncate(time.Second)
	poll := func(lt *logql.Tail, at time.Time) (lines []string, b *logql.TailBatch) {
		t.Helper()
		b, err := lt.Poll(t.Context(), at)
		if err != nil {
			t.Fatal(err)
		}
		for _, s := range b.Streams {
			for _, e := range s.Entries {
				lines = append(lines, e.Line[6:12])
			}
		}
		return lines, b
	}
	newTail := func(q string) *logql.Tail {
		t.Helper()
		lt, err := eng.NewTail("t1", q, now, 0)
		if err != nil {
			t.Fatal(err)
		}
		if got, _ := poll(lt, now); len(got) != 0 {
			t.Fatalf("limit 0 returned %d lines", len(got))
		}
		return lt
	}
	fast, parsed, slow := newTail(`{app="api"}`), newTail(`{app="api"} | json | kind="k7"`), newTail(`{app="api"}`)

	const n = 12000 // more than two polls
	appendJSONLines(t, st, 0, n, func(i int) time.Time { return now.Add(time.Duration(i/3+1) * time.Millisecond) })
	var got []string
	polls := 0
	for more := true; more; polls++ {
		lines, b := poll(fast, now.Add(5*time.Second))
		got, more = append(got, lines...), b.More
	}
	slices.Sort(got)
	if len(slices.Compact(slices.Clone(got))) != n || len(got) != n || got[0] != "000000" || got[n-1] != fmt.Sprintf("%06d", n-1) {
		t.Fatalf("%d lines, %d different, want %d once each", len(got), len(slices.Compact(got)), n)
	}
	if polls != 3 {
		t.Errorf("%d polls, want 3", polls)
	}
	if again, _ := poll(fast, now.Add(6*time.Second)); len(again) != 0 {
		t.Errorf("%d lines came twice", len(again))
	}
	if lines, b := poll(parsed, now.Add(5*time.Second)); len(lines) != n/1000 || b.More {
		t.Errorf("filter: %d lines, more %v, want %d", len(lines), b.More, n/1000)
	}

	late := now.Add(time.Minute)
	if lines, b := poll(slow, late); len(lines) != 5000 || b.More || !b.Skipped.Equal(late) {
		t.Errorf("too slow: %d lines, more %v, skipped to %v", len(lines), b.More, b.Skipped)
	}
	appendJSONLines(t, st, n, 1, func(int) time.Time { return late.Add(time.Second) })
	if lines, _ := poll(slow, late.Add(2*time.Second)); len(lines) != 1 {
		t.Errorf("after the skip: %d lines, want the new one", len(lines))
	}
}
