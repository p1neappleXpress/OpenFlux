package transport

import (
	"testing"
	"time"
)

// A lane that is losing gets no spare copies: its room is not spare, what it
// sends over what the SFU passes is dropped, and a copy dropped has cost a
// piece of data its turn.
func TestNoSpareCopiesOnALaneThatLoses(t *testing.T) {
	fresh := func() (*sender, time.Time) {
		q := &sender{}
		q.init()
		q.srtt = 100 * time.Millisecond
		now := time.Now()
		q.enqueue([]byte{1, 2, 3})
		q.pull(0, 12, now) // the pieces leave on lane 0
		return q, now.Add(time.Second)
	}
	q, late := fresh()
	q.lane[1].lossAvg = 2 * paceGrowLoss
	if out := q.duplicates(1, 12, late, nil); len(out) != 0 {
		t.Fatalf("a lane that loses heavily carried %d spare copies", len(out))
	}
	q, late = fresh()
	q.lane[1].lossAvg = paceGrowLoss / 2
	if out := q.duplicates(1, 12, late, nil); len(out) == 0 {
		t.Fatal("a lane that loses little carried no spare copy of an overdue piece")
	}
}
