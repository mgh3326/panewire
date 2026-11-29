package fleet

import (
	"os"
	"testing"
	"time"
)

// hk 7214: the publish receipt's written_at is the source report's write time.
// A later round's done copies the bytes to a -rN snapshot at done time, so the
// snapshot's mtime is not the write time, and the receipt must record the
// source's.
func TestDoneRoundReceiptRecordsTheSourceWriteTime(t *testing.T) {
	r := newDoneRig(t)
	r.write("round one\nREADY: done\n")
	if e := r.done(); e != nil {
		t.Fatal(e)
	}
	written := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	r.write("round two\nREADY: done\n")
	if e := os.Chtimes(r.path, written, written); e != nil {
		t.Fatal(e)
	}
	if e := r.done(); e != nil {
		t.Fatal(e)
	}
	receipts := r.events(eventReportPublished)
	if len(receipts) != 2 {
		t.Fatalf("receipts=%d, want one per round", len(receipts))
	}
	got, ok := receiptWrittenAt(Event{Payload: receipts[1]})
	if !ok || !got.Equal(written) {
		t.Fatalf("round two written_at=%v ok=%v, want the source's write time %v", got, ok, written)
	}
}
