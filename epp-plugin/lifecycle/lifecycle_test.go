package lifecycle

import (
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

var seq atomic.Int64

func nextID(prefix string) string { return fmt.Sprintf("%s-%d", prefix, seq.Add(1)) }

// begin sends a keyed chat request and waits for the EPP's pick (header + body responses).
func begin(t *testing.T, f *fixture, id, key string) *stream {
	t.Helper()
	s := f.open(t)
	s.send(hdrs(reqHeaders(id, key), false))
	s.send(body(chatBody("system prompt "+key), true))
	s.waitResponses(2)
	return s
}

// settle waits for load left by earlier tests to drain, and returns the baseline.
func settle(t *testing.T, f *fixture) int {
	t.Helper()
	prev, stable := -1, 0
	for i := 0; i < 50; i++ {
		l := totalLoad(f.plugin)
		if l == prev {
			stable++
			if stable >= 5 {
				return l
			}
		} else {
			stable = 0
		}
		prev = l
		time.Sleep(20 * time.Millisecond)
	}
	return prev
}

func wantLoad(t *testing.T, f *fixture, want int, why string) {
	t.Helper()
	eventually(t, fmt.Sprintf("load == %d (%s), now %d", want, why, totalLoad(f.plugin)),
		func() bool { return totalLoad(f.plugin) == want })
}

// 1. Normal completion: the reservation lives through headers and every chunk, ends at EOS.
func TestNormalStreamReleasesAtEndOfStream(t *testing.T) {
	f := start(t)
	base := settle(t, f)
	s := begin(t, f, nextID("normal"), "key-normal")
	wantLoad(t, f, base+1, "held after pick")

	s.send(respHdrs("200", false))
	s.send(respBody("data: {\"t\":1}\n\n", false)) // first token
	s.send(respBody("data: {\"t\":2}\n\n", false))
	time.Sleep(150 * time.Millisecond)
	if got := totalLoad(f.plugin); got != base+1 {
		t.Fatalf("released before end of stream: load %d, want %d", got, base+1)
	}
	eos := f.plugin.Stats.ReleasedAtEndOfStream.Load()
	s.send(respBody("data: [DONE]\n\n", true))
	wantLoad(t, f, base, "released at end of stream")
	if got := f.plugin.Stats.ReleasedAtEndOfStream.Load(); got != eos+1 {
		t.Fatalf("normal completion should release via ResponseBody(EndOfStream), counter %d -> %d", eos, got)
	}
}

// 2. Client goes away mid-stream (Envoy tears the ext_proc stream down).
func TestClientCancelMidStreamReleases(t *testing.T) {
	f := start(t)
	base := settle(t, f)
	s := begin(t, f, nextID("cancel-mid"), "key-cancel-mid")
	s.send(respHdrs("200", false))
	s.send(respBody("data: {\"t\":1}\n\n", false))
	wantLoad(t, f, base+1, "mid-stream")
	before := f.plugin.EndOfStreamCauses()["client-disconnect"]
	s.cancel()
	wantLoad(t, f, base, "released after client cancel mid-stream")
	if got := f.plugin.EndOfStreamCauses()["client-disconnect"]; got != before+1 {
		t.Fatalf("cancel mid-stream should arrive as ResponseBody(EndOfStream, client-disconnect): %d -> %d (all causes %v)",
			before, got, f.plugin.EndOfStreamCauses())
	}
}

// 3. Abort after the pick but before the upstream responds (post-pick, pre-dispatch/response).
func TestAbortAfterPickBeforeResponseReleases(t *testing.T) {
	f := start(t)
	base := settle(t, f)
	s := begin(t, f, nextID("abort-prepick"), "key-abort")
	wantLoad(t, f, base+1, "after pick")
	before := f.plugin.EndOfStreamCauses()
	s.cancel()
	wantLoad(t, f, base, "released after abort before any response")
	t.Logf("abort after pick: end-of-stream causes %v -> %v; RequestAbandoned releases=%d",
		before, f.plugin.EndOfStreamCauses(), f.plugin.Stats.ReleasedAsAbandoned.Load())
}

// 4. Upstream returns 503 (connect failure / overloaded) with no stream.
func TestUpstream503Releases(t *testing.T) {
	f := start(t)
	base := settle(t, f)
	s := begin(t, f, nextID("503"), "key-503")
	s.send(respHdrs("503", true))
	_ = s.cli.CloseSend() // Envoy ends the ext_proc stream when the HTTP exchange finishes
	wantLoad(t, f, base, "released after 503 response and stream close")
	t.Logf("503: end-of-stream causes %v; RequestAbandoned releases=%d", f.plugin.EndOfStreamCauses(), f.plugin.Stats.ReleasedAsAbandoned.Load())
}

// 5. Response with headers only and end_of_stream on the headers frame.
func TestHeadersOnlyResponseReleases(t *testing.T) {
	f := start(t)
	base := settle(t, f)
	s := begin(t, f, nextID("hdronly"), "key-hdronly")
	s.send(respHdrs("200", true))
	_ = s.cli.CloseSend()
	wantLoad(t, f, base, "released after headers-only response and stream close")
}

// 6. Duplicate final chunk must not push the load below baseline.
func TestDuplicateEndOfStreamIsHarmless(t *testing.T) {
	f := start(t)
	base := settle(t, f)
	other := begin(t, f, nextID("dup-other"), "key-dup-other") // a neighbour that must stay counted
	s := begin(t, f, nextID("dup"), "key-dup")
	s.send(respHdrs("200", false))
	s.send(respBody("data: [DONE]\n\n", true))
	_ = s.cli.Send(respBody("data: [DONE]\n\n", true)) // may be rejected by the server; that is fine
	wantLoad(t, f, base+1, "only the duplicate's own reservation released")
	time.Sleep(200 * time.Millisecond)
	if got := totalLoad(f.plugin); got != base+1 {
		t.Fatalf("load %d after duplicate EOS, want %d (neighbour must remain counted)", got, base+1)
	}
	other.cancel()
	wantLoad(t, f, base, "neighbour released on cancel")
}

// 7. A request the framework rejects (400) never reaches our plugin, so nothing is reserved.
// (The plugin's own fail-open path for keyless requests is covered by blch unit tests: through
// the EPP a valid chat or completion body always yields a prompt-derived key.)
func TestRequestRejectedByFrameworkNeverReserves(t *testing.T) {
	f := start(t)
	base := settle(t, f)
	acquired := f.plugin.Stats.Acquired.Load()
	s := f.open(t)
	s.send(hdrs(reqHeaders(nextID("invalid"), ""), false))
	s.send(body(`{"model":"m","prompt":""}`, true))
	s.waitResponses(1)
	s.mu.Lock()
	first := fmt.Sprintf("%.200v", s.resps[0])
	s.mu.Unlock()
	if !strings.Contains(first, "BadRequest") {
		t.Fatalf("expected an immediate 400, got %s", first)
	}
	time.Sleep(200 * time.Millisecond)
	if f.plugin.Stats.Acquired.Load() != acquired || totalLoad(f.plugin) != base {
		t.Fatalf("rejected request reserved something: acquired %d->%d load %d->%d",
			acquired, f.plugin.Stats.Acquired.Load(), base, totalLoad(f.plugin))
	}
}

// 8. Request stream dies before the body completes: the plugin must never have reserved.
func TestCancelBeforeBodyCompletesNeverReserves(t *testing.T) {
	f := start(t)
	base := settle(t, f)
	acquired := f.plugin.Stats.Acquired.Load()
	s := f.open(t)
	s.send(hdrs(reqHeaders(nextID("early"), "key-early"), false))
	s.cancel()
	time.Sleep(300 * time.Millisecond)
	if f.plugin.Stats.Acquired.Load() != acquired || totalLoad(f.plugin) != base {
		t.Fatalf("reserved before the body arrived: acquired %d->%d load %d->%d",
			acquired, f.plugin.Stats.Acquired.Load(), base, totalLoad(f.plugin))
	}
}

// 9. A mix of everything at once, from many streams, must net to zero.
func TestConcurrentMixedOutcomesNetToZero(t *testing.T) {
	f := start(t)
	base := settle(t, f)
	var wg sync.WaitGroup
	for i := 0; i < 24; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			s := begin(t, f, nextID("mix"), fmt.Sprintf("key-mix-%d", i%5))
			switch i % 4 {
			case 0: // normal
				s.send(respHdrs("200", false))
				s.send(respBody("x", false))
				s.send(respBody("done", true))
			case 1: // cancel mid-stream
				s.send(respHdrs("200", false))
				s.send(respBody("x", false))
				s.cancel()
			case 2: // 503
				s.send(respHdrs("503", true))
				_ = s.cli.CloseSend()
			case 3: // cancel right after pick
				s.cancel()
			}
		}(i)
	}
	wg.Wait()
	wantLoad(t, f, base, "all mixed outcomes released")
	st := &f.plugin.Stats
	t.Logf("stats: acquired=%d committed=%d released=%d tentativeExpired=%d mismatch=%d",
		st.Acquired.Load(), st.Committed.Load(), st.Released.Load(), st.TentativeExpired.Load(), st.CommitMismatch.Load())
}

// 10. A committed reservation has no timer: a stream that stays open keeps it (the gateway's
// own timeouts must end such streams), and it is released the moment the stream is torn down.
func TestCommittedReservationHasNoTimerButReleasesOnTeardown(t *testing.T) {
	f := start(t)
	base := settle(t, f)
	s := begin(t, f, nextID("idle"), "key-idle")
	s.send(respHdrs("200", false))
	s.send(respBody("data: {\"t\":1}\n\n", false))
	time.Sleep(3 * time.Second) // longer than the fixture's 2s tentativeTTL
	if got := totalLoad(f.plugin); got != base+1 {
		t.Fatalf("committed reservation timed out: load %d, want %d", got, base+1)
	}
	if n := f.plugin.Stats.TentativeExpired.Load(); n != 0 {
		t.Fatalf("sweeper touched a committed reservation (%d expired)", n)
	}
	s.cancel()
	wantLoad(t, f, base, "released on teardown")
}
