package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/latenighthack/lockers/go/gen/common/v1"
	roomv1 "github.com/latenighthack/lockers/go/gen/room/v1"
)

// ---- (e) GetAllLockers on a large room ----

// getAllWorkload probes the legacy whole-room read on a room larger than the
// legacy cap: one unpaged call (both servers refuse rooms over 1024 lockers
// and ask for paging), then GetAllCount paged whole-room reads in a row. Each
// paged read stores a snapshot lease (pages after the first are immutable and
// leased for a minute); both servers cap leases per room (default 4), so the
// reads past the cap within a lease lifetime are refused with
// RESOURCE_EXHAUSTED. The first page of each read retries that refusal for
// at most GetAllRetry, like a client with a short retry budget would.
func (e *env) getAllWorkload(ctx context.Context) *Result {
	p := e.p
	r := e.newResult("getall", map[string]any{"lockers": p.SnapLockers, "page_size": p.SnapPage, "reads": p.GetAllCount,
		"first_page_retry_budget_s": p.GetAllRetry.Seconds(), "payload_bytes": p.Payload})
	room := rid(16)
	sw := &switchCollector{}
	for done := 0; done < p.SnapLockers; {
		n := min(64, p.SnapLockers-done)
		pl := make([][]byte, n)
		for i := range pl {
			pl[i] = payload(time.Now(), 0, p.Payload)
		}
		if _, err := write(ctx, e.base, room, pl, sw); err != nil {
			r.Error = fmt.Sprintf("seed: %v", err)
			return r
		}
		done += n
	}
	col := newCollector()
	m := e.begin(ctx)
	note := func(s string) {
		for _, n := range r.Notes {
			if n == s {
				return
			}
		}
		r.Notes = append(r.Notes, s)
	}

	// Unpaged (legacy) read of the whole room.
	t0 := time.Now()
	resp := &roomv1.GetAllLockersResponse{}
	st, msg, err := callMsg(ctx, e.base, "room.v1.Room", "GetAllLockers", &roomv1.GetAllLockersRequest{RoomId: &commonv1.RoomId{RawValue: room}}, resp)
	col.obs("legacy_call", time.Since(t0))
	switch {
	case err != nil:
		note("unpaged: " + err.Error())
	case st == "0":
		col.add("legacy_ok", 1)
		note(fmt.Sprintf("unpaged: OK, %d lockers", len(resp.Lockers)))
	default:
		col.add("legacy_refused", 1)
		note(fmt.Sprintf("unpaged: %s %q", codeName(st), msg))
	}

	for i := 0; i < p.GetAllCount; i++ {
		t0 := time.Now()
		var token []byte
		got := 0
		deadline := time.Now().Add(p.GetAllRetry)
		for attempt := 0; ; {
			resp := &roomv1.GetAllLockersResponse{}
			pt := time.Now()
			st, msg, err := callMsg(ctx, e.base, "room.v1.Room", "GetAllLockers",
				&roomv1.GetAllLockersRequest{RoomId: &commonv1.RoomId{RawValue: room}, PageSize: int32(p.SnapPage), PageToken: token}, resp)
			if err != nil {
				col.add("errors", 1)
				note(err.Error())
				break
			}
			if st == "8" && ctx.Err() == nil && (token != nil || time.Now().Before(deadline)) && attempt < maxRetries {
				// The room read limiter (continuations) or the lease cap
				// (first page) refused: back off and retry.
				col.add("retries", 1)
				attempt++
				backoff(attempt)
				continue
			}
			if st != "0" {
				if token == nil && st == "8" {
					col.add("reads_refused", 1)
					note(fmt.Sprintf("paged read %d, first page: %s %q after %s of retries", i+1, codeName(st), msg, p.GetAllRetry))
				} else {
					col.add("errors", 1)
					note(fmt.Sprintf("paged read %d: %s %q", i+1, codeName(st), msg))
				}
				break
			}
			col.obs("getall_page", time.Since(pt))
			col.add("pages", 1)
			got += len(resp.Lockers)
			if len(resp.NextPageToken) == 0 {
				col.obs("getall_total", time.Since(t0))
				col.add("reads_ok", 1)
				if got != p.SnapLockers {
					col.add("count_mismatch", 1)
				}
				break
			}
			token, attempt = resp.NextPageToken, 0
		}
	}
	r.SQL = m.end(ctx, r)
	r.finish(col)
	return r
}

// callMsg is testkit.Call that also returns grpc-message.
func callMsg(ctx context.Context, base, service, method string, req, resp proto.Message) (string, string, error) {
	body, err := proto.Marshal(req)
	if err != nil {
		return "", "", err
	}
	hr, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/api/com.latenighthack.lockers."+service+"/"+method, bytes.NewReader(body))
	if err != nil {
		return "", "", err
	}
	res, err := http.DefaultClient.Do(hr)
	if err != nil {
		return "", "", err
	}
	defer res.Body.Close()
	b, err := io.ReadAll(res.Body)
	if err != nil {
		return "", "", err
	}
	unary.up.Add(int64(len(body)))
	st := res.Header.Get("Grpc-Status")
	msg, _ := url.PathUnescape(res.Header.Get("Grpc-Message"))
	if st == "0" && resp != nil {
		unary.down.Add(int64(len(b)))
		if err := proto.Unmarshal(b, resp); err != nil {
			return st, msg, err
		}
	}
	return st, msg, nil
}

func codeName(st string) string {
	names := map[string]string{"3": "INVALID_ARGUMENT", "8": "RESOURCE_EXHAUSTED", "9": "FAILED_PRECONDITION", "11": "OUT_OF_RANGE", "13": "INTERNAL", "14": "UNAVAILABLE"}
	if n, ok := names[st]; ok {
		return n + " (" + st + ")"
	}
	return "grpc-status " + st
}
