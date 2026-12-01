package logparity

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// fakeS3 is a tiny in-memory S3 server: path-style PUT/GET/HEAD object, ListObjectsV2, CreateBucket.
type fakeS3 struct {
	mu      sync.Mutex
	buckets map[string]map[string][]byte
	down    map[string]bool
}

func newFakeS3() (*fakeS3, *httptest.Server) {
	f := &fakeS3{buckets: map[string]map[string][]byte{}, down: map[string]bool{}}
	return f, httptest.NewServer(f)
}

func (f *fakeS3) setDown(bucket string, d bool) { f.mu.Lock(); f.down[bucket] = d; f.mu.Unlock() }

func (f *fakeS3) keys(bucket string) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var ks []string
	for k := range f.buckets[bucket] {
		ks = append(ks, k)
	}
	sort.Strings(ks)
	return ks
}

func (f *fakeS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	parts := strings.SplitN(strings.TrimPrefix(r.URL.Path, "/"), "/", 2)
	bucket, key := parts[0], ""
	if len(parts) > 1 {
		key = parts[1]
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.down[bucket] {
		http.Error(w, "<Error><Code>ServiceUnavailable</Code></Error>", 503)
		return
	}
	notFound := func() {
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(404)
		if r.Method != http.MethodHead {
			io.WriteString(w, `<?xml version="1.0"?><Error><Code>NoSuchKey</Code><Message>missing</Message></Error>`)
		}
	}
	switch {
	case r.Method == http.MethodPut && key == "":
		if f.buckets[bucket] == nil {
			f.buckets[bucket] = map[string][]byte{}
		}
		w.WriteHeader(200)
	case r.Method == http.MethodPut:
		body, _ := io.ReadAll(r.Body)
		if f.buckets[bucket] == nil {
			http.Error(w, "<Error><Code>NoSuchBucket</Code></Error>", 404)
			return
		}
		f.buckets[bucket][key] = body
		w.Header().Set("ETag", `"fake"`)
		w.WriteHeader(200)
	case r.Method == http.MethodGet && key == "":
		prefix := r.URL.Query().Get("prefix")
		var ks []string
		for k := range f.buckets[bucket] {
			if strings.HasPrefix(k, prefix) {
				ks = append(ks, k)
			}
		}
		sort.Strings(ks)
		var b strings.Builder
		b.WriteString(`<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">`)
		fmt.Fprintf(&b, "<Name>%s</Name><Prefix>%s</Prefix><KeyCount>%d</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>", bucket, prefix, len(ks))
		for _, k := range ks {
			fmt.Fprintf(&b, "<Contents><Key>%s</Key><Size>%d</Size></Contents>", k, len(f.buckets[bucket][k]))
		}
		b.WriteString("</ListBucketResult>")
		w.Header().Set("Content-Type", "application/xml")
		io.WriteString(w, b.String())
	case r.Method == http.MethodGet || r.Method == http.MethodHead:
		v, ok := f.buckets[bucket][key]
		if !ok {
			notFound()
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(v)))
		if r.Method == http.MethodGet {
			w.Write(v)
		} else {
			w.WriteHeader(200)
		}
	default:
		http.Error(w, "unsupported", 400)
	}
}

func s3Stores(t *testing.T, srv *httptest.Server, n int) []Store {
	t.Helper()
	ctx := context.Background()
	stores := make([]Store, n)
	for i := range stores {
		s, err := NewS3Store(ctx, S3Config{
			Endpoint: srv.URL, Region: "us-east-1", Bucket: fmt.Sprintf("lp%d", i), Prefix: "lp/v1/",
			AccessKey: "test", SecretKey: "test", PathStyle: true, MaxAttempts: 1,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := s.EnsureBucket(ctx); err != nil {
			t.Fatal(err)
		}
		stores[i] = s
	}
	return stores
}

func TestS3RoundtripAndLoseTwoBuckets(t *testing.T) {
	fake, srv := newFakeS3()
	defer srv.Close()
	data := SynthLogs(1_000_000, 31)
	stores := s3Stores(t, srv, 6)
	st := encodeTo(t, fastCfg(), data, stores)
	if st.Degraded != 0 || st.Chunks < 4 {
		t.Fatalf("%+v", st)
	}
	for i := 0; i < 6; i++ {
		for _, k := range fake.keys(fmt.Sprintf("lp%d", i)) {
			if !strings.HasPrefix(k, "lp/v1/") {
				t.Fatalf("object %q is missing the key prefix", k)
			}
		}
	}
	var out bytes.Buffer
	if _, err := Decode(context.Background(), stores, &out); err != nil || !bytes.Equal(out.Bytes(), data) {
		t.Fatalf("healthy read: %v", err)
	}
	fake.setDown("lp1", true) // a whole provider goes dark
	fake.setDown("lp4", true)
	out.Reset()
	ds, err := Decode(context.Background(), stores, &out)
	if err != nil || !bytes.Equal(out.Bytes(), data) || ds.ReconstructedChunks != st.Chunks {
		t.Fatalf("2 buckets down: %v %+v", err, ds)
	}
	fake.setDown("lp0", true) // third one: must fail cleanly
	out.Reset()
	if _, err := Decode(context.Background(), stores, &out); err == nil {
		t.Fatal("3 buckets down should not decode")
	}
}

func TestS3BucketDownDuringWriteThenRepair(t *testing.T) {
	fake, srv := newFakeS3()
	defer srv.Close()
	data := SynthLogs(1_000_000, 32)
	stores := s3Stores(t, srv, 6)
	fake.setDown("lp3", true)
	st := encodeTo(t, fastCfg(), data, stores)
	if st.Degraded != st.Chunks {
		t.Fatalf("%+v", st)
	}
	fake.setDown("lp3", false)
	rs, err := Repair(context.Background(), fastCfg(), stores, false)
	if err != nil || rs.ShardsRepaired != st.Chunks || rs.ManifestsRepaired != st.Chunks {
		t.Fatalf("%v %+v", err, rs)
	}
	var out bytes.Buffer
	ds, err := Decode(context.Background(), stores, &out)
	if err != nil || !bytes.Equal(out.Bytes(), data) || ds.ReconstructedChunks != 0 {
		t.Fatalf("%v %+v", err, ds)
	}
}

func TestS3MissingKeyIsNotFoundNotAnError(t *testing.T) {
	_, srv := newFakeS3()
	defer srv.Close()
	s := s3Stores(t, srv, 1)[0]
	if _, err := s.Get(context.Background(), "nope"); err != ErrNotFound {
		t.Fatalf("Get: %v", err)
	}
	if _, err := s.Stat(context.Background(), "nope"); err != ErrNotFound {
		t.Fatalf("Stat: %v", err)
	}
}
