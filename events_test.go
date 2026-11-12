package main

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Syluxso/byz-platform/httpx"
	"github.com/Syluxso/byz-platform/iam"
	"github.com/Syluxso/byz-platform/obs"
)

type fixture struct {
	key     *rsa.PrivateKey
	handler http.Handler
	cluster *kfake.Cluster
	a       *app
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	v, err := iam.NewVerifier(context.Background(), iam.Options{
		Keyfunc: func(*jwt.Token) (any, error) { return &key.PublicKey, nil },
		Realm:   serviceName,
	})
	if err != nil {
		t.Fatal(err)
	}
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(2, "byz.test.one"))
	if err != nil {
		t.Skipf("kfake unavailable: %v", err)
	}
	t.Cleanup(cluster.Close)
	ka, err := NewKafkaAdmin(cluster.ListenAddrs())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ka.Close)
	a := &app{ka: ka, verifier: v, logBuf: obs.NewBuffer(0)}
	return &fixture{key: key, cluster: cluster, a: a, handler: httpx.Chain(a.routes(v.FromRequest), httpx.RequestID, httpx.CORS(corsOptions))}
}

func (f *fixture) do(t *testing.T, method, path, body string, authed bool) *httptest.ResponseRecorder {
	t.Helper()
	var rdr *strings.Reader
	if body != "" {
		rdr = strings.NewReader(body)
	} else {
		rdr = strings.NewReader("")
	}
	req := httptest.NewRequest(method, path, rdr)
	if authed {
		claims := jwt.MapClaims{"sub": "op", "organization_id": "sys", "exp": time.Now().Add(time.Hour).Unix()}
		s, _ := jwt.NewWithClaims(jwt.SigningMethodRS256, claims).SignedString(f.key)
		req.Header.Set("Authorization", "Bearer "+s)
	}
	rr := httptest.NewRecorder()
	f.handler.ServeHTTP(rr, req)
	return rr
}

func TestAuthAndHealth(t *testing.T) {
	f := newFixture(t)
	if rr := f.do(t, "GET", "/actuator/health", "", false); rr.Code != 200 || strings.TrimSpace(rr.Body.String()) != `{"status":"UP"}` {
		t.Fatalf("health: %d %s", rr.Code, rr.Body.String())
	}
	if rr := f.do(t, "GET", "/readyz", "", false); rr.Code != 200 {
		t.Fatalf("readyz: %d %s", rr.Code, rr.Body.String())
	}
	if rr := f.do(t, "GET", "/api/v1/topics", "", false); rr.Code != 401 || !strings.Contains(rr.Header().Get("WWW-Authenticate"), serviceName) {
		t.Fatalf("unauthenticated: %d %v", rr.Code, rr.Header())
	}
	req := httptest.NewRequest("OPTIONS", "/api/v1/topics", nil)
	req.Header.Set("Origin", "https://sys.byzantineapp.dev")
	rr := httptest.NewRecorder()
	f.handler.ServeHTTP(rr, req)
	if rr.Code != 204 || rr.Header().Get("Access-Control-Allow-Headers") != "*" || !strings.Contains(rr.Header().Get("Access-Control-Allow-Methods"), "DELETE") {
		t.Fatalf("preflight: %d %v", rr.Code, rr.Header())
	}
	if rr := f.do(t, "DELETE", "/api/v1/topics", "", true); rr.Code != 405 {
		t.Fatalf("method not allowed: %d", rr.Code)
	}
}

func TestTopicsLifecycle(t *testing.T) {
	f := newFixture(t)

	rr := f.do(t, "GET", "/api/v1/topics", "", true)
	if rr.Code != 200 {
		t.Fatalf("list: %d %s", rr.Code, rr.Body.String())
	}
	var list []TopicSummary
	_ = json.Unmarshal(rr.Body.Bytes(), &list)
	if len(list) != 1 || list[0].Name != "byz.test.one" || list[0].Partitions != 2 {
		t.Fatalf("list = %+v", list)
	}

	rr = f.do(t, "POST", "/api/v1/topics", `{"name":"byz.test.two","partitions":1}`, true)
	if rr.Code != 201 || !strings.Contains(rr.Body.String(), `"name":"byz.test.two"`) {
		t.Fatalf("create: %d %s", rr.Code, rr.Body.String())
	}
	rr = f.do(t, "POST", "/api/v1/topics", `{"name":"byz.test.two"}`, true)
	if rr.Code != 409 || !strings.Contains(rr.Body.String(), `"code":"events.conflict"`) || !strings.Contains(rr.Body.String(), `"title":"Conflict"`) {
		t.Fatalf("duplicate: %d %s", rr.Code, rr.Body.String())
	}
	rr = f.do(t, "POST", "/api/v1/topics", `{"name":""}`, true)
	if rr.Code != 400 {
		t.Fatalf("empty name: %d %s", rr.Code, rr.Body.String())
	}
	rr = f.do(t, "GET", "/api/v1/topics/nope", "", true)
	if rr.Code != 404 || !strings.Contains(rr.Body.String(), "events.not_found") {
		t.Fatalf("missing topic: %d %s", rr.Code, rr.Body.String())
	}
	rr = f.do(t, "GET", "/api/v1/topics/bootstrap", "", true)
	if rr.Code != 404 {
		t.Fatalf("GET bootstrap must 404: %d", rr.Code)
	}

	rr = f.do(t, "POST", "/api/v1/topics/bootstrap", "", true)
	if rr.Code != 200 {
		t.Fatalf("bootstrap: %d %s", rr.Code, rr.Body.String())
	}
	var boot BootstrapTopicsResponse
	_ = json.Unmarshal(rr.Body.Bytes(), &boot)
	if len(boot.Created) != len(platformTopics) || len(boot.Existing) != 0 {
		t.Fatalf("bootstrap = %+v (want %d created)", boot, len(platformTopics))
	}
	found := false
	for _, n := range boot.Created {
		if n == "byz.faults" {
			found = true
		}
	}
	if !found {
		t.Fatal("byz.faults missing from platform topics")
	}
	rr = f.do(t, "POST", "/api/v1/topics/bootstrap", "", true)
	_ = json.Unmarshal(rr.Body.Bytes(), &boot)
	if len(boot.Existing) != len(platformTopics) {
		t.Fatalf("second bootstrap should find all existing: %+v", boot)
	}
}

func TestPeekAndLag(t *testing.T) {
	f := newFixture(t)
	brokers := f.cluster.ListenAddrs()

	// Produce three records, then peek the last two.
	prod, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.DefaultProduceTopic("byz.test.one"))
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if err := prod.ProduceSync(context.Background(), &kgo.Record{Key: []byte("k"), Value: []byte(`{"n":` + string(rune('0'+i)) + `}`)}).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	prod.Close()

	rr := f.do(t, "GET", "/api/v1/topics/byz.test.one/messages?limit=2", "", true)
	if rr.Code != 200 {
		t.Fatalf("peek: %d %s", rr.Code, rr.Body.String())
	}
	var peek TopicMessagesResponse
	_ = json.Unmarshal(rr.Body.Bytes(), &peek)
	if peek.Topic != "byz.test.one" || peek.Limit != 2 || len(peek.Messages) == 0 || len(peek.Messages) > 2 || peek.Messages[0].Value == nil {
		t.Fatalf("peek = %+v", peek)
	}

	// Consume with a group and commit so lag can be computed.
	cons, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumerGroup("lag-test"), kgo.ConsumeTopics("byz.test.one"), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	seen := 0
	for seen < 3 && ctx.Err() == nil {
		fetches := cons.PollFetches(ctx)
		fetches.EachRecord(func(*kgo.Record) { seen++ })
	}
	if err := cons.CommitUncommittedOffsets(ctx); err != nil {
		t.Fatal(err)
	}
	cons.Close()

	rr = f.do(t, "GET", "/api/v1/consumer-groups", "", true)
	if rr.Code != 200 || !strings.Contains(rr.Body.String(), "lag-test") {
		t.Fatalf("groups: %d %s", rr.Code, rr.Body.String())
	}
	rr = f.do(t, "GET", "/api/v1/consumer-groups/lag-test/lag", "", true)
	if rr.Code != 200 {
		t.Fatalf("lag: %d %s", rr.Code, rr.Body.String())
	}
	// Only partitions the group actually committed appear, as before; all
	// three records shared one key, so at least one partition is reported
	// and nothing is behind.
	var lag []LagPartition
	_ = json.Unmarshal(rr.Body.Bytes(), &lag)
	var total, committed int64
	for _, p := range lag {
		total += p.Lag
		committed += p.CommittedOffset
	}
	if len(lag) == 0 || total != 0 || committed != 3 {
		t.Fatalf("lag = %+v", lag)
	}
	if rr := f.do(t, "GET", "/api/v1/consumer-groups/ghost/lag", "", true); rr.Code != 404 && rr.Code != 200 {
		t.Fatalf("unknown group: %d %s", rr.Code, rr.Body.String())
	}

	rr = f.do(t, "GET", "/api/v1/admin/logs?lines=50", "", true)
	if rr.Code != 200 || !strings.HasPrefix(strings.TrimSpace(rr.Body.String()), "[") {
		t.Fatalf("admin logs: %d %s", rr.Code, rr.Body.String())
	}
}
