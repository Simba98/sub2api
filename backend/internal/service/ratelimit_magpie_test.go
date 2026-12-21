//go:build unit

package service

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

func TestMagpieFactoryMatch(t *testing.T) {
	notes := "private [magpie_UPSTREAM] test"
	a := &Account{Type: AccountTypeAPIKey, Notes: &notes}
	for _, period := range []string{"5-hour", "weekly", "monthly"} {
		body := []byte(fmt.Sprintf(`{"error":{"message":"Factory: You've reached your %s standard usage limit."}}`, period))
		require.True(t, shouldFailoverOpenAIPassthroughResponse(a, 402, body))
		require.False(t, isMagpieFactoryLimit(a, 403, body))
		require.False(t, isMagpieFactoryLimit(&Account{Type: AccountTypeAPIKey}, 402, body))
		require.False(t, isMagpieFactoryLimit(&Account{Type: AccountTypeOAuth, Notes: &notes}, 402, body))
	}
	for _, msg := range []string{"Factory: Subscription expired", "Factory: Extra Usage balance insufficient", "Factory: You've reached your weekly Droid Core usage limit", "Other: You've reached your weekly standard usage limit"} {
		require.False(t, isMagpieFactoryLimit(a, 402, []byte(msg)))
	}
}

func TestMagpieFactoryReset(t *testing.T) {
	now := time.Date(2026, 12, 21, 7, 0, 0, 0, time.UTC)
	var data []magpieQuota
	require.NoError(t, json.Unmarshal([]byte(`[{"provider":"factory","readAt":"2026-12-21T07:00:00Z","windows":[
		{"name":"5 hours","used":100,"resetsAt":"2026-12-21T09:00:00Z"},
		{"name":"7 days","used":100,"resetsAt":"2026-12-25T09:00:00Z"},
		{"name":"30 days","used":99,"resetsAt":"2027-01-01T09:00:00Z"},
		{"name":"Droid Core · 30 days","used":100,"resetsAt":"2027-02-01T09:00:00Z"}
	]}]`), &data))
	require.Equal(t, now.Add(98*time.Hour+10*time.Second), magpieFactoryReset(data, now))
	data[0].Windows[2].Used = 100
	require.Equal(t, now.Add(266*time.Hour+10*time.Second), magpieFactoryReset(data, now))
	require.True(t, magpieFactoryReset(data, now.Add(2*time.Minute)).IsZero())
	require.True(t, magpieFactoryReset(append(data, data[0]), now).IsZero())
	data[0].Windows[2].ResetsAt = "bad"
	data[0].Windows[1].ResetsAt = now.Format(time.RFC3339)
	require.Equal(t, now.Add(2*time.Hour+10*time.Second), magpieFactoryReset(data, now))
	data[0].Windows[0].Used = 0
	require.True(t, magpieFactoryReset(data, now).IsZero())
}

type magpieTestRepo struct {
	AccountRepository
	writes chan time.Time
}

func (r *magpieTestRepo) SetRateLimitedIfLater(_ context.Context, _ int64, until time.Time) error {
	r.writes <- until
	return nil
}

func TestMagpieAsyncFailover(t *testing.T) {
	reset := time.Now().UTC().Add(time.Hour).Truncate(time.Millisecond)
	var calls atomic.Int32
	ready := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Header.Get("Authorization") != "Bearer isolated" || r.URL.Path != "/v1/magpie/quotas" {
			w.WriteHeader(403)
			return
		}
		select {
		case <-ready:
		case <-r.Context().Done():
			return
		}
		read := time.Now().UTC()
		if r.URL.Query().Get("kept") != "1" {
			read = read.Add(-time.Hour)
		}
		fmt.Fprintf(w, `{"data":[{"provider":"factory","readAt":%q,"windows":[{"name":"5 hours","used":100,"resetsAt":%q}]}]}`, read.Format(time.RFC3339Nano), reset.Format(time.RFC3339Nano))
	}))
	defer server.Close()
	cfg := &config.Config{}
	cfg.Security.URLAllowlist.AllowInsecureHTTP = true
	repo := &magpieTestRepo{writes: make(chan time.Time, 10)}
	s := NewRateLimitService(repo, nil, cfg, nil, nil)
	gateway := &OpenAIGatewayService{rateLimitService: s}
	s.SetAccountRuntimeBlocker(gateway)
	notes := "[MAGPIE_UPSTREAM]"
	a := &Account{ID: 1, Platform: PlatformOpenAI, Type: AccountTypeAPIKey, Notes: &notes, Credentials: map[string]any{"base_url": server.URL + "/v1/", "api_key": "isolated"}}
	body := []byte("Factory: You've reached your 5-hour standard usage limit")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.True(t, gateway.handleOpenAIAccountUpstreamError(ctx, a, 402, nil, body))
	require.True(t, gateway.isOpenAIAccountRuntimeBlocked(a))
	require.False(t, gateway.isOpenAIAccountRuntimeBlocked(&Account{ID: 2, Platform: PlatformOpenAI}))
	s.HandleUpstreamError(ctx, a, 402, nil, body)
	close(ready)
	require.Eventually(t, func() bool { _, active := s.magpieProbes.Load(a.ID); return !active }, 3*time.Second, 10*time.Millisecond)
	require.EqualValues(t, 2, calls.Load())
	require.Len(t, repo.writes, 2)
	require.True(t, (<-repo.writes).Before(reset))
	require.Equal(t, reset.Add(10*time.Second), <-repo.writes)
	require.False(t, a.Schedulable)
}

func TestMagpieUnavailableCooldown(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		http.Redirect(w, r, "/wrong", http.StatusFound)
	}))
	defer server.Close()
	cfg := &config.Config{}
	cfg.Security.URLAllowlist.AllowInsecureHTTP = true
	repo := &magpieTestRepo{writes: make(chan time.Time, 3)}
	s := NewRateLimitService(repo, nil, cfg, nil, nil)
	notes := "[MAGPIE_UPSTREAM]"
	a := &Account{ID: 2, Type: AccountTypeAPIKey, Notes: &notes, Credentials: map[string]any{"base_url": server.URL, "api_key": "isolated"}}
	start := time.Now()
	require.False(t, s.HandleUpstreamError(context.Background(), a, 402, nil, []byte("Factory: You've reached your monthly standard usage limit")))
	require.Eventually(t, func() bool { return len(repo.writes) == 2 }, time.Second, 10*time.Millisecond)
	<-repo.writes
	require.WithinDuration(t, start.Add(5*time.Minute), <-repo.writes, time.Second)
	require.EqualValues(t, 1, calls.Load())
}
