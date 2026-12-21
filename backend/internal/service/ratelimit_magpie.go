package service

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"
)

func (a *Account) IsMagpieUpstream() bool {
	return a != nil && a.Type == AccountTypeAPIKey && a.Notes != nil &&
		strings.Contains(strings.ToUpper(*a.Notes), "[MAGPIE_UPSTREAM]")
}

func isMagpieFactoryLimit(a *Account, status int, body []byte) bool {
	if status != http.StatusPaymentRequired || !a.IsMagpieUpstream() {
		return false
	}
	msg := extractUpstreamErrorMessage(body)
	if msg == "" && !json.Valid(body) {
		msg = string(body)
	}
	msg = strings.ToLower(strings.TrimSpace(msg))
	for _, period := range []string{"5-hour", "weekly", "monthly"} {
		if strings.Contains(msg, "factory: you've reached your "+period+" standard usage limit") {
			return true
		}
	}
	return false
}

func (s *RateLimitService) scheduleMagpieRecovery(a *Account) {
	id := a.ID
	if _, running := s.magpieProbes.LoadOrStore(id, struct{}{}); running {
		return
	}
	// Bridge the async write locally. Keep it shorter than the minimum buffered reset.
	bridge := time.Now().UTC().Add(10 * time.Second)
	if s.runtimeBlocker != nil {
		s.runtimeBlocker.BlockAccountScheduling(a, bridge, "magpie_factory_probe")
	}
	base, key := a.GetCredential("base_url"), a.GetCredential("api_key")
	account := &Account{ID: id, Platform: a.Platform, Type: a.Type}
	go func() {
		defer s.magpieProbes.Delete(id)
		extender, ok := s.accountRepo.(accountRateLimitExtender)
		persist := func(until time.Time) {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			if !ok || extender.SetRateLimitedIfLater(ctx, id, until) != nil {
				slog.Warn("magpie_rate_limit_write_failed", "account_id", id)
			}
		}
		persist(bridge)
		until := s.magpieReset(base, key)
		if until.IsZero() {
			until = time.Now().UTC().Add(5 * time.Minute)
			slog.Warn("magpie_factory_quota_unavailable", "account_id", id, "retry_at", until)
		}
		if s.runtimeBlocker != nil {
			s.runtimeBlocker.BlockAccountScheduling(account, until, "magpie_factory_limit")
		}
		persist(until)
	}()
}

var magpieClient = &http.Client{
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

func (s *RateLimitService) magpieReset(base, key string) time.Time {
	base, err := validateGatewayOutboundURL(s.cfg, strings.TrimSpace(base))
	if err != nil || key == "" || strings.ContainsAny(base, "?#") {
		return time.Time{}
	}
	endpoint := strings.TrimSuffix(strings.TrimRight(base, "/"), "/v1") + "/v1/magpie/quotas"
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, wait := range []time.Duration{0, 500 * time.Millisecond, 1500 * time.Millisecond} {
		if wait > 0 {
			select {
			case <-ctx.Done():
				return time.Time{}
			case <-time.After(wait):
			}
		}
		until, ok := readMagpieQuota(ctx, endpoint, key)
		if !ok || !until.IsZero() {
			return until
		}
		// The first GET triggers a refresh; subsequent reads must not trigger another.
		endpoint = strings.TrimSuffix(endpoint, "?kept=1") + "?kept=1"
	}
	return time.Time{}
}

type magpieQuota struct {
	Provider string    `json:"provider"`
	ReadAt   time.Time `json:"readAt"`
	Windows  []struct {
		Name     string  `json:"name"`
		Used     float64 `json:"used"`
		ResetsAt string  `json:"resetsAt"`
	} `json:"windows"`
}

func readMagpieQuota(ctx context.Context, endpoint, key string) (time.Time, bool) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return time.Time{}, false
	}
	req.Header.Set("Authorization", "Bearer "+key)
	resp, err := magpieClient.Do(req)
	if err != nil {
		return time.Time{}, false
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return time.Time{}, false
	}
	var result struct {
		Data []magpieQuota `json:"data"`
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil || json.Unmarshal(body, &result) != nil {
		return time.Time{}, false
	}
	return magpieFactoryReset(result.Data, time.Now().UTC()), true
}

func magpieFactoryReset(data []magpieQuota, now time.Time) time.Time {
	var factory *magpieQuota
	for i := range data {
		if data[i].Provider == "factory" {
			if factory != nil {
				return time.Time{}
			}
			factory = &data[i]
		}
	}
	if factory == nil || now.Sub(factory.ReadAt) > time.Minute || factory.ReadAt.After(now.Add(10*time.Second)) {
		return time.Time{}
	}
	var latest time.Time
	for _, w := range factory.Windows {
		switch w.Name {
		case "5 hours", "7 days", "30 days":
			reset, err := time.Parse(time.RFC3339Nano, w.ResetsAt)
			if w.Used >= 100 && err == nil && reset.After(now) && reset.After(latest) {
				latest = reset
			}
		}
	}
	if latest.IsZero() {
		return time.Time{}
	}
	return latest.UTC().Add(10 * time.Second)
}
