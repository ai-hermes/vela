package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

type childListStore struct {
	*callbackAPIStore
	list func(string, domain.RequestFilter, int) []domain.Request
}

func (s childListStore) ListRequests(_ context.Context, tenant string, filter domain.RequestFilter, limit int) ([]domain.Request, error) {
	return s.list(tenant, filter, limit), nil
}

func TestListRequestsParentFilter(t *testing.T) {
	parentID, childID, olderID := uuid.New(), uuid.New(), uuid.New()
	created := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	child := domain.Request{ID: childID, ParentRequestID: &parentID, CreatedAt: created, Status: "admitted", ObservedTokens: 12}
	older := domain.Request{ID: olderID, ParentRequestID: &parentID, CreatedAt: created.Add(-time.Second), Status: "failed"}
	for _, tc := range []struct {
		name, token, tenant, cursor string
		rows                        []domain.Request
		wantCursor                  bool
	}{
		{name: "first page", token: "tenant-key-a", tenant: "tenant-a", rows: []domain.Request{child, older}, wantCursor: true},
		{name: "second page", token: "tenant-key-a", tenant: "tenant-a", cursor: mustEncodeRequestCursor(t, child), rows: []domain.Request{older}},
		{name: "other tenant", token: "tenant-key-b", tenant: "tenant-b"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			router := API{Store: childListStore{newCallbackAPIStore(), func(tenant string, filter domain.RequestFilter, limit int) []domain.Request {
				if tenant != tc.tenant || filter.ParentRequestID == nil || *filter.ParentRequestID != parentID || limit != 2 {
					t.Fatalf("tenant=%q filter=%+v lookahead limit=%d", tenant, filter, limit)
				}
				if tc.cursor != "" && (filter.CursorTime == nil || !filter.CursorTime.Equal(created) || filter.CursorID == nil || *filter.CursorID != childID) {
					t.Fatalf("incorrect decoded cursor: %+v", filter)
				}
				return tc.rows
			}}}.Router()

			path := "/v1/requests?limit=1&parentRequestId=" + parentID.String()
			if tc.cursor != "" {
				path += "&cursor=" + tc.cursor
			}
			req := httptest.NewRequest(http.MethodGet, path, nil)
			req.Header.Set("Authorization", "Bearer "+tc.token)
			res := httptest.NewRecorder()
			router.ServeHTTP(res, req)
			var page struct {
				Items      []requestResponse `json:"items"`
				NextCursor *string           `json:"nextCursor"`
			}
			if err := json.Unmarshal(res.Body.Bytes(), &page); res.Code != http.StatusOK || err != nil {
				t.Fatalf("status=%d page=%s err=%v", res.Code, res.Body.String(), err)
			}
			if len(page.Items) != min(len(tc.rows), 1) || (page.NextCursor != nil) != tc.wantCursor {
				t.Fatalf("unexpected page: %s", res.Body.String())
			}
			if len(page.Items) == 1 && (page.Items[0].ID != tc.rows[0].ID || page.Items[0].ParentRequestID == nil || *page.Items[0].ParentRequestID != parentID) {
				t.Fatalf("unexpected child: %s", res.Body.String())
			}
			if tc.wantCursor && (*page.NextCursor != mustEncodeRequestCursor(t, child) || page.Items[0].TokensUsed == nil || *page.Items[0].TokensUsed != 12) {
				t.Fatalf("first page cursor or observed usage incorrect: %s", res.Body.String())
			}
		})
	}
}

func mustEncodeRequestCursor(t *testing.T, request domain.Request) string {
	t.Helper()
	cursor, err := encodeCursor(request.CreatedAt, request.ID)
	if err != nil {
		t.Fatal(err)
	}
	return cursor
}
