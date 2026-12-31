package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

type switchingResumeProvisioner struct {
	Provisioner
	called bool
}

func (p *switchingResumeProvisioner) ResumeAggregate(context.Context, string, uuid.UUID, string) error {
	p.called = true
	return domain.ErrAggregateConfigSwitching
}

func TestAdminResumeConflictsWhenConfigSwitchWins(t *testing.T) {
	for _, state := range []string{"suspended", "config_switching"} {
		t.Run(state, func(t *testing.T) {
			p := &switchingResumeProvisioner{}
			const token = "admin-token-32-characters-long"
			router := API{AdminToken: token, Provisioner: p,
				Store: fakeCancelStore{binding: domain.AggregateBinding{State: state}},
			}.Router()
			request := httptest.NewRequest(http.MethodPost, "/admin/v1/tenants/tenant/agents/"+
				uuid.NewString()+"/aggregate-bindings/default/resume", nil)
			request.Header.Set("Authorization", "Bearer "+token)
			response := httptest.NewRecorder()
			router.ServeHTTP(response, request)
			if response.Code != http.StatusConflict || !strings.Contains(response.Body.String(), domain.ErrAggregateNotSuspended.Error()) ||
				p.called != (state == "suspended") {
				t.Fatalf("resume status=%d body=%s provisioner called=%v", response.Code, response.Body, p.called)
			}
		})
	}
}
