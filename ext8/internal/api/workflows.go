package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"slices"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/google/uuid"

	"github.com/Prayag-Srivastava/dispatch/internal/store"
	"github.com/Prayag-Srivastava/dispatch/internal/workflow"
)

// maxWorkflowSteps bounds one workflow: each step is a row and a job, all
// created in one transaction.
const maxWorkflowSteps = 100

var stepName = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// CreateWorkflow handles POST /workflows (Extension 6).
//
//	{"name": "onboarding",
//	 "steps": {
//	   "create_user":     {"type": "echo"},
//	   "send_email":      {"type": "webhook", "payload": {...}, "depends_on": ["create_user"]},
//	   "provision_trial": {"type": "echo",    "depends_on": ["create_user"]},
//	   "notify_slack":    {"type": "webhook", "payload": {...}, "depends_on": ["send_email", "provision_trial"]}}}
//
//	201 created: the run with every step's status (roots already queued)
//	400 malformed JSON
//	413 body over 1 MB
//	422 bad names/types/payloads, too many steps, unknown dependency, or a CYCLE
func (h *Handler) CreateWorkflow(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			writeError(w, http.StatusRequestEntityTooLarge, "body too large")
			return
		}
		writeError(w, http.StatusBadRequest, "cannot read body")
		return
	}
	var req struct {
		Name  string `json:"name"`
		Steps map[string]struct {
			Type      string          `json:"type"`
			Payload   json.RawMessage `json:"payload"`
			DependsOn []string        `json:"depends_on"`
		} `json:"steps"`
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON")
		return
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		writeError(w, http.StatusBadRequest, "invalid JSON: unexpected data after the object")
		return
	}
	if req.Name == "" || len(req.Name) > 100 {
		writeError(w, http.StatusUnprocessableEntity, "name (1-100 chars) required")
		return
	}
	if len(req.Steps) == 0 || len(req.Steps) > maxWorkflowSteps {
		writeError(w, http.StatusUnprocessableEntity, "a workflow needs 1-100 steps")
		return
	}

	graph := map[string][]string{}
	specs := make([]store.WorkflowStepSpec, 0, len(req.Steps))
	for name, st := range req.Steps {
		if !stepName.MatchString(name) {
			writeError(w, http.StatusUnprocessableEntity, "step names must be 1-64 characters of A-Z, a-z, 0-9, _ or -")
			return
		}
		if st.Type == "" {
			writeError(w, http.StatusUnprocessableEntity, "step "+name+": type required")
			return
		}
		payload := st.Payload
		if len(payload) == 0 {
			payload = json.RawMessage(`{}`)
		} else if payload[0] != '{' {
			writeError(w, http.StatusUnprocessableEntity, "step "+name+": payload must be an object")
			return
		}
		graph[name] = st.DependsOn
		specs = append(specs, store.WorkflowStepSpec{Name: name, Type: st.Type, Payload: payload, DependsOn: st.DependsOn})
	}
	// Unknown dependencies and cycles (Kahn's algorithm) -> 422. A cycle
	// would make its steps wait for each other forever.
	if _, err := workflow.Validate(graph); err != nil {
		writeError(w, http.StatusUnprocessableEntity, err.Error())
		return
	}
	// Stable insert order (map iteration order is random).
	slices.SortFunc(specs, func(a, b store.WorkflowStepSpec) int {
		switch {
		case a.Name < b.Name:
			return -1
		case a.Name > b.Name:
			return 1
		}
		return 0
	})

	run, err := h.store.CreateWorkflow(r.Context(), apiKeyFrom(r.Context()), req.Name, specs)
	if err != nil {
		slog.ErrorContext(r.Context(), "create workflow", "err", err,
			"request_id", middleware.GetReqID(r.Context()))
		writeError(w, http.StatusInternalServerError, "internal error")
		return
	}
	writeJSON(w, http.StatusCreated, run)
}

// GetWorkflow handles GET /workflows/{id}: the run and every step's status,
// or 404 (doesn't exist, another key's, or not a UUID).
func (h *Handler) GetWorkflow(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	if _, err := uuid.Parse(id); err != nil {
		writeError(w, http.StatusNotFound, "workflow not found")
		return
	}
	run, err := h.store.GetWorkflow(r.Context(), apiKeyFrom(r.Context()), id)
	switch {
	case errors.Is(err, store.ErrNotFound):
		writeError(w, http.StatusNotFound, "workflow not found")
	case err != nil:
		slog.ErrorContext(r.Context(), "get workflow", "err", err,
			"request_id", middleware.GetReqID(r.Context()))
		writeError(w, http.StatusInternalServerError, "internal error")
	default:
		writeJSON(w, http.StatusOK, run)
	}
}
