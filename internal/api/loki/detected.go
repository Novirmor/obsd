package loki

import (
	"net/http"

	"github.com/novirmor/obsd/internal/api/apiutil"
	"github.com/novirmor/obsd/internal/tenant"
)

// Defaults for the lines read and the fields or values returned.
const detectedLimit = 1000

func (a *API) detectedLabels(w http.ResponseWriter, r *http.Request) {
	start, end, err := a.parseRange(r)
	if err != nil {
		badRequest(w, err)
		return
	}
	ls, err := a.Engine.DetectedLabels(r.Context(), tenant.From(r.Context()), r.FormValue("query"), start, end)
	if err != nil {
		fail(w, err)
		return
	}
	apiutil.WriteJSON(w, 200, map[string]any{"detectedLabels": ls})
}

func (a *API) detectedFields(w http.ResponseWriter, r *http.Request) {
	start, end, err := a.parseRange(r)
	if err != nil {
		badRequest(w, err)
		return
	}
	limit := apiutil.IntParam(r, "limit", detectedLimit)
	fs, err := a.Engine.DetectedFields(r.Context(), tenant.From(r.Context()), r.FormValue("query"), start, end,
		apiutil.IntParam(r, "line_limit", detectedLimit), limit)
	if err != nil {
		fail(w, err)
		return
	}
	apiutil.WriteJSON(w, 200, map[string]any{"fields": fs, "limit": limit})
}

func (a *API) detectedFieldValues(w http.ResponseWriter, r *http.Request) {
	start, end, err := a.parseRange(r)
	if err != nil {
		badRequest(w, err)
		return
	}
	limit := apiutil.IntParam(r, "limit", detectedLimit)
	vs, err := a.Engine.DetectedFieldValues(r.Context(), tenant.From(r.Context()), r.FormValue("query"), r.PathValue("name"), start, end,
		apiutil.IntParam(r, "line_limit", detectedLimit), limit)
	if err != nil {
		fail(w, err)
		return
	}
	if len(vs) == 0 { // as Loki answers for an unknown field
		apiutil.WriteJSON(w, 200, map[string]any{})
		return
	}
	apiutil.WriteJSON(w, 200, map[string]any{"values": vs, "limit": limit})
}
