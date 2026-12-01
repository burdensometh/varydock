package observe

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"

	"varydock/store"
)

type Admin struct {
	Cache     *store.Cache
	Journal   *Journal
	Clock     *Clock
	Faults    *Faults
	Admission func() AdmissionStatus
}

func (a Admin) Handler() http.Handler {
	if err := a.validate(); err != nil {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			writeProblem(w, http.StatusServiceUnavailable, err.Error())
		})
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/health", a.health)
	mux.HandleFunc("GET /v1/status", a.status)
	mux.HandleFunc("GET /v1/storage", a.storage)
	mux.HandleFunc("GET /v1/events", a.events)
	mux.HandleFunc("GET /v1/events/page", a.eventPage)
	mux.HandleFunc("GET /v1/report", a.report)
	mux.HandleFunc("GET /v1/clock", a.clock)
	if a.Faults != nil {
		mux.HandleFunc("POST /v1/clock", a.advance)
		mux.HandleFunc("POST /v1/fault", a.arm)
		mux.HandleFunc("GET /v1/fault", a.fault)
		mux.HandleFunc("DELETE /v1/fault", a.release)
		mux.HandleFunc("POST /v1/collect", a.collect)
	}
	return mux
}

func (a Admin) status(w http.ResponseWriter, _ *http.Request) {
	type status struct {
		Storage   store.Status     `json:"storage"`
		Journal   Counter          `json:"journal"`
		Admission *AdmissionStatus `json:"admission,omitempty"`
	}
	result := status{Storage: a.Cache.Status(), Journal: a.Journal.Status()}
	if a.Admission != nil {
		admission := a.Admission()
		result.Admission = &admission
	}
	writeJSON(w, http.StatusOK, result)
}

func (a Admin) storage(w http.ResponseWriter, r *http.Request) {
	f := store.InventoryFilter{Origin: r.URL.Query().Get("origin"), Target: r.URL.Query().Get("target")}
	inventory, err := a.Cache.Inventory(f, a.Clock.Now())
	if err != nil {
		writeProblem(w, http.StatusServiceUnavailable, "cache inventory unavailable")
		return
	}
	writeJSON(w, http.StatusOK, inventory)
}

func (a Admin) events(w http.ResponseWriter, r *http.Request) {
	limit := 50
	if s := r.URL.Query().Get("limit"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n < 1 || n > maxRecent {
			writeProblem(w, http.StatusBadRequest, "limit must be between 1 and 512")
			return
		}
		limit = n
	}
	writeJSON(w, http.StatusOK, a.Journal.Recent(limit))
}

func (a Admin) eventPage(w http.ResponseWriter, r *http.Request) {
	limit := defaultPageLimit
	if s := r.URL.Query().Get("limit"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n < 1 || n > maxPageLimit {
			writeProblem(w, http.StatusBadRequest, "limit must be between 1 and 512")
			return
		}
		limit = n
	}
	var cursor *string
	if token := r.URL.Query().Get("cursor"); token != "" {
		cursor = &token
	}
	page, err := a.Journal.Page(cursor, limit)
	if err != nil {
		writeProblem(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, page)
}

func (a Admin) report(w http.ResponseWriter, r *http.Request) {
	filter := Filter{Origin: r.URL.Query().Get("origin"), Target: r.URL.Query().Get("target")}
	report, err := a.Journal.Report(filter)
	if err != nil {
		writeProblem(w, http.StatusInternalServerError, "journal report unavailable")
		return
	}
	writeJSON(w, http.StatusOK, report)
}

func (a Admin) clock(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"at": a.Clock.Now(), "manual": a.Clock.Manual()})
}

func (a Admin) advance(w http.ResponseWriter, r *http.Request) {
	var input struct {
		Advance *int64 `json:"advance_seconds"`
	}
	if err := readJSON(w, r, &input); err != nil || input.Advance == nil {
		writeProblem(w, http.StatusBadRequest, "expected advance_seconds")
		return
	}
	at, err := a.Clock.Advance(*input.Advance)
	if err != nil {
		writeProblem(w, http.StatusConflict, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"at": at, "manual": true})
}

func (a Admin) arm(w http.ResponseWriter, r *http.Request) {
	var spec FaultSpec
	if err := readJSON(w, r, &spec); err != nil {
		writeProblem(w, http.StatusBadRequest, "invalid fault specification")
		return
	}
	if err := a.Faults.Arm(spec); err != nil {
		writeProblem(w, http.StatusConflict, err.Error())
		return
	}
	writeJSON(w, http.StatusAccepted, a.Faults.Status())
}

func (a Admin) fault(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, a.Faults.Status())
}

func (a Admin) release(w http.ResponseWriter, _ *http.Request) {
	a.Faults.Release()
	writeJSON(w, http.StatusOK, a.Faults.Status())
}

func (a Admin) collect(w http.ResponseWriter, r *http.Request) {
	var input struct {
		Apply bool `json:"apply"`
	}
	if err := readJSON(w, r, &input); err != nil {
		writeProblem(w, http.StatusBadRequest, "invalid collection request")
		return
	}
	result, err := a.Cache.Collect(input.Apply)
	if err != nil {
		writeProblem(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func readJSON(w http.ResponseWriter, r *http.Request, value any) error {
	reader := http.MaxBytesReader(w, r.Body, 8192)
	defer reader.Close()
	decoder := json.NewDecoder(reader)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(value); err != nil {
		return err
	}
	if decoder.Decode(new(any)) != io.EOF {
		return errors.New("one JSON object is required")
	}
	return nil
}

func writeProblem(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
