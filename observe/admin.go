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
	mux.HandleFunc("GET /v1/report", a.report)
	mux.HandleFunc("GET /v1/clock", a.clock)
	if a.Faults != nil {
		mux.HandleFunc("POST /v1/clock", a.advance)
		mux.HandleFunc("POST /v1/fault", a.arm)
		mux.HandleFunc("GET /v1/fault", a.fault)
		mux.HandleFunc("DELETE /v1/fault", a.release)
		mux.HandleFunc("POST /v1/collect", a.collect)
		mux.HandleFunc("POST /v1/migrate", a.migrate)
	}
	mux.HandleFunc("GET /v1/corruptions", a.corruptions)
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

// migrate upgrades v1 single-file manifests to independently verifiable v2
// segments. With no body it converts every remaining v1 resource; a target
// resource may be selected by request target or origin URL.
func (a Admin) migrate(w http.ResponseWriter, r *http.Request) {
	var input struct {
		Target string `json:"target"`
		Origin string `json:"origin"`
	}
	if r.ContentLength != 0 {
		if err := readJSON(w, r, &input); err != nil {
			writeProblem(w, http.StatusBadRequest, "invalid migration request")
			return
		}
	}
	if input.Target != "" || input.Origin != "" {
		inventory, err := a.Cache.Inventory(store.InventoryFilter{Origin: input.Origin, Target: input.Target}, a.Clock.Now())
		if err != nil {
			writeProblem(w, http.StatusServiceUnavailable, err.Error())
			return
		}
		if len(inventory.Resources) != 1 {
			writeProblem(w, http.StatusNotFound, "migration target does not identify one resource")
			return
		}
		receipt, err := a.Cache.Migrate(r.Context(), inventory.Resources[0].Resource)
		if err != nil {
			writeProblem(w, http.StatusConflict, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"migrated": []store.Resource{inventory.Resources[0].Resource}, "receipt": receipt})
		return
	}
	migrated, problems, err := a.Cache.MigrateAll(r.Context())
	if err != nil {
		writeProblem(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"migrated": migrated, "issues": problems})
}

func (a Admin) corruptions(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"corruptions": a.Cache.Corruptions()})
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
