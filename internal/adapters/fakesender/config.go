package fakesender

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"relay/internal/domain"
)

// Set is one fake sender per channel.
type Set map[domain.Channel]*Sender

var channels = []domain.Channel{domain.ChannelSMS, domain.ChannelWhatsApp, domain.ChannelEmail}

// NewSet builds one fake sender per channel, configured from environment
// variables read through getenv:
//
//	FAKE_<CHANNEL>_DOWN                  true / false
//	FAKE_<CHANNEL>_ERROR_RATE            0..1
//	FAKE_<CHANNEL>_PERMANENT_ERROR_RATE  0..1
//	FAKE_<CHANNEL>_TIMEOUT_RATE          0..1
//	FAKE_<CHANNEL>_LATENCY               duration, e.g. 150ms
//
// where <CHANNEL> is SMS, WHATSAPP or EMAIL.
func NewSet(getenv func(string) string, log *slog.Logger) (Set, error) {
	set := Set{}
	for _, c := range channels {
		faults, err := faultsFromEnv(getenv, "FAKE_"+strings.ToUpper(string(c))+"_")
		if err != nil {
			return nil, err
		}
		sender := New(c, log)
		sender.SetFaults(faults)
		set[c] = sender
	}
	return set, nil
}

func faultsFromEnv(getenv func(string) string, prefix string) (Faults, error) {
	var f Faults
	var err error
	if v := getenv(prefix + "DOWN"); v != "" {
		if f.Down, err = strconv.ParseBool(v); err != nil {
			return f, fmt.Errorf("%sDOWN: %w", prefix, err)
		}
	}
	for name, target := range map[string]*float64{
		"ERROR_RATE": &f.ErrorRate, "PERMANENT_ERROR_RATE": &f.PermanentErrorRate, "TIMEOUT_RATE": &f.TimeoutRate,
	} {
		if v := getenv(prefix + name); v != "" {
			if *target, err = strconv.ParseFloat(v, 64); err != nil {
				return f, fmt.Errorf("%s%s: %w", prefix, name, err)
			}
		}
	}
	if v := getenv(prefix + "LATENCY"); v != "" {
		if f.Latency, err = time.ParseDuration(v); err != nil {
			return f, fmt.Errorf("%sLATENCY: %w", prefix, err)
		}
	}
	if err := f.Validate(); err != nil {
		return f, fmt.Errorf("%s*: %w", prefix, err)
	}
	return f, nil
}

// AdminHandler exposes the fault configuration over HTTP so a running worker
// can be broken and repaired on demand (used by the chaos scenario):
//
//	GET /faults            current faults of every channel
//	PUT /faults/{channel}  replace the faults of one channel (JSON Faults)
//
// It only exists because the providers are fakes.
func (set Set) AdminHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /faults", func(w http.ResponseWriter, _ *http.Request) {
		all := map[domain.Channel]Faults{}
		for c, s := range set {
			all[c] = s.Faults()
		}
		writeJSON(w, http.StatusOK, all)
	})
	mux.HandleFunc("PUT /faults/{channel}", func(w http.ResponseWriter, r *http.Request) {
		sender, ok := set[domain.Channel(r.PathValue("channel"))]
		if !ok {
			http.Error(w, "unknown channel", http.StatusNotFound)
			return
		}
		var f Faults
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<10))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&f); err != nil {
			http.Error(w, "invalid faults: "+err.Error(), http.StatusBadRequest)
			return
		}
		if err := f.Validate(); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		sender.SetFaults(f)
		sender.log.Warn("fake provider faults changed", "provider", sender.Provider(),
			"down", f.Down, "error_rate", f.ErrorRate, "permanent_error_rate", f.PermanentErrorRate,
			"timeout_rate", f.TimeoutRate, "latency", f.Latency.String())
		writeJSON(w, http.StatusOK, f)
	})
	return mux
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
