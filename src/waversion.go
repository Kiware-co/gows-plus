package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/store"
	waLog "go.mau.fi/whatsmeow/util/log"
)

// WhatsApp rejects clients that announce an old web client revision with
// "Client outdated (405)". The revision compiled into whatsmeow goes stale in a
// few months, so it is refreshed from web.whatsapp.com at boot and periodically.

// waVersionFloor is used when the live lookup fails and the compiled revision is older.
var waVersionFloor = store.WAVersionContainer{2, 3000, 1058171500}

const (
	waVersionEnv             = "WAHA_GOWS_WA_VERSION"
	waVersionFetchTimeout    = 15 * time.Second
	waVersionRefreshInterval = 6 * time.Hour
)

func parseWAVersion(raw string) (store.WAVersionContainer, error) {
	var v store.WAVersionContainer
	parts := strings.Split(strings.TrimSpace(raw), ".")
	if len(parts) != 3 {
		return v, fmt.Errorf("expected MAJOR.MINOR.REVISION, got %q", raw)
	}
	for i, p := range parts {
		n, err := strconv.ParseUint(p, 10, 32)
		if err != nil {
			return v, fmt.Errorf("bad version part %q: %w", p, err)
		}
		v[i] = uint32(n)
	}
	return v, nil
}

func waVersionNewer(a, b store.WAVersionContainer) bool {
	for i := range a {
		if a[i] != b[i] {
			return a[i] > b[i]
		}
	}
	return false
}

func fetchLatestWAVersion() (*store.WAVersionContainer, error) {
	ctx, cancel := context.WithTimeout(context.Background(), waVersionFetchTimeout)
	defer cancel()
	return whatsmeow.GetLatestVersion(ctx, &http.Client{Timeout: waVersionFetchTimeout})
}

// raiseWAVersion only ever moves the announced revision forward.
func raiseWAVersion(log waLog.Logger, candidate store.WAVersionContainer, source string) {
	current := store.GetWAVersion()
	if !waVersionNewer(candidate, current) {
		return
	}
	store.SetWAVersion(candidate)
	log.Infof("WhatsApp client version raised from %s to %s (%s)", current, candidate, source)
}

// SetupWAVersion pins the announced WhatsApp web revision. WAHA_GOWS_WA_VERSION
// forces a value; otherwise the newest of compiled, floor and live is used and the
// live value is checked again every few hours.
func SetupWAVersion(log waLog.Logger) {
	if raw := os.Getenv(waVersionEnv); raw != "" {
		forced, err := parseWAVersion(raw)
		if err == nil {
			store.SetWAVersion(forced)
			log.Infof("WhatsApp client version forced to %s (%s)", forced, waVersionEnv)
			return
		}
		log.Errorf("Ignoring %s: %v", waVersionEnv, err)
	}
	raiseWAVersion(log, waVersionFloor, "floor")
	if latest, err := fetchLatestWAVersion(); err != nil {
		log.Warnf("Could not fetch the latest WhatsApp client version: %v", err)
	} else {
		raiseWAVersion(log, *latest, "web.whatsapp.com")
	}
	log.Infof("Using WhatsApp client version: %s", store.GetWAVersion())

	go func() {
		ticker := time.NewTicker(waVersionRefreshInterval)
		defer ticker.Stop()
		for range ticker.C {
			latest, err := fetchLatestWAVersion()
			if err != nil {
				log.Warnf("Could not refresh the WhatsApp client version: %v", err)
				continue
			}
			raiseWAVersion(log, *latest, "web.whatsapp.com")
		}
	}()
}
