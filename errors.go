package main

import (
	"errors"
	"fmt"
	"log"
	"net/http"
	"strings"

	"github.com/Syluxso/byz-platform/httpx"
)

type httpError struct {
	status int
	detail string
}

func (e *httpError) Error() string { return e.detail }

func errBadRequest(detail string) error { return &httpError{status: 400, detail: detail} }
func errNotFound(detail string) error   { return &httpError{status: 404, detail: detail} }
func errConflict(detail string) error   { return &httpError{status: 409, detail: detail} }
func errBadGateway(detail string) error { return &httpError{status: 502, detail: detail} }
func errInternal(detail string) error   { return &httpError{status: 500, detail: detail} }

func wrapBadGateway(msg string, err error) error {
	return errBadGateway(fmt.Sprintf("%s: %v", msg, err))
}

// writeErr maps the control plane's errors to problem JSON. Title, status
// and detail are unchanged from before; code is new and derived from the
// status (events.not_found, events.conflict, ...). Unknown errors are 502s
// because every operation here talks to the broker.
func writeErr(w http.ResponseWriter, err error) {
	var he *httpError
	if errors.As(err, &he) {
		httpx.WriteProblem(w, he.status, codeFor(he.status), he.detail)
		return
	}
	log.Printf("error: %v", err)
	httpx.WriteProblem(w, http.StatusBadGateway, codeFor(http.StatusBadGateway), err.Error())
}

func codeFor(status int) string {
	t := strings.ToLower(http.StatusText(status))
	if t == "" {
		t = "error"
	}
	return "events." + strings.ReplaceAll(t, " ", "_")
}
