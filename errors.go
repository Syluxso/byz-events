package main

import "fmt"

type httpError struct {
	status int
	detail string
}

func (e *httpError) Error() string { return e.detail }

func errBadRequest(detail string) error  { return &httpError{status: 400, detail: detail} }
func errNotFound(detail string) error    { return &httpError{status: 404, detail: detail} }
func errConflict(detail string) error    { return &httpError{status: 409, detail: detail} }
func errBadGateway(detail string) error  { return &httpError{status: 502, detail: detail} }
func errInternal(detail string) error    { return &httpError{status: 500, detail: detail} }

func wrapBadGateway(msg string, err error) error {
	return errBadGateway(fmt.Sprintf("%s: %v", msg, err))
}
