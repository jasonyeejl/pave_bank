// Package health exposes the service liveness endpoint.
package health

import "context"

// Response is the health check payload.
type Response struct {
	Status string
}

// Check reports that the service is running.
//
//encore:api public method=GET path=/health
func Check(context.Context) (*Response, error) {
	return &Response{Status: "ok"}, nil
}
