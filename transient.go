package rtc

import (
	"context"
	"errors"
	"io"
	"net"
)

// isTransient reports whether err means a signalling exchange did not complete in transit
// (timeout, reset, lost connection), as opposed to an answer from the SFU. Such exchanges are
// worth sending again; they say nothing about the media connections.
func isTransient(err error) bool {
	if err == nil {
		return false
	}
	var ne net.Error
	return errors.As(err, &ne) || errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed)
}
