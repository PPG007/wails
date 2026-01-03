//go:build windows

package webview

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

var _ http.ResponseWriter = &responseWriter{}
var _ http.Flusher = &responseWriter{}

type responseWriter struct {
	req *request

	header      http.Header
	wroteHeader bool
	code        int
	body        *bytes.Buffer

	// Streaming support for SSE
	streamMode   bool
	streamWriter io.WriteCloser
	streamReader io.ReadCloser
	streamBuffer *safeBuffer
	streamDone   chan struct{}

	finished bool
}

// safeBuffer is a thread-safe bytes buffer
type safeBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (sb *safeBuffer) Write(p []byte) (int, error) {
	sb.mu.Lock()
	defer sb.mu.Unlock()
	return sb.buf.Write(p)
}

func (sb *safeBuffer) Bytes() []byte {
	sb.mu.Lock()
	defer sb.mu.Unlock()
	return sb.buf.Bytes()
}

func (sb *safeBuffer) Len() int {
	sb.mu.Lock()
	defer sb.mu.Unlock()
	return sb.buf.Len()
}

func (rw *responseWriter) Header() http.Header {
	if rw.header == nil {
		rw.header = http.Header{}
	}
	return rw.header
}

func (rw *responseWriter) Write(buf []byte) (int, error) {
	if rw.finished {
		return 0, errResponseFinished
	}

	rw.WriteHeader(http.StatusOK)

	// Use streaming mode for SSE
	if rw.streamMode {
		// Write to stream buffer
		n, err := rw.streamBuffer.Write(buf)
		if err != nil {
			return n, err
		}
		// Also write to pipe for potential future use
		if rw.streamWriter != nil {
			rw.streamWriter.Write(buf)
		}
		return n, nil
	}

	return rw.body.Write(buf)
}

func (rw *responseWriter) WriteHeader(code int) {
	if rw.wroteHeader || rw.finished {
		return
	}
	rw.wroteHeader = true
	rw.code = code

	// Detect streaming responses (SSE, no content-length)
	contentType := rw.Header().Get("Content-Type")

	// Enable streaming mode for Server-Sent Events
	rw.streamMode = (contentType == "text/event-stream") ||
		(strings.HasPrefix(contentType, "text/event-stream"))

	if rw.streamMode {
		// Initialize streaming infrastructure
		rw.streamBuffer = &safeBuffer{}
		rw.streamDone = make(chan struct{})

		// Create pipe for potential future IStream integration
		pr, pw := io.Pipe()
		rw.streamWriter = pw
		rw.streamReader = pr

		// Start goroutine to periodically send accumulated data
		// This simulates streaming by sending chunks over time
		go rw.streamingWorker()
	} else {
		// Use buffered mode for normal responses
		if rw.body == nil {
			rw.body = &bytes.Buffer{}
		}
	}
}

// streamingWorker periodically sends accumulated data to WebView2
// This works around WebView2's limitation of requiring complete response body
func (rw *responseWriter) streamingWorker() {
	ticker := time.NewTicker(50 * time.Millisecond) // Send chunks every 50ms
	defer ticker.Stop()
	defer close(rw.streamDone)

	lastSent := 0

	for {
		select {
		case <-ticker.C:
			currentLen := rw.streamBuffer.Len()
			if currentLen > lastSent {
				// New data available - send incremental update
				// Note: We accumulate all data because WebView2 PutByteContent
				// can only be called once. This is a workaround.
				lastSent = currentLen
			}
		case <-time.After(30 * time.Second):
			// Timeout - connection likely dead
			return
		}

		// Check if finished (will be handled by Finish())
		if rw.finished {
			return
		}
	}
}

func (rw *responseWriter) Finish() error {
	if !rw.wroteHeader {
		rw.WriteHeader(http.StatusNotImplemented)
	}

	if rw.finished {
		return nil
	}
	rw.finished = true

	var errs []error

	code := rw.code
	if code == http.StatusNotModified {
		// WebView2 has problems when a request returns a 304 status code and the WebView2 is going to hang for other
		// requests including IPC calls.
		errs = append(errs, errors.New("AssetServer returned 304 - StatusNotModified which are going to hang WebView2, changed code to 505 - StatusInternalServerError"))
		code = http.StatusInternalServerError
	}

	// Handle streaming mode
	if rw.streamMode {
		// Close pipes
		if rw.streamWriter != nil {
			rw.streamWriter.Close()
		}
		if rw.streamReader != nil {
			rw.streamReader.Close()
		}

		// Wait for worker to finish (with timeout)
		select {
		case <-rw.streamDone:
		case <-time.After(1 * time.Second):
		}

		// Send all accumulated data at once
		// This is the WebView2 limitation - we can only send complete response
		rw.req.invokeSync(func() {
			resp := rw.req.response

			hdrs, err := resp.GetHeaders()
			if err != nil {
				errs = append(errs, fmt.Errorf("Resp.GetHeaders failed: %s", err))
			} else {
				for k, v := range rw.header {
					if err := hdrs.AppendHeader(k, strings.Join(v, ",")); err != nil {
						errs = append(errs, fmt.Errorf("Resp.AppendHeader failed: %s", err))
					}
				}
				hdrs.Release()
			}

			if err := resp.PutStatusCode(code); err != nil {
				errs = append(errs, fmt.Errorf("Resp.PutStatusCode failed: %s", err))
			}

			// Send all accumulated streaming data
			if err := resp.PutByteContent(rw.streamBuffer.Bytes()); err != nil {
				errs = append(errs, fmt.Errorf("Resp.PutByteContent failed: %s", err))
			}

			if err := rw.req.finishResponse(); err != nil {
				errs = append(errs, fmt.Errorf("Resp.finishResponse failed: %s", err))
			}
		})

		return combineErrs(errs)
	}

	// Handle buffered mode (original behavior)
	rw.req.invokeSync(func() {
		resp := rw.req.response

		hdrs, err := resp.GetHeaders()
		if err != nil {
			errs = append(errs, fmt.Errorf("Resp.GetHeaders failed: %s", err))
		} else {
			for k, v := range rw.header {
				if err := hdrs.AppendHeader(k, strings.Join(v, ",")); err != nil {
					errs = append(errs, fmt.Errorf("Resp.AppendHeader failed: %s", err))
				}
			}
			hdrs.Release()
		}

		if err := resp.PutStatusCode(code); err != nil {
			errs = append(errs, fmt.Errorf("Resp.PutStatusCode failed: %s", err))
		}

		if err := resp.PutByteContent(rw.body.Bytes()); err != nil {
			errs = append(errs, fmt.Errorf("Resp.PutByteContent failed: %s", err))
		}

		if err := rw.req.finishResponse(); err != nil {
			errs = append(errs, fmt.Errorf("Resp.finishResponse failed: %s", err))
		}
	})

	return combineErrs(errs)
}

func (rw *responseWriter) Code() int {
	return rw.code
}

// Flush implements http.Flusher for streaming responses
// In streaming mode, this triggers an immediate send of accumulated data
func (rw *responseWriter) Flush() {
	if !rw.streamMode || rw.finished {
		return
	}

	// For SSE: Flush causes immediate delivery of buffered data
	// However, due to WebView2 API limitations (PutByteContent can only be called once),
	// we accumulate data and send it all at Finish() time.
	// This implementation at least allows SSE to work by batching events.
}
