package ha

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	TXCookieName    = "_txseq"
	forwardedHeader = "X-Ha-Forwarded"
)

var proxyHTTPClient = &http.Client{
	Transport: &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		MaxIdleConns:          128,
		MaxIdleConnsPerHost:   32,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	},
	CheckRedirect: func(req *http.Request, via []*http.Request) error {
		return http.ErrUseLastResponse
	},
}

var hopByHopHeaders = map[string]struct{}{
	"Connection":          {},
	"Proxy-Connection":    {},
	"Keep-Alive":          {},
	"Proxy-Authenticate":  {},
	"Proxy-Authorization": {},
	"Te":                  {},
	"Trailer":             {},
	"Transfer-Encoding":   {},
	"Upgrade":             {},
}

func isHopByHopHeader(k string) bool {
	_, ok := hopByHopHeaders[http.CanonicalHeaderKey(k)]
	return ok
}

func copyProxyHeaders(dst, src http.Header) {
	connectionTokens := make(map[string]struct{})
	for _, v := range src.Values("Connection") {
		for _, tok := range strings.Split(v, ",") {
			if trimmed := strings.TrimSpace(tok); trimmed != "" {
				connectionTokens[http.CanonicalHeaderKey(trimmed)] = struct{}{}
			}
		}
	}
	for k, v := range src {
		canon := http.CanonicalHeaderKey(k)
		if isHopByHopHeader(canon) {
			continue
		}
		if _, listed := connectionTokens[canon]; listed {
			continue
		}
		for i, value := range v {
			if i == 0 {
				dst.Set(k, value)
				continue
			}
			dst.Add(k, value)
		}
	}
}

func (c *Connector) ForwardToLeader(timeout time.Duration, methods ...string) func(http.Handler) http.Handler {
	return func(h http.Handler) http.Handler {
		return http.HandlerFunc(c.ForwardToLeaderFunc(h.ServeHTTP, timeout, methods...))
	}
}

func (c *Connector) ForwardToLeaderFunc(h http.HandlerFunc, timeout time.Duration, methods ...string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !slices.Contains(methods, r.Method) {
			h(w, r)
			return
		}

		isLeader := c.leaderProvider != nil && c.leaderProvider.IsLeader()
		if isLeader {
			h(c.responseWriterForRequest(w, r), r)
			return
		}

		var target string
		if c.leaderProvider != nil {
			target = c.leaderProvider.RedirectTarget()
		}
		if target == "" {
			http.Error(w, "leader redirect URL not found", http.StatusInternalServerError)
			return
		}

		if r.URL.Query().Get("forward") == "false" {
			w.Header().Set("location", string(target))
			w.WriteHeader(http.StatusMovedPermanently)
			return
		}

		if r.Header.Get(forwardedHeader) == "true" || (c.leaderElectionLocalTarget != "" && target == c.leaderElectionLocalTarget) {
			http.Error(w, "leader redirect loop detected", http.StatusBadGateway)
			return
		}

		resp, cancel, err := forwardTo(target, r, timeout)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		defer cancel()
		defer resp.Body.Close()
		copyProxyHeaders(w.Header(), resp.Header)
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, resp.Body)
	}
}

func (c *Connector) ResponseWriter(w http.ResponseWriter) http.ResponseWriter {
	return &responseWriter{
		ResponseWriter: w,
		pub:            c.Publisher(),
	}
}

func (c *Connector) responseWriterForRequest(w http.ResponseWriter, r *http.Request) http.ResponseWriter {
	secure := false
	if r != nil {
		secure = r.TLS != nil || strings.EqualFold(r.Header.Get("X-Forwarded-Proto"), "https")
	}
	return &responseWriter{
		ResponseWriter: w,
		pub:            c.Publisher(),
		secure:         secure,
	}
}

func (c *Connector) ConsistentReader(timeout time.Duration, methods ...string) func(http.Handler) http.Handler {
	return func(h http.Handler) http.Handler {
		return http.HandlerFunc(c.ConsistentReaderFunc(h.ServeHTTP, timeout, methods...))
	}
}

func (c *Connector) seqWaitChannels() (subCh <-chan struct{}, pubCh <-chan struct{}, eventDriven bool) {
	if sn, ok := c.subscriber.(SequenceNotifier); ok {
		subCh = sn.SeqNotifyCh()
	}
	pub := c.Publisher()
	if pub == nil {
		return subCh, nil, subCh != nil
	}
	if sn, ok := pub.(SequenceNotifier); ok {
		pubCh = sn.SeqNotifyCh()
	}
	// Only skip polling when all active sequence sources support event notifications.
	_, pubIsNoop := pub.(*NoopPublisher)
	eventDriven = subCh != nil && (pubCh != nil || pubIsNoop)
	return subCh, pubCh, eventDriven
}

func (c *Connector) ConsistentReaderFunc(h http.HandlerFunc, timeout time.Duration, methods ...string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !slices.Contains(methods, r.Method) {
			h(w, r)
			return
		}

		var txSeq uint64
		for _, cookie := range r.Cookies() {
			if cookie.Name != TXCookieName {
				continue
			}
			seq, err := strconv.ParseUint(cookie.Value, 10, 64)
			if err != nil {
				slog.Warn("invalid cookie", "name", TXCookieName, "error", err)
				continue
			}
			if seq > txSeq {
				txSeq = seq
			}
		}

		if txSeq == 0 || c.ContiguousSeq() >= txSeq {
			h(w, r)
			return
		}

		var (
			ctx    context.Context
			cancel context.CancelFunc
		)
		if timeout > 0 {
			ctx, cancel = context.WithTimeout(r.Context(), timeout)
		} else {
			ctx, cancel = context.WithCancel(r.Context())
			cancel()
		}
		defer cancel()

		var fallbackTicker *time.Ticker
		defer func() {
			if fallbackTicker != nil {
				fallbackTicker.Stop()
			}
		}()

	LOOP:
		for {
			if c.ContiguousSeq() >= txSeq {
				break LOOP
			}

			subCh, pubCh, eventDriven := c.seqWaitChannels()
			var tickCh <-chan time.Time
			if !eventDriven {
				if fallbackTicker == nil {
					fallbackTicker = time.NewTicker(time.Millisecond)
				}
				tickCh = fallbackTicker.C
			}
			// Re-check after obtaining notification channels to avoid lost wakeups.
			if c.ContiguousSeq() >= txSeq {
				break LOOP
			}

			select {
			case <-ctx.Done():
				if r.Context().Err() != nil {
					return
				}
				if c.ContiguousSeq() >= txSeq {
					break LOOP
				}
				if r.URL.Query().Get("forward") == "false" || r.Header.Get(forwardedHeader) == "true" {
					http.Error(w, "consistent reader timeout", http.StatusGatewayTimeout)
					return
				}
				if c.leaderProvider != nil && c.leaderProvider.IsLeader() {
					http.Error(w, "consistent reader timeout", http.StatusGatewayTimeout)
					return
				}
				var target string
				if c.leaderProvider != nil {
					target = c.leaderProvider.RedirectTarget()
				}
				if target == "" {
					http.Error(w, "leader redirect URL not found", http.StatusInternalServerError)
					return
				}
				if c.leaderElectionLocalTarget != "" && target == c.leaderElectionLocalTarget {
					http.Error(w, "consistent reader timeout", http.StatusGatewayTimeout)
					return
				}
				resp, forwardCancel, err := forwardTo(target, r, timeout)
				if err != nil {
					if errors.Is(err, context.DeadlineExceeded) {
						http.Error(w, "consistent reader timeout", http.StatusGatewayTimeout)
						return
					}
					http.Error(w, err.Error(), http.StatusInternalServerError)
					return
				}
				defer forwardCancel()
				defer resp.Body.Close()
				copyProxyHeaders(w.Header(), resp.Header)
				w.WriteHeader(resp.StatusCode)
				_, _ = io.Copy(w, resp.Body)
				return
			case <-subCh:
			case <-pubCh:
			case <-tickCh:
			}
		}
		h(w, r)
	}
}

func forwardTo(addr string, req *http.Request, timeout time.Duration) (*http.Response, context.CancelFunc, error) {
	newURL := strings.TrimRight(addr, "/") + req.URL.Path
	if req.URL.RawQuery != "" {
		newURL += "?" + req.URL.RawQuery
	}

	var (
		ctx                       = req.Context()
		cancel context.CancelFunc = func() {}
	)
	if timeout > 0 {
		ctx, cancel = context.WithTimeout(req.Context(), timeout)
	}

	// Stream the request body directly instead of buffering unbounded payloads in memory.
	var body io.Reader
	if req.Body != nil && req.Body != http.NoBody {
		body = req.Body
	}
	newReq, err := http.NewRequestWithContext(ctx, req.Method, newURL, body)
	if err != nil {
		cancel()
		return nil, nil, err
	}
	newReq.ContentLength = req.ContentLength
	copyProxyHeaders(newReq.Header, req.Header)
	if clientIP, _, splitErr := net.SplitHostPort(req.RemoteAddr); splitErr == nil && clientIP != "" {
		if prior := newReq.Header.Get("X-Forwarded-For"); prior != "" {
			newReq.Header.Set("X-Forwarded-For", prior+", "+clientIP)
		} else {
			newReq.Header.Set("X-Forwarded-For", clientIP)
		}
	}
	if newReq.Header.Get("X-Forwarded-Proto") == "" {
		if req.TLS != nil {
			newReq.Header.Set("X-Forwarded-Proto", "https")
		} else {
			newReq.Header.Set("X-Forwarded-Proto", "http")
		}
	}
	newReq.Header.Set(forwardedHeader, "true")

	resp, err := proxyHTTPClient.Do(newReq)
	if err != nil {
		cancel()
		return nil, nil, err
	}
	return resp, cancel, nil
}

type responseWriter struct {
	http.ResponseWriter
	pub        Publisher
	statusCode int
	written    bool
	secure     bool
}

func (rw *responseWriter) Write(b []byte) (int, error) {
	if !rw.written {
		if rw.statusCode == 0 || (rw.statusCode >= 200 && rw.statusCode < 300) {
			rw.setTxCookie()
		}
		rw.written = true
	}
	return rw.ResponseWriter.Write(b)
}

func (rw *responseWriter) WriteHeader(statusCode int) {
	if !rw.written {
		rw.statusCode = statusCode
		if rw.statusCode >= 200 && rw.statusCode < 300 {
			rw.setTxCookie()
		}
		rw.written = true
	}
	rw.ResponseWriter.WriteHeader(statusCode)
}

func (rw *responseWriter) Flush() {
	if flusher, ok := rw.ResponseWriter.(http.Flusher); ok {
		flusher.Flush()
	}
}

func (rw *responseWriter) Unwrap() http.ResponseWriter {
	return rw.ResponseWriter
}

func (rw *responseWriter) setTxCookie() {
	if rw.pub == nil {
		return
	}
	http.SetCookie(rw.ResponseWriter, &http.Cookie{
		Name:     TXCookieName,
		Value:    fmt.Sprint(rw.pub.Sequence()),
		Path:     "/",
		Expires:  time.Now().Add(5 * time.Minute),
		HttpOnly: true,
		Secure:   rw.secure,
		SameSite: http.SameSiteLaxMode,
	})
}
