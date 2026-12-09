//go:build integration

package it

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// SignallingEvent is an ICE-Breaker event as it passes the proxy.
type SignallingEvent struct {
	Type        string `json:"eventType"`
	GameID      uint64 `json:"gameId"`
	SenderID    uint   `json:"senderId"`
	RecipientID *uint  `json:"recipientId"`
	Session     *struct {
		Ufrag string `json:"ufrag"`
	} `json:"session"`
}

func (e SignallingEvent) Ufrag() string {
	if e.Session == nil {
		return ""
	}
	return e.Session.Ufrag
}

// SignallingProxy sits between one adapter (its --api-root) and the icebreaker, and disturbs that player's
// signalling: events it posts (outbound) and events streamed to it (inbound). It plays the role of the Java
// adapter tests' SignallingFaults, but in front of the real server.
type SignallingProxy struct {
	URL string

	target   *url.URL
	listener net.Listener
	server   *http.Server
	reverse  *httputil.ReverseProxy

	mu                sync.Mutex
	postDelay         time.Duration
	deliveryDelay     time.Duration
	dropPost          func(SignallingEvent) bool
	dropDelivery      func(SignallingEvent) bool
	duplicateDelivery bool
	rejectStreams     bool
	iceServerURL      func(string) string
	streams           map[int]*proxiedStream
	nextStream        int

	Posted    atomic.Int64
	Delivered atomic.Int64
	Dropped   atomic.Int64
	Streams   atomic.Int64 // event streams opened in total
}

type proxiedStream struct {
	cancel  context.CancelFunc
	stalled atomic.Bool
}

func NewSignallingProxy(apiRoot string) (*SignallingProxy, error) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	return NewSignallingProxyOn(listener, apiRoot)
}

// NewSignallingProxyOn serves the proxy on listener, e.g. one in the network lab's internet (netlab.go). Requests to
// the icebreaker leave from the test process's own network.
func NewSignallingProxyOn(listener net.Listener, apiRoot string) (*SignallingProxy, error) {
	target, err := url.Parse(apiRoot)
	if err != nil {
		_ = listener.Close()
		return nil, err
	}
	p := &SignallingProxy{
		URL:      "http://" + listener.Addr().String(),
		target:   target,
		listener: listener,
		reverse:  httputil.NewSingleHostReverseProxy(target),
		streams:  map[int]*proxiedStream{},
	}
	p.reverse.ModifyResponse = p.rewriteSession
	p.server = &http.Server{Handler: http.HandlerFunc(p.handle)}
	go func() { _ = p.server.Serve(listener) }()
	return p, nil
}

func (p *SignallingProxy) Close() {
	p.CutStreams()
	_ = p.server.Close()
}

// SetPostDelay delays every event the adapter posts, as a slow server would (the adapter's request takes that long).
func (p *SignallingProxy) SetPostDelay(d time.Duration) { p.mu.Lock(); p.postDelay = d; p.mu.Unlock() }

// SetDeliveryDelay delays every event streamed to the adapter. Pipelined, not queued: each event arrives d after
// the server sent it, as over a long line.
func (p *SignallingProxy) SetDeliveryDelay(d time.Duration) {
	p.mu.Lock()
	p.deliveryDelay = d
	p.mu.Unlock()
}

// DropPosted makes the proxy swallow events the adapter posts that match (answering 204 as if accepted).
func (p *SignallingProxy) DropPosted(match func(SignallingEvent) bool) {
	p.mu.Lock()
	p.dropPost = match
	p.mu.Unlock()
}

// DropDelivered makes the proxy swallow events streamed to the adapter that match.
func (p *SignallingProxy) DropDelivered(match func(SignallingEvent) bool) {
	p.mu.Lock()
	p.dropDelivery = match
	p.mu.Unlock()
}

// DuplicateDelivered streams every event to the adapter twice.
func (p *SignallingProxy) DuplicateDelivered(on bool) {
	p.mu.Lock()
	p.duplicateDelivery = on
	p.mu.Unlock()
}

// RejectStreams makes new event stream requests fail with 503 (the server is unreachable for listening).
func (p *SignallingProxy) RejectStreams(on bool) { p.mu.Lock(); p.rejectStreams = on; p.mu.Unlock() }

// CutStreams ends every open event stream cleanly; the adapter sees the stream end and has to reconnect.
func (p *SignallingProxy) CutStreams() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, s := range p.streams {
		s.cancel()
	}
}

// StallStreams keeps every open event stream open but delivers nothing on it any more, as a connection that died
// without a FIN or RST (NAT timeout, Wi-Fi switch). Only CutStreams ends them.
func (p *SignallingProxy) StallStreams() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, s := range p.streams {
		s.stalled.Store(true)
	}
}

func (p *SignallingProxy) OpenStreams() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.streams)
}

// SetIceServerURLs makes the proxy rewrite every STUN/TURN URL of the session (GET /session/game/{id}) with
// rewrite, so the adapter uses another TURN server than the one registered with the icebreaker (the network lab's)
// with the credentials the icebreaker derived from the shared secret. A URL rewritten to "" is left out. nil leaves
// the session alone.
func (p *SignallingProxy) SetIceServerURLs(rewrite func(string) string) {
	p.mu.Lock()
	p.iceServerURL = rewrite
	p.mu.Unlock()
}

var sessionPath = regexp.MustCompile(`/session/game/\d+$`)

func isSessionRequest(r *http.Request) bool {
	return r.Method == http.MethodGet && sessionPath.MatchString(r.URL.Path)
}

func (p *SignallingProxy) rewriteSession(resp *http.Response) error {
	p.mu.Lock()
	rewrite := p.iceServerURL
	p.mu.Unlock()
	if rewrite == nil || resp.StatusCode != http.StatusOK || !isSessionRequest(resp.Request) {
		return nil
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		return err
	}
	var session map[string]any
	if err := json.Unmarshal(body, &session); err == nil {
		if servers, ok := session["servers"].([]any); ok {
			for _, s := range servers {
				server, _ := s.(map[string]any)
				urls, _ := server["urls"].([]any)
				kept := []any{}
				for _, u := range urls {
					if text, ok := u.(string); ok {
						if text = rewrite(text); text != "" {
							kept = append(kept, text)
						}
					}
				}
				server["urls"] = kept
			}
			if rewritten, err := json.Marshal(session); err == nil {
				body = rewritten
			}
		}
	}
	resp.Body = io.NopCloser(bytes.NewReader(body))
	resp.ContentLength = int64(len(body))
	resp.Header.Set("Content-Length", strconv.Itoa(len(body)))
	return nil
}

func (p *SignallingProxy) handle(w http.ResponseWriter, r *http.Request) {
	if isSessionRequest(r) {
		// The session is rewritten as JSON, so it must not come compressed.
		r.Header.Del("Accept-Encoding")
	}
	isEvents := strings.HasSuffix(r.URL.Path, "/events")
	switch {
	case isEvents && r.Method == http.MethodGet:
		p.stream(w, r)
	case isEvents && r.Method == http.MethodPost:
		p.post(w, r)
	default:
		p.reverse.ServeHTTP(w, r)
	}
}

func (p *SignallingProxy) post(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	var ev SignallingEvent
	_ = json.Unmarshal(body, &ev)

	p.mu.Lock()
	delay, drop := p.postDelay, p.dropPost
	p.mu.Unlock()

	if drop != nil && drop(ev) {
		p.Dropped.Add(1)
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-r.Context().Done():
			return
		}
	}
	p.Posted.Add(1)
	r.Body = io.NopCloser(bytes.NewReader(body))
	r.ContentLength = int64(len(body))
	p.reverse.ServeHTTP(w, r)
}

type pendingBlock struct {
	due  time.Time
	data []byte
}

func (p *SignallingProxy) stream(w http.ResponseWriter, r *http.Request) {
	p.mu.Lock()
	reject := p.rejectStreams
	p.mu.Unlock()
	if reject {
		http.Error(w, "rejected by the test", http.StatusServiceUnavailable)
		return
	}

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()

	upstreamURL := *p.target
	upstreamURL.Path = strings.TrimSuffix(p.target.Path, "/") + r.URL.Path
	upstreamURL.RawQuery = r.URL.RawQuery
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, upstreamURL.String(), nil)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	req.Header = r.Header.Clone()
	resp, err := http.DefaultTransport.RoundTrip(req)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		for k, v := range resp.Header {
			w.Header()[k] = v
		}
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, resp.Body)
		return
	}

	stream := &proxiedStream{cancel: cancel}
	p.mu.Lock()
	id := p.nextStream
	p.nextStream++
	p.streams[id] = stream
	p.mu.Unlock()
	p.Streams.Add(1)
	defer func() {
		p.mu.Lock()
		delete(p.streams, id)
		p.mu.Unlock()
	}()

	for k, v := range resp.Header {
		w.Header()[k] = v
	}
	w.WriteHeader(http.StatusOK)
	flusher, _ := w.(http.Flusher)
	if flusher != nil {
		flusher.Flush()
	}

	queue := make(chan pendingBlock, 4096)
	go func() {
		defer close(queue)
		reader := bufio.NewReader(resp.Body)
		var block bytes.Buffer
		for {
			line, err := reader.ReadBytes('\n')
			if len(line) > 0 {
				block.Write(line)
				if len(bytes.TrimRight(line, "\r\n")) == 0 {
					p.enqueue(queue, stream, append([]byte(nil), block.Bytes()...))
					block.Reset()
				}
			}
			if err != nil {
				return
			}
		}
	}()

	for {
		select {
		case <-ctx.Done():
			return
		case item, ok := <-queue:
			if !ok {
				return
			}
			if wait := time.Until(item.due); wait > 0 {
				select {
				case <-time.After(wait):
				case <-ctx.Done():
					return
				}
			}
			if stream.stalled.Load() {
				p.Dropped.Add(1)
				continue
			}
			if _, err := w.Write(item.data); err != nil {
				return
			}
			if flusher != nil {
				flusher.Flush()
			}
		}
	}
}

func (p *SignallingProxy) enqueue(queue chan<- pendingBlock, stream *proxiedStream, block []byte) {
	ev, isEvent := parseSSEBlock(block)

	p.mu.Lock()
	delay, drop, duplicate := p.deliveryDelay, p.dropDelivery, p.duplicateDelivery
	p.mu.Unlock()

	if isEvent {
		if stream.stalled.Load() || (drop != nil && drop(ev)) {
			p.Dropped.Add(1)
			return
		}
		p.Delivered.Add(1)
	}
	item := pendingBlock{due: time.Now().Add(delay), data: block}
	queue <- item
	if isEvent && duplicate {
		queue <- item
	}
}

func parseSSEBlock(block []byte) (SignallingEvent, bool) {
	var data []byte
	for _, line := range bytes.Split(block, []byte("\n")) {
		line = bytes.TrimRight(line, "\r")
		if after, ok := bytes.CutPrefix(line, []byte("data:")); ok {
			data = append(data, bytes.TrimPrefix(after, []byte(" "))...)
		}
	}
	if len(data) == 0 {
		return SignallingEvent{}, false
	}
	var ev SignallingEvent
	if err := json.Unmarshal(data, &ev); err != nil {
		return SignallingEvent{}, false
	}
	return ev, true
}
