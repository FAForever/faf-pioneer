package icebreaker

import (
	"context"
	"encoding/json"
	"faf-pioneer/applog"
	"faf-pioneer/util"
	"fmt"
	"go.uber.org/zap"
	"net"
	"net/http"
	"resty.dev/v3"
	"sync"
	"sync/atomic"
	"time"
)

const defaultAddressRegistrationTimeout = 5 * time.Second

// defaultEventRequestTimeout bounds posting one event. Candidate sends to a player are serialised and the
// shutdown waits for them, so a request without a deadline could block both forever.
const defaultEventRequestTimeout = 10 * time.Second

type addressRegistrationClient struct {
	addressFamily string
	httpClient    *resty.Client
}

type Client struct {
	apiRoot                    string
	gameId                     uint64
	accessToken                string
	sessionToken               string
	httpClient                 *resty.Client
	addressRegistrationClients []addressRegistrationClient
	addressRegistrationTimeout time.Duration
	eventRequestTimeout        time.Duration
	ctx                        context.Context

	streamOpenedBefore atomic.Bool
	onStreamReopened   atomic.Pointer[func()]
}

// SetOnStreamReopened sets what to call when the event stream opens again after it had been open before: the
// events sent while it was down are lost.
func (c *Client) SetOnStreamReopened(callback func()) {
	c.onStreamReopened.Store(&callback)
}

func NewClient(ctx context.Context, apiRoot string, gameId uint64, accessToken string) *Client {
	c := &Client{
		apiRoot:      apiRoot,
		gameId:       gameId,
		accessToken:  accessToken,
		sessionToken: "",
		httpClient:   newHTTPClient(accessToken, ""),
		addressRegistrationClients: []addressRegistrationClient{
			{addressFamily: "IPv4", httpClient: newHTTPClient(accessToken, "tcp4")},
			{addressFamily: "IPv6", httpClient: newHTTPClient(accessToken, "tcp6")},
		},
		addressRegistrationTimeout: defaultAddressRegistrationTimeout,
		eventRequestTimeout:        defaultEventRequestTimeout,
		ctx:                        ctx,
	}

	return c
}

func newHTTPClient(accessToken string, network string) *resty.Client {
	client := resty.New()
	transport, err := client.HTTPTransport()
	if err != nil {
		panic(fmt.Sprintf("creating HTTP client: %v", err))
	}
	// Pooled connections are reused for event posts; notice dead ones as quickly as the event stream does.
	transport.DialContext = newKeepAliveDialer().DialContext
	if network != "" {
		dialContext := transport.DialContext
		transport.DialContext = func(ctx context.Context, _ string, address string) (net.Conn, error) {
			return dialContext(ctx, network, address)
		}
	}

	client.AddRequestMiddleware(func(_ *resty.Client, r *resty.Request) error {
		h, err := extractHMACFromJWT(accessToken)
		if err != nil {
			applog.Debug("Failed to extract HMAC from JWT", zap.Error(err))
		}
		if h != "" {
			r.SetHeader("X-HMAC", h)
		}
		return nil
	})

	return client
}

// WriteLogEntryToRemote implements applog.RemoteLogSender interface that could be used in logging
// as a remote log server. This integrates with applog.remoteSink and allows logger to buffer all
// the log entries we produce and send to ICE-Breaker (which will forward it to log storage backend).
func (c *Client) WriteLogEntryToRemote(entries []*applog.LogEntry) error {
	if c.sessionToken == "" {
		return nil
	}

	url := fmt.Sprintf("%s/session/game/%d/logs", c.apiRoot, c.gameId)

	// Here we should use `OnlyLocal()` otherwise it will cause stack overflow:
	// calling debug which is calling remoteWrite, which is again calling debug and remoteWrite.
	//
	// `applog.NoRemote().Debug("Sending remote log entry!")`

	logEntries := NewLogMessagesFromAppLogEntries(entries)

	apiCallJob := util.DelayedCancelContextWithJob(c.ctx, applog.AsyncSinkShutdownTimeout)
	defer apiCallJob.Done()

	resp, err := c.httpClient.R().
		SetContext(apiCallJob.GetContext()).
		SetAuthToken(c.sessionToken).
		SetContentType("application/json").
		SetBody(logEntries).
		Post(url)

	applog.NoRemote().Debug("Log entries are sent to remote server",
		zap.Int("entriesCount", len(logEntries)),
		zap.Any("entries", logEntries),
	)

	if err != nil {
		return fmt.Errorf("fetching session token failed: %v", err)
	}

	if resp.StatusCode() != 204 {
		return fmt.Errorf("failed to upload logs: %v", resp.Status())
	}

	return nil
}

func (c *Client) withSessionToken(ctx context.Context) error {
	if c.sessionToken != "" {
		return nil
	}

	url := fmt.Sprintf("%s/session/token", c.apiRoot)

	requestData := SessionTokenRequest{
		GameId: c.gameId,
	}

	var result SessionTokenResponse

	// Make the POST request with JSON payload and Authorization header
	resp, err := c.httpClient.R().
		SetContext(ctx).
		SetAuthToken(c.accessToken).
		SetContentType("application/json").
		SetBody(requestData).
		SetResult(&result).
		Post(url)

	if err != nil {
		return fmt.Errorf("fetching session token failed: %v", err)
	}

	if resp.StatusCode() != 200 {
		return fmt.Errorf("fetching session token failed: %v", resp.Status())
	}

	c.sessionToken = result.Jwt

	return nil
}

func (c *Client) GetGameSession() (*SessionGameResponse, error) {
	applog.Info("Getting game session id from ICE-Breaker API")
	err := c.withSessionToken(c.ctx)

	if err != nil {
		return nil, err
	}

	// Construct the URL with the gameId
	url := fmt.Sprintf("%s/session/game/%d", c.apiRoot, c.gameId)

	var result SessionGameResponse

	// Create a new HTTP request
	resp, err := c.httpClient.R().
		SetContext(c.ctx).
		SetAuthToken(c.sessionToken).
		SetContentType("application/json").
		SetResult(&result).
		Get(url)

	if err != nil {
		return nil, fmt.Errorf("fetching game session failed: %v", err)
	}

	if resp.StatusCode() != 200 {
		return nil, fmt.Errorf("fetching game session failed: %v", resp.Status())
	}

	c.registerAddresses()

	return &result, nil
}

func (c *Client) registerAddresses() {
	url := fmt.Sprintf("%s/session/game/%d/addresses", c.apiRoot, c.gameId)

	var waitGroup sync.WaitGroup
	for _, registrationClient := range c.addressRegistrationClients {
		waitGroup.Add(1)
		go func() {
			defer waitGroup.Done()

			ctx, cancel := context.WithTimeout(c.ctx, c.addressRegistrationTimeout)
			defer cancel()

			resp, err := registrationClient.httpClient.R().
				SetContext(ctx).
				SetAuthToken(c.sessionToken).
				Post(url)
			if err != nil {
				// Expected for an address family the client has no connectivity for (e.g. no IPv6).
				applog.Info(
					"Could not register "+registrationClient.addressFamily+" client address with ICE-Breaker API",
					zap.String("addressFamily", registrationClient.addressFamily),
					zap.Error(err),
				)
				return
			}
			if resp.StatusCode() != http.StatusNoContent {
				// The firewall will not let this address reach the STUN/TURN servers.
				applog.Warn(
					"ICE-Breaker API rejected "+registrationClient.addressFamily+" client address registration",
					zap.String("addressFamily", registrationClient.addressFamily),
					zap.String("status", resp.Status()),
				)
				return
			}
			applog.Info(
				"Registered "+registrationClient.addressFamily+" client address with ICE-Breaker API",
				zap.String("addressFamily", registrationClient.addressFamily),
			)
		}()
	}
	waitGroup.Wait()
}

// SendEvent posts an event. If that fails it retries once on a new connection: after the local address changed
// (DHCP renewal, Wi-Fi switch, a new public address) the pooled connection is dead, and the failed post used to
// cost the ICE attempt it belonged to (FINDINGS F13). Each try gets half the event request timeout.
func (c *Client) SendEvent(msg EventMessage) error {
	err := c.sendEventOnce(msg)
	if err == nil || c.ctx.Err() != nil {
		return err
	}
	if transport, transportErr := c.httpClient.HTTPTransport(); transportErr == nil {
		transport.CloseIdleConnections()
	}
	applog.Info("Posting an event failed, retrying on a new connection", zap.Error(err))
	return c.sendEventOnce(msg)
}

func (c *Client) sendEventOnce(msg EventMessage) error {
	ctx, cancel := context.WithTimeout(c.ctx, c.eventRequestTimeout/2)
	defer cancel()

	err := c.withSessionToken(ctx)

	if err != nil {
		return err
	}

	url := fmt.Sprintf("%s/session/game/%d/events", c.apiRoot, c.gameId)

	m, _ := json.Marshal(msg)
	applog.Debug("Sending event to ICE-Breaker API", zap.String("body", string(m)))

	// Make the POST request with JSON payload and Authorization header
	resp, err := c.httpClient.R().
		SetContext(ctx).
		SetAuthToken(c.sessionToken).
		SetContentType("application/json").
		SetBody(msg).
		Post(url)

	if err != nil {
		return fmt.Errorf("posting session event failed: %v", err)
	}

	if resp.StatusCode() != 204 {
		return fmt.Errorf("posting session event failed: %v", resp.Status())
	}

	return nil
}

// Keepalive of the event stream's TCP connection. The stream is idle for minutes during a match, and when the
// local address goes away (DHCP renewal, Wi-Fi access point switch) nothing ends it: the operating system's
// default keepalive (Go: 15-30 s idle, then probes 15-30 s apart, 8-10 probes) took ~3 min to notice, and every
// event sent meanwhile was lost (FINDINGS F5). With these values a dead connection ends after ~14 s, before ICE
// declares the game link failed (~20 s), so the stream is back when the new ICE attempt needs it.
const (
	eventStreamKeepAliveIdle     = 5 * time.Second
	eventStreamKeepAliveInterval = 3 * time.Second
	eventStreamKeepAliveCount    = 3
)

func newKeepAliveDialer() *net.Dialer {
	return &net.Dialer{
		Timeout: 10 * time.Second,
		KeepAliveConfig: net.KeepAliveConfig{
			Enable:   true,
			Idle:     eventStreamKeepAliveIdle,
			Interval: eventStreamKeepAliveInterval,
			Count:    eventStreamKeepAliveCount,
		},
	}
}

func newEventStreamTransport() *http.Transport {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.DialContext = newKeepAliveDialer().DialContext
	return transport
}

func (c *Client) Listen(channel chan EventMessage) (bool, error) {
	err := c.withSessionToken(c.ctx)

	if err != nil {
		return false, err
	}

	url := fmt.Sprintf("%s/session/game/%d/events", c.apiRoot, c.gameId)
	connected := false

	eventSource := resty.NewSSESource().
		SetTransport(newEventStreamTransport()).
		SetURL(url).
		SetContext(c.ctx).
		SetHeader("Authorization", fmt.Sprintf("Bearer %s", c.sessionToken)).
		OnOpen(func(_ string, _ http.Header) {
			connected = true
			reopened := c.streamOpenedBefore.Swap(true)
			applog.Info("ICE-Breaker event stream open", applog.Lifecycle(applog.LifecycleSignallingOpen),
				zap.Bool("reopened", reopened))
			if callback := c.onStreamReopened.Load(); reopened && callback != nil {
				go (*callback)()
			}
		}).
		OnMessage(func(message any) {
			restyEvent, ok := message.(*resty.SSE)
			if !ok {
				applog.Error(
					"Invalid event format received from ICE-Breaker event",
					zap.Any("message", message),
				)
				return
			}

			event, parseErr := ParseEventMessage(restyEvent.Data)
			if parseErr != nil {
				applog.Error(
					"Failed parsing event received from ICE-Breaker event",
					zap.Any("message", message),
					zap.Error(parseErr),
				)
				return
			}

			switch e := event.(type) {
			case *ConnectedMessage:
				applog.Debug("Handing ICE-Breaker API event",
					zap.Any("event", e),
					zap.String("eventType", e.EventType),
				)
			case *CandidatesMessage:
				applog.Debug("Handing ICE-Breaker API event",
					zap.Any("event", e),
					zap.String("eventType", e.EventType),
				)
			case *PeerClosingMessage:
				applog.Debug("Handing ICE-Breaker API event",
					zap.Any("event", e),
					zap.String("eventType", e.EventType),
				)
			default:
				applog.Debug("Handing unknown ICE-Breaker API event",
					zap.Any("event", e),
				)
			}

			channel <- event
		}, nil)

	hmac, err := extractHMACFromJWT(c.accessToken)
	if err != nil {
		applog.Debug("Failed to extract HMAC from JWT", zap.Error(err))
	}
	if hmac != "" {
		eventSource.AddHeader("X-HMAC", hmac)
	}

	applog.Info("Listening for ICE-Breaker API (server-side) events",
		applog.Lifecycle(applog.LifecycleSignallingListening), zap.String("url", url))

	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-c.ctx.Done():
			eventSource.Close()
		case <-done:
		}
	}()

	err = eventSource.Get()
	applog.Info("ICE-Breaker event stream closed",
		applog.Lifecycle(applog.LifecycleSignallingClosed),
		zap.Bool("wasOpen", connected),
		zap.Error(err),
	)

	if err != nil {
		return connected, fmt.Errorf("could not attach to message event endpoint: %w", err)
	}

	return connected, nil
}
