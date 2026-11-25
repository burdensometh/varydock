package upstream

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"time"

	"varydock/policy"
)

const DefaultLimit = 64 << 20

var (
	ErrLimit  = errors.New("origin response exceeds buffer limit")
	ErrTarget = errors.New("origin must be a fixed HTTP loopback endpoint with an explicit port")
)

type Config struct {
	Origin      string
	Timeout     time.Duration
	MaxResponse int64
	Now         func() time.Time
}

type Client struct {
	base      *url.URL
	client    http.Client
	transport *http.Transport
	limit     int64
	now       func() time.Time
}

type Plan struct {
	Method        string
	Target        *url.URL
	Header        http.Header
	Validator     policy.Validator
	Unconditional bool
}

type Response struct {
	Status    int
	Header    http.Header
	Body      []byte
	Timing    policy.Timing
	Transport TransportTiming
}

type Failure struct {
	Stage string
	Err   error
}

func (f *Failure) Error() string { return f.Stage + ": " + f.Err.Error() }
func (f *Failure) Unwrap() error { return f.Err }

func Open(config Config) (*Client, error) {
	base, err := normalizeOrigin(config.Origin)
	if err != nil {
		return nil, err
	}
	if config.MaxResponse < 0 || config.MaxResponse > 1<<30 {
		return nil, errors.New("response limit must be at most 1 GiB")
	}
	if config.MaxResponse == 0 {
		config.MaxResponse = DefaultLimit
	}
	if config.Timeout <= 0 {
		config.Timeout = 5 * time.Second
	}
	if config.Now == nil {
		config.Now = time.Now
	}
	dialer := net.Dialer{Timeout: config.Timeout, KeepAlive: 30 * time.Second}
	transport := &http.Transport{
		DialContext:            dialer.DialContext,
		DisableCompression:     true,
		MaxIdleConns:           32,
		MaxIdleConnsPerHost:    16,
		IdleConnTimeout:        30 * time.Second,
		ResponseHeaderTimeout:  config.Timeout,
		MaxResponseHeaderBytes: 1 << 20,
	}
	c := &Client{
		base: base,
		client: http.Client{
			Timeout:   config.Timeout,
			Transport: transport,
			CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		transport: transport,
		limit:     config.MaxResponse,
		now:       config.Now,
	}
	return c, nil
}

func normalizeOrigin(address string) (*url.URL, error) {
	base, err := url.Parse(address)
	if err != nil || base.Scheme != "http" || base.User != nil || base.Opaque != "" ||
		base.RawQuery != "" || base.ForceQuery || base.Fragment != "" ||
		(base.Path != "" && base.Path != "/") || base.RawPath != "" {
		return nil, ErrTarget
	}
	ip, err := netip.ParseAddr(base.Hostname())
	if err != nil || !ip.Unmap().IsLoopback() || ip.Zone() != "" {
		return nil, ErrTarget
	}
	port, err := strconv.ParseUint(base.Port(), 10, 16)
	if err != nil || port == 0 {
		return nil, ErrTarget
	}
	base.Host = netip.AddrPortFrom(ip.Unmap(), uint16(port)).String()
	base.Path = ""
	return base, nil
}

func (c *Client) Close() {
	c.transport.CloseIdleConnections()
}

func (c *Client) Origin() string {
	return c.base.Scheme + "://" + c.base.Host
}

func (c *Client) Fetch(ctx context.Context, plan Plan) (result Response, problem error) {
	req, err := c.build(ctx, plan)
	if err != nil {
		return Response{}, &Failure{Stage: "request", Err: err}
	}
	trace := newTrace()
	req = req.WithContext(httptrace.WithClientTrace(req.Context(), trace.callbacks()))
	defer func() { result.Transport = trace.timing() }()
	sent := c.now().UTC()
	resp, err := c.client.Do(req)
	received := c.now().UTC()
	if err != nil {
		return Response{}, &Failure{Stage: "headers", Err: err}
	}
	defer resp.Body.Close()
	trace.markHeaders()
	result = Response{
		Status: resp.StatusCode,
		Header: EndToEnd(resp.Header),
		Timing: policy.Timing{Sent: sent, Received: maxTime(sent, received)},
	}
	if result.Header.Get("Date") == "" {
		result.Header.Set("Date", result.Timing.Received.Format(http.TimeFormat))
	}
	if plan.Method == http.MethodHead || resp.StatusCode == http.StatusNotModified || resp.StatusCode == http.StatusNoContent {
		return result, nil
	}
	if resp.ContentLength > c.limit {
		return result, &Failure{Stage: "body", Err: ErrLimit}
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, c.limit+1))
	if err != nil {
		return result, &Failure{Stage: "body", Err: err}
	}
	if int64(len(body)) > c.limit {
		return result, &Failure{Stage: "body", Err: ErrLimit}
	}
	if resp.ContentLength >= 0 && resp.ContentLength != int64(len(body)) {
		return result, &Failure{Stage: "body", Err: io.ErrUnexpectedEOF}
	}
	result.Body = body
	return result, nil
}

func (c *Client) build(ctx context.Context, plan Plan) (*http.Request, error) {
	if plan.Method != http.MethodGet && plan.Method != http.MethodHead {
		return nil, fmt.Errorf("unsupported origin method %q", plan.Method)
	}
	if plan.Target == nil || !strings.HasPrefix(plan.Target.Path, "/") {
		return nil, errors.New("request path is required")
	}
	target := *c.base
	target.Path = plan.Target.Path
	target.RawPath = plan.Target.RawPath
	target.RawQuery = plan.Target.RawQuery
	target.ForceQuery = plan.Target.ForceQuery
	req, err := http.NewRequestWithContext(ctx, plan.Method, target.String(), nil)
	if err != nil {
		return nil, err
	}
	req.Header = RequestHeaders(plan.Header)
	if plan.Unconditional {
		req.Header.Del("If-None-Match")
		req.Header.Del("If-Modified-Since")
	}
	if plan.Validator.Available() {
		plan.Validator.Apply(req.Header)
	}
	return req, nil
}

func maxTime(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

func Classify(err error) string {
	switch {
	case errors.Is(err, context.Canceled):
		return "origin-canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "origin-timeout"
	case errors.Is(err, ErrLimit):
		return "origin-size-limit"
	case errors.Is(err, io.ErrUnexpectedEOF):
		return "origin-incomplete-body"
	}
	var timeout net.Error
	if errors.As(err, &timeout) && timeout.Timeout() {
		return "origin-timeout"
	}
	return "origin-error"
}
