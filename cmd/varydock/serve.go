package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"os/signal"
	"time"

	"varydock/observe"
	"varydock/request"
	"varydock/store"
	"varydock/upstream"
)

type serveConfig struct {
	origin        string
	root          string
	address       string
	admin         string
	timeout       time.Duration
	writeTimeout  time.Duration
	shutdown      time.Duration
	objectLimit   int64
	responseLimit int64
	resourceLimit int64
	totalLimit    int64
	inflight      int
	waiting       int
	queueTimeout  time.Duration
	variants      int
	initialTime   string
	controls      bool
}

func serveCommand(ctx context.Context, args []string, out, diagnostic io.Writer) error {
	var c serveConfig
	flags := newFlags("serve", diagnostic)
	profile := flags.String("config", "", "load a JSON serve profile")
	flags.StringVar(&c.origin, "origin", "", "fixed loopback origin URL with explicit port")
	flags.StringVar(&c.root, "cache-dir", "", "cache directory")
	flags.StringVar(&c.address, "listen", "127.0.0.1:8080", "HTTP loopback listener")
	flags.StringVar(&c.admin, "admin", "", "optional separate HTTP loopback listener")
	flags.DurationVar(&c.timeout, "origin-timeout", 5*time.Second, "origin request timeout")
	flags.DurationVar(&c.writeTimeout, "write-timeout", 30*time.Second, "proxy response write deadline")
	flags.DurationVar(&c.shutdown, "shutdown-timeout", 8*time.Second, "graceful shutdown timeout")
	flags.Int64Var(&c.objectLimit, "max-object-bytes", store.DefaultObjectLimit, "largest persistable object")
	flags.Int64Var(&c.responseLimit, "max-response-bytes", upstream.DefaultLimit, "largest accepted origin response")
	flags.Int64Var(&c.resourceLimit, "max-resource-bytes", 0, "active bytes per resource, zero means unlimited")
	flags.Int64Var(&c.totalLimit, "max-total-bytes", 0, "active body bytes across all resources, zero means unlimited")
	flags.IntVar(&c.inflight, "max-inflight", 16, "maximum concurrent supported proxy requests")
	flags.IntVar(&c.waiting, "max-waiting", 32, "maximum number of requests waiting for a slot")
	flags.DurationVar(&c.queueTimeout, "queue-timeout", 2*time.Second, "maximum wait for a request slot")
	flags.IntVar(&c.variants, "max-variants", store.DefaultMaxVariants, "maximum active variants per resource")
	flags.StringVar(&c.initialTime, "clock", "", "initial RFC3339 time for the optional manual clock")
	flags.BoolVar(&c.controls, "controls", false, "allow test clock, publication faults and online collection on the admin listener")
	if err := parse(flags, args); err != nil {
		return flagResult(err)
	}
	if err := applyProfile(flags, *profile); err != nil {
		return &exitError{2, err}
	}
	if c.origin == "" || c.root == "" || (c.controls && c.admin == "") ||
		c.timeout <= 0 || c.writeTimeout <= 0 || c.shutdown <= 0 ||
		c.objectLimit <= 0 || c.responseLimit < c.objectLimit || c.variants <= 0 ||
		c.resourceLimit < 0 || c.resourceLimit > store.MaxResourceBytes ||
		c.totalLimit < 0 || c.totalLimit > store.MaxResourceBytes {
		return &exitError{2, errors.New("invalid serve flags: provide origin and cache-dir and check listener, duration and capacity settings")}
	}
	if err := checkListen(c.address); err != nil {
		return &exitError{2, err}
	}
	if c.admin != "" {
		if err := checkListen(c.admin); err != nil {
			return &exitError{2, err}
		}
	}
	var initial time.Time
	if c.initialTime != "" {
		var err error
		initial, err = time.Parse(time.RFC3339, c.initialTime)
		if err != nil || initial.Year() < 1970 {
			return &exitError{2, errors.New("clock must be an RFC3339 timestamp from 1970 onwards")}
		}
	}
	clock := observe.NewClock(initial)
	logger := slog.New(slog.NewTextHandler(diagnostic, nil))
	return c.serve(ctx, out, logger, clock)
}

func checkListen(address string) error {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return fmt.Errorf("invalid listen address %q", address)
	}
	ip, err := netip.ParseAddr(host)
	if err != nil || !ip.IsLoopback() {
		return fmt.Errorf("listen address must use a loopback IP: %q", address)
	}
	return nil
}

func (c serveConfig) serve(ctx context.Context, out io.Writer, logger *slog.Logger, clock *observe.Clock) (err error) {
	gate, err := request.NewGate(c.inflight, c.waiting, c.queueTimeout)
	if err != nil {
		return &exitError{2, err}
	}
	var faults *observe.Faults
	var hook store.Hook
	if c.controls {
		faults = new(observe.Faults)
		hook = faults.Check
		defer faults.Release()
	}
	origin, err := upstream.Open(upstream.Config{Origin: c.origin, Timeout: c.timeout,
		MaxResponse: c.responseLimit, Now: clock.Now})
	if err != nil {
		return err
	}
	defer origin.Close()
	cache, err := store.Open(store.Config{Root: c.root, MaxVariants: c.variants,
		MaxObject: c.objectLimit, MaxResourceBytes: c.resourceLimit, MaxTotalBytes: c.totalLimit,
		Now: clock.Now, Hook: hook})
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, cache.Close()) }()
	journal, err := observe.Open(c.root)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, journal.Close()) }()
	proxy, err := request.New(request.Config{Cache: cache, Origin: origin, Journal: journal, Now: clock.Now, Log: logger, Gate: gate})
	if err != nil {
		return err
	}

	data, err := listen("proxy", c.address, proxy)
	if err != nil {
		return err
	}
	defer data.listener.Close()
	data.server.WriteTimeout = c.writeTimeout
	servers := []*listener{data}
	ready := readiness{Proxy: data.listener.Addr().String(), Origin: origin.Origin(),
		Format: store.FormatVersion, ManualClock: clock.Manual()}
	if c.admin != "" {
		admin := observe.Admin{Cache: cache, Journal: journal, Clock: clock, Faults: faults, Admission: gate.Snapshot}
		control, err := listen("admin", c.admin, admin.Handler())
		if err != nil {
			return err
		}
		defer control.listener.Close()
		servers = append(servers, control)
		ready.Admin = control.listener.Addr().String()
	}
	for _, server := range servers {
		if isOriginListener(origin.Origin(), server.listener.Addr().String()) {
			return fmt.Errorf("%s listen address is also the origin", server.name)
		}
	}
	if err := json.NewEncoder(out).Encode(ready); err != nil {
		return err
	}

	// Restore the process's default interrupt behavior while shutting down.
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, os.Interrupt)
	defer signal.Stop(signals)
	return supervise(ctx, servers, c.shutdown, signals, faults)
}

func isOriginListener(origin, listener string) bool {
	endpoint, err := url.Parse(origin)
	if err != nil {
		return false
	}
	address, err := netip.ParseAddrPort(endpoint.Host)
	if err != nil {
		return false
	}
	bound, err := netip.ParseAddrPort(listener)
	if err != nil || address.Port() != bound.Port() {
		return false
	}
	return address.Addr().Unmap() == bound.Addr().Unmap()
}

type readiness struct {
	Proxy       string `json:"proxy"`
	Admin       string `json:"admin,omitempty"`
	Origin      string `json:"origin"`
	Format      int    `json:"format"`
	ManualClock bool   `json:"manual_clock"`
}

type listener struct {
	name     string
	listener net.Listener
	server   *http.Server
}

func listen(name, address string, handler http.Handler) (*listener, error) {
	l, err := net.Listen("tcp", address)
	if err != nil {
		return nil, fmt.Errorf("listen %s: %w", name, err)
	}
	server := &http.Server{
		Handler: handler, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 45 * time.Second,
		MaxHeaderBytes: 32 << 10,
	}
	if name == "admin" {
		server.ReadTimeout = 5 * time.Second
		server.WriteTimeout = 15 * time.Second
	}
	return &listener{name: name, listener: l, server: server}, nil
}

func supervise(ctx context.Context, servers []*listener, limit time.Duration, interrupt <-chan os.Signal, faults *observe.Faults) error {
	serveErrors := make(chan error, len(servers))
	for _, l := range servers {
		go func(l *listener) {
			err := l.server.Serve(l.listener)
			if errors.Is(err, http.ErrServerClosed) {
				err = nil
			}
			if err != nil {
				err = fmt.Errorf("serve %s: %w", l.name, err)
			}
			serveErrors <- err
		}(l)
	}

	var problem error
	select {
	case <-ctx.Done():
		// An interrupt may also be queued in the second-interrupt channel.
		select {
		case <-interrupt:
		default:
		}
	case problem = <-serveErrors:
	}
	if faults != nil {
		faults.Release()
	}
	wait, cancel := context.WithTimeout(context.Background(), limit)
	defer cancel()
	stops := make(chan error, len(servers))
	for _, l := range servers {
		go func(l *listener) { stops <- l.server.Shutdown(wait) }(l)
	}
	for range servers {
		select {
		case err := <-stops:
			problem = errors.Join(problem, err)
		case <-interrupt:
			cancel()
			problem = errors.Join(problem, errors.New("graceful shutdown interrupted"))
		}
	}
	for _, l := range servers {
		problem = errors.Join(problem, l.server.Close())
	}
	return problem
}
