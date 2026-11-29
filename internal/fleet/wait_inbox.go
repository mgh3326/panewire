package fleet

import (
	"bufio"
	"context"
	"encoding/json"
	"net"
	"time"

	"github.com/mgh3326/panewire/internal/daemonop"
)

// waitInboxDaemonBudget is the daemon's own request budget, sent as
// timeout_ms: the budget `inbox list` gives a node-daemon call (hk 4344). The
// socket read keeps laneDaemonReadGrace above it, so the daemon's answer
// arrives instead of the read timing out.
const waitInboxDaemonBudget = 15 * time.Second

// inboxThroughHub runs `inbox list` with the connection this session reads
// with: its own lane credential when it carries one, else the operator/hub
// connection this host's config names.
func (a *App) inboxThroughHub(ctx context.Context, lane string) Result {
	args := append([]string{"inbox", "list", "--lane", lane, "--json"}, a.inboxHubArgs()...)
	return a.call(ctx, "panewire", args...)
}

// inboxHubArgs names the credential the hub route passes. A session with its
// own lane credential reads with that credential (laneHubArgs, as lane
// registration does); every other session keeps the configured operator/hub
// connection.
func (a *App) inboxHubArgs() []string {
	if !a.laneDaemonServes() {
		return a.laneHubArgs("worker")
	}
	return a.controlHubArgs(true)
}

// inboxThroughDaemon runs one `inbox list --json` through the local node
// daemon's socket, the route `panewire inbox list` takes by default. answered
// is false when no daemon took the request: no socket, a daemon without a hub
// client, or a request the daemon never accepted. A daemon that accepted the
// request and then failed is an answer, so the wait does not read again with
// another credential.
func (a *App) inboxThroughDaemon(ctx context.Context, lane string) (Result, bool) {
	conn, err := net.DialTimeout("unix", a.laneDaemonSocket(), laneDaemonDialTimeout)
	if err != nil {
		return Result{}, false
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	_ = conn.SetDeadline(time.Now().Add(waitInboxDaemonBudget + laneDaemonReadGrace))
	request := struct {
		Op        string          `json:"op"`
		Inbox     *daemonop.Inbox `json:"inbox"`
		TimeoutMS int64           `json:"timeout_ms"`
	}{
		Op:        daemonop.InboxOp,
		Inbox:     &daemonop.Inbox{Command: "list", Lane: lane, JSON: true, Timeout: waitInboxDaemonBudget},
		TimeoutMS: waitInboxDaemonBudget.Milliseconds(),
	}
	if err := json.NewEncoder(conn).Encode(request); err != nil {
		return Result{}, false
	}
	scanner := bufio.NewScanner(conn)
	scanner.Buffer(make([]byte, 4096), 64<<20)
	if !scanner.Scan() {
		return Result{Code: exitFailure, Err: "inbox: the daemon accepted the read and did not answer"}, true
	}
	var response struct {
		OK     bool   `json:"ok"`
		Code   int    `json:"code"`
		Error  string `json:"error"`
		Result struct {
			Code   int    `json:"code"`
			Stdout string `json:"stdout"`
			Stderr string `json:"stderr"`
		} `json:"result"`
	}
	if json.Unmarshal(scanner.Bytes(), &response) != nil {
		return Result{Code: exitFailure, Err: "inbox: the daemon answered invalid JSON"}, true
	}
	if !response.OK {
		// A daemon that cannot serve the op is as absent as a missing socket:
		// the configured hub connection is the fallback.
		if response.Code == daemonop.ExitDaemonUnavailable {
			return Result{}, false
		}
		code := response.Code
		if code == 0 {
			code = exitFailure
		}
		return Result{Code: code, Err: response.Error}, true
	}
	return Result{Out: response.Result.Stdout, Err: response.Result.Stderr, Code: response.Result.Code}, true
}
