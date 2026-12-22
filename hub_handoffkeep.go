package panewire

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/panewire/internal/hkcred"
)

const (
	handoffkeepTimeout     = 10 * time.Second
	handoffkeepReplayLimit = 200
	// relayReplayMaxAttempts bounds how often one durable row may be
	// re-injected across hub restarts. Without it a row whose destination
	// never acknowledges is re-injected on every startup, forever.
	relayReplayMaxAttempts = 3
	// relayUnconfirmedMarkLane is the owner_lane of the durable marker rows
	// a relay.unconfirmed leaves behind (#1002). The slash is load-bearing:
	// the value matches neither hubAgentLabelPattern nor LaneNamePattern, so
	// no producer event and no lanes-file entry can ever name it, and no
	// marker row can ever resolve a route or count as a lane's backlog.
	relayUnconfirmedMarkLane = "hub/unconfirmed"
	// relayUnconfirmedMarkEventPrefix prefixes a marker row's event_id. The
	// rest of the value is the durable id of the row it marks.
	relayUnconfirmedMarkEventPrefix = "unconfirmed-mark-"
	// relayUnconfirmedDigestMarkSuffix ends the event_id of a marker whose row
	// was an inbox digest or escalation batch when it was marked.
	relayUnconfirmedDigestMarkSuffix = "-digest"
	// relayUnconfirmedRetireReason is the replay-retired suffix stamped on a
	// marked row once its one labelled replay has been attempted.
	relayUnconfirmedRetireReason = "unconfirmed"
	// relayUnconfirmedInboxRetireReason retires a marked row whose lane inbox
	// item is already delivered, read, acked or superseded: the receiver has
	// the event, so its one labelled replay would only repeat it.
	relayUnconfirmedInboxRetireReason = "inbox-delivered"
	// relayDigestNotReplayedRetireReason retires a marked row that is an
	// inbox digest or escalation batch: its count is stale after a restart, so
	// the still-unread items are released and escalated afresh instead.
	relayDigestNotReplayedRetireReason = "digest-not-replayed"
	// relayUnconfirmedMarkRetireReason retires a marker row whose original
	// row is already closed, exhausted, or gone.
	relayUnconfirmedMarkRetireReason = "unconfirmed-mark"
)

type hubHandoffkeepEnv struct {
	URL   string
	Token string
	// CFID and CFSecret are an optional Cloudflare Access service-token pair
	// for a handoffkeep behind CF Access. Both or neither.
	CFID     string
	CFSecret string
}

// withoutCFRedirects returns httpClient unchanged when no CF Access pair is
// configured. With a pair it returns a copy that never follows a redirect:
// net/http strips Authorization on a cross-host redirect but forwards custom
// headers such as CF-Access-Client-Secret, and handoffkeep does not redirect.
func (env hubHandoffkeepEnv) withoutCFRedirects(httpClient *http.Client) *http.Client {
	if env.CFID == "" {
		return httpClient
	}
	copied := *httpClient
	copied.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &copied
}

// setAuth puts the bearer token and, when configured, the CF Access pair on a
// handoffkeep request. Every hub/node handoffkeep client uses it, so a node
// whose handoffkeep sits behind CF Access is not answered 403.
func (env hubHandoffkeepEnv) setAuth(request *http.Request) {
	request.Header.Set("Authorization", "Bearer "+env.Token)
	if env.CFID != "" {
		request.Header.Set("CF-Access-Client-Id", env.CFID)
		request.Header.Set("CF-Access-Client-Secret", env.CFSecret)
	}
}

// loadHubHandoffkeepEnv requires an explicit mode-0600 file and never includes
// a credential value in an error, like loadMode0600Env. It reads only
// files the operator named: the hub's --handoffkeep-env and a
// node's spawn.json handoffkeep_env. The bearer is
// HANDOFFKEEP_TOKEN_SVC_PANEWIRE, else the file's legacy key
// (hkcred.ExplicitFileToken), so files written before hk 3570 keep working.
// A node on defaults never comes here; see hubSpawnConfig.handoffkeepEnv.
func loadHubHandoffkeepEnv(path string) (hubHandoffkeepEnv, error) {
	values, err := loadMode0600Env(path)
	if err != nil {
		return hubHandoffkeepEnv{}, errors.New("hub handoffkeep env must be a regular mode-0600 file")
	}
	env := hubHandoffkeepEnv{URL: values[hkcred.URLKey], Token: hkcred.ExplicitFileToken(values), CFID: values[hkcred.CFIDKey], CFSecret: values[hkcred.CFSecretKey]}
	if err := env.validate(); err != nil {
		return hubHandoffkeepEnv{}, err
	}
	return env, nil
}

// handoffkeepEnv is the node's hk endpoint and credential under its spawn
// config. A node on defaults resolves exactly as hkcred.Load does — the
// HANDOFFKEEP_URL + HANDOFFKEEP_TOKEN_SVC_PANEWIRE environment pair, else
// hk-svc.env with the svc key only — and an unconfigured one is refused with
// the typed *hkcred.UnconfiguredError. A file spawn.json names reads through
// loadHubHandoffkeepEnv and keeps the HANDOFFKEEP_TOKEN fallback.
func (config hubSpawnConfig) handoffkeepEnv() (hubHandoffkeepEnv, error) {
	if config.HandoffkeepEnvDefault {
		creds, err := hkcred.Load()
		if err != nil {
			return hubHandoffkeepEnv{}, err
		}
		env := hubHandoffkeepEnv{URL: creds.URL, Token: creds.Token, CFID: creds.CFID, CFSecret: creds.CFSecret}
		if err := env.validate(); err != nil {
			return hubHandoffkeepEnv{}, err
		}
		return env, nil
	}
	if config.HandoffkeepEnv == "" {
		return hubHandoffkeepEnv{}, errors.New("handoffkeep env unset")
	}
	return loadHubHandoffkeepEnv(config.HandoffkeepEnv)
}

// validate applies the hub's endpoint and token rules to a resolved
// credential. Its errors carry no value.
func (env hubHandoffkeepEnv) validate() error {
	if !validHandoffkeepBaseURL(env.URL) || !validHandoffkeepToken(env.Token) {
		return errors.New("hub handoffkeep env is missing required values")
	}
	if (env.CFID == "") != (env.CFSecret == "") || (env.CFID != "" && (!validHandoffkeepToken(env.CFID) || !validHandoffkeepToken(env.CFSecret) || !strings.HasPrefix(strings.ToLower(strings.TrimSpace(env.URL)), "https://"))) {
		return errors.New("hub handoffkeep env has an incomplete or invalid CF Access pair")
	}
	return nil
}

func validHandoffkeepToken(value string) bool {
	return value != "" && len(value) <= 512 && !strings.ContainsAny(value, "\x00\r\n\t ")
}

// validHandoffkeepBaseURL allows plaintext only where the hub already accepts
// it for its own listener: loopback and the tailnet range. Everything else
// must be https so a token never crosses a routed network in the clear.
func validHandoffkeepBaseURL(raw string) bool {
	parsed, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || parsed.Host == "" || parsed.User != nil {
		return false
	}
	if parsed.Scheme == "https" {
		return true
	}
	if parsed.Scheme != "http" {
		return false
	}
	host := parsed.Hostname()
	ip := net.ParseIP(host)
	return host == "localhost" || (ip != nil && (ip.IsLoopback() || isTailnetIPv4(ip)))
}

// handoffkeepRelayClient is the hub's canonical relay record: a relay event and
// its delivery live in handoffkeep. The hub's delivery obligations only track
// those rows (delivery_obligation_reconcile.go).
type handoffkeepRelayClient struct {
	baseURL *url.URL
	env     hubHandoffkeepEnv
	client  *http.Client
}

func newHandoffkeepRelayClient(env hubHandoffkeepEnv, httpClient *http.Client) (*handoffkeepRelayClient, error) {
	if !validHandoffkeepBaseURL(env.URL) || !validHandoffkeepToken(env.Token) {
		return nil, errors.New("hub handoffkeep configuration is invalid")
	}
	parsed, err := url.Parse(strings.TrimSpace(env.URL))
	if err != nil {
		return nil, errors.New("hub handoffkeep configuration is invalid")
	}
	parsed.Path = strings.TrimSuffix(parsed.Path, "/")
	if httpClient == nil {
		httpClient = &http.Client{Timeout: handoffkeepTimeout}
	}
	return &handoffkeepRelayClient{baseURL: parsed, env: env, client: env.withoutCFRedirects(httpClient)}, nil
}

// handoffkeepRelayEventRequest carries exactly the request-owned columns. The
// server rejects unknown fields, so response-only columns must not appear here.
type handoffkeepRelayEventRequest struct {
	Kind           string `json:"kind"`
	JobID          string `json:"job_id"`
	Epoch          int    `json:"epoch"`
	OwnerLane      string `json:"owner_lane"`
	Machine        string `json:"machine"`
	PaneID         string `json:"pane_id"`
	ReportPath     string `json:"report_path"`
	ReportLastLine string `json:"report_last_line"`
	Question       string `json:"question"`
	PR             string `json:"pr"`
	Head           string `json:"head"`
	Reason         string `json:"reason"`
	EventID        string `json:"event_id,omitempty"`
	Text           string `json:"text,omitempty"`
	EventTime      string `json:"event_time"`
}

type handoffkeepRelayEvent struct {
	ID             int64  `json:"id"`
	Kind           string `json:"kind"`
	JobID          string `json:"job_id"`
	Epoch          int    `json:"epoch"`
	OwnerLane      string `json:"owner_lane"`
	Machine        string `json:"machine"`
	PaneID         string `json:"pane_id"`
	ReportPath     string `json:"report_path"`
	ReportLastLine string `json:"report_last_line"`
	Question       string `json:"question"`
	PR             string `json:"pr"`
	Head           string `json:"head"`
	Reason         string `json:"reason"`
	EventID        string `json:"event_id"`
	Text           string `json:"text"`
	Attempts       int    `json:"attempts"`
	// DeliveredAt is read only by the startup replay gate. It arrives as JSON
	// null for an undelivered row, which decodes to the empty string.
	DeliveredAt string `json:"delivered_at"`
	// DeliveredTo is handoffkeep's delivered_to ("machine/pane"). A row the
	// replay gate already retired carries hub/replay-retired:<reason> here;
	// the hub reads it so a row that still lists as undelivered is not
	// retired and announced a second time (#658).
	DeliveredTo string `json:"delivered_to"`
	// ReceivedAt is handoffkeep's own insert time. Only the replay age gate
	// reads it; a row that lacks it has no provable age and is never aged out.
	ReceivedAt string `json:"received_at,omitempty"`
	// EventTime is the event's own timestamp from the original POST. The
	// #1002 unconfirmed replay label reads it to name the first send; a row
	// written without one falls back to ReceivedAt.
	EventTime string `json:"event_time,omitempty"`
}

func (c *handoffkeepRelayClient) endpoint(path string) string {
	target := *c.baseURL
	target.Path = strings.TrimSuffix(target.Path, "/") + path
	return target.String()
}

// send starts one handoffkeep request under the client timeout. The caller reads
// the body, then calls cancel to end the timeout.
func (c *handoffkeepRelayClient) send(ctx context.Context, method, endpoint string, body []byte) (*http.Response, context.CancelFunc, error) {
	requestContext, cancel := context.WithTimeout(ctx, handoffkeepTimeout)
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	request, err := http.NewRequestWithContext(requestContext, method, endpoint, reader)
	if err != nil {
		cancel()
		return nil, nil, errors.New("handoffkeep request failed")
	}
	c.env.setAuth(request)
	request.Header.Set("Accept", "application/json")
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := c.client.Do(request)
	if err != nil {
		cancel()
		return nil, nil, errors.New("handoffkeep request failed")
	}
	return response, cancel, nil
}

func (c *handoffkeepRelayClient) do(ctx context.Context, method, endpoint string, body []byte) (int, []byte, error) {
	response, cancel, err := c.send(ctx, method, endpoint, body)
	if err != nil {
		return 0, nil, err
	}
	defer cancel()
	defer response.Body.Close()
	payload, _ := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	return response.StatusCode, payload, nil
}

// appendEvent persists one relay event. 201 is a new row and 200 is the
// existing row for the same idempotency key; both are success.
func (c *handoffkeepRelayClient) appendEvent(ctx context.Context, event handoffkeepRelayEventRequest) (handoffkeepRelayEvent, int, error) {
	body, err := json.Marshal(event)
	if err != nil {
		return handoffkeepRelayEvent{}, 0, errors.New("handoffkeep request encoding failed")
	}
	status, payload, err := c.do(ctx, http.MethodPost, c.endpoint("/v1/relay/events"), body)
	if err != nil {
		return handoffkeepRelayEvent{}, 0, err
	}
	if status != http.StatusCreated && status != http.StatusOK {
		return handoffkeepRelayEvent{}, status, errors.New("handoffkeep rejected the relay event")
	}
	var stored handoffkeepRelayEvent
	if json.Unmarshal(payload, &stored) != nil || stored.ID < 1 {
		return handoffkeepRelayEvent{}, status, errors.New("handoffkeep returned an unusable relay event")
	}
	return stored, status, nil
}

// postTaskComment appends one comment to an hk task. 201 is the new comment;
// 200 covers a server that answers an already-recorded write as success. The
// route takes no idempotency key: the caller owns de-duplication through its
// durable posted-at mark, and retries an unknown outcome only inside its
// bounded backoff. An hk answer lost after hk stored the write, or a hub
// that stops between the post and the mark, reposts once: exactly-once per
// mark write, at-least-once across that window.
func (c *handoffkeepRelayClient) postTaskComment(ctx context.Context, taskID int64, body string) (int, error) {
	if taskID < 1 {
		return 0, errors.New("handoffkeep task id is invalid")
	}
	payload, err := json.Marshal(map[string]string{"body": body})
	if err != nil {
		return 0, errors.New("handoffkeep request encoding failed")
	}
	status, _, err := c.do(ctx, http.MethodPost, c.endpoint("/v1/tasks/"+strconv.FormatInt(taskID, 10)+"/comments"), payload)
	if err != nil {
		return 0, err
	}
	return status, nil
}

func (c *handoffkeepRelayClient) markDelivered(ctx context.Context, id int64, machine, pane string) error {
	if id < 1 {
		return errors.New("handoffkeep relay event id is invalid")
	}
	body, err := json.Marshal(struct {
		Machine string `json:"machine"`
		Pane    string `json:"pane"`
	}{Machine: machine, Pane: pane})
	if err != nil {
		return errors.New("handoffkeep request encoding failed")
	}
	status, _, err := c.do(ctx, http.MethodPost, c.endpoint("/v1/relay/events/"+strconv.FormatInt(id, 10)+"/delivered"), body)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return errors.New("handoffkeep rejected the relay delivery")
	}
	return nil
}

// checkLaneEventContract probes whether the server accepts lane.event relay
// traffic — handoffkeep schema v7 — without writing a durable row. Servers old
// enough to predate lane.event reject the kind filter itself with a 4xx; a
// server that accepts it answers 200. The hub reads the status only; the page
// body is irrelevant at limit=1.
func (c *handoffkeepRelayClient) checkLaneEventContract(ctx context.Context) (int, error) {
	status, _, err := c.do(ctx, http.MethodGet, c.endpoint("/v1/relay/events")+"?kind=lane.event&limit=1", nil)
	return status, err
}

// handoffkeepContractError is only for the read-only startup capability probe:
// an unsupported kind filter or missing route indicates a contract gap.
func handoffkeepContractError(status int) bool {
	return status == http.StatusBadRequest || status == http.StatusNotFound
}

// listUndelivered reads one durable cursor page. kind is optional for legacy
// startup replay; lane.event registration replay always supplies it so older
// job rows cannot hide a directly addressed notification behind the page cap.
func (c *handoffkeepRelayClient) listUndelivered(ctx context.Context, lane, kind string, afterID int64, limit int) ([]handoffkeepRelayEvent, error) {
	if limit <= 0 {
		limit = handoffkeepReplayLimit
	}
	query := url.Values{}
	query.Set("undelivered", "1")
	query.Set("limit", strconv.Itoa(limit))
	if lane != "" {
		query.Set("lane", lane)
	}
	if kind != "" {
		query.Set("kind", kind)
	}
	if afterID > 0 {
		query.Set("after_id", strconv.FormatInt(afterID, 10))
	}
	status, payload, err := c.do(ctx, http.MethodGet, c.endpoint("/v1/relay/events")+"?"+query.Encode(), nil)
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, errors.New("handoffkeep rejected the relay event query")
	}
	var result struct {
		Events []handoffkeepRelayEvent `json:"events"`
	}
	if json.Unmarshal(payload, &result) != nil {
		return nil, errors.New("handoffkeep returned an unusable relay event list")
	}
	return result.Events, nil
}

// handoffkeepTask is the hk task fields the drain-wake count reads: the ID
// that pages the list, and whether the task waits on the operator.
type handoffkeepTask struct {
	ID               int64  `json:"id"`
	Lane             string `json:"lane"`
	AwaitingDecision bool   `json:"awaiting_decision"`
}

// listTasks reads one page of hk tasks for project in state, in ID order after
// afterID. Drain wake pages until a short page (hub_drain_wake.go).
//
// after_id goes out on every page, including the first (afterID 0): hk sends a
// request without it to its no-cursor queue read, which orders by priority and
// then ID, so a first page taken that way makes the cursor skip every lower-ID
// row outside it.
func (c *handoffkeepRelayClient) listTasks(ctx context.Context, project, state string, afterID int64, limit int) ([]handoffkeepTask, error) {
	query := url.Values{}
	query.Set("project", project)
	query.Set("state", state)
	query.Set("limit", strconv.Itoa(limit))
	query.Set("after_id", strconv.FormatInt(afterID, 10))
	status, payload, err := c.do(ctx, http.MethodGet, c.endpoint("/v1/tasks")+"?"+query.Encode(), nil)
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, errors.New("handoffkeep rejected the task query")
	}
	var result struct {
		// Project is hk's echo of the requested filter. A server that predates
		// the filter ignores it and cannot echo it, so a silent zero-discard
		// would otherwise count another project's tasks (or none).
		Project string            `json:"project"`
		Tasks   []handoffkeepTask `json:"tasks"`
	}
	if json.Unmarshal(payload, &result) != nil {
		return nil, errors.New("handoffkeep returned an unusable task list")
	}
	if result.Project != project {
		return nil, errors.New("handoffkeep did not apply the task project filter")
	}
	return result.Tasks, nil
}

// openWaitTaskIDs reads the open hand waits and decision requests in one
// request. hk returns complete rows for every section except idle_started.
func (c *handoffkeepRelayClient) openWaitTaskIDs(ctx context.Context) (map[int64]struct{}, error) {
	query := url.Values{}
	query.Set("open", "true")
	response, cancel, err := c.send(ctx, http.MethodGet, c.endpoint("/v1/waits")+"?"+query.Encode(), nil)
	if err != nil {
		return nil, err
	}
	defer cancel()
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return nil, errors.New("handoffkeep rejected the open waits query")
	}
	dec := json.NewDecoder(response.Body)
	if err := expectWaitsDelim(dec, '{'); err != nil {
		return nil, err
	}
	seenSections := false
	ids := make(map[int64]struct{})
	for dec.More() {
		field, err := dec.Token()
		if err != nil {
			return nil, errWaitsReadUnusable
		}
		if field != "sections" {
			if err := skipWaitsValue(dec); err != nil {
				return nil, err
			}
			continue
		}
		if seenSections {
			return nil, errWaitsReadUnusable
		}
		seenSections = true
		if err := expectWaitsDelim(dec, '['); err != nil {
			return nil, err
		}
		for dec.More() {
			if err := scanDispatchWaitsSection(dec, ids); err != nil {
				return nil, err
			}
		}
		if err := expectWaitsDelim(dec, ']'); err != nil {
			return nil, err
		}
	}
	if err := expectWaitsDelim(dec, '}'); err != nil || !seenSections {
		return nil, errWaitsReadUnusable
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return nil, errWaitsReadUnusable
	}
	return ids, nil
}

func scanDispatchWaitsSection(dec *json.Decoder, ids map[int64]struct{}) error {
	if err := expectWaitsDelim(dec, '{'); err != nil {
		return err
	}
	var key string
	var count, rows int
	var haveKey, haveCount, haveRows bool
	sectionIDs := make(map[int64]struct{})
	for dec.More() {
		field, err := dec.Token()
		if err != nil {
			return errWaitsReadUnusable
		}
		switch field {
		case "key":
			if err := dec.Decode(&key); err != nil {
				return errWaitsReadUnusable
			}
			haveKey = true
		case "count":
			if err := dec.Decode(&count); err != nil || count < 0 {
				return errWaitsReadUnusable
			}
			haveCount = true
		case "rows":
			if err := expectWaitsDelim(dec, '['); err != nil {
				return err
			}
			haveRows = true
			for dec.More() {
				var row waitsReadRow
				if err := dec.Decode(&row); err != nil {
					return errWaitsReadUnusable
				}
				rows++
				if row.TaskID > 0 && (strings.HasPrefix(row.Key, "wait:") || strings.HasPrefix(row.Key, "decision:")) {
					sectionIDs[row.TaskID] = struct{}{}
				}
			}
			if err := expectWaitsDelim(dec, ']'); err != nil {
				return err
			}
		default:
			if err := skipWaitsValue(dec); err != nil {
				return err
			}
		}
	}
	if err := expectWaitsDelim(dec, '}'); err != nil {
		return err
	}
	if !haveKey || key == "" || !haveCount || !haveRows || key != "idle_started" && count != rows {
		return errWaitsReadUnusable
	}
	for id := range sectionIDs {
		ids[id] = struct{}{}
	}
	return nil
}

// relayEvent reads the one row with this id, in any delivery state. The
// listing cursor is exclusive and ordered by id, so a one-row page after
// id-1 is exactly that row or proof it does not exist.
func (c *handoffkeepRelayClient) relayEvent(ctx context.Context, id int64) (handoffkeepRelayEvent, bool, error) {
	if id < 1 {
		return handoffkeepRelayEvent{}, false, errors.New("handoffkeep relay event id is invalid")
	}
	records, err := c.listRelayEvents(ctx, "", id-1, 1)
	if err != nil {
		return handoffkeepRelayEvent{}, false, err
	}
	if len(records) != 1 || records[0].ID != id {
		return handoffkeepRelayEvent{}, false, nil
	}
	return records[0], true, nil
}

// listRelayEvents reads one cursor page of durable relay rows regardless of
// delivery state. Cold retry link recovery needs the full history: a source
// row was marked delivered when its directive went out, and a retry marker
// row can sit in either state.
func (c *handoffkeepRelayClient) listRelayEvents(ctx context.Context, kind string, afterID int64, limit int) ([]handoffkeepRelayEvent, error) {
	if limit <= 0 {
		limit = handoffkeepReplayLimit
	}
	query := url.Values{}
	query.Set("limit", strconv.Itoa(limit))
	if kind != "" {
		query.Set("kind", kind)
	}
	if afterID > 0 {
		query.Set("after_id", strconv.FormatInt(afterID, 10))
	}
	status, payload, err := c.do(ctx, http.MethodGet, c.endpoint("/v1/relay/events")+"?"+query.Encode(), nil)
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, errors.New("handoffkeep rejected the relay event query")
	}
	var result struct {
		Events []handoffkeepRelayEvent `json:"events"`
	}
	if json.Unmarshal(payload, &result) != nil {
		return nil, errors.New("handoffkeep returned an unusable relay event list")
	}
	return result.Events, nil
}

// The one-time-action operator wait (hk 5250) drives four handoffkeep
// routes: POST /v1/intake anchors each need to one task, POST
// /v1/tasks/{id}/waits holds its open operator wait, POST
// /v1/tasks/{id}/waits/{wait}/clear ends it, and GET /v1/waits reads the open
// waits back to learn an id without writing one. docs/placement.md, "Readiness".

// handoffkeepWaitsNeedsOperator is the GET /v1/waits section that lists every
// open hand wait with on_kind "operator" (hk task_waits read, decision 402).
const handoffkeepWaitsNeedsOperator = "needs_operator"

var (
	// errHandoffkeepTaskNotFound is a 404 not_found on a task route: the anchor
	// task is gone, so intake must resolve a fresh one.
	errHandoffkeepTaskNotFound = errors.New("handoffkeep task not found")
	// errHandoffkeepWaitGone is a clear whose wait or anchor is already gone:
	// the desired end state holds, so the caller treats it as done.
	errHandoffkeepWaitGone = errors.New("handoffkeep wait is gone")
)

// handoffkeepErrorCode reads the {"error": "..."} code of an hk error body.
func handoffkeepErrorCode(payload []byte) string {
	var body struct {
		Error string `json:"error"`
	}
	if json.Unmarshal(payload, &body) != nil {
		return ""
	}
	return body.Error
}

// handoffkeepTaskRef is the intake answer's task fields the wait sync needs:
// its id, and its state so a settled anchor is recognized and replaced.
type handoffkeepTaskRef struct {
	ID    int64  `json:"id"`
	State string `json:"state"`
}

// intakeTask resolves the (source, source_ref) anchor. hk answers 201 for a
// new triage task and 200 with the recorded task for a repeat, so a retry or
// a hub restart reuses the same anchor.
func (c *handoffkeepRelayClient) intakeTask(ctx context.Context, source, sourceRef, title, body, lane string) (handoffkeepTaskRef, error) {
	request, err := json.Marshal(struct {
		Source    string `json:"source"`
		SourceRef string `json:"source_ref"`
		Title     string `json:"title"`
		Body      string `json:"body"`
		Lane      string `json:"lane,omitempty"`
	}{Source: source, SourceRef: sourceRef, Title: title, Body: body, Lane: lane})
	if err != nil {
		return handoffkeepTaskRef{}, errors.New("handoffkeep request encoding failed")
	}
	status, payload, err := c.do(ctx, http.MethodPost, c.endpoint("/v1/intake"), request)
	if err != nil {
		return handoffkeepTaskRef{}, err
	}
	if status != http.StatusOK && status != http.StatusCreated {
		return handoffkeepTaskRef{}, handoffkeepRefusal{status: status}
	}
	var result struct {
		Task handoffkeepTaskRef `json:"task"`
	}
	if json.Unmarshal(payload, &result) != nil || result.Task.ID < 1 {
		return handoffkeepTaskRef{}, errors.New("handoffkeep returned an unusable task")
	}
	return result.Task, nil
}

// addTaskWait opens or re-asserts the task's open wait on (onKind, onRef) and
// returns its id. hk dedupes an open wait on that triple — a repeat updates
// its reason and answers the same id — so a retry or restart cannot stack a
// second open wait.
func (c *handoffkeepRelayClient) addTaskWait(ctx context.Context, taskID int64, onKind, onRef, reason string) (int64, error) {
	if taskID < 1 {
		return 0, errors.New("handoffkeep task id is invalid")
	}
	request, err := json.Marshal(struct {
		OnKind string `json:"on_kind"`
		OnRef  string `json:"on_ref"`
		Reason string `json:"reason"`
	}{OnKind: onKind, OnRef: onRef, Reason: reason})
	if err != nil {
		return 0, errors.New("handoffkeep request encoding failed")
	}
	status, payload, err := c.do(ctx, http.MethodPost, c.endpoint("/v1/tasks/"+strconv.FormatInt(taskID, 10)+"/waits"), request)
	if err != nil {
		return 0, err
	}
	if status == http.StatusNotFound && handoffkeepErrorCode(payload) == "not_found" {
		return 0, errHandoffkeepTaskNotFound
	}
	if status != http.StatusOK && status != http.StatusCreated {
		return 0, handoffkeepRefusal{status: status}
	}
	var wait struct {
		ID int64 `json:"id"`
	}
	if json.Unmarshal(payload, &wait) != nil || wait.ID < 1 {
		return 0, errors.New("handoffkeep returned an unusable task wait")
	}
	return wait.ID, nil
}

// clearTaskWait ends the task's wait. Clearing an already-cleared wait
// answers 200 with changed=false; a wait or task that no longer exists is
// errHandoffkeepWaitGone, which the caller treats as the end state it wanted.
func (c *handoffkeepRelayClient) clearTaskWait(ctx context.Context, taskID, waitID int64, note string) error {
	if taskID < 1 || waitID < 1 {
		return errors.New("handoffkeep task wait id is invalid")
	}
	request, err := json.Marshal(struct {
		Note string `json:"note,omitempty"`
	}{Note: note})
	if err != nil {
		return errors.New("handoffkeep request encoding failed")
	}
	status, payload, err := c.do(ctx, http.MethodPost, c.endpoint("/v1/tasks/"+strconv.FormatInt(taskID, 10)+"/waits/"+strconv.FormatInt(waitID, 10)+"/clear"), request)
	if err != nil {
		return err
	}
	if status == http.StatusNotFound {
		switch handoffkeepErrorCode(payload) {
		case "not_found", "task_wait_not_found":
			return errHandoffkeepWaitGone
		}
	}
	if status != http.StatusOK {
		return handoffkeepRefusal{status: status}
	}
	return nil
}

// findOperatorWait reads GET /v1/waits, section needs_operator, and returns the
// lowest open operator wait id on taskID. The read has no task filter, so it
// names every open operator wait, and it writes nothing. found is proof of
// absence only with a nil error: a needs_operator section whose count does not
// match its rows is an incomplete read, and it is an error.
func (c *handoffkeepRelayClient) findOperatorWait(ctx context.Context, taskID int64) (int64, bool, error) {
	response, cancel, err := c.send(ctx, http.MethodGet, c.endpoint("/v1/waits")+"?open=true&section="+handoffkeepWaitsNeedsOperator, nil)
	if err != nil {
		return 0, false, err
	}
	defer cancel()
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return 0, false, handoffkeepRefusal{status: response.StatusCode}
	}
	return scanOperatorWait(response.Body, taskID)
}

// errWaitsReadUnusable is a GET /v1/waits body this client cannot read.
var errWaitsReadUnusable = errors.New("handoffkeep returned an unusable waits read")

// waitsReadRow is one row of a GET /v1/waits section, reduced to the fields that
// name a hand wait. Each row is decoded alone, so the section may be any size.
type waitsReadRow struct {
	Key    string `json:"key"`
	TaskID int64  `json:"task_id"`
	OnKind string `json:"on_kind"`
}

// scanOperatorWait streams a GET /v1/waits body and returns the lowest hand-wait
// id open on taskID. The body is never buffered whole, so no unrelated section
// size can block the lookup. Rows that are not hand waits, such as the
// decision:<ref> rows the desk lists under needs_operator, are skipped.
func scanOperatorWait(body io.Reader, taskID int64) (int64, bool, error) {
	dec := json.NewDecoder(body)
	if err := expectWaitsDelim(dec, '{'); err != nil {
		return 0, false, err
	}
	var lowest int64
	seen := false
	for dec.More() {
		name, err := dec.Token()
		if err != nil {
			return 0, false, errWaitsReadUnusable
		}
		if name != "sections" {
			if err := skipWaitsValue(dec); err != nil {
				return 0, false, err
			}
			continue
		}
		if err := expectWaitsDelim(dec, '['); err != nil {
			return 0, false, err
		}
		for dec.More() {
			key, id, err := scanWaitsSection(dec, taskID)
			if err != nil {
				return 0, false, err
			}
			if key != handoffkeepWaitsNeedsOperator {
				continue
			}
			seen = true
			if id != 0 && (lowest == 0 || id < lowest) {
				lowest = id
			}
		}
		if err := expectWaitsDelim(dec, ']'); err != nil {
			return 0, false, err
		}
	}
	if err := expectWaitsDelim(dec, '}'); err != nil {
		return 0, false, err
	}
	if !seen {
		return 0, false, errors.New("handoffkeep waits read has no needs_operator section")
	}
	return lowest, lowest != 0, nil
}

// scanWaitsSection reads one section object. It returns the section key and the
// lowest hand-wait id on taskID among its rows. A needs_operator section whose
// count does not match its rows is an incomplete read, and it is an error.
func scanWaitsSection(dec *json.Decoder, taskID int64) (string, int64, error) {
	if err := expectWaitsDelim(dec, '{'); err != nil {
		return "", 0, err
	}
	var key string
	count, rows := -1, 0
	var lowest int64
	for dec.More() {
		field, err := dec.Token()
		if err != nil {
			return "", 0, errWaitsReadUnusable
		}
		switch field {
		case "key":
			if err := dec.Decode(&key); err != nil {
				return "", 0, errWaitsReadUnusable
			}
		case "count":
			if err := dec.Decode(&count); err != nil {
				return "", 0, errWaitsReadUnusable
			}
		case "rows":
			if err := expectWaitsDelim(dec, '['); err != nil {
				return "", 0, err
			}
			for dec.More() {
				var row waitsReadRow
				if err := dec.Decode(&row); err != nil {
					return "", 0, errWaitsReadUnusable
				}
				rows++
				id, ok, err := operatorWaitRowID(row, taskID)
				if err != nil {
					return "", 0, err
				}
				if ok && (lowest == 0 || id < lowest) {
					lowest = id
				}
			}
			if err := expectWaitsDelim(dec, ']'); err != nil {
				return "", 0, err
			}
		default:
			if err := skipWaitsValue(dec); err != nil {
				return "", 0, err
			}
		}
	}
	if err := expectWaitsDelim(dec, '}'); err != nil {
		return "", 0, err
	}
	if key == handoffkeepWaitsNeedsOperator && count != rows {
		return "", 0, errors.New("handoffkeep waits read is incomplete")
	}
	return key, lowest, nil
}

// operatorWaitRowID reads the wait id of a row that is an open hand wait on
// taskID. A row is a hand wait only when its key is "wait:<id>"; a decision row
// on the same task is not one, and it is skipped.
func operatorWaitRowID(row waitsReadRow, taskID int64) (int64, bool, error) {
	if row.TaskID != taskID || row.OnKind != oneTimeWaitOperator {
		return 0, false, nil
	}
	digits, ok := strings.CutPrefix(row.Key, "wait:")
	if !ok {
		return 0, false, nil
	}
	id, err := strconv.ParseInt(digits, 10, 64)
	if err != nil || id < 1 {
		return 0, false, errWaitsReadUnusable
	}
	return id, true, nil
}

// expectWaitsDelim consumes the next JSON delimiter, which must be want.
func expectWaitsDelim(dec *json.Decoder, want json.Delim) error {
	tok, err := dec.Token()
	if err != nil {
		return errWaitsReadUnusable
	}
	if delim, ok := tok.(json.Delim); !ok || delim != want {
		return errWaitsReadUnusable
	}
	return nil
}

// skipWaitsValue consumes the next JSON value without keeping it.
func skipWaitsValue(dec *json.Decoder) error {
	var skip json.RawMessage
	if err := dec.Decode(&skip); err != nil {
		return errWaitsReadUnusable
	}
	return nil
}

// handoffkeepRefusal is a non-2xx answer to a task route. A 4xx says this write
// committed nothing, but an earlier ambiguous write on the same task may have, so
// the caller reads the wait back before it drops what it recorded
// (findOperatorWait). A 5xx or a transport error may have committed this write,
// so the caller keeps its record and retries the idempotent write
// (hub_one_time_wait.go).
type handoffkeepRefusal struct{ status int }

func (e handoffkeepRefusal) Error() string {
	return "handoffkeep refused the request: HTTP " + strconv.Itoa(e.status)
}

// handoffkeepRefused reports that hk answered 4xx, or that the task is gone,
// so the write did not land.
func handoffkeepRefused(err error) bool {
	if errors.Is(err, errHandoffkeepTaskNotFound) {
		return true
	}
	var refusal handoffkeepRefusal
	return errors.As(err, &refusal) && refusal.status >= 400 && refusal.status < 500
}
