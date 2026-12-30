package fleet

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/mgh3326/handoffkeep/client"

	"github.com/mgh3326/panewire/internal/hkcred"
)

// newHKClient builds the hk public client panewire calls hk through in place
// of the `handoffkeep` CLI (hk 3526 §5): the spawn path's task precheck,
// claim, rebind and link check, owner lookup, routing policy read and hub
// brief upload (hk 3591), and `panewire work`'s task read, the artifact
// records and sweep, the lifecycle report upload and task comment, the job
// command's report upload and the quota stop manager's calls (hk 3607). The
// bearer is panewire's svc-panewire credential from hkcred.Load — the
// environment, else ~/.config/panewire/hk-svc.env — and never the hk CLI's
// config.env. The HTTP settings are those of panewire's other hk clients (catalog.go,
// fleet.go): the catalogTimeout per call (hkCallTimeout), no redirect
// followed, HTTPS off loopback and the tailnet, and over plain HTTP no proxy,
// so an HTTP_PROXY never receives the bearer. An unconfigured credential is
// the *hkcred.UnconfiguredError Load returns; no error names the URL or a
// value.
func newHKClient() (client.Client, error) { return newHKClientWithin(hkCallTimeout) }

// The bounds of one hk call. An upload — the hub brief, a report, an
// artifact record (hkPutDocument) — has its own, longer one: the hk CLI's
// `doc put` it replaces had no timeout, and a large file over a slow link
// must not fail at a task read's bound. Variables only so a test can shrink
// them.
var (
	hkCallTimeout   = catalogTimeout
	hkUploadTimeout = 60 * time.Second
)

// newHKClientWithin is newHKClient with timeout as each call's bound.
func newHKClientWithin(timeout time.Duration) (client.Client, error) {
	creds, err := hkcred.Load()
	if err != nil {
		return client.Client{}, err
	}
	return hkClientFor(creds, timeout)
}

func hkClientFor(creds hkcred.Credentials, timeout time.Duration) (client.Client, error) {
	u, err := url.Parse(creds.URL)
	if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return client.Client{}, hkEndpointRefused{"invalid hk endpoint"}
	}
	plain := u.Scheme == "http"
	if u.Scheme != "https" && !(plain && (isLoopbackHost(u.Hostname()) || isTailnetHost(u.Hostname()))) {
		return client.Client{}, hkEndpointRefused{"hk endpoint requires HTTPS off loopback and the tailnet"}
	}
	h := &http.Client{Timeout: timeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	if plain {
		t := http.DefaultTransport.(*http.Transport).Clone()
		t.Proxy = nil
		h.Transport = t
	}
	return client.Client{URL: strings.TrimRight(creds.URL, "/"), Token: creds.Token, CFAccessClientID: creds.CFID, CFAccessClientSecret: creds.CFSecret, HTTP: h}, nil
}

// hkCLIErrorExit is the status the hk CLI exited with on every hk error. The
// TASK_LINK_FAILED reason still names it ("task claim exited with status 1"),
// because owner lanes and their tests read that text.
const hkCLIErrorExit = 1

// hkErrText renders an hk call error as the hk CLI printed it on stderr, so a
// spawn-path message that carried the CLI's stderr reads the same over HTTP.
func hkErrText(err error) string { return "handoffkeep: " + err.Error() }

// errHKNotFound is the hk CLI's error for a task or document hk does not
// have.
var errHKNotFound = errors.New("not_found")

// errHKTaskID is a task id that cannot name a task; it is permanent for the
// request that carries it (TaskReadPermanent).
var errHKTaskID = errors.New("task id must be positive")

// hkTaskID parses a task id as the hk CLI did.
func hkTaskID(task string) (int64, error) {
	id, err := strconv.ParseInt(task, 10, 64)
	if err != nil || id < 1 {
		return 0, errHKTaskID
	}
	return id, nil
}

// hkEndpointRefused is newHKClientWithin's refusal of the hk endpoint before
// any request is sent: a URL that is not a plain endpoint, or plain HTTP off
// loopback and the tailnet. Its text names no URL.
type hkEndpointRefused struct{ reason string }

func (e hkEndpointRefused) Error() string { return e.reason }

// HKReadErrorKind names why an hk job-record or task read failed, as a bare
// kind for a log line: config, not_found, timeout, canceled, http_<status>,
// bad_record or other. config is an error raised before any request: no usable
// svc-panewire credential, or a refused endpoint. It never returns the error's
// text, a URL or a body.
func HKReadErrorKind(err error) string {
	var timeout hkTimeoutError
	var backend *BackendError
	var httpErr *client.HTTPError
	var unconfigured *hkcred.UnconfiguredError
	var refused hkEndpointRefused
	switch {
	case err == nil:
		return "other"
	case errors.As(err, &unconfigured), errors.As(err, &refused):
		return "config"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &timeout), hkRequestTimedOut(err):
		return "timeout"
	case errors.Is(err, errJobNotFound), errors.Is(err, errHKNotFound):
		return "not_found"
	case errors.Is(err, errHKTaskID):
		return "bad_record"
	case errors.As(err, &backend):
		return hkStatusKind(backend.Status)
	case errors.As(err, &httpErr):
		return hkStatusKind(httpErr.Status)
	}
	return "other"
}

// hkStatusKind is the error kind of an hk HTTP status.
func hkStatusKind(status int) string {
	switch {
	case status == 404:
		return "not_found"
	case status > 0:
		return "http_" + strconv.Itoa(status)
	}
	return "other"
}

// HKDocumentMissing reports whether a failed document read means hk has no
// document under the key, as opposed to an outage or unreadable answer a
// later read may answer.
func HKDocumentMissing(err error) bool {
	return errors.Is(err, errHKNotFound)
}

// TaskReadPermanent reports whether a failed task read will not change on a
// retry for as long as the request stands: the task is gone, or the id names
// no task. Any other error is an hk outage or an unreadable answer, which a
// later read may answer.
func TaskReadPermanent(err error) bool {
	return errors.Is(err, errHKNotFound) || errors.Is(err, errHKTaskID)
}

// TaskReadOutage reports whether a failed task read is the hk service itself
// failing — unreachable, refusing the credential, answering 5xx, rate-limited,
// or timing the call out — so every later read fails the same way until hk
// answers. A refusal hk names for one task (a 4xx code, a 403 ACL included)
// and a 2xx answer that cannot be read (errHKUnreadable) are about that row,
// not the service.
func TaskReadOutage(err error) bool {
	if err == nil || TaskReadPermanent(err) || errors.Is(err, errHKUnreadable) {
		return false
	}
	var he *client.HTTPError
	if errors.As(err, &he) {
		switch {
		case he.Status >= 500, he.Status == http.StatusTooManyRequests, he.Status == http.StatusRequestTimeout, he.Status == http.StatusUnauthorized:
			return true
		}
		return false
	}
	return true
}

// hkTaskIDIs reports whether an answered task is the requested one. The id
// is cliTaskAnswer's: the requested id when hk's answer named it or named
// none, 0 when it named another — an explicit 0 included.
func hkTaskIDIs(t client.Task, task string) bool {
	return t.ID != 0 && strconv.FormatInt(t.ID, 10) == task
}

// errHKUnreadable is a 2xx hk answer the hk CLI path's parser could not read.
// It is not an hk error: hk answered, so --bypass, which covers an hk that
// cannot be reached or refuses, never covers it. Each site reports it as the
// CLI path reported unparseable `handoffkeep` output.
var errHKUnreadable = errors.New("unreadable hk answer")

// hkAnswerLimit bounds the 2xx body kept for cliTaskAnswer. A longer body is
// not kept at all: its first hkAnswerLimit bytes can be complete JSON ahead of
// a truncated or malformed rest, so the capture reads one byte past the limit
// and keeps nothing on overflow, which does not parse and reads as
// errHKUnreadable.
const hkAnswerLimit = 4 << 20

// answerCapture keeps the body of a 2xx answer — hk's client decodes it into
// its types and drops it — so the spawn path can read it as the CLI path did.
// It reads the body whole inside the round trip, under the call's bound; a
// failure to read it is a transport error, as before.
type answerCapture struct {
	next     http.RoundTripper
	body     []byte
	answered bool
}

// hkAfterIDTransport adds the stable ID cursor to a task list call. The
// public hk client version used here exposes the capped list endpoint but not
// its paging method; keep its auth, transport and response checks intact.
type hkAfterIDTransport struct {
	next    http.RoundTripper
	afterID int64
}

func (t hkAfterIDTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	clone := req.Clone(req.Context())
	u := *req.URL
	q := u.Query()
	q.Set("after_id", strconv.FormatInt(t.afterID, 10))
	u.RawQuery = q.Encode()
	clone.URL = &u
	return t.next.RoundTrip(clone)
}

func (c *answerCapture) RoundTrip(r *http.Request) (*http.Response, error) {
	c.body, c.answered = nil, false
	resp, err := c.next.RoundTrip(r)
	if err != nil || resp.StatusCode < 200 || resp.StatusCode > 299 {
		return resp, err
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, hkAnswerLimit+1))
	resp.Body.Close()
	if err != nil {
		return nil, err
	}
	resp.Body = io.NopCloser(bytes.NewReader(body))
	if len(body) > hkAnswerLimit {
		body = nil
	}
	c.body, c.answered = body, true
	return resp, nil
}

// hkAnswer runs call on an hk client that keeps the 2xx answer's body.
// answered is false when hk sent none — a transport failure, a non-2xx or
// HTML answer (*client.HTTPError), a refused redirect — and call's error then
// stands as it is: those keep their --bypass semantics.
func hkAnswer(call func(client.Client) error) (body []byte, answered bool, err error) {
	c, err := newHKClient()
	if err != nil {
		return nil, false, err
	}
	h := *c.HTTP
	capture := &answerCapture{next: h.Transport}
	if capture.next == nil {
		capture.next = http.DefaultTransport
	}
	h.Transport = capture
	c.HTTP = &h
	err = call(c)
	var he *client.HTTPError
	if errors.As(err, &he) || !capture.answered {
		return nil, false, err
	}
	return capture.body, true, err
}

// hkTaskCall runs a task call (read, claim, rebind) and reads hk's answer
// with the hk CLI path's parser (cliTaskAnswer), so the spawn path sees the
// fields it saw through `handoffkeep`: a string id or priority, a non-string
// job_id and a timestamp that does not parse read as they did, where hk's
// typed client fails to decode. An answer that parser cannot read is
// errHKUnreadable. Any other error is call's own: an hk error or outage, or
// the client's check of an answer it decoded (claim_claimant_not_recorded).
func hkTaskCall(task string, call func(client.Client, int64) (client.Task, error)) (client.Task, error) {
	id, err := hkTaskID(task)
	if err != nil {
		return client.Task{}, err
	}
	body, answered, err := hkAnswer(func(c client.Client) error {
		_, e := call(c, id)
		return e
	})
	if !answered {
		return client.Task{}, err
	}
	if !utf8.Valid(body) {
		return client.Task{}, errHKUnreadable
	}
	t, ok := cliTaskAnswer(body, task)
	if !ok {
		return client.Task{}, errHKUnreadable
	}
	if json.NewDecoder(bytes.NewReader(body)).Decode(new(client.Task)) != nil {
		// The client's error is its decode of an answer the CLI parser
		// reads, so its checks of the answer never ran; the spawn path
		// makes its own, as it did on the CLI's output.
		err = nil
	}
	return t, err
}

// cliTaskAnswer reads a task answer as panewire read `handoffkeep tasks
// show|claim|rebind` output (the Task type), and gives it as a client.Task.
// The id is the requested one when the answer names it — a number or a
// string — or names none (absent or null), as that parser accepted; a task
// naming another id, 0 included, has id 0, which hkTaskIDIs refuses. A
// created_at that does not parse is zero, so the task's wait reads 0; a
// priority is a whole number or a numeric string, else 0; a non-string
// refs.job_id reads "".
func cliTaskAnswer(body []byte, task string) (client.Task, bool) {
	var t Task
	if json.Unmarshal(body, &t) != nil {
		return client.Task{}, false
	}
	out := client.Task{Title: t.Title, State: t.State, ClaimedBy: t.ClaimedBy, Refs: client.TaskRefs{JobID: str(t.Refs, "job_id")}, Expected: t.Expected, Kind: t.Kind}
	if t.ID == nil || scalar(t.ID) == task {
		out.ID, _ = strconv.ParseInt(task, 10, 64)
	}
	if t.Project != "" {
		out.Project = &t.Project
	}
	if ts, e := time.Parse(time.RFC3339Nano, t.CreatedAt); e == nil {
		out.CreatedAt = ts
	}
	switch n := t.Priority.(type) {
	case float64:
		if n == float64(int(n)) {
			out.Priority = int(n)
		}
	case string:
		out.Priority, _ = strconv.Atoi(strings.TrimSpace(n))
	}
	return out, true
}

// hkGetTask reads one task; a task hk does not have is errHKNotFound.
func hkGetTask(ctx context.Context, task string) (client.Task, error) {
	return hkTaskCall(task, func(c client.Client, id int64) (client.Task, error) {
		t, found, err := c.GetTask(ctx, id)
		if err == nil && !found {
			err = errHKNotFound
		}
		return t, err
	})
}

// ReadTaskPriority reads one task's hk priority. The spawn queue's parked
// notice reads it once per parking stretch, because hk's batched states route
// does not carry a priority (hk 4662). A task hk does not have is
// errHKNotFound.
func ReadTaskPriority(ctx context.Context, task string) (int, error) {
	t, err := hkGetTask(ctx, task)
	if err != nil {
		return 0, err
	}
	return t.Priority, nil
}

// hkTaskProject is the task's project, "" when it has none.
func hkTaskProject(t client.Task) string {
	if t.Project == nil {
		return ""
	}
	return *t.Project
}

// hkGetDocument reads one document; a key hk does not have is errHKNotFound.
func hkGetDocument(ctx context.Context, key string) (client.Document, error) {
	return hkGetDocumentWithin(ctx, key, hkCallTimeout)
}

// hkGetDocumentWithin is hkGetDocument under timeout, for a read that belongs
// to an upload and so gets the upload bound.
func hkGetDocumentWithin(ctx context.Context, key string, timeout time.Duration) (client.Document, error) {
	c, err := newHKClientWithin(timeout)
	if err != nil {
		return client.Document{}, err
	}
	doc, found, err := c.GetDocument(ctx, key)
	if err == nil && !found {
		err = errHKNotFound
	}
	return doc, err
}

// hkUploadKinds are the document kinds that carry a file's bytes, which
// hkPutDocument sends under the upload bound.
var hkUploadKinds = map[string]bool{"brief": true, "report": true, "evidence": true}

// hkPutDocument writes doc over hk HTTP, as `handoffkeep doc put --key
// --kind [--job] --file` did: the key, kind, job and the file's bytes as the
// body. A brief, report or artifact (evidence) record gets the upload bound
// (hkUploadTimeout), any other document the call bound. An answer hk's
// client cannot decode is an error: hk's outcome is unknown, and the CLI
// failed on it too.
func hkPutDocument(ctx context.Context, doc client.Document) error {
	_, err := hkPutDocumentStored(ctx, doc)
	return err
}

// hkPutDocumentStored is hkPutDocument returning the document hk stored, for
// a caller that checks the sha256 hk holds against the bytes it sent.
func hkPutDocumentStored(ctx context.Context, doc client.Document) (client.Document, error) {
	timeout := hkCallTimeout
	if hkUploadKinds[doc.Kind] {
		timeout = hkUploadTimeout
	}
	c, err := newHKClientWithin(timeout)
	if err != nil {
		return client.Document{}, err
	}
	stored, _, err := c.PutDocument(ctx, doc)
	return stored, err
}

// hkPutAttachment uploads report bytes under hk's upload bound.
func hkPutAttachment(ctx context.Context, name, mime, ref string, body []byte) (client.Attachment, error) {
	c, err := newHKClientWithin(hkUploadTimeout)
	if err != nil {
		return client.Attachment{}, err
	}
	attachment, _, err := c.PutAttachment(ctx, name, mime, ref, body)
	return attachment, err
}

func hkGetAttachment(ctx context.Context, digest string) (client.Attachment, io.ReadCloser, error) {
	c, err := newHKClientWithin(hkUploadTimeout)
	if err != nil {
		return client.Attachment{}, nil, err
	}
	return c.GetAttachment(ctx, digest)
}

// hkAnswerBody runs one hk read and returns hk's 2xx answer as hk sent it,
// for a site that reads it with the parser it used on the hk CLI's output
// (the CLI printed hk's answer): an answer that parser read is read as it
// was, and one it could not read takes the branch it took for unparseable
// output, never success. Any other outcome — hk unreachable, an hk error,
// the credential unconfigured — is the call's error.
func hkAnswerBody(call func(client.Client) error) ([]byte, error) {
	body, answered, err := hkAnswer(call)
	if !answered {
		return nil, err
	}
	return body, nil
}

// hkTaskBody is GET /v1/tasks/{id}, the read behind `handoffkeep tasks show
// ID`; a task hk does not have is errHKNotFound.
func hkTaskBody(ctx context.Context, task string) ([]byte, error) {
	id, err := hkTaskID(task)
	if err != nil {
		return nil, err
	}
	return hkAnswerBody(func(c client.Client) error {
		_, found, e := c.GetTask(ctx, id)
		if e == nil && !found {
			e = errHKNotFound
		}
		return e
	})
}

// hkDocumentBody is GET /v1/documents/{key}, the read behind `handoffkeep
// doc get KEY`; a key hk does not have is errHKNotFound.
func hkDocumentBody(ctx context.Context, key string) ([]byte, error) {
	return hkAnswerBody(func(c client.Client) error {
		_, found, e := c.GetDocument(ctx, key)
		if e == nil && !found {
			e = errHKNotFound
		}
		return e
	})
}

// hkDocListLimit is the hk CLI's `doc list` page.
const hkDocListLimit = 100

// hkDocumentListBody is GET /v1/documents?prefix=, the read behind
// `handoffkeep doc list --prefix PREFIX`, with the CLI's limit. Its answer
// is {"documents": [...]}, where the CLI printed the array; the prefix is a
// LIKE pattern, so the caller still checks each key against it.
func hkDocumentListBody(ctx context.Context, prefix string) ([]byte, error) {
	return hkAnswerBody(func(c client.Client) error {
		_, e := c.ListDocuments(ctx, prefix, hkDocListLimit)
		return e
	})
}

// hkDocumentList lists the documents under prefix, up to limit, over hk HTTP.
// Listed documents carry no body; the caller reads each one with
// hkGetDocument. The prefix is a SQL LIKE pattern, so the caller checks each
// key. The limit is 1 to 1000 (hk refuses any other value).
func hkDocumentList(ctx context.Context, prefix string, limit int) ([]client.Document, error) {
	c, err := newHKClient()
	if err != nil {
		return nil, err
	}
	return c.ListDocuments(ctx, prefix, limit)
}

// hkCommentTask appends a comment to the task over hk HTTP, as `handoffkeep
// tasks comment ID --body` did, under the call bound. hk checks the body as
// the CLI checked it before sending (non-empty, at most hk's comment limit,
// UTF-8, no NUL, no secret-like content).
func hkCommentTask(ctx context.Context, task, body string) error {
	id, err := hkTaskID(task)
	if err != nil {
		return err
	}
	c, err := newHKClient()
	if err != nil {
		return err
	}
	_, err = c.CommentTask(ctx, id, body)
	return err
}

// hkCheck is check(r, what) for an hk call that failed: the CLI's exit
// status and, where check printed the CLI's stderr, hk's error as the CLI
// printed it.
func hkCheck(err error, what string) error {
	if err == nil {
		return nil
	}
	return fail(hkCLIErrorExit, "%s: %s", what, hkErrText(err))
}

// PutHKDocument writes one document over hk HTTP with the svc-panewire
// credential (hkPutDocument): the job command's report upload and the quota
// stop manager's note, which ran `handoffkeep doc put`.
func PutHKDocument(ctx context.Context, key, kind, job, body string) error {
	return hkPutDocument(ctx, client.Document{Key: key, Kind: kind, Job: job, Body: body})
}

// HKDocumentAnswer is hk's 2xx answer to GET /v1/documents/{key}
// (hkDocumentBody), for the quota stop manager's policy read, which parses it
// as it parsed `handoffkeep doc get` output.
func HKDocumentAnswer(ctx context.Context, key string) ([]byte, error) {
	return hkDocumentBody(ctx, key)
}

// HKTaskListPageAnswer is hk's 2xx answer to GET /v1/tasks with an exclusive
// after_id cursor and limit tasks. It uses the stable ID order for quota-stop
// task lookup, which must reach matches after the first 1,000 tasks.
func HKTaskListPageAnswer(ctx context.Context, afterID int64, limit int) ([]byte, error) {
	return hkAnswerBody(func(c client.Client) error {
		h := *c.HTTP
		next := h.Transport
		if next == nil {
			next = http.DefaultTransport
		}
		h.Transport = hkAfterIDTransport{next: next, afterID: afterID}
		c.HTTP = &h
		_, e := c.ListTasks(ctx, client.ListTasksInput{Limit: limit})
		return e
	})
}

// HKTaskAnswer is hk's 2xx answer to GET /v1/tasks/{id}, for callers that
// already know the task id and need the same answer body as `tasks show`.
func HKTaskAnswer(ctx context.Context, task string) ([]byte, error) {
	return hkTaskBody(ctx, task)
}

// TaskEvidence pins every write and read-back of a save to the node's hk.
type TaskEvidence struct {
	hk client.Client
}

// NewTaskEvidence uses the endpoint and credential resolved by the node.
func NewTaskEvidence(baseURL, token, cfID, cfSecret string) (*TaskEvidence, error) {
	c, err := hkClientFor(hkcred.Credentials{URL: baseURL, Token: token, CFID: cfID, CFSecret: cfSecret}, hkUploadTimeout)
	if err != nil {
		return nil, err
	}
	return &TaskEvidence{hk: c}, nil
}

// PutTaskAttachment saves one nonempty hand-over file by its content digest.
func (e *TaskEvidence) PutTaskAttachment(ctx context.Context, task int64, name, mime string, body []byte, digest string) error {
	stored, _, err := e.hk.PutAttachment(ctx, name, mime, "task:"+strconv.FormatInt(task, 10), body)
	if err != nil {
		return err
	}
	if stored.SHA256 != digest {
		return errors.New("unexpected attachment digest")
	}
	return nil
}

// VerifyAttachment checks the downloaded bytes, independently of hk's metadata.
func (e *TaskEvidence) VerifyAttachment(ctx context.Context, digest string, size int64) error {
	_, err := e.FetchAttachment(ctx, digest, size)
	return err
}

// FetchAttachment downloads an attachment and verifies its exact size and digest.
func (e *TaskEvidence) FetchAttachment(ctx context.Context, digest string, size int64) ([]byte, error) {
	_, body, err := e.hk.GetAttachment(ctx, digest)
	if err != nil {
		return nil, err
	}
	defer body.Close()
	data, err := io.ReadAll(io.LimitReader(body, size+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) != size || reportDigest(data) != digest {
		return nil, errors.New("attachment read-back mismatch")
	}
	return data, nil
}

// hkDocumentRequestMaxBytes is the most hk reads of one PUT /v1/documents
// request: its store.DocumentMaxBytes and the JSON envelope allowance.
const hkDocumentRequestMaxBytes = 512<<10 + 4<<10

func taskEvidenceDocument(key, job string, task int64, body string) client.Document {
	return client.Document{Key: key, Job: job, TaskID: &task, Kind: "evidence", Body: body, OriginClass: "job"}
}

// TaskEvidenceFits reports whether hk reads the whole request that
// StoreTaskEvidence sends for this document, encoded as the client encodes it.
func TaskEvidenceFits(key, job string, task int64, body string) bool {
	request, err := json.Marshal(taskEvidenceDocument(key, job, task, body))
	return err == nil && len(request) <= hkDocumentRequestMaxBytes
}

// StoreTaskEvidence checks the digest hk returned for the stored document.
func (e *TaskEvidence) StoreTaskEvidence(ctx context.Context, key, job string, task int64, body string) error {
	stored, _, err := e.hk.PutDocument(ctx, taskEvidenceDocument(key, job, task, body))
	if err != nil {
		return err
	}
	if stored.Key != key || stored.SHA256 != reportDigest([]byte(body)) {
		return errors.New("unexpected evidence digest")
	}
	return nil
}
