// Package httpapi is the REST adapter: the three payment endpoints plus
// health, readiness and metrics.
package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/just-Luka/payments-stack/payd/internal/app"
	"github.com/just-Luka/payments-stack/payd/internal/auth"
	"github.com/just-Luka/payments-stack/payd/internal/domain"
	"github.com/just-Luka/payments-stack/payd/internal/ledger"
)

// maxBodyBytes is far more than a valid request needs (under 1 KiB).
const maxBodyBytes = 64 << 10

// readinessTimeout bounds one readiness check.
const readinessTimeout = 2 * time.Second

// Payments is the use cases behind the endpoints.
type Payments interface {
	CreatePayment(ctx context.Context, r app.CreateRequest) (app.CreateResult, error)
	GetPayment(ctx context.Context, id string) (app.PaymentDetails, error)
	GetBalances(ctx context.Context, accountID string) ([]ledger.Balance, error)
}

// Check is one dependency that must answer before the service is ready.
type Check struct {
	Name string
	Ping func(ctx context.Context) error
}

// Config is what the adapter needs. Payments and Verifier are required.
type Config struct {
	Payments Payments
	Verifier *auth.Verifier
	// Metrics serves /metrics. Optional.
	Metrics http.Handler
	// Checks are asked by /readyz, in order.
	Checks []Check
	Logger *slog.Logger
}

// API holds the routes.
type API struct {
	cfg      Config
	draining atomic.Bool
}

// New builds the API.
func New(cfg Config) (*API, error) {
	if cfg.Payments == nil || cfg.Verifier == nil {
		return nil, errors.New("httpapi: payments and verifier are required")
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	return &API{cfg: cfg}, nil
}

// Handler returns the routes wrapped in logging and panic recovery.
func (a *API) Handler() http.Handler {
	return a.logged(a.recovered(http.HandlerFunc(a.dispatch)))
}

// StartDraining makes /readyz answer 503, so that a load balancer stops
// sending requests before the server shuts down.
func (a *API) StartDraining() { a.draining.Store(true) }

// dispatch finds the route. It is written out instead of using
// http.ServeMux so that an unknown path or a wrong method gets the same
// JSON error body as every other error of this API.
func (a *API) dispatch(w http.ResponseWriter, r *http.Request) {
	method, handler := a.route(r)
	if handler == nil {
		writeError(w, http.StatusNotFound, codeNotFound, "no such path", "")
		return
	}
	// HEAD is GET without the body; net/http drops the body itself.
	if r.Method != method && (method != http.MethodGet || r.Method != http.MethodHead) {
		w.Header().Set("Allow", method)
		writeError(w, http.StatusMethodNotAllowed, codeMethodNotAllowed, "this path answers only to "+method, "")
		return
	}
	handler.ServeHTTP(w, r)
}

// route returns the one method a path answers to and its handler, or no
// handler for a path that does not exist. Only the API itself needs a
// token; probes and the metrics scraper have none.
func (a *API) route(r *http.Request) (string, http.Handler) {
	path := r.URL.Path
	switch path {
	case "/v1/payments":
		return http.MethodPost, a.authenticated(a.createPayment)
	case "/healthz":
		return http.MethodGet, http.HandlerFunc(a.healthz)
	case "/readyz":
		return http.MethodGet, http.HandlerFunc(a.readyz)
	case "/metrics":
		if a.cfg.Metrics != nil {
			return http.MethodGet, a.cfg.Metrics
		}
		return "", nil
	}
	if id, ok := strings.CutPrefix(path, "/v1/payments/"); ok && id != "" && !strings.Contains(id, "/") {
		return http.MethodGet, a.authenticated(func(w http.ResponseWriter, r *http.Request) { a.getPayment(w, r, id) })
	}
	if rest, ok := strings.CutPrefix(path, "/v1/accounts/"); ok {
		if accountID, ok := strings.CutSuffix(rest, "/balances"); ok && accountID != "" && !strings.Contains(accountID, "/") {
			return http.MethodGet, a.authenticated(func(w http.ResponseWriter, r *http.Request) { a.getBalances(w, r, accountID) })
		}
	}
	return "", nil
}

// --- request and response bodies -------------------------------------------

type createRequest struct {
	AccountID       string `json:"account_id"`
	Direction       string `json:"direction"`
	AmountMinor     int64  `json:"amount_minor"`
	Currency        string `json:"currency"`
	Method          string `json:"method"`
	InstrumentToken string `json:"instrument_token"`
}

// requestFields are the keys a create request may have. encoding/json
// alone would also take "Account_ID" for "account_id" and the last of two
// equal keys; two callers could then disagree about what was sent.
var requestFields = map[string]bool{
	"account_id": true, "direction": true, "amount_minor": true,
	"currency": true, "method": true, "instrument_token": true,
}

// paymentBody is a payment in a response. The instrument token is not in
// it: whoever created the payment has it, and nobody else needs it.
type paymentBody struct {
	ID          string `json:"id"`
	AccountID   string `json:"account_id"`
	Direction   string `json:"direction"`
	AmountMinor int64  `json:"amount_minor"`
	Currency    string `json:"currency"`
	Method      string `json:"method"`
	State       string `json:"state"`
	FailureCode string `json:"failure_code,omitempty"`
	CreatedAt   string `json:"created_at"`
	UpdatedAt   string `json:"updated_at"`
}

type paymentDetailsBody struct {
	paymentBody
	Attempts []attemptBody `json:"attempts"`
	History  []historyBody `json:"history"`
}

type attemptBody struct {
	ID            string `json:"id"`
	Provider      string `json:"provider"`
	State         string `json:"state"`
	RoutingReason string `json:"routing_reason"`
	ProviderRef   string `json:"provider_ref,omitempty"`
	FailureCode   string `json:"failure_code,omitempty"`
	CreatedAt     string `json:"created_at"`
}

type historyBody struct {
	At     string `json:"at"`
	Type   string `json:"type"`
	Detail string `json:"detail"`
}

type balancesBody struct {
	AccountID string        `json:"account_id"`
	Balances  []balanceBody `json:"balances"`
}

// balanceBody carries the unit in the field names, like amount_minor does.
type balanceBody struct {
	Currency       string `json:"currency"`
	AvailableMinor int64  `json:"available_minor"`
	HeldMinor      int64  `json:"held_minor"`
}

type errorResponse struct {
	Error errorBody `json:"error"`
}

type errorBody struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	Field   string `json:"field,omitempty"`
}

// The values of error.code.
const (
	codeInvalidArgument     = "INVALID_ARGUMENT"
	codeUnauthenticated     = "UNAUTHENTICATED"
	codeNotFound            = "NOT_FOUND"
	codeMethodNotAllowed    = "METHOD_NOT_ALLOWED"
	codeIdempotencyConflict = "IDEMPOTENCY_CONFLICT"
	codePayloadTooLarge     = "PAYLOAD_TOO_LARGE"
	codeUnsupportedMedia    = "UNSUPPORTED_MEDIA_TYPE"
	codeInsufficientFunds   = "INSUFFICIENT_FUNDS"
	codeNoRoute             = "NO_ROUTE"
	codeUnavailable         = "UNAVAILABLE"
	codeInternal            = "INTERNAL"
)

func formatTime(t time.Time) string { return t.UTC().Format(app.TimeLayout) }

func toPaymentBody(p domain.Payment) paymentBody {
	return paymentBody{
		ID:          p.ID,
		AccountID:   p.AccountID,
		Direction:   string(p.Direction),
		AmountMinor: p.AmountMinor,
		Currency:    p.Currency,
		Method:      string(p.Method),
		State:       string(p.State),
		FailureCode: p.FailureCode,
		CreatedAt:   formatTime(p.CreatedAt),
		UpdatedAt:   formatTime(p.UpdatedAt),
	}
}

// --- handlers ----------------------------------------------------------------

func (a *API) createPayment(w http.ResponseWriter, r *http.Request) {
	req, err := decodeCreate(w, r)
	if err != nil {
		a.writeUseCaseError(w, r, err)
		return
	}
	// Only what has the form of an account id is logged: anything else is
	// the caller's text, and nobody knows what a caller put there.
	if domain.ValidAccountID(req.AccountID) {
		logField(r, slog.String("account_id", req.AccountID))
	}

	result, err := a.cfg.Payments.CreatePayment(r.Context(), req)
	if err != nil {
		a.writeUseCaseError(w, r, err)
		return
	}
	logField(r, slog.String("payment_id", result.Payment.ID))
	logField(r, slog.Bool("replayed", result.Replayed))

	// 202: the payment is stored, not carried out. A repeat of a request
	// that was answered before gets 200 and the payment as it is now.
	status := http.StatusAccepted
	if result.Replayed {
		status = http.StatusOK
	}
	writeJSON(w, status, toPaymentBody(result.Payment))
}

func (a *API) getPayment(w http.ResponseWriter, r *http.Request, id string) {
	// Logged also when the payment is not found, but only if it is an id:
	// anything else is the caller's text and stays out of the log.
	if normal, ok := domain.NormaliseUUID(id); ok {
		logField(r, slog.String("payment_id", normal))
	}
	details, err := a.cfg.Payments.GetPayment(r.Context(), id)
	if err != nil {
		a.writeUseCaseError(w, r, err)
		return
	}

	body := paymentDetailsBody{
		paymentBody: toPaymentBody(details.Payment),
		Attempts:    make([]attemptBody, 0, len(details.Attempts)),
		History:     make([]historyBody, 0, len(details.History)),
	}
	for _, at := range details.Attempts {
		body.Attempts = append(body.Attempts, attemptBody{
			ID:            at.ID,
			Provider:      at.Provider,
			State:         string(at.State),
			RoutingReason: at.RoutingReason,
			ProviderRef:   at.ProviderRef,
			FailureCode:   at.FailureCode,
			CreatedAt:     formatTime(at.CreatedAt),
		})
	}
	for _, h := range details.History {
		body.History = append(body.History, historyBody{At: formatTime(h.At), Type: h.Type, Detail: h.Detail})
	}
	writeJSON(w, http.StatusOK, body)
}

func (a *API) getBalances(w http.ResponseWriter, r *http.Request, accountID string) {
	if domain.ValidAccountID(accountID) {
		logField(r, slog.String("account_id", accountID))
	}
	balances, err := a.cfg.Payments.GetBalances(r.Context(), accountID)
	if err != nil {
		a.writeUseCaseError(w, r, err)
		return
	}

	body := balancesBody{AccountID: accountID, Balances: make([]balanceBody, 0, len(balances))}
	for _, b := range balances {
		body.Balances = append(body.Balances, balanceBody{
			Currency: b.Currency, AvailableMinor: b.AvailableMinor, HeldMinor: b.HeldMinor,
		})
	}
	writeJSON(w, http.StatusOK, body)
}

// errUnsupportedMediaType and errBodyTooLarge are request errors that are
// not about a field.
var (
	errUnsupportedMediaType = errors.New("Content-Type must be application/json")
	errBodyTooLarge         = fmt.Errorf("the request body is larger than %d bytes", maxBodyBytes)
)

// decodeCreate reads the header and the body of a create request. It
// checks only what HTTP and JSON add (the header, syntax, keys, types);
// the rules of the fields themselves are checked once, by the use case.
func decodeCreate(w http.ResponseWriter, r *http.Request) (app.CreateRequest, error) {
	var none app.CreateRequest

	keys := r.Header.Values("Idempotency-Key")
	switch {
	case len(keys) == 0 || keys[0] == "":
		return none, &domain.ValidationError{Field: "Idempotency-Key", Reason: "is required"}
	case len(keys) > 1:
		return none, &domain.ValidationError{Field: "Idempotency-Key", Reason: "must be sent once"}
	case !domain.ValidIdempotencyKey(keys[0]):
		return none, &domain.ValidationError{Field: "Idempotency-Key", Reason: "must be 1 to 128 visible ASCII characters"}
	}

	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		return none, errUnsupportedMediaType
	}

	// The whole body is read before any of it is judged, so that a body
	// that is too large is reported as that wherever its padding is.
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			return none, errBodyTooLarge
		}
		return none, &domain.ValidationError{Field: "body", Reason: "could not be read"}
	}
	// encoding/json would replace broken text and carry on.
	if !utf8.Valid(body) {
		return none, &domain.ValidationError{Field: "body", Reason: "is not valid UTF-8"}
	}
	if err := checkKeys(body, requestFields); err != nil {
		return none, err
	}

	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	var req createRequest
	if err := dec.Decode(&req); err != nil {
		return none, decodeError(err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return none, &domain.ValidationError{Field: "body", Reason: "must be a single JSON object"}
	}
	if hasLoneSurrogate(body) {
		return none, &domain.ValidationError{Field: "body", Reason: `has a \u escape that is not a character`}
	}

	return app.CreateRequest{
		IdempotencyKey:  keys[0],
		AccountID:       req.AccountID,
		Direction:       domain.Direction(req.Direction),
		AmountMinor:     req.AmountMinor,
		Currency:        req.Currency,
		Method:          domain.Method(req.Method),
		InstrumentToken: domain.InstrumentToken(req.InstrumentToken),
	}, nil
}

// checkKeys walks one JSON object and refuses a key that is not known in
// exactly this spelling, and a key that appears twice. Values are left to
// the decoder that runs afterwards.
func checkKeys(object []byte, known map[string]bool) error {
	notJSON := &domain.ValidationError{Field: "body", Reason: "is not valid JSON"}

	dec := json.NewDecoder(bytes.NewReader(object))
	first, err := dec.Token()
	if err != nil {
		return notJSON
	}
	if first != json.Delim('{') {
		return &domain.ValidationError{Field: "body", Reason: "must be a JSON object"}
	}
	seen := make(map[string]bool, len(known))
	for dec.More() {
		token, err := dec.Token()
		if err != nil {
			return notJSON
		}
		key, ok := token.(string)
		if !ok {
			return notJSON
		}
		switch {
		case !known[key]:
			// The key is the caller's text. It is not echoed as the
			// field name, only quoted in the message, cut short.
			return &domain.ValidationError{Field: "body", Reason: fmt.Sprintf("has the unknown field %s", strconv.Quote(shorten(key)))}
		case seen[key]:
			return &domain.ValidationError{Field: key, Reason: "appears more than once"}
		}
		seen[key] = true

		var value json.RawMessage
		if err := dec.Decode(&value); err != nil {
			return notJSON
		}
	}
	return nil
}

func shorten(s string) string {
	const limit = 40
	if len(s) <= limit {
		return s
	}
	return strings.ToValidUTF8(s[:limit], "") + "..."
}

// hasLoneSurrogate reports whether syntactically valid JSON holds a \u
// escape of half a surrogate pair. Such an escape names no character;
// encoding/json replaces it silently.
func hasLoneSurrogate(body []byte) bool {
	surrogate := func(i int) (code uint64, ok bool) {
		if i+6 > len(body) || body[i] != '\\' || body[i+1] != 'u' {
			return 0, false
		}
		code, err := strconv.ParseUint(string(body[i+2:i+6]), 16, 16)
		return code, err == nil && code >= 0xD800 && code <= 0xDFFF
	}
	// A backslash appears only inside strings, and always starts an escape.
	for i := 0; i < len(body); i++ {
		if body[i] != '\\' {
			continue
		}
		high, ok := surrogate(i)
		if !ok {
			i++ // skip the escaped character, which may be a backslash
			continue
		}
		low, ok := surrogate(i + 6)
		if high >= 0xDC00 || !ok || low < 0xDC00 {
			return true
		}
		i += 11
	}
	return false
}

// decodeError turns a JSON decoding error into a validation error that
// names the field where possible.
func decodeError(err error) error {
	var typeErr *json.UnmarshalTypeError
	if errors.As(err, &typeErr) {
		reason := "has the wrong JSON type"
		if typeErr.Field == "amount_minor" {
			// Covers fractions, exponents, strings and values beyond int64.
			reason = "must be an integer number of minor units"
		}
		field := typeErr.Field
		if field == "" {
			field, reason = "body", "must be a JSON object"
		}
		return &domain.ValidationError{Field: field, Reason: reason}
	}
	return &domain.ValidationError{Field: "body", Reason: "is not valid JSON"}
}

// writeUseCaseError maps an error to a response. What a client can act on
// gets its own status and code; everything else is a 500 whose cause
// stays in the log.
func (a *API) writeUseCaseError(w http.ResponseWriter, r *http.Request, err error) {
	var verr *domain.ValidationError
	switch {
	case errors.As(err, &verr):
		writeError(w, http.StatusBadRequest, codeInvalidArgument, verr.Error(), verr.Field)
	case errors.Is(err, errUnsupportedMediaType):
		writeError(w, http.StatusUnsupportedMediaType, codeUnsupportedMedia, err.Error(), "")
	case errors.Is(err, errBodyTooLarge):
		writeError(w, http.StatusRequestEntityTooLarge, codePayloadTooLarge, err.Error(), "")
	case errors.Is(err, app.ErrNotFound):
		writeError(w, http.StatusNotFound, codeNotFound, "no such payment or account", "")
	case errors.Is(err, app.ErrIdempotencyConflict):
		writeError(w, http.StatusConflict, codeIdempotencyConflict,
			"this Idempotency-Key was used for a request with different data", "Idempotency-Key")
	case errors.Is(err, app.ErrInsufficientFunds):
		writeError(w, http.StatusUnprocessableEntity, codeInsufficientFunds,
			"the available balance does not cover the withdrawal; nothing was stored", "amount_minor")
	case errors.Is(err, app.ErrNoRoute):
		writeError(w, http.StatusUnprocessableEntity, codeNoRoute,
			"no provider is configured for this method and currency; nothing was stored", "method")
	case errors.Is(err, app.ErrUnavailable):
		// The cause stays in the log; it may name hosts.
		logField(r, slog.String("error", err.Error()))
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusServiceUnavailable, codeUnavailable,
			"the service cannot reach its database; retry with the same Idempotency-Key", "")
	default:
		logField(r, slog.String("error", err.Error()))
		writeError(w, http.StatusInternalServerError, codeInternal, "internal error", "")
	}
}

func (a *API) healthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (a *API) readyz(w http.ResponseWriter, r *http.Request) {
	if a.draining.Load() {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"status": "shutting down"})
		return
	}
	failed := []string{}
	for _, check := range a.cfg.Checks {
		ctx, cancel := context.WithTimeout(r.Context(), readinessTimeout)
		err := check.Ping(ctx)
		cancel()
		if err != nil {
			a.cfg.Logger.WarnContext(r.Context(), "readiness check failed",
				slog.String("dependency", check.Name), slog.Any("error", err))
			failed = append(failed, check.Name)
		}
	}
	if len(failed) > 0 {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"status": "not ready", "failed": failed})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "ready"})
}

// --- middleware --------------------------------------------------------------

func (a *API) authenticated(next http.HandlerFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !a.cfg.Verifier.VerifyHeader(r.Header.Get("Authorization")) {
			w.Header().Set("WWW-Authenticate", `Bearer realm="payd"`)
			writeError(w, http.StatusUnauthorized, codeUnauthenticated, "a valid bearer token is required", "")
			return
		}
		next(w, r)
	})
}

func (a *API) recovered(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if v := recover(); v != nil {
				if err, ok := v.(error); ok && errors.Is(err, http.ErrAbortHandler) {
					panic(v) // net/http uses this value to abort a response quietly
				}
				logField(r, slog.Any("panic", v))
				writeError(w, http.StatusInternalServerError, codeInternal, "internal error", "")
			}
		}()
		next.ServeHTTP(w, r)
	})
}

// requestLog collects what the handlers want on the request's log line.
type requestLog struct {
	fields []slog.Attr
}

type requestLogKey struct{}

// logField adds a field to the request's log line. Handlers add ids and
// causes; they never add a token.
func logField(r *http.Request, field slog.Attr) {
	if l, ok := r.Context().Value(requestLogKey{}).(*requestLog); ok {
		l.fields = append(l.fields, field)
	}
}

// pathForLog replaces the ids in a path, so that log lines group by route.
// The ids themselves are logged as fields.
func pathForLog(path string) string {
	switch {
	case strings.HasPrefix(path, "/v1/payments/"):
		return "/v1/payments/{id}"
	case strings.HasPrefix(path, "/v1/accounts/"):
		return "/v1/accounts/{account_id}/balances"
	case path == "/v1/payments", path == "/healthz", path == "/readyz", path == "/metrics":
		return path
	}
	return "(unknown)" // whatever was sent stays out of the log
}

// logged writes one line per request. Headers and bodies are never logged:
// they hold the bearer token and the instrument token.
func (a *API) logged(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		collected := &requestLog{}
		r = r.WithContext(context.WithValue(r.Context(), requestLogKey{}, collected))
		next.ServeHTTP(rec, r)

		level := slog.LevelInfo
		switch {
		case !strings.HasPrefix(r.URL.Path, "/v1/"):
			level = slog.LevelDebug // probes and scrapes arrive every few seconds
		case rec.status == http.StatusUnauthorized:
			// Anyone can send these, in any number. They must not be able
			// to fill the log.
			level = slog.LevelDebug
		case rec.status >= http.StatusInternalServerError:
			level = slog.LevelError
		}
		attrs := append([]slog.Attr{
			slog.String("method", r.Method),
			slog.String("path", pathForLog(r.URL.Path)),
			slog.Int("status", rec.status),
			slog.Int64("duration_us", time.Since(start).Microseconds()),
		}, collected.fields...)
		a.cfg.Logger.LogAttrs(r.Context(), level, "http request", attrs...)
	})
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(status int) {
	r.status = status
	r.ResponseWriter.WriteHeader(status)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v) // nothing useful can be done if the client is gone
}

func writeError(w http.ResponseWriter, status int, code, message, field string) {
	writeJSON(w, status, errorResponse{Error: errorBody{Code: code, Message: message, Field: field}})
}
