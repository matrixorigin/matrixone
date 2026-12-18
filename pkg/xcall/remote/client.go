// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package remote

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/matrixorigin/matrixone/pkg/udf/udferr"
	"github.com/matrixorigin/matrixone/pkg/util/errutil"
	"github.com/matrixorigin/matrixone/pkg/util/json"

	"github.com/apache/arrow-go/v18/arrow/flight/gen/flight"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/udf"
	"github.com/matrixorigin/matrixone/pkg/xcall/remote/protocol"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// A server advertises H, the calls it runs at once, and narrower account and
// owner bounds it enforces before it starts a handler. These are the values
// of a server with the smallest H.
const (
	DefaultWorkerMaxHandlerProcesses = 8
	DefaultWorkerMaxAccountHandlers  = 8
	DefaultWorkerMaxOwnerHandlers    = 4
	statusOK                         = "OK"
	// maxWorkerHandlers bounds the H a client accepts, and so its K.
	maxWorkerHandlers = 1 << 16
)

var errClientClosed = udferr.New("remote udf client is closed")

// Language is what the client knows of a language it serves: the checks
// that only the language's own package can make. Everything else on the
// wire is generic.
type Language interface {
	// Name is the language as routines and the server name it.
	Name() string
	// CheckCapabilities checks the server's capabilities for the language.
	CheckCapabilities(raw json.RawMessage) error
	// CheckArtifact checks a resolved artifact against its reference before
	// it is sent.
	CheckArtifact(a Artifact, blob string) error
}

// ArtifactResolver resolves a content-addressed artifact of an account.
type ArtifactResolver interface {
	Resolve(ctx context.Context, accountID uint64, name, digest string) (string, error)
}

// Client is the remote runtime's client of one Arrow Flight endpoint. It
// knows no language: a routine's definition object is built and checked by
// its language's package and sent unread.
type Client struct {
	cfg                  Config
	languages            map[string]Language
	artifactResolver     ArtifactResolver
	conn                 *grpc.ClientConn
	flight               flight.FlightServiceClient
	mu                   sync.Mutex
	lifecycleCtx         context.Context
	lifecycleCancel      context.CancelFunc
	capabilityGeneration uint64
	capabilityProbe      *capabilityProbe
	admissionMu          sync.Mutex
	capabilityReady      bool
	workerLeaseEpoch     uint64
	capability           *Capabilities
	closed               bool
	// activeCount is the calls holding a K slot; see activeLimitLocked.
	activeCount int
	results     *resultBudget
	closeGroups chan groupClose
	ledger      *protocol.TerminalLedger
	ledgerTTL   time.Duration
	// admittedGroups and closedGroups are the client's ownership fence for
	// the current one-member adapter. A group epoch may be admitted only once;
	// a terminal tombstone is reclaimable after its exact epoch closes or its
	// immutable identity expires. closedGroups stores a monotonic high-water
	// epoch per group so a late lower-epoch retry cannot become executable
	// after its ledger tombstone is collected.
	admittedGroups       map[string]uint64
	closedGroups         map[string]uint64
	closedGroupBytes     int64
	reservedGroupBytes   int64
	closedGroupLimit     int
	closedGroupByteLimit int64
	groupNow             func() time.Time // test seam; defaults to the nondecreasing admission clock
}

// NewClient returns a client of the endpoint cfg names for languages.
// With a resolver, a call's artifact is resolved from its account and
// digest before the call is sent, and a call that carries its artifact is
// refused: an executable plan never supplies code. Without one (tests and
// local development), every call carries its artifact.
func NewClient(cfg Config, resolver ArtifactResolver, languages ...Language) (*Client, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if len(languages) == 0 {
		return nil, udferr.Newf("remote udf client serves no language")
	}
	served := make(map[string]Language, len(languages))
	for _, language := range languages {
		if language == nil || language.Name() == "" || served[language.Name()] != nil {
			return nil, udferr.Newf("remote udf client has an invalid or repeated language")
		}
		served[language.Name()] = language
	}
	cfg = cfg.withDefaults()
	ledger, err := protocol.NewTerminalLedger(cfg.MaxTerminalEntries, cfg.MaxTerminalBytes)
	if err != nil {
		return nil, err
	}
	lifecycleCtx, lifecycleCancel := context.WithCancel(context.Background())
	return &Client{
		cfg:                  cfg,
		languages:            served,
		artifactResolver:     resolver,
		lifecycleCtx:         lifecycleCtx,
		lifecycleCancel:      lifecycleCancel,
		results:              newResultBudget(cfg.MaxInflightResultBytes),
		ledger:               ledger,
		ledgerTTL:            cfg.TerminalRecordTTL,
		admittedGroups:       make(map[string]uint64),
		closedGroups:         make(map[string]uint64),
		closedGroupLimit:     cfg.MaxTerminalEntries,
		closedGroupByteLimit: cfg.MaxTerminalBytes,
	}, nil
}

// Config is the client's configuration with its defaults filled in.
func (c *Client) Config() Config { return c.cfg }

func (c *Client) language(name string) (Language, error) {
	if language := c.languages[name]; language != nil {
		return language, nil
	}
	return nil, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: this remote udf endpoint does not serve language %q", name)
}

// Ready refreshes the handshake with the server: a server replaced at the
// same address cannot inherit the previous one's success.
func (c *Client) Ready(ctx context.Context, language string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, err := c.language(language); err != nil {
		return err
	}
	requestCtx, release := c.withLifecycleContext(ctx)
	defer release()
	client, err := c.flightClient()
	if err != nil {
		return err
	}
	return c.ensureCapabilities(requestCtx, client, true)
}

// Capabilities returns the server's capabilities from the last successful
// handshake, and whether the client is ready to call it. The result shares
// its maps and slices with the client: do not modify them.
func (c *Client) Capabilities() (Capabilities, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.capability == nil {
		return Capabilities{}, false
	}
	return *c.capability, c.capabilityReady && c.workerLeaseEpoch != 0 && !c.closed
}

// Stats is a snapshot of a client's admission state.
type Stats struct {
	// ActiveInvocations is the number of K slots in use, of ActiveLimit.
	ActiveInvocations int
	ActiveLimit       int
	// WaitingForResultBytes is the calls waiting for the CN's result-byte
	// budget.
	WaitingForResultBytes int
	// AdmittedGroups and ClosedGroups are the execution groups with a call in
	// flight, and those whose epoch is closed.
	AdmittedGroups int
	ClosedGroups   int
	// LedgerEntries is the number of terminal-ledger entries: active calls
	// and retained completion tombstones.
	LedgerEntries int
	// LeaseEpoch is the server instance lease of the last handshake; 0 if none.
	LeaseEpoch uint64
}

// Stats returns a snapshot of c's admission state.
func (c *Client) Stats() Stats {
	c.mu.Lock()
	stats := Stats{ActiveInvocations: c.activeCount, ActiveLimit: c.activeLimitLocked(), LeaseEpoch: c.workerLeaseEpoch}
	c.mu.Unlock()
	c.admissionMu.Lock()
	results := c.results
	stats.AdmittedGroups, stats.ClosedGroups = len(c.admittedGroups), len(c.closedGroups)
	ledger := c.ledger
	c.admissionMu.Unlock()
	if ledger != nil {
		stats.LedgerEntries, _ = ledger.Counts()
	}
	if results != nil {
		stats.WaitingForResultBytes = results.waitingCount()
	}
	return stats
}

// IsClosed reports whether err is the error of a closed client.
func IsClosed(err error) bool { return errors.Is(err, errClientClosed) }

// resolveArtifact returns the artifact blob of r: blob itself when the
// caller supplies it, else the resolver's.
func (c *Client) resolveArtifact(ctx context.Context, language Language, accountID uint64, a Artifact, blob string, trusted bool) (string, error) {
	if a.Digest == "" {
		if blob != "" {
			return "", udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: routine artifact has no reference")
		}
		return "", nil
	}
	switch {
	case blob != "" && c.artifactResolver != nil && !trusted:
		return "", udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: an executable routine call carries its artifact; use its immutable digest")
	case blob == "" && c.artifactResolver == nil:
		return "", udferr.Newf("RESOURCE_UNAVAILABLE: remote udf artifact resolver is not configured")
	case blob == "":
		var err error
		if blob, err = c.artifactResolver.Resolve(ctx, accountID, a.Name, a.Digest); err != nil {
			return "", err
		}
	}
	if err := language.CheckArtifact(a, blob); err != nil {
		return "", err
	}
	return blob, nil
}

// ValidateDefinition asks the server to check the definition a CREATE or
// REPLACE is about to publish. The action has no FunctionRef, lease, slot or
// ledger entry: a definition has no catalog identity yet and must not consume
// execution state. blob is the trusted DDL source when the artifact is not
// published yet; empty, the artifact is resolved.
func (c *Client) ValidateDefinition(ctx context.Context, accountID uint64, r *Routine, blob string) error {
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	if closed {
		return errClientClosed
	}
	requestCtx, release := c.withLifecycleContext(ctx)
	defer release()
	requestCtx, cancel := context.WithTimeout(requestCtx, c.cfg.RequestTimeout)
	defer cancel()
	if err := r.validateDefinition(); err != nil {
		return err
	}
	language, err := c.language(r.Language)
	if err != nil {
		return err
	}
	args, returns, err := r.descriptors()
	if err != nil {
		return err
	}
	blob, err = c.resolveArtifact(requestCtx, language, accountID, r.Artifact, blob, true)
	if err != nil {
		return err
	}
	validation := definitionValidationPayload{
		ProtocolVersion:       protocol.Version,
		Language:              r.Language,
		AccountID:             accountID,
		Definition:            r.Definition,
		DefinitionFingerprint: r.DefinitionFingerprint,
		Artifact:              blob,
		Args:                  args,
		Returns:               returns,
		NullPolicy:            r.NullPolicy,
	}
	// Check that the definition fits an OpenInvocation before the server
	// sees it: a definition that cannot cross the execution control boundary
	// must not be published.
	if _, err := marshalOpenInvocation(protocol.FencingTuple{
		AccountID: accountID, StatementID: "definition", GroupID: "definition",
		GroupEpoch: 1, InvocationID: "definition", LeaseEpoch: 1,
	}, c.openPayload(r, &Statement{}, udf.FunctionRef{AccountID: accountID}, args, returns, []int{0}, blob)); err != nil {
		return errutil.Wrapf(err, "remote udf definition cannot fit execution control")
	}
	payload, err := json.Marshal(validation)
	if err != nil {
		return errutil.Wrapf(err, "remote udf: encode definition validation")
	}
	client, err := c.flightClient()
	if err != nil {
		return err
	}
	// The action has no lease: it does its own handshake, so a replacement
	// server with a different contract is not validated against a stale one.
	capability, err := c.ensureCapabilitySnapshot(requestCtx, client, true)
	if err != nil {
		return err
	}
	stream, err := client.DoAction(requestCtx, &flight.Action{Type: "ValidateDefinition", Body: payload})
	if err != nil {
		c.invalidateCapabilities(capability.generation)
		return errutil.Wrapf(err, "remote udf: definition validation action")
	}
	result, err := stream.Recv()
	if err != nil {
		c.invalidateCapabilities(capability.generation)
		return errutil.Wrapf(err, "remote udf: definition validation response")
	}
	if result == nil {
		c.invalidateCapabilities(capability.generation)
		return udferr.Newf("remote udf: empty definition validation response")
	}
	var response definitionValidationResponse
	decoder := json.NewDecoder(bytes.NewReader(result.Body))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&response); err != nil {
		c.invalidateCapabilities(capability.generation)
		return errutil.Wrapf(err, "remote udf: decode definition validation response")
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		c.invalidateCapabilities(capability.generation)
		return udferr.Newf("remote udf: definition validation response has trailing JSON")
	}
	if response.Status != "ERROR" &&
		(response.Status != statusOK || response.DefinitionFingerprint != r.DefinitionFingerprint) {
		c.invalidateCapabilities(capability.generation)
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: remote udf definition validation returned an invalid result")
	}
	if _, err := stream.Recv(); err != io.EOF {
		c.invalidateCapabilities(capability.generation)
		if err == nil {
			return udferr.Newf("remote udf: definition validation returned multiple results")
		}
		return errutil.Wrapf(err, "remote udf: definition validation stream")
	}
	if response.Status == "ERROR" {
		if response.Reason == "" {
			return udferr.Newf("USER_CODE: %s definition validation failed", r.Language)
		}
		return udferr.New(response.Reason)
	}
	return nil
}
func (c *Client) connect() error {
	_, err := c.flightClient()
	return err
}

func (c *Client) flightClient() (flight.FlightServiceClient, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, errClientClosed
	}
	if c.flight != nil {
		return c.flight, nil
	}
	conn, err := grpc.NewClient(c.cfg.ServerAddress,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallSendMsgSize(int(c.cfg.MaxBatchBytes)+1<<20),
			grpc.MaxCallRecvMsgSize(int(c.cfg.MaxBatchBytes)+1<<20),
		),
	)
	if err != nil {
		return nil, err
	}
	c.conn = conn
	c.flight = flight.NewFlightServiceClient(conn)
	return c.flight, nil
}

func (c *Client) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	if c.lifecycleCancel != nil {
		c.lifecycleCancel()
	}
	// Serialize the close barrier with group admission.  Once this lock is
	// released, no caller can pass the admission check after Close returns.
	c.admissionMu.Lock()
	c.closed = true
	c.capabilityGeneration++
	c.capabilityReady, c.workerLeaseEpoch, c.capability = false, 0, nil
	var probeCancel context.CancelFunc
	if c.capabilityProbe != nil {
		probeCancel = c.capabilityProbe.cancel
	}
	conn := c.conn
	c.conn = nil
	c.admissionMu.Unlock()
	c.mu.Unlock()
	if probeCancel != nil {
		probeCancel()
	}
	if conn == nil {
		return nil
	}
	// Closing the connection is deliberately outside the mutex. gRPC uses
	// this operation to interrupt in-flight exchanges; holding a lifecycle
	// read lock until Execute returns would make shutdown wait for the very RPC
	// it needs to cancel.
	return conn.Close()
}

// withLifecycleContext combines a caller's cancellation with the Client
// lifetime.  A resolver or a readiness action can run before a Flight stream
// exists, so closing the gRPC connection alone cannot interrupt it.  The
// returned release function removes the AfterFunc callback and cancels the
// derived context when the operation completes.
func (c *Client) withLifecycleContext(parent context.Context) (context.Context, func()) {
	if parent == nil {
		parent = context.Background()
	}
	combined, cancel := context.WithCancel(parent)
	c.mu.Lock()
	lifecycle := c.lifecycleCtx
	c.mu.Unlock()
	if lifecycle == nil {
		return combined, cancel
	}
	stop := context.AfterFunc(lifecycle, cancel)
	return combined, func() {
		stop()
		cancel()
	}
}

// openPayload is the OpenInvocation payload of protocol version 2: the
// generic fields, and the definition object that only the server reads.
type openPayload struct {
	FunctionRef           udf.FunctionRef       `json:"function_ref"`
	Language              string                `json:"language"`
	DefinitionFingerprint string                `json:"definition_fingerprint"`
	Definition            json.RawMessage       `json:"definition"`
	Artifact              string                `json:"artifact,omitempty"`
	Args                  []TypeDescriptor      `json:"args"`
	Returns               []TypeDescriptor      `json:"returns"`
	Want                  []int                 `json:"want"`
	NullPolicy            string                `json:"null_policy"`
	MayError              bool                  `json:"may_error"`
	SecurityMode          string                `json:"security_mode"`
	Leakproof             bool                  `json:"leakproof"`
	CallsiteID            string                `json:"callsite_id"`
	Context               map[string]string     `json:"context,omitempty"`
	StatementContext      *udf.StatementContext `json:"statement_context,omitempty"`
	SecurityFrame         *udf.SecurityFrame    `json:"security_frame,omitempty"`
	MaxBatchBytes         int64                 `json:"max_batch_bytes"`
	MaxBatchRows          int64                 `json:"max_batch_rows"`
	MaxInvocationRows     int64                 `json:"max_invocation_rows"`
	// MaxInvocationResultBytes bounds the result bytes of the whole call.
	MaxInvocationResultBytes int64   `json:"max_invocation_result_bytes"`
	HandlerTimeoutSeconds    float64 `json:"handler_timeout_seconds"`
}

func (c *Client) openPayload(r *Routine, s *Statement, ref udf.FunctionRef, args, returns []TypeDescriptor, want []int, artifact string) openPayload {
	return openPayload{
		FunctionRef: ref, Language: r.Language,
		DefinitionFingerprint: r.DefinitionFingerprint, Definition: r.Definition,
		Artifact: artifact, Args: args, Returns: returns, Want: want,
		NullPolicy: r.NullPolicy, MayError: r.MayError, SecurityMode: r.SecurityMode,
		Leakproof: r.Leakproof, CallsiteID: r.CallsiteID,
		Context: cloneMap(s.Context), StatementContext: s.StatementContext, SecurityFrame: s.SecurityFrame,
		MaxBatchBytes: c.cfg.MaxBatchBytes, MaxBatchRows: c.cfg.MaxBatchRows,
		MaxInvocationRows: c.cfg.MaxInvocationRows, MaxInvocationResultBytes: c.cfg.MaxInvocationResultBytes,
		HandlerTimeoutSeconds: c.cfg.RequestTimeout.Seconds(),
	}
}

func marshalOpenInvocation(tuple protocol.FencingTuple, payload openPayload) ([]byte, error) {
	body, err := json.Marshal(payload)
	if err != nil {
		return nil, errutil.Wrapf(err, "remote udf: encode open payload")
	}
	return protocol.MarshalControl(protocol.Control{Kind: "OpenInvocation", Tuple: tuple, Payload: body})
}

// Call runs routine r over rows [0, length) of inputs, as call tuple of
// statement s, and decodes value r.Want[i] into outputs[i]. A call that
// carries no rows sends nothing.
func (c *Client) Call(
	ctx context.Context,
	r *Routine,
	s *Statement,
	tuple protocol.FencingTuple,
	inputs []*vector.Vector,
	length int,
	outputs []vector.FunctionResultWrapper,
	mp *mpool.MPool,
) (err error) {
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	if closed {
		return errClientClosed
	}
	requestCtx, release := c.withLifecycleContext(ctx)
	defer release()
	streamCtx, cancel := context.WithTimeout(requestCtx, c.cfg.RequestTimeout)
	defer cancel()
	if mp == nil || len(outputs) == 0 {
		return udferr.Newf("remote udf: call has no output or memory pool")
	}
	// Check every field that does not depend on the artifact before any
	// account-scoped lookup, and reserve a slot before blocking preparation.
	if err := r.validateCall(); err != nil {
		return err
	}
	if err := s.validate(r); err != nil {
		return err
	}
	if r.FunctionRef.AccountID != tuple.AccountID {
		return udferr.Newf("remote udf: FunctionRef account does not match the fencing tuple")
	}
	if err := tuple.Validate(); err != nil {
		return err
	}
	if len(outputs) != len(r.Want) {
		return udferr.Newf("remote udf: call wants %d values but has %d outputs", len(r.Want), len(outputs))
	}
	for _, output := range outputs {
		if output == nil {
			return udferr.Newf("remote udf: nil call output")
		}
	}
	language, err := c.language(r.Language)
	if err != nil {
		return err
	}
	if err := validateInputs(inputs, r.Args, length); err != nil {
		return err
	}
	resultTypes := make([]types.Type, len(r.Want))
	for i, k := range r.Want {
		resultTypes[i] = r.Returns[k]
	}
	if err := validateInvocationBudget(executionBudget{
		rows:           int64(length),
		maxRows:        c.cfg.MaxInvocationRows,
		resultTypes:    resultTypes,
		maxResultBytes: c.cfg.MaxInvocationResultBytes,
	}); err != nil {
		return err
	}
	if length == 0 {
		for _, output := range outputs {
			if err := output.PreExtendAndReset(0); err != nil {
				return err
			}
		}
		return nil
	}
	if err := c.ensureAdmissionState(); err != nil {
		return err
	}
	// Wait for the CN's result-byte budget before taking a K slot: a call
	// that waits must not hold a slot another call could run on.
	releaseResults, err := c.results.acquire(streamCtx, resultReservation(int64(length), resultTypes, c.cfg.MaxInvocationResultBytes))
	if err != nil {
		return err
	}
	defer releaseResults()
	releaseSlot, err := c.reserveInvocationSlot()
	if err != nil {
		return err
	}
	admitted := false
	defer func() {
		if !admitted {
			releaseSlot()
		}
	}()
	artifact, err := c.resolveArtifact(streamCtx, language, r.FunctionRef.AccountID, r.Artifact, r.ArtifactBlob, false)
	if err != nil {
		return err
	}
	args, returns, err := r.descriptors()
	if err != nil {
		return err
	}
	inputEncoder, err := newInputBatchEncoder(inputs, r.Args)
	if err != nil {
		return err
	}
	inputEncoderClosed := false
	closeInputEncoder := func() error {
		if inputEncoderClosed {
			return nil
		}
		if err := inputEncoder.close(); err != nil {
			return err
		}
		inputEncoderClosed = true
		return nil
	}
	defer func() {
		if closeErr := closeInputEncoder(); err == nil && closeErr != nil {
			err = closeErr
		}
	}()
	client, err := c.flightClient()
	if err != nil {
		return err
	}
	capability, err := c.ensureCapabilitySnapshot(streamCtx, client, false)
	if err != nil {
		return err
	}
	// The server instance owns the lease epoch. If the server restarted
	// after the cached handshake, the exchange fails with STALE_LEASE_EPOCH
	// and the deferred invalidation forces a new handshake on the next call.
	if capability.response.LeaseEpoch == 0 {
		return udferr.Newf("remote udf: capability handshake did not return a server lease epoch")
	}
	tuple.LeaseEpoch = capability.response.LeaseEpoch
	if err := tuple.Validate(); err != nil {
		return err
	}
	defer func() {
		if err != nil {
			c.invalidateCapabilities(capability.generation)
		}
	}()
	open, err := marshalOpenInvocation(tuple, c.openPayload(r, s, r.FunctionRef, args, returns, r.Want, artifact))
	if err != nil {
		return err
	}
	admission, err := c.admitInvocation(tuple, releaseSlot)
	if err != nil {
		return err
	}
	admitted = true
	openAttempted := false
	defer func() {
		reason := admissionReason(streamCtx, openAttempted, err)
		// Cancel the Flight exchange before returning the local K slot and
		// terminal-ledger ownership. On an input/send/receive failure the
		// server may still be running; releasing admission first would let a
		// replacement call start while the old handler has not yet seen its
		// cancellation.
		cancel()
		if cleanupErr := admission.finish(openAttempted, reason); err == nil && cleanupErr != nil {
			err = cleanupErr
		}
	}()

	stream, err := client.DoExchange(streamCtx)
	if err != nil {
		return errutil.Wrapf(err, "remote udf: open Arrow Flight exchange")
	}
	// Flight carries the invocation command in the descriptor, which the
	// server receives apart from the Arrow IPC reader; in AppMetadata on
	// this message PyArrow would try to decode it as an IPC message.
	// Once Send is attempted the server may have accepted the command, so
	// the admission is terminalized even when Send returns a transport
	// error: a transparent replay would break VOLATILE semantics.
	openAttempted = true
	if err := stream.Send(&flight.FlightData{FlightDescriptor: &flight.FlightDescriptor{Type: flight.FlightDescriptor_CMD, Cmd: open}}); err != nil {
		return err
	}
	results := make([]resultColumn, len(outputs))
	for i, output := range outputs {
		if err := output.PreExtendAndReset(length); err != nil {
			return err
		}
		results[i] = resultColumn{descriptor: returns[r.Want[i]], output: output}
	}

	var sequence protocol.Sequence
	var schemaFrame *ArrowFrame
	schemaReady := false
	var inputSchema []byte
	rows := 0
	var start int64
	var batchIndex uint64
	var lastSequence uint64
	var inputEnded bool
	for start < int64(length) {
		batch, err := encodeInputBatchWithEncoder(inputEncoder, start, int64(length)-start, c.cfg.MaxBatchBytes, c.cfg.MaxBatchRows)
		if err != nil {
			return err
		}
		if len(batch.Frames) != 2 {
			return udferr.Newf("remote udf: input batch contains %d Arrow frames", len(batch.Frames))
		}
		if batchIndex == 0 {
			inputSchema = append([]byte(nil), batch.Frames[0].Header...)
			if err := stream.Send(&flight.FlightData{DataHeader: batch.Frames[0].Header}); err != nil {
				return err
			}
		} else if !bytes.Equal(inputSchema, batch.Frames[0].Header) {
			return udferr.Newf("remote udf: input batches do not share one Arrow schema")
		}
		sequenceNumber := batchIndex + 1
		if err := sequence.AcceptInput(sequenceNumber); err != nil {
			return err
		}
		inputControl, err := protocol.MarshalControl(protocol.Control{Kind: "InputBatch", Tuple: tuple, Sequence: sequenceNumber})
		if err != nil {
			return err
		}
		if err := stream.Send(&flight.FlightData{DataHeader: batch.Frames[1].Header, DataBody: batch.Frames[1].Body, AppMetadata: inputControl}); err != nil {
			return err
		}
		lastSequence = sequenceNumber
		isLastBatch := start+batch.Rows == int64(length)
		if isLastBatch {
			// EndInput is an application-level half-close. Send it before
			// waiting for the final result, so the server must keep its
			// result direction alive when that result is delayed.
			endInput, err := protocol.MarshalControl(protocol.Control{Kind: "EndInput", Tuple: tuple, LastSequence: lastSequence})
			if err != nil {
				return err
			}
			if err := stream.Send(&flight.FlightData{AppMetadata: endInput}); err != nil {
				return err
			}
			if err := sequence.EndInput(lastSequence); err != nil {
				return err
			}
			if err := stream.CloseSend(); err != nil {
				return err
			}
			inputEnded = true
		}
		batchRows, err := c.receiveResultBatch(streamCtx, client, stream, r.Language, tuple, sequenceNumber, batch.Rows, &schemaFrame, &schemaReady, results, mp, &sequence)
		if err != nil {
			return err
		}
		rows += batchRows
		start += batch.Rows
		batchIndex++
		if isLastBatch {
			break
		}
	}
	if !inputEnded || lastSequence != batchIndex {
		return udferr.Newf("remote udf: input stream did not reach EndInput")
	}
	// Close the local Arrow writer before accepting the server's Finish: if
	// releasing the input fails, admission cleanup can still cancel the call;
	// acknowledging Finish first would publish success and return an error.
	if err := closeInputEncoder(); err != nil {
		return err
	}
	return c.receiveFinish(streamCtx, client, stream, r.Language, tuple, length, rows, &sequence)
}

// resultColumn is one output of a call: the descriptor of its value and the
// result it is decoded into.
type resultColumn struct {
	descriptor TypeDescriptor
	output     vector.FunctionResultWrapper
}

// resultFieldName is the name of output i in a result batch.
func resultFieldName(i int) string { return "out" + strconv.Itoa(i) }

// resultBytes is the size of the result vectors of a call.
func resultBytes(results []resultColumn) int64 {
	var size int64
	for _, result := range results {
		if vec := result.output.GetResultVector(); vec != nil {
			size += int64(vec.Size())
		}
	}
	return size
}

// invocationAdmission is the real Client owner for the CN-side execution
// resources. K is the active slot, the group owns its release, and the ledger
// retains the fencing key after completion so a late retry cannot create a new
// execution. The current W=1 exchange has one member per physical invocation;
// the group API remains able to grow to a multi-member scheduler later.
type invocationAdmission struct {
	client       *Client
	group        *protocol.ExecutionGroup
	credit       *protocol.LedgerCredit
	key          string
	groupKey     string
	invocationID string

	mu         sync.Mutex
	finished   bool
	memberOpen bool
}

// reserveInvocationSlot claims a K slot without creating protocol state.
// The caller releases it on preparation failure or transfers it to the
// execution group after checking the negotiated worker lease.
func (c *Client) reserveInvocationSlot() (func(), error) {
	if err := c.ensureAdmissionState(); err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, errClientClosed
	}
	if c.activeCount >= c.activeLimitLocked() {
		return nil, udferr.Newf("RESOURCE_EXHAUSTED: remote UDF active invocation slots are full")
	}
	c.activeCount++
	var once sync.Once
	return func() {
		once.Do(func() {
			c.mu.Lock()
			c.activeCount--
			c.mu.Unlock()
		})
	}, nil
}

// activeLimitLocked is K: the configured bound, else the server's H from
// its capabilities, else DefaultMaxActiveInvocations until the client has
// them (at start, and after the server restarts until the next handshake).
func (c *Client) activeLimitLocked() int {
	if c.cfg.MaxActiveInvocations > 0 {
		return c.cfg.MaxActiveInvocations
	}
	if c.capabilityReady && c.capability != nil && c.capability.MaxHandlerProcesses > 0 {
		return c.capability.MaxHandlerProcesses
	}
	return DefaultMaxActiveInvocations
}

func (c *Client) admitInvocation(tuple protocol.FencingTuple, releaseSlot func()) (*invocationAdmission, error) {
	if err := tuple.Validate(); err != nil {
		return nil, err
	}
	key, err := invocationLedgerKey(tuple)
	if err != nil {
		return nil, err
	}
	groupKey := scopedGroupKey(tuple.AccountID, tuple.GroupID)
	// c.mu -> admissionMu is the lifecycle lock order. Close uses the same
	// order so a concurrent shutdown cannot return while this invocation is
	// still being admitted. Keep c.mu held until the complete claim is either
	// published or rolled back; otherwise Close could return in the gap between
	// the group claim and the ledger reservation becoming owned.
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, errClientClosed
	}
	c.admissionMu.Lock()
	ledger := c.ledger
	ttl := c.ledgerTTL
	if err := c.claimGroupLocked(groupKey, tuple.GroupEpoch); err != nil {
		c.admissionMu.Unlock()
		c.mu.Unlock()
		return nil, err
	}
	c.admissionMu.Unlock()
	if ledger == nil {
		c.releaseGroupClaim(groupKey, tuple.GroupEpoch)
		c.mu.Unlock()
		return nil, udferr.Newf("remote udf: admission state is not initialized")
	}
	// Expire is intentionally limited to tombstones by TerminalLedger. An
	// active invocation can leave this path only through finish/abandon.
	// TTL alone cannot prove that a stale tuple can no longer receive a grant.
	// The group owner supplies that proof; a closed epoch is the only fence
	// that permits an expired tombstone to release its reserved capacity.
	ledger.Expire(time.Now(), c.epochClosed)
	entryBytes := int64(len(key))
	credit, err := ledger.Reserve(groupKey, tuple.GroupEpoch, 1, entryBytes)
	if err != nil {
		c.releaseGroupClaim(groupKey, tuple.GroupEpoch)
		c.mu.Unlock()
		return nil, errutil.Wrapf(err, "RESOURCE_EXHAUSTED: remote UDF terminal ledger")
	}
	if err := credit.Add(key, entryBytes, time.Now().Add(ttl)); err != nil {
		credit.ReleaseUnused()
		c.releaseGroupClaim(groupKey, tuple.GroupEpoch)
		c.mu.Unlock()
		return nil, err
	}
	release := func() error {
		releaseSlot()
		credit.ReleaseUnused()
		return nil
	}
	group, err := protocol.NewExecutionGroup(tuple.GroupID, tuple.GroupEpoch, 1, release)
	if err != nil {
		_ = ledger.Abandon(key)
		credit.ReleaseUnused()
		c.releaseGroupClaim(groupKey, tuple.GroupEpoch)
		c.mu.Unlock()
		return nil, err
	}
	token, err := group.BeginOpen(tuple.InvocationID)
	if err != nil {
		_ = group.Close(protocol.ReasonPartialOpenError)
		_ = ledger.Abandon(key)
		c.releaseGroupClaim(groupKey, tuple.GroupEpoch)
		c.mu.Unlock()
		return nil, err
	}
	if err := token.Commit(); err != nil {
		_ = group.Close(protocol.ReasonPartialOpenError)
		_ = ledger.Abandon(key)
		c.releaseGroupClaim(groupKey, tuple.GroupEpoch)
		c.mu.Unlock()
		return nil, err
	}
	c.mu.Unlock()
	return &invocationAdmission{
		client:       c,
		group:        group,
		credit:       credit,
		key:          key,
		groupKey:     groupKey,
		invocationID: tuple.InvocationID,
		memberOpen:   true,
	}, nil
}

func (c *Client) ensureAdmissionState() error {
	c.admissionMu.Lock()
	defer c.admissionMu.Unlock()
	if c.results == nil {
		c.results = newResultBudget(c.cfg.MaxInflightResultBytes)
	}
	if c.ledger == nil {
		maxEntries := c.cfg.MaxTerminalEntries
		if maxEntries <= 0 {
			maxEntries = DefaultMaxTerminalEntries
		}
		maxBytes := c.cfg.MaxTerminalBytes
		if maxBytes <= 0 {
			maxBytes = DefaultMaxTerminalBytes
		}
		ledger, err := protocol.NewTerminalLedger(maxEntries, maxBytes)
		if err != nil {
			return err
		}
		c.ledger = ledger
	}
	if c.ledgerTTL <= 0 {
		c.ledgerTTL = c.cfg.TerminalRecordTTL
		if c.ledgerTTL <= 0 {
			c.ledgerTTL = DefaultTerminalRecordTTL
		}
	}
	if c.admittedGroups == nil {
		c.admittedGroups = make(map[string]uint64)
	}
	if c.closedGroups == nil {
		c.closedGroups = make(map[string]uint64)
	}
	if c.closedGroupLimit <= 0 {
		c.closedGroupLimit = c.cfg.MaxTerminalEntries
		if c.closedGroupLimit <= 0 {
			c.closedGroupLimit = DefaultMaxTerminalEntries
		}
	}
	if c.closedGroupByteLimit <= 0 {
		c.closedGroupByteLimit = c.cfg.MaxTerminalBytes
		if c.closedGroupByteLimit <= 0 {
			c.closedGroupByteLimit = DefaultMaxTerminalBytes
		}
	}
	return nil
}

func (c *Client) groupTime() time.Time {
	if c.groupNow != nil {
		return c.groupNow()
	}
	return protocol.GroupNow()
}

func groupDeadline(scopedID string) (time.Time, error) {
	_, id, ok := strings.Cut(scopedID, "\x00")
	if !ok {
		id = scopedID
	} // manually constructed admission records
	return protocol.GroupIdentityDeadline(id)
}

func (c *Client) claimGroupLocked(groupID string, groupEpoch uint64) error {
	now := c.groupTime()
	deadline, err := groupDeadline(groupID)
	if err != nil {
		return err
	}
	if !now.Before(deadline) {
		return errutil.WrapfCauseFirst(protocol.ErrGroupClosed, "execution group admission deadline expired")
	}
	if deadline.After(now.Add(protocol.GroupIdentityMaxFuture)) {
		return errutil.WrapfCauseFirst(protocol.ErrProtocol, "execution group admission deadline is too far in the future")
	}

	if closedEpoch, ok := c.closedGroups[groupID]; ok && groupEpoch <= closedEpoch {
		return errutil.WrapfCauseFirst(protocol.ErrDuplicate, "execution group %q epoch %d is already closed", groupID, groupEpoch)
	}
	if admittedEpoch, ok := c.admittedGroups[groupID]; ok {
		return errutil.WrapfCauseFirst(protocol.ErrDuplicate, "execution group %q epoch %d is already admitted", groupID, admittedEpoch)
	}
	if _, exists := c.closedGroups[groupID]; !exists {
		// Reserve the future tombstone while the group is active. Checking only
		// closedGroups admits an unbounded number of concurrent groups between
		// two completions and can overflow the bounded fence ledger when they
		// drain together.
		reservedGroups := len(c.admittedGroups)
		for id := range c.admittedGroups {
			if _, closed := c.closedGroups[id]; closed {
				reservedGroups--
			}
		}
		full := func() bool {
			return len(c.closedGroups)+reservedGroups >= c.closedGroupLimit ||
				c.closedGroupBytes+c.reservedGroupBytes+int64(len(groupID)+8) > c.closedGroupByteLimit
		}
		// Sweep only under capacity pressure, avoiding a new full-ledger scan
		// on every Open. An active newer epoch keeps its existing fence.
		if full() {
			for id := range c.closedGroups {
				if _, active := c.admittedGroups[id]; active {
					continue
				}
				expires, err := groupDeadline(id)
				if err == nil && !now.Before(expires) {
					delete(c.closedGroups, id)
					c.closedGroupBytes -= int64(len(id) + 8)
				}
			}
		}
		if full() {
			return errutil.WrapfCauseFirst(protocol.ErrLedgerFull, "remote UDF closed-group fence is full")
		}
		c.reservedGroupBytes += int64(len(groupID) + 8)
	}
	c.admittedGroups[groupID] = groupEpoch
	return nil
}

func (c *Client) releaseGroupClaim(groupID string, groupEpoch uint64) {
	c.admissionMu.Lock()
	if admittedEpoch, ok := c.admittedGroups[groupID]; ok && admittedEpoch == groupEpoch {
		delete(c.admittedGroups, groupID)
		if _, closed := c.closedGroups[groupID]; !closed {
			c.reservedGroupBytes -= int64(len(groupID) + 8)
		}
	}
	c.admissionMu.Unlock()
}

func (c *Client) closeGroupEpoch(groupID string, groupEpoch uint64) {
	c.admissionMu.Lock()
	if admittedEpoch, ok := c.admittedGroups[groupID]; ok && admittedEpoch == groupEpoch {
		delete(c.admittedGroups, groupID)
		if _, closed := c.closedGroups[groupID]; !closed {
			c.reservedGroupBytes -= int64(len(groupID) + 8)
		}
	}
	if closedEpoch := c.closedGroups[groupID]; groupEpoch > closedEpoch {
		c.closedGroups[groupID] = groupEpoch
		if closedEpoch == 0 {
			c.closedGroupBytes += int64(len(groupID) + 8)
		}
	}
	c.admissionMu.Unlock()
}

func (c *Client) epochClosed(groupID string, groupEpoch uint64) bool {
	c.admissionMu.Lock()
	defer c.admissionMu.Unlock()
	closedEpoch, ok := c.closedGroups[groupID]
	if ok && groupEpoch <= closedEpoch {
		return true
	}
	deadline, err := groupDeadline(groupID)
	return err == nil && !c.groupTime().Before(deadline)
}

// scopedGroupKey is an internal ownership key. The wire protocol keeps the
// original group id, but group reservations and terminal fences are scoped by
// account because the tuple identity is {account_id, group_id, group_epoch}.
func scopedGroupKey(accountID uint64, groupID string) string {
	return strconv.FormatUint(accountID, 10) + "\x00" + groupID
}

func invocationLedgerKey(tuple protocol.FencingTuple) (string, error) {
	wire, err := json.Marshal(tuple)
	if err != nil {
		return "", errutil.Wrapf(err, "remote udf: encode invocation identity")
	}
	digest := sha256.Sum256(wire)
	return hex.EncodeToString(digest[:]), nil
}

func admissionReason(ctx context.Context, attempted bool, err error) protocol.CloseReason {
	if err == nil {
		return protocol.ReasonInputEOF
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) ||
		(ctx != nil && ctx.Err() != nil) {
		return protocol.ReasonCancel
	}
	if !attempted {
		return protocol.ReasonPartialOpenError
	}
	return protocol.ReasonFailure
}

func (a *invocationAdmission) finish(attempted bool, reason protocol.CloseReason) error {
	if a == nil {
		return nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.finished {
		return nil
	}

	// The admission owner is normally reached from one defer.  A release
	// callback can still fail after the terminal protocol state is frozen, so
	// perform one bounded retry here before returning.  The group and ledger
	// operations are idempotent; only the group release callback has meaningful
	// retry state.  If both attempts fail, leave `finished` false so a higher
	// level shutdown/recovery owner can call finish again without losing the
	// resources still owned by this admission.
	for attempt := 0; attempt < 2; attempt++ {
		var errs []error
		if attempted {
			if err := a.client.ledger.Complete(a.key); err != nil && !errors.Is(err, protocol.ErrUnknownIdentity) {
				errs = append(errs, err)
			}
		} else if err := a.client.ledger.Abandon(a.key); err != nil && !errors.Is(err, protocol.ErrUnknownIdentity) {
			errs = append(errs, err)
		}
		if a.memberOpen {
			if err := a.group.MemberTerminal(a.invocationID); err != nil && !errors.Is(err, protocol.ErrUnknownIdentity) {
				errs = append(errs, err)
			}
		}
		if err := a.group.Close(reason); err != nil {
			errs = append(errs, err)
		}
		if a.group.State() == protocol.GroupReleased {
			groupKey := a.groupKey
			if groupKey == "" {
				// Keep manually constructed admission records safe for protocol
				// tests; all production admissions set the account-scoped key.
				groupKey = a.group.ID()
			}
			a.client.closeGroupEpoch(groupKey, a.group.Epoch())
		}
		if err := errors.Join(errs...); err == nil {
			a.finished = true
			return nil
		} else if attempt == 1 {
			return err
		}
	}
	return nil
}

type capabilityRequest struct {
	ProtocolVersion int `json:"protocol_version"`
}

// definitionValidationPayload is the ValidateDefinition action's payload. It
// is not a plan or an invocation envelope: it carries the artifact only after
// the client has resolved the exact account-scoped digest.
type definitionValidationPayload struct {
	ProtocolVersion       int              `json:"protocol_version"`
	Language              string           `json:"language"`
	AccountID             uint64           `json:"account_id"`
	Definition            json.RawMessage  `json:"definition"`
	DefinitionFingerprint string           `json:"definition_fingerprint"`
	Artifact              string           `json:"artifact,omitempty"`
	Args                  []TypeDescriptor `json:"args"`
	Returns               []TypeDescriptor `json:"returns"`
	NullPolicy            string           `json:"null_policy"`
}

type definitionValidationResponse struct {
	Status                string `json:"status"`
	Reason                string `json:"reason,omitempty"`
	DefinitionFingerprint string `json:"definition_fingerprint,omitempty"`
}

// Capabilities is a server's GetCapabilities response: the protocol versions
// it speaks, its limits, and for each language it serves, an object that
// language's package reads.
type Capabilities struct {
	ProtocolVersions           []int                      `json:"protocol_versions"`
	GroupIdentityContract      string                     `json:"group_identity_contract"`
	PlanContractVersion        int                        `json:"plan_contract_version"`
	TypeDescriptorContract     string                     `json:"type_descriptor_contract"`
	TimezoneDatabaseVersion    string                     `json:"timezone_database_version"`
	WindowBatches              int                        `json:"window_batches"`
	CumulativeAck              bool                       `json:"cumulative_ack"`
	MaxExecutionFrameBytes     int64                      `json:"max_execution_frame_bytes"`
	MaxHandlerProcesses        int                        `json:"max_handler_processes"`
	MaxAccountHandlerProcesses int                        `json:"max_account_handler_processes"`
	MaxOwnerHandlerProcesses   int                        `json:"max_owner_handler_processes"`
	LeaseEpoch                 uint64                     `json:"lease_epoch"`
	Languages                  map[string]json.RawMessage `json:"languages"`
}

// ensureCapabilities is the feature-level readiness gate. It runs once per
// Client connection before OpenInvocation, and it caches only a successful
// match. A worker with an unknown or different contract therefore cannot run
// user code, while ordinary SQL remains independent of this client.
type capabilitySnapshot struct {
	generation uint64
	response   Capabilities
}

type capabilityProbe struct {
	generation    uint64
	done          chan struct{}
	cancel        context.CancelFunc
	snapshot      capabilitySnapshot
	err           error
	ownerCanceled bool
}

func (c *Client) ensureCapabilities(ctx context.Context, client flight.FlightServiceClient, forceRefresh bool) error {
	_, err := c.ensureCapabilitySnapshot(ctx, client, forceRefresh)
	return err
}

// One caller owns the RPC and retires its slot. Joiners wait with their own
// deadline and may reacquire the slot if that owner's context ends.
func (c *Client) ensureCapabilitySnapshot(ctx context.Context, client flight.FlightServiceClient, forceRefresh bool) (capabilitySnapshot, error) {
	ctx, release := c.withLifecycleContext(ctx)
	defer release()
	ctx, cancel := context.WithTimeout(ctx, c.cfg.RequestTimeout)
	defer cancel()
	var p *capabilityProbe
	for {
		if err := ctx.Err(); err != nil {
			return capabilitySnapshot{}, err
		}
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			return capabilitySnapshot{}, errClientClosed
		}
		if !forceRefresh && c.capabilityReady && c.capability != nil && c.workerLeaseEpoch != 0 {
			snapshot := capabilitySnapshot{c.capabilityGeneration, *c.capability}
			c.mu.Unlock()
			return snapshot, ctx.Err()
		}
		if active := c.capabilityProbe; active != nil {
			c.mu.Unlock()
			select {
			case <-ctx.Done():
				return capabilitySnapshot{}, ctx.Err()
			case <-active.done:
				if err := ctx.Err(); err != nil {
					return capabilitySnapshot{}, err
				}
				if active.ownerCanceled {
					// Starting that probe cleared the cache. Any success now
					// cached is from a newer probe and satisfies this refresh.
					forceRefresh = false
					continue
				}
				return active.snapshot, active.err
			}
		}
		c.capabilityGeneration++
		c.capabilityReady, c.workerLeaseEpoch, c.capability = false, 0, nil
		p = &capabilityProbe{generation: c.capabilityGeneration, done: make(chan struct{}), cancel: cancel}
		c.capabilityProbe = p
		c.mu.Unlock()
		break
	}
	response, err := c.readCapabilities(ctx, client)
	c.mu.Lock()
	if c.closed {
		err = errClientClosed
	} else if p.generation != c.capabilityGeneration {
		err = udferr.New("remote udf: capability probe invalidated")
	} else if ownerErr := ctx.Err(); ownerErr != nil {
		err = ownerErr
		p.ownerCanceled = true
	}
	if err == nil {
		// response is immutable after publication, including its decoded slices.
		c.capabilityReady, c.workerLeaseEpoch, c.capability = true, response.LeaseEpoch, response
		p.snapshot = capabilitySnapshot{p.generation, *response}
	}
	p.err = err
	c.capabilityProbe = nil
	close(p.done)
	c.mu.Unlock()
	return p.snapshot, p.err
}

func (c *Client) readCapabilities(ctx context.Context, client flight.FlightServiceClient) (*Capabilities, error) {
	request, err := json.Marshal(capabilityRequest{ProtocolVersion: protocol.Version})
	if err != nil {
		return nil, err
	}
	stream, err := client.DoAction(ctx, &flight.Action{Type: "GetCapabilities", Body: request})
	if err != nil {
		return nil, handshakeError(err)
	}
	result, err := stream.Recv()
	if err != nil {
		return nil, handshakeError(err)
	}
	if result == nil {
		return nil, udferr.Newf("remote udf: empty capability handshake response")
	}
	var response Capabilities
	decoder := json.NewDecoder(bytes.NewReader(result.Body))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&response); err != nil {
		return nil, errutil.Wrapf(err, "remote udf: decode capability handshake")
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		return nil, udferr.Newf("remote udf: capability handshake has trailing JSON")
	}
	if err := c.validateCapabilities(response); err != nil {
		return nil, err
	}
	if _, err := stream.Recv(); err != io.EOF {
		if err == nil {
			return nil, udferr.Newf("remote udf: capability handshake returned multiple results")
		}
		return nil, errutil.Wrapf(err, "remote udf: capability handshake stream")
	}
	return &response, nil
}

// handshakeError wraps a failed GetCapabilities. A server that answered
// with an error may speak protocol version 1, which does not know the
// action, so the error says what to upgrade; a transport failure does not.
func handshakeError(err error) error {
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.Canceled:
		return errutil.Wrapf(err, "remote udf: capability handshake failed")
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return errutil.Wrapf(err, "remote udf: capability handshake failed")
	}
	return errutil.Wrapf(err, "remote udf: capability handshake failed; this CN needs a UDF server that speaks protocol version %d (the UDF worker of this MatrixOne release or later): upgrade the workers before the CNs", protocol.Version)
}

// Invalidating an old execution must not evict a newer worker handshake. Keep a
// cancelled probe in its physical slot until its owner exits, bounding RPCs even
// if the transport is slow to acknowledge cancellation.
func (c *Client) invalidateCapabilities(expected ...uint64) {
	c.mu.Lock()
	if len(expected) != 0 && expected[0] != c.capabilityGeneration {
		c.mu.Unlock()
		return
	}
	c.capabilityGeneration++
	c.capabilityReady, c.workerLeaseEpoch, c.capability = false, 0, nil
	var cancel context.CancelFunc
	if c.capabilityProbe != nil {
		cancel = c.capabilityProbe.cancel
	}
	c.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (c *Client) validateCapabilities(response Capabilities) error {
	if !slices.Contains(response.ProtocolVersions, protocol.Version) {
		return udferr.Newf("remote udf: the server speaks protocol versions %v; this CN needs version %d: upgrade the UDF workers before the CNs", response.ProtocolVersions, protocol.Version)
	}
	if response.GroupIdentityContract != protocol.GroupIdentityContract ||
		response.PlanContractVersion != udf.PythonPlanContractVersion ||
		response.TypeDescriptorContract != udf.PythonTypeDescriptorContract ||
		response.TimezoneDatabaseVersion != currentTimezoneDatabaseVersion() ||
		response.WindowBatches != 1 || response.CumulativeAck ||
		response.MaxExecutionFrameBytes != 1<<30 ||
		response.MaxHandlerProcesses <= 0 || response.MaxHandlerProcesses > maxWorkerHandlers ||
		response.MaxAccountHandlerProcesses <= 0 || response.MaxAccountHandlerProcesses > response.MaxHandlerProcesses ||
		response.MaxOwnerHandlerProcesses <= 0 || response.MaxOwnerHandlerProcesses > response.MaxAccountHandlerProcesses ||
		response.LeaseEpoch == 0 {
		return udferr.Newf("remote udf: server capability contract does not match the current contract")
	}
	for name, language := range c.languages {
		raw, ok := response.Languages[name]
		if !ok {
			return udferr.Newf("remote udf: server capability set does not match the current contract: it does not serve language %q", name)
		}
		if err := language.CheckCapabilities(raw); err != nil {
			return err
		}
	}
	return nil
}

func currentTimezoneDatabaseVersion() string {
	version, err := udf.TimezoneDatabaseVersion()
	if err != nil {
		return ""
	}
	return version
}

func encodeInputBatchWithEncoder(encoder *inputBatchEncoder, start, remaining, maxBytes, maxRows int64) (encodedRecordBatch, error) {
	if start < 0 || remaining <= 0 {
		return encodedRecordBatch{}, udferr.Newf("invalid remote UDF input batch range")
	}
	if maxRows <= 0 {
		return encodedRecordBatch{}, udferr.Newf("invalid remote UDF max batch rows")
	}
	if remaining > maxRows {
		remaining = maxRows
	}
	// Fixed-width input records can be materialized once at the bounded row
	// limit and sliced for each size probe. This removes repeated Arrow builder
	// work without assuming anything about variable-length SQL values. The
	// slice keeps the same backing buffers, and every candidate is still encoded
	// and checked against maxBytes before publication.
	if encoder == nil {
		return encodedRecordBatch{}, udferr.Newf("invalid remote UDF input encoder")
	}
	if encoder.fixedWidth {
		record, _, err := encoder.build(int(start), int(remaining))
		if err != nil {
			return encodedRecordBatch{}, err
		}
		defer record.Release()
		tryEncode := func(rows int64) ([]ArrowFrame, error) {
			candidate := record.NewSlice(0, rows)
			defer candidate.Release()
			return encoder.encode(candidate, maxBytes)
		}
		// The full fixed-width record is already materialized under the
		// invocation's bounded input range. Try publishing it once before the
		// size search; the normal SQL batch fits in the limit and avoids a
		// logarithmic series of identical IPC encodes.
		return chooseInputBatchWithFullCandidate(remaining, maxBytes, tryEncode, true)
	}
	tryEncode := func(rows int64) ([]ArrowFrame, error) {
		record, _, err := encoder.build(int(start), int(rows))
		if err != nil {
			return nil, err
		}
		frames, encodeErr := encoder.encode(record, maxBytes)
		record.Release()
		return frames, encodeErr
	}
	return chooseInputBatchWithFullCandidate(
		remaining, maxBytes, tryEncode,
		encoder.canBuildFullBatch(start, remaining, maxBytes),
	)
}

func chooseInputBatch(remaining, maxBytes int64, tryEncode func(int64) ([]ArrowFrame, error)) (encodedRecordBatch, error) {
	return chooseInputBatchWithFullCandidate(remaining, maxBytes, tryEncode, false)
}

func chooseInputBatchWithFullCandidate(remaining, maxBytes int64, tryEncode func(int64) ([]ArrowFrame, error), tryFull bool) (encodedRecordBatch, error) {
	if tryFull {
		frames, err := tryEncode(remaining)
		if err == nil {
			return encodedRecordBatch{Frames: frames, Rows: remaining}, nil
		}
		if !errors.Is(err, errArrowBatchTooLarge) {
			return encodedRecordBatch{}, err
		}
	}
	best, probe := int64(0), int64(1)
	var bestFrames []ArrowFrame
	failedAt := int64(0)
	for {
		frames, err := tryEncode(probe)
		if err == nil {
			best, bestFrames = probe, frames
			if probe == remaining {
				return encodedRecordBatch{Frames: bestFrames, Rows: best}, nil
			}
			if probe > remaining/2 {
				probe = remaining
			} else {
				probe *= 2
			}
			continue
		}
		if !errors.Is(err, errArrowBatchTooLarge) {
			return encodedRecordBatch{}, err
		}
		failedAt = probe
		break
	}
	low, high := best+1, failedAt-1
	for low <= high {
		middle := low + (high-low)/2
		frames, err := tryEncode(middle)
		if err == nil {
			best, bestFrames = middle, frames
			low = middle + 1
			continue
		}
		if !errors.Is(err, errArrowBatchTooLarge) {
			return encodedRecordBatch{}, err
		}
		high = middle - 1
	}
	if best == 0 {
		return encodedRecordBatch{}, errutil.WrapfCauseFirst(errArrowBatchTooLarge, "one Arrow row exceeds %d bytes", maxBytes)
	}
	return encodedRecordBatch{Frames: bestFrames, Rows: best}, nil
}

func (c *Client) receiveResultBatch(
	ctx context.Context,
	client flight.FlightServiceClient,
	stream flight.FlightService_DoExchangeClient,
	language string,
	tuple protocol.FencingTuple,
	sequenceNumber uint64,
	expectedRows int64,
	schemaFrame **ArrowFrame,
	schemaReady *bool,
	results []resultColumn,
	mp *mpool.MPool,
	sequence *protocol.Sequence,
) (int, error) {
	inputConsumed := false
	for {
		data, err := stream.Recv()
		if err != nil {
			if err == io.EOF {
				return 0, udferr.Newf("remote udf: exchange ended before result sequence %d", sequenceNumber)
			}
			return 0, errutil.Wrapf(err, "remote udf: receive result")
		}
		if data == nil || (len(data.AppMetadata) == 0 && len(data.DataHeader) == 0) {
			return 0, udferr.Newf("remote udf: empty Flight result")
		}
		if len(data.DataHeader) > 0 {
			if *schemaFrame == nil {
				if len(data.DataBody) != 0 {
					return 0, udferr.Newf("remote udf: result schema contains a body")
				}
				*schemaFrame = &ArrowFrame{Header: append([]byte(nil), data.DataHeader...)}
				if len(data.AppMetadata) != 0 {
					if err := validateResultSchemaMetadata(data.AppMetadata, tuple); err != nil {
						return 0, err
					}
					*schemaReady = true
				}
				continue
			}
			if !*schemaReady {
				return 0, udferr.Newf("remote udf: result schema metadata was not received")
			}
			control, err := protocol.UnmarshalControl(data.AppMetadata)
			if err != nil {
				return 0, err
			}
			if control.Tuple != tuple || control.Kind != "ResultBatch" || control.Sequence != sequenceNumber {
				return 0, udferr.Newf("remote udf: unexpected result sequence %d", control.Sequence)
			}
			if !inputConsumed {
				return 0, udferr.Newf("remote udf: result sequence %d arrived before InputConsumed", sequenceNumber)
			}
			if err := sequence.AcceptResult(control.Sequence); err != nil {
				return 0, err
			}
			headerSnapshot, bodySnapshot, err := freezeResultFrames(
				data.DataHeader,
				data.DataBody,
				c.cfg.MaxBatchBytes,
			)
			if err != nil {
				return 0, err
			}
			// Both Flight buffers are now private snapshots. DecodeRecordBatch
			// consumes exactly those validated backings; no later mutation of the
			// received FlightData can change the bytes that crossed the trusted
			// validation/publication boundary.
			decoded, err := DecodeRecordBatch(**schemaFrame, ArrowFrame{Header: headerSnapshot.TrustedBytes(), Body: bodySnapshot.TrustedBytes()}, c.cfg.MaxBatchBytes)
			if err != nil {
				return 0, errutil.Wrapf(err, "remote udf: decode result")
			}
			decodedRows := decoded.NumRows()
			if decoded.NumCols() != int64(len(results)) || decodedRows <= 0 || decodedRows != expectedRows {
				decoded.Release()
				return 0, udferr.Newf("remote udf: result batch has %d columns of %d rows, expected %d of %d", decoded.NumCols(), decodedRows, len(results), expectedRows)
			}
			for i, result := range results {
				field := decoded.Schema().Field(i)
				if field.Name != resultFieldName(i) {
					decoded.Release()
					return 0, udferr.Newf("remote udf: result field has unexpected name %q", field.Name)
				}
				if err := result.descriptor.ValidateField(field); err != nil {
					decoded.Release()
					return 0, err
				}
				if err := AppendArrowResult(result.descriptor, decoded.Column(i), result.output, mp); err != nil {
					decoded.Release()
					return 0, err
				}
			}
			if limit := c.cfg.MaxInvocationResultBytes; limit > 0 && resultBytes(results) > limit {
				decoded.Release()
				return 0, udferr.Newf("RESOURCE_EXHAUSTED: remote UDF invocation result exceeds %d bytes", limit)
			}
			decoded.Release()
			if err := c.action(ctx, client, "AcknowledgeResults", protocol.Control{Kind: "AcknowledgeResults", Tuple: tuple, AckSequence: control.Sequence}); err != nil {
				return 0, err
			}
			if err := sequence.AcknowledgeResults(control.Sequence); err != nil {
				return 0, err
			}
			return int(expectedRows), nil
		}
		if len(data.DataBody) != 0 {
			return 0, udferr.Newf("remote udf: control frame contains an Arrow body")
		}
		control, err := protocol.UnmarshalControl(data.AppMetadata)
		if err != nil {
			return 0, err
		}
		if control.Tuple != tuple {
			return 0, udferr.Newf("remote udf: result tuple changed")
		}
		switch control.Kind {
		case "ResultSchema":
			if *schemaFrame == nil || *schemaReady {
				return 0, udferr.Newf("remote udf: invalid result schema metadata")
			}
			*schemaReady = true
			continue
		case "InputConsumed":
			if control.Sequence != sequenceNumber {
				return 0, udferr.Newf("remote udf: input sequence %d was consumed while waiting for result %d", control.Sequence, sequenceNumber)
			}
			if control.ReleasedBatches != 1 || control.ReleasedBytes <= 0 || control.ReleasedBytes > c.cfg.MaxBatchBytes {
				return 0, udferr.Newf("remote udf: input sequence %d released invalid bytes/batches (%d/%d)", sequenceNumber, control.ReleasedBytes, control.ReleasedBatches)
			}
			if inputConsumed {
				return 0, udferr.Newf("remote udf: input sequence %d was consumed more than once", sequenceNumber)
			}
			inputConsumed = true
			continue
		case "Error":
			return 0, udferr.Newf("%s udf: worker error: %s", language, control.Reason)
		case "Finish":
			return 0, udferr.Newf("remote udf: Finish arrived before result sequence %d", sequenceNumber)
		default:
			return 0, udferr.Newf("remote udf: unexpected control %q", control.Kind)
		}
	}
}

// freezeResultFrames takes ownership of both IPC pieces before either one is
// validated or decoded.  MaxBatchBytes describes the complete per-batch
// payload, including the record message header and body; otherwise a large
// header could bypass the body-only limit used by the old result path.
func freezeResultFrames(header, body []byte, maxBytes int64) (*protocol.OutputSnapshot, *protocol.OutputSnapshot, error) {
	if maxBytes <= 0 {
		return nil, nil, udferr.Newf("invalid remote UDF result batch limit")
	}
	headerBytes := int64(len(header))
	bodyBytes := int64(len(body))
	if headerBytes > maxBytes || bodyBytes > maxBytes-headerBytes {
		return nil, nil, udferr.Newf("RESOURCE_EXHAUSTED: Arrow result batch exceeds %d bytes", maxBytes)
	}
	headerSnapshot, err := protocol.FreezeOutput(header, maxBytes)
	if err != nil {
		return nil, nil, err
	}
	bodySnapshot, err := protocol.FreezeOutput(body, maxBytes)
	if err != nil {
		return nil, nil, err
	}
	if err := headerSnapshot.Validate(len(header), headerSnapshot.Digest()); err != nil {
		return nil, nil, err
	}
	if err := bodySnapshot.Validate(len(body), bodySnapshot.Digest()); err != nil {
		return nil, nil, err
	}
	return headerSnapshot, bodySnapshot, nil
}

type executionBudget struct {
	rows           int64
	maxRows        int64
	resultTypes    []types.Type
	maxResultBytes int64
}

func validateInvocationBudget(budget executionBudget) error {
	if budget.rows < 0 {
		return udferr.Newf("remote udf: invocation row count is negative")
	}
	if budget.maxRows > 0 && budget.rows > budget.maxRows {
		return udferr.Newf("RESOURCE_EXHAUSTED: remote UDF invocation has %d rows, limit is %d", budget.rows, budget.maxRows)
	}
	if budget.maxResultBytes <= 0 || budget.rows == 0 {
		return nil
	}
	// PreExtendAndReset allocates the fixed-width payload and the validity
	// domain of every output before the first result arrives. Check that
	// unavoidable portion before OpenInvocation; variable-width payloads are
	// checked again after each append, as their size depends on user values.
	validityBytes := (budget.rows-1)/8 + 1
	reserved := int64(0)
	for _, typ := range budget.resultTypes {
		reserved += validityBytes
		if reserved >= budget.maxResultBytes {
			return udferr.Newf("RESOURCE_EXHAUSTED: remote UDF invocation result reservation exceeds %d bytes", budget.maxResultBytes)
		}
		if perRow := int64(typ.TypeSize()); perRow > 0 {
			if budget.rows > (budget.maxResultBytes-reserved)/perRow {
				return udferr.Newf("RESOURCE_EXHAUSTED: remote UDF invocation result reservation exceeds %d bytes", budget.maxResultBytes)
			}
			reserved += budget.rows * perRow
		}
	}
	return nil
}

func validateResultSchemaMetadata(metadata []byte, tuple protocol.FencingTuple) error {
	control, err := protocol.UnmarshalControl(metadata)
	if err != nil || control.Tuple != tuple || control.Kind != "ResultSchema" {
		return udferr.Newf("remote udf: invalid result schema metadata")
	}
	return nil
}

func (c *Client) receiveFinish(
	ctx context.Context,
	client flight.FlightServiceClient,
	stream flight.FlightService_DoExchangeClient,
	language string,
	tuple protocol.FencingTuple,
	expectedRows, rows int,
	sequence *protocol.Sequence,
) error {
	for {
		data, err := stream.Recv()
		if err != nil {
			if err == io.EOF {
				return udferr.Newf("remote udf: exchange ended before Finish")
			}
			return errutil.Wrapf(err, "remote udf: receive Finish")
		}
		if data == nil || len(data.DataHeader) > 0 || len(data.DataBody) > 0 {
			return udferr.Newf("remote udf: unexpected Arrow data while finishing")
		}
		control, err := protocol.UnmarshalControl(data.AppMetadata)
		if err != nil {
			return err
		}
		if control.Tuple != tuple {
			return udferr.Newf("remote udf: Finish tuple changed")
		}
		switch control.Kind {
		case "InputConsumed", "ResultSchema":
			return udferr.Newf("remote udf: %s arrived after result stream was drained", control.Kind)
		case "Error":
			return udferr.Newf("%s udf: worker error: %s", language, control.Reason)
		case "Finish":
			lastInput, lastResult, acked, inputEnded := sequence.State()
			if control.Status != statusOK || control.FinishID == "" || rows != expectedRows ||
				!inputEnded || control.LastSequence != lastInput || lastResult != lastInput || acked != lastInput || !sequence.ReadyToFinish() {
				return udferr.Newf("remote udf: invalid Finish status=%q rows=%d", control.Status, rows)
			}
			if control.LastResultSequence != lastResult {
				return udferr.Newf("remote udf: invalid Finish result sequence %d, expected %d", control.LastResultSequence, lastResult)
			}
			if err := c.acknowledgeFinish(ctx, client, "AcknowledgeFinish", protocol.Control{Kind: "AcknowledgeFinish", Tuple: tuple, FinishID: control.FinishID}); err != nil {
				return err
			}
			// AcknowledgeFinish is accepted by the worker's action RPC before
			// the DoExchange callback runs its finally block.  The callback owns
			// the input reader, handler process, and worker group fence, so the
			// action ACK alone is not a safe re-entry boundary.  Wait for the
			// exchange to reach EOF; Flight reports EOF only after the callback
			// has returned and its cleanup owner has completed.
			return c.waitExchangeEOF(ctx, stream)
		default:
			return udferr.Newf("remote udf: unexpected control %q", control.Kind)
		}
	}
}

func (c *Client) waitExchangeEOF(ctx context.Context, stream flight.FlightService_DoExchangeClient) error {
	for {
		data, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return errutil.Wrapf(err, "remote udf: wait for exchange completion")
		}
		if data == nil || len(data.DataHeader) != 0 || len(data.DataBody) != 0 || len(data.AppMetadata) != 0 {
			return udferr.Newf("remote udf: exchange returned data after Finish ACK")
		}
	}
}

// acknowledgeFinish retries only the idempotent terminal ACK. A lost ACK
// request or response must not replay any STARTED input or handler work.
// Once the request budget is exhausted the caller preserves the distinction
// between an accepted terminal result and a locally unconfirmed Finish.
func (c *Client) acknowledgeFinish(ctx context.Context, client flight.FlightServiceClient, kind string, finish protocol.Control) error {
	if client == nil {
		return udferr.Newf("FINISH_UNCONFIRMED: finish ACK client is unavailable")
	}
	firstErr := c.action(ctx, client, kind, finish)
	if firstErr == nil {
		return nil
	}
	if ctx != nil && ctx.Err() != nil {
		return errutil.Wrapf(firstErr, "FINISH_UNCONFIRMED: finish ACK budget expired")
	}
	if retryErr := c.action(ctx, client, kind, finish); retryErr == nil {
		return nil
	} else {
		return errutil.Wrapf(retryErr, "FINISH_UNCONFIRMED: finish ACK was not confirmed after idempotent retry: %v; retry", firstErr)
	}
}

// validateInputs checks the inputs of a call of length rows against the
// argument types.
func validateInputs(inputs []*vector.Vector, args []types.Type, length int) error {
	if length < 0 || len(inputs) != len(args) {
		return udferr.Newf("remote udf: invalid input shape")
	}
	for index, input := range inputs {
		// An empty call has no backing to inspect, so a nil input is valid,
		// but a supplied vector still has to match its type.
		if input == nil && length == 0 {
			continue
		}
		if input == nil || input.GetType() == nil || (length > 0 && input.Length() == 0) {
			return udferr.Newf("remote udf: input column %d has no backing vector", index)
		}
		if !input.GetType().Eq(args[index]) {
			return udferr.Newf("remote udf: input column %d type %s does not match the frozen argument type %s", index, input.GetType().DescString(), args[index].DescString())
		}
		if !input.IsConst() && input.Length() < length {
			return udferr.Newf("remote udf: input column %d has %d rows, expected at least %d", index, input.Length(), length)
		}
	}
	return nil
}

func (c *Client) action(ctx context.Context, client flight.FlightServiceClient, kind string, control protocol.Control) error {
	body, err := protocol.MarshalControl(control)
	if err != nil {
		return err
	}
	actionCtx, cancel := context.WithTimeout(ctx, c.cfg.RequestTimeout)
	defer cancel()
	stream, err := client.DoAction(actionCtx, &flight.Action{Type: kind, Body: body})
	if err != nil {
		return errutil.Wrapf(err, "remote udf: %s", kind)
	}
	result, err := stream.Recv()
	if err != nil {
		return err
	}
	if result == nil {
		return udferr.Newf("remote udf: empty %s response", kind)
	}
	ack, err := protocol.UnmarshalControl(result.Body)
	if err != nil {
		return err
	}
	if err := validateActionAck(kind, control, ack); err != nil {
		return err
	}
	if ack.Status != statusOK {
		return udferr.Newf("remote udf: %s rejected: %s", kind, ack.Reason)
	}
	if _, err := stream.Recv(); err != io.EOF {
		if err == nil {
			return udferr.Newf("remote udf: %s returned multiple results", kind)
		}
		return err
	}
	return nil
}

func validateActionAck(kind string, request, ack protocol.Control) error {
	if ack.Tuple != request.Tuple || ack.Kind != "Ack" {
		return udferr.Newf("remote udf: %s returned an invalid ACK", kind)
	}
	switch kind {
	case "AcknowledgeResults":
		if ack.AckSequence != request.AckSequence {
			return udferr.Newf("remote udf: %s ACK sequence %d, expected %d", kind, ack.AckSequence, request.AckSequence)
		}
	case "AcknowledgeFinish":
		if ack.FinishID != request.FinishID {
			return udferr.Newf("remote udf: %s ACK finish ID does not match the request", kind)
		}
	default:
		return udferr.Newf("remote udf: unsupported action %q", kind)
	}
	return nil
}

func cloneMap(input map[string]string) map[string]string {
	if len(input) == 0 {
		return nil
	}
	out := make(map[string]string, len(input))
	for k, v := range input {
		out[k] = v
	}
	return out
}
