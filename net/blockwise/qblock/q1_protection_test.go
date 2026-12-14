package qblock

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"github.com/plgd-dev/go-coap/v3/message"
	"github.com/plgd-dev/go-coap/v3/message/codes"
	"github.com/plgd-dev/go-coap/v3/message/pool"
	"github.com/plgd-dev/go-coap/v3/net/oscore"
	"github.com/plgd-dev/go-coap/v3/net/responsewriter"
	"github.com/stretchr/testify/require"
)

func TestQBlock1ReceiveTransfersAreIsolatedByOSCOREIdentity(t *testing.T) {
	tests := []struct {
		name  string
		first *oscore.RequestInfo
		next  *oscore.RequestInfo
	}{
		{
			name:  "different recipient IDs",
			first: &oscore.RequestInfo{Protected: true, RecipientID: []byte("clientA")},
			next:  &oscore.RequestInfo{Protected: true, RecipientID: []byte("clientB")},
		},
		{
			name:  "protected and plaintext",
			first: &oscore.RequestInfo{Protected: true, RecipientID: []byte("clientA")},
		},
		{
			name:  "different ID Contexts",
			first: &oscore.RequestInfo{Protected: true, RecipientID: []byte("client"), IDContext: []byte("context-a"), IDContextSet: true},
			next:  &oscore.RequestInfo{Protected: true, RecipientID: []byte("client"), IDContext: []byte("context-b"), IDContextSet: true},
		},
		{
			name:  "absent and present empty ID Contexts",
			first: &oscore.RequestInfo{Protected: true, RecipientID: []byte("client")},
			next:  &oscore.RequestInfo{Protected: true, RecipientID: []byte("client"), IDContextSet: true},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			transport := &qTestTransport{testClient: newTestClient(), jobs: make(map[string]qBlockTestJob)}
			engine := New(transport, func(error) {})
			defer engine.CloseQBlockTransfers()
			remote := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 5683}
			var delivered [][]byte
			handler := func(w *responsewriter.ResponseWriter[*qTestTransport], r *pool.Message) {
				body, err := r.ReadBody()
				require.NoError(t, err)
				delivered = append(delivered, body)
				require.NoError(t, w.SetResponse(codes.Changed, message.TextPlain, nil))
			}
			send := func(info *oscore.RequestInfo, num int64, more bool, value byte) error {
				req := qBlock1Request(t, transport, info, nil, num, more, bytes.Repeat([]byte{value}, 16))
				defer transport.ReleaseMessage(req)
				w := responsewriter.New(transport.AcquireMessage(req.Context()), transport)
				defer transport.ReleaseMessage(w.Message())
				return engine.handleQBlock1(w, req, SZX16, remote, handler)
			}

			require.NoError(t, send(test.first, 0, true, 'A'))
			require.NoError(t, send(test.next, 1, false, 'B'))
			require.Empty(t, delivered, "another identity's block completed the first client's transfer")

			require.NoError(t, send(test.first, 1, false, 'A'))
			require.Equal(t, [][]byte{bytes.Repeat([]byte("A"), 32)}, delivered,
				"the original transfer must complete without the other client's payload")

			require.NoError(t, send(test.next, 0, true, 'B'))
			require.Equal(t, [][]byte{
				bytes.Repeat([]byte("A"), 32),
				bytes.Repeat([]byte("B"), 32),
			}, delivered, "the second identity's independent transfer should remain completable")
		})
	}
}

func TestQBlock1RawOSCOREOptionScopesTransfersWithoutRequestInfo(t *testing.T) {
	transport := &qTestTransport{testClient: newTestClient(), jobs: make(map[string]qBlockTestJob)}
	engine := New(transport, func(error) {})
	defer engine.CloseQBlockTransfers()
	remote := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 5683}
	makeOption := func(senderID string, partialIV byte) []byte {
		value, err := (oscore.OptionValue{
			PartialIV: []byte{partialIV}, SenderID: []byte(senderID), SenderIDSet: true,
		}).MarshalBinary()
		require.NoError(t, err)
		return value
	}
	var delivered [][]byte
	handler := func(w *responsewriter.ResponseWriter[*qTestTransport], r *pool.Message) {
		body, err := r.ReadBody()
		require.NoError(t, err)
		delivered = append(delivered, body)
		require.NoError(t, w.SetResponse(codes.Changed, message.TextPlain, nil))
	}
	send := func(option []byte, num int64, more bool, value byte) {
		req := qBlock1Request(t, transport, nil, option, num, more, bytes.Repeat([]byte{value}, 16))
		defer transport.ReleaseMessage(req)
		w := responsewriter.New(transport.AcquireMessage(req.Context()), transport)
		defer transport.ReleaseMessage(w.Message())
		require.NoError(t, engine.handleQBlock1(w, req, SZX16, remote, handler))
	}

	clientAFirst := makeOption("clientA", 1)
	clientB := makeOption("clientB", 1)
	clientANext := makeOption("clientA", 2)
	send(clientAFirst, 0, true, 'A')
	send(clientB, 1, false, 'B')
	require.Empty(t, delivered, "a different raw OSCORE identity must not complete client A's transfer")

	send(clientANext, 1, false, 'A')
	require.Equal(t, [][]byte{bytes.Repeat([]byte("A"), 32)}, delivered,
		"Partial IV changes must not change the transfer identity")
	send(clientB, 0, true, 'B')
	require.Equal(t, [][]byte{
		bytes.Repeat([]byte("A"), 32),
		bytes.Repeat([]byte("B"), 32),
	}, delivered)
}

func TestQBlock1RequestInfoAndRawOSCOREIdentityAreEquivalent(t *testing.T) {
	transport := newTestClient()
	info := &oscore.RequestInfo{
		Protected: true, RecipientID: []byte("clientA"), IDContext: []byte{}, IDContextSet: true,
	}
	option, err := (oscore.OptionValue{
		PartialIV: []byte{1}, SenderID: []byte("clientA"), SenderIDSet: true,
		IDContext: []byte{}, IDContextSet: true,
	}).MarshalBinary()
	require.NoError(t, err)
	nextOption, err := (oscore.OptionValue{
		PartialIV: []byte{2}, SenderID: []byte("clientA"), SenderIDSet: true,
		IDContext: []byte{}, IDContextSet: true,
	}).MarshalBinary()
	require.NoError(t, err)

	makeRequest := func(info *oscore.RequestInfo, raw []byte) *pool.Message {
		req := transport.AcquireMessage(context.Background())
		req.SetCode(codes.POST)
		require.NoError(t, req.SetPath("/upload"))
		require.NoError(t, req.SetRequestTag([]byte("tag12345")))
		req.SetOptionUint32(message.Size1, 32)
		if info != nil {
			req.SetContext(oscore.ContextWithRequestInfo(req.Context(), *info))
		}
		if raw != nil {
			req.SetOptionBytes(message.OSCORE, raw)
		}
		return req
	}

	withInfo := makeRequest(info, nil)
	withRaw := makeRequest(nil, option)
	withNextRaw := makeRequest(nil, nextOption)
	withoutContext := makeRequest(&oscore.RequestInfo{Protected: true, RecipientID: []byte("clientA")}, nil)
	plaintext := makeRequest(nil, nil)
	defer transport.ReleaseMessage(withInfo)
	defer transport.ReleaseMessage(withRaw)
	defer transport.ReleaseMessage(withNextRaw)
	defer transport.ReleaseMessage(withoutContext)
	defer transport.ReleaseMessage(plaintext)

	key := qTransferKey(withInfo, nil, []byte("tag"), false)
	require.Equal(t, key, qTransferKey(withRaw, nil, []byte("tag"), false),
		"parsed OSCORE metadata and RequestInfo should identify the same context")
	require.Equal(t, key, qTransferKey(withNextRaw, nil, []byte("tag"), false),
		"Partial IV must not change the transfer identity")
	require.NotEqual(t, key, qTransferKey(withoutContext, nil, []byte("tag"), false),
		"a present empty ID Context must differ from an absent ID Context")
	require.NotEqual(t, key, qTransferKey(plaintext, nil, []byte("tag"), false),
		"protected and plaintext requests must not share transfer state")
}

func TestQBlock1RawOSCOREFallbackDistinguishesMalformedOptions(t *testing.T) {
	transport := newTestClient()
	tests := []struct {
		name string
		a    [][]byte
		b    [][]byte
	}{
		{
			name: "multiple options",
			a:    [][]byte{{0x09, 0x01}, {0x09, 0x02}},
			b:    [][]byte{{0x09, 0x01}, {0x09, 0x03}},
		},
		{
			name: "invalid encoding",
			a:    [][]byte{{0x09}},
			b:    [][]byte{{0xe0}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			makeRequest := func(values [][]byte) *pool.Message {
				req := transport.AcquireMessage(context.Background())
				req.SetCode(codes.POST)
				require.NoError(t, req.SetPath("/upload"))
				require.NoError(t, req.SetRequestTag([]byte("same-tag")))
				options := append(message.Options(nil), req.Options()...)
				for _, value := range values {
					options = append(options, message.Option{ID: message.OSCORE, Value: bytes.Clone(value)})
				}
				req.ResetOptionsTo(options)
				return req
			}
			first := makeRequest(test.a)
			defer transport.ReleaseMessage(first)
			second := makeRequest(test.b)
			defer transport.ReleaseMessage(second)

			firstKey := qTransferKey(first, nil, []byte("same-tag"), false)
			require.Equal(t, firstKey, qTransferKey(first, nil, []byte("same-tag"), false),
				"the same raw options must produce a stable transfer key")
			require.NotEqual(t, firstKey, qTransferKey(second, nil, []byte("same-tag"), false),
				"different malformed raw options must remain isolated")
		})
	}
}

func TestQBlock1QBlock2ResponseKeepsOriginalRequestIdentity(t *testing.T) {
	transport := &qTestTransport{testClient: newTestClient(), jobs: make(map[string]qBlockTestJob)}
	engine := New(transport, func(error) {})
	defer engine.CloseQBlockTransfers()
	remote := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 5683}
	clientA := &oscore.RequestInfo{Protected: true, RecipientID: []byte("client-a")}
	clientB := oscore.RequestInfo{Protected: true, RecipientID: []byte("client-b")}
	q2Capability, err := EncodeQBlockOption(SZX16, 0, true)
	require.NoError(t, err)
	handler := func(w *responsewriter.ResponseWriter[*qTestTransport], r *pool.Message) {
		r.SetContext(oscore.ContextWithRequestInfo(r.Context(), clientB))
		require.NoError(t, w.SetResponse(codes.Changed, message.AppOctets,
			bytes.NewReader(bytes.Repeat([]byte("A"), 64))))
	}
	sendQ1 := func(num int64, more bool) {
		request := qBlock1Request(t, transport, clientA, nil, num, more, bytes.Repeat([]byte("Q"), 16))
		request.SetOptionUint32(message.QBlock2, q2Capability)
		writer := responsewriter.New(transport.AcquireMessage(request.Context()), transport)
		require.NoError(t, engine.handleQBlock1(writer, request, SZX16, remote, handler))
		transport.ReleaseMessage(request)
		transport.ReleaseMessage(writer.Message())
	}
	sendQ1(0, true)
	sendQ1(1, false)

	resumeQ2Transfer := func(info *oscore.RequestInfo) error {
		request := transport.AcquireMessage(context.Background())
		request.SetCode(codes.POST)
		request.SetType(message.NonConfirmable)
		request.SetToken([]byte("shared"))
		require.NoError(t, request.SetPath("/upload"))
		require.NoError(t, request.SetRequestTag([]byte("tag12345")))
		value, encodeErr := EncodeQBlockOption(SZX16, 1, false)
		require.NoError(t, encodeErr)
		request.SetOptionUint32(message.QBlock2, value)
		request.SetContext(oscore.ContextWithRequestInfo(request.Context(), *info))
		writer := responsewriter.New(transport.AcquireMessage(request.Context()), transport)
		err := engine.handleQBlock2(writer, request, SZX16, remote, handler)
		if err == nil {
			body, readErr := io.ReadAll(writer.Message().Body())
			require.NoError(t, readErr)
			require.Equal(t, bytes.Repeat([]byte("A"), 16), body)
		}
		transport.ReleaseMessage(request)
		transport.ReleaseMessage(writer.Message())
		return err
	}

	require.NoError(t, resumeQ2Transfer(clientA), "Q2 response must use the identity captured before the handler receives the request")
	require.ErrorIs(t, resumeQ2Transfer(&clientB), ErrQBlockInvalidNUM,
		"the handler's modified request identity must not gain access to the cached response")
}

func qBlock1Request(
	t *testing.T,
	transport *qTestTransport,
	info *oscore.RequestInfo,
	oscoreOption []byte,
	num int64,
	more bool,
	body []byte,
) *pool.Message {
	t.Helper()
	req := transport.AcquireMessage(context.Background())
	req.SetCode(codes.POST)
	req.SetType(message.NonConfirmable)
	req.SetToken([]byte("shared"))
	require.NoError(t, req.SetPath("/upload"))
	require.NoError(t, req.SetRequestTag([]byte("tag12345")))
	req.SetOptionUint32(message.Size1, 32)
	value, err := EncodeQBlockOption(SZX16, num, more)
	require.NoError(t, err)
	req.SetOptionUint32(message.QBlock1, value)
	req.SetBody(bytes.NewReader(body))
	if info != nil {
		req.SetContext(oscore.ContextWithRequestInfo(req.Context(), *info))
	}
	if oscoreOption != nil {
		req.SetOptionBytes(message.OSCORE, oscoreOption)
	}
	return req
}

// q1ScheduleFixture drives NON Q-Block1 payloads of one body through Handle
// over a transport whose deadline scheduler can be made to fail.
type q1ScheduleFixture struct {
	t         *testing.T
	cc        *qTestTransport
	b         *Engine[*qTestTransport]
	ctx       context.Context
	reported  []error
	delivered [][]byte
}

func newQ1ScheduleFixture(t *testing.T, scheduleErr error) *q1ScheduleFixture {
	f := &q1ScheduleFixture{t: t, cc: &qTestTransport{
		testClient:  newTestClient(),
		jobs:        make(map[string]qBlockTestJob),
		scheduleErr: scheduleErr,
	}, ctx: context.Background()}
	f.b = New(f.cc, func(err error) { f.reported = append(f.reported, err) })
	t.Cleanup(f.b.CloseQBlockTransfers)
	return f
}

// send handles payload num of a bodySize-byte body and returns its response.
// Each payload has a token of its own, q1PayloadToken(num).
func (f *q1ScheduleFixture) send(num int64, more bool, bodySize uint32) *pool.Message {
	req := qBlock1Request(f.t, f.cc, nil, nil, num, more, bytes.Repeat([]byte{byte('A' + num)}, 16))
	defer f.cc.ReleaseMessage(req)
	req.SetContext(f.ctx)
	req.SetToken(q1PayloadToken(num))
	req.SetOptionUint32(message.Size1, bodySize)
	w := responsewriter.New(f.cc.AcquireMessage(req.Context()), f.cc)
	f.t.Cleanup(func() { f.cc.ReleaseMessage(w.Message()) })
	require.True(f.t, f.b.Handle(w, req, SZX16, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 5683},
		func(w *responsewriter.ResponseWriter[*qTestTransport], r *pool.Message) {
			body, err := r.ReadBody()
			require.NoError(f.t, err)
			f.delivered = append(f.delivered, body)
			require.NoError(f.t, w.SetResponse(codes.Changed, message.TextPlain, nil))
		}))
	return w.Message()
}

// requireNoResponse checks that the payload got no response: RFC 9177
// section 4.4 sends none to a NON payload of an incomplete set.
func (f *q1ScheduleFixture) requireNoResponse(response *pool.Message) {
	require.Equal(f.t, codes.Empty, response.Code())
	require.False(f.t, response.IsModified())
	require.Empty(f.t, f.cc.sent)
}

func q1PayloadToken(num int64) message.Token {
	return message.Token(fmt.Sprintf("payload-%d", num))
}

// transfer returns the only transfer of the engine.
func (f *q1ScheduleFixture) transfer() *q1ReceiveTransfer {
	f.b.q1ReceiveMu.Lock()
	defer f.b.q1ReceiveMu.Unlock()
	require.Len(f.t, f.b.q1Receivers, 1)
	for _, transfer := range f.b.q1Receivers {
		return transfer
	}
	return nil
}

// runMissingReport runs the only scheduled job as if its deadline passed and
// returns the 4.08 report it sent. The report answers the last payload
// received, num of the set, more: RFC 9177 section 4.4 has it carry that
// payload's token and Q-Block1 option.
func (f *q1ScheduleFixture) runMissingReport(num int64, more bool) []uint32 {
	require.Len(f.t, f.cc.jobs, 1)
	f.b.q1ReceiveMu.Lock()
	for _, transfer := range f.b.q1Receivers {
		transfer.updated = transfer.updated.Add(-f.b.config.NonReceiveTimeout)
	}
	f.b.q1ReceiveMu.Unlock()
	for key, job := range f.cc.jobs {
		delete(f.cc.jobs, key)
		require.NoError(f.t, job.run())
	}
	require.Len(f.t, f.cc.sent, 1)
	report := f.cc.sent[0]
	require.Equal(f.t, codes.RequestEntityIncomplete, report.Code())
	require.Equal(f.t, q1PayloadToken(num), report.Token())
	want, err := EncodeQBlockOption(SZX16, num, more)
	require.NoError(f.t, err)
	got, err := report.GetOptionUint32(message.QBlock1)
	require.NoError(f.t, err)
	require.Equal(f.t, want, got)
	body, err := report.ReadBody()
	require.NoError(f.t, err)
	missing, err := DecodeMissingBlocks(nil, body)
	require.NoError(f.t, err)
	return missing
}

func TestQBlock1StoredPayloadIsNotRefusedWhenScheduleFull(t *testing.T) {
	transfersBefore := qRetainedTransfers.Load()
	f := newQ1ScheduleFixture(t, ErrQBlockScheduleFull)

	// The payload is stored even though its missing-payload report cannot be
	// scheduled. Refusing it with 5.03 would tell the client to give up a body
	// the server keeps and may still complete and execute.
	f.requireNoResponse(f.send(0, true, 32))
	require.Len(t, f.reported, 1)
	require.ErrorIs(t, f.reported[0], ErrQBlockScheduleFull)
	require.Empty(t, f.cc.jobs)
	require.Empty(t, f.delivered)

	// Once the scheduler has room, the next payload of the body, here a
	// retransmission, arms the missing-payload report again.
	f.cc.scheduleErr = nil
	f.requireNoResponse(f.send(0, true, 32))
	require.Len(t, f.cc.jobs, 1)
	require.Len(t, f.reported, 1)

	require.Equal(t, codes.Changed, f.send(1, false, 32).Code())
	require.Equal(t, [][]byte{append(bytes.Repeat([]byte("A"), 16), bytes.Repeat([]byte("B"), 16)...)}, f.delivered)
	require.Len(t, f.reported, 1)

	f.b.CloseQBlockTransfers()
	require.Equal(t, transfersBefore, qRetainedTransfers.Load())
}

// Only a full scheduler lets a payload go on without its report; any other
// scheduling error still fails the payload.
func TestQBlock1ReportSchedulingErrorsFailThePayload(t *testing.T) {
	for _, scheduleErr := range []error{context.Canceled, errors.New("scheduler failure")} {
		t.Run(scheduleErr.Error(), func(t *testing.T) {
			transfersBefore := qRetainedTransfers.Load()
			f := newQ1ScheduleFixture(t, scheduleErr)
			require.Equal(t, codes.BadRequest, f.send(0, true, 32).Code())
			require.Len(t, f.reported, 1)
			require.ErrorIs(t, f.reported[0], scheduleErr)
			// The refused payload is not kept: its transfer is released at
			// once rather than when it expires.
			require.Empty(t, f.b.q1Receivers)
			require.Zero(t, f.b.q1ReceiveBytes)
			require.Zero(t, f.b.qRetainedBytes.Load())
			require.Equal(t, transfersBefore, qRetainedTransfers.Load())
		})
	}
	t.Run("transport unavailable", func(t *testing.T) {
		cc := newTestClient()
		b := New(cc, func(error) {})
		defer b.CloseQBlockTransfers()
		req := qBlock1Request(t, &qTestTransport{testClient: cc}, nil, nil, 0, true, bytes.Repeat([]byte("A"), 16))
		defer cc.ReleaseMessage(req)
		w := responsewriter.New(cc.AcquireMessage(req.Context()), cc)
		defer cc.ReleaseMessage(w.Message())
		require.True(t, b.Handle(w, req, SZX16, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 5683},
			func(*responsewriter.ResponseWriter[*testClient], *pool.Message) {}))
		require.Equal(t, codes.BadRequest, w.Message().Code())
	})
}

// A body whose report never got scheduled is still reclaimed by its
// expiration, without a 5.03.
func TestQBlock1UnscheduledTransferExpires(t *testing.T) {
	transfersBefore := qRetainedTransfers.Load()
	f := newQ1ScheduleFixture(t, ErrQBlockScheduleFull)
	f.requireNoResponse(f.send(0, true, 48))
	f.requireNoResponse(f.send(1, true, 48))
	require.Equal(t, transfersBefore+1, qRetainedTransfers.Load())
	require.Positive(t, f.b.qRetainedBytes.Load())

	f.b.CheckExpirations(time.Now())
	require.Len(t, f.b.q1Receivers, 1)
	f.b.CheckExpirations(time.Now().Add(f.b.config.NonPartialTimeout() + time.Second))
	require.Empty(t, f.b.q1Receivers)
	require.Zero(t, f.b.q1ReceiveBytes)
	require.Zero(t, f.b.qRetainedBytes.Load())
	require.Equal(t, transfersBefore, qRetainedTransfers.Load())
	require.Empty(t, f.cc.sent)
	require.Empty(t, f.cc.jobs)
	require.Empty(t, f.delivered)
}

// RFC 9177 section 4.4: a payload lost under a full scheduler is still asked
// for once a later payload of the body arms the report.
func TestQBlock1GapIsReportedOnceTheSchedulerHasRoom(t *testing.T) {
	f := newQ1ScheduleFixture(t, ErrQBlockScheduleFull)
	f.requireNoResponse(f.send(0, true, 48))
	f.requireNoResponse(f.send(2, false, 48))
	require.Empty(t, f.cc.jobs)

	f.cc.scheduleErr = nil
	f.requireNoResponse(f.send(2, false, 48))
	require.Equal(t, []uint32{1}, f.runMissingReport(2, false))
	require.Empty(t, f.delivered)
}

// When the last payloads of a set are lost under a full scheduler, no
// further payload arms the report: the periodic expiration pass does, so
// the client is still asked for them before the body expires.
func TestQBlock1LostTailIsReportedFromCheckExpirations(t *testing.T) {
	f := newQ1ScheduleFixture(t, ErrQBlockScheduleFull)
	f.requireNoResponse(f.send(0, true, 32))
	require.Len(t, f.reported, 1)

	// Still full: the report stays pending, without an error on each pass.
	f.b.CheckExpirations(time.Now())
	require.Empty(t, f.cc.jobs)
	require.Len(t, f.reported, 1)

	f.cc.scheduleErr = nil
	f.b.CheckExpirations(time.Now())
	require.Equal(t, []uint32{1}, f.runMissingReport(0, true))
	require.Len(t, f.reported, 1)
}

// A retry that fails for another reason keeps the report pending, so a later
// pass still sends the 4.08. Such a failure is reported once, not on every
// pass.
func TestQBlock1PendingReportSurvivesOtherSchedulingErrors(t *testing.T) {
	f := newQ1ScheduleFixture(t, ErrQBlockScheduleFull)
	f.requireNoResponse(f.send(0, true, 32))
	require.Len(t, f.reported, 1)

	failure := errors.New("scheduler failure")
	f.cc.scheduleErr = failure
	f.b.CheckExpirations(time.Now())
	f.b.CheckExpirations(time.Now())
	require.Len(t, f.reported, 2)
	require.ErrorIs(t, f.reported[1], failure)
	require.Empty(t, f.cc.jobs)

	f.cc.scheduleErr = nil
	f.b.CheckExpirations(time.Now())
	require.Equal(t, []uint32{1}, f.runMissingReport(0, true))
	require.Len(t, f.reported, 2)
}

// The transport refuses to schedule once the connection has closed: the
// pending report is then dropped without an error, and the transfer is still
// reclaimed by its expiration.
func TestQBlock1PendingReportStopsWhenTheConnectionCloses(t *testing.T) {
	transfersBefore := qRetainedTransfers.Load()
	f := newQ1ScheduleFixture(t, ErrQBlockScheduleFull)
	f.requireNoResponse(f.send(0, true, 32))
	require.Len(t, f.reported, 1)

	f.cc.scheduleErr = context.Canceled
	f.b.CheckExpirations(time.Now())
	require.Empty(t, f.cc.jobs)
	require.False(t, f.transfer().unscheduled)
	require.Len(t, f.reported, 1)

	f.b.CheckExpirations(time.Now().Add(f.b.config.NonPartialTimeout() + time.Second))
	require.Empty(t, f.b.q1Receivers)
	require.Equal(t, transfersBefore, qRetainedTransfers.Load())
	require.Empty(t, f.cc.sent)
}

type q1PayloadContextKey struct{}

// sendWithContext is send of a payload with more set, with a request
// context that carries num and is canceled once the payload has been handled,
// as a processor that derives the request context may do.
func (f *q1ScheduleFixture) sendWithContext(num int64, bodySize uint32) *pool.Message {
	ctx, cancel := context.WithCancel(context.WithValue(context.Background(), q1PayloadContextKey{}, num))
	defer cancel()
	f.ctx = ctx
	return f.send(num, true, bodySize)
}

// requireReportContext checks that the report sent was sent with a live
// context of payload num, the payload whose token it carries.
func (f *q1ScheduleFixture) requireReportContext(num int64) {
	require.Len(f.t, f.cc.sentContexts, 1)
	ctx := f.cc.sentContexts[0]
	require.NoError(f.t, ctx.Err())
	require.Equal(f.t, num, ctx.Value(q1PayloadContextKey{}))
}

// A report is sent after the payload has been handled, so it must not be
// stopped by the end of the request's context, while keeping its values.
func TestQBlock1ReportOutlivesTheRequestContext(t *testing.T) {
	t.Run("scheduled", func(t *testing.T) {
		f := newQ1ScheduleFixture(t, nil)
		f.requireNoResponse(f.sendWithContext(0, 32))
		require.Equal(t, []uint32{1}, f.runMissingReport(0, true))
		f.requireReportContext(0)
	})
	t.Run("pending", func(t *testing.T) {
		f := newQ1ScheduleFixture(t, ErrQBlockScheduleFull)
		f.requireNoResponse(f.sendWithContext(0, 32))
		f.cc.scheduleErr = nil
		f.b.CheckExpirations(time.Now())
		require.Equal(t, []uint32{1}, f.runMissingReport(0, true))
		f.requireReportContext(0)
	})
}

// RFC 9177 section 4.4 has the report answer the last payload received, with
// its token, and RFC 8613 section 8.3 has an OSCORE response protected for
// the request its token names. A job armed for an earlier payload, which a
// later one keeps, must use the context of the later payload as well.
func TestQBlock1ReportContextMatchesItsToken(t *testing.T) {
	f := newQ1ScheduleFixture(t, ErrQBlockScheduleFull)
	f.requireNoResponse(f.sendWithContext(0, 48))
	f.cc.scheduleErr = nil
	f.b.CheckExpirations(time.Now())
	require.Len(t, f.cc.jobs, 1)

	f.requireNoResponse(f.sendWithContext(1, 48))
	require.Equal(t, []uint32{2}, f.runMissingReport(1, true))
	f.requireReportContext(1)
}

// A report armed by an attempt can run, and fail to rearm, before that
// attempt records its success. The refused rearm must stay pending, so a
// later pass arms it.
func TestQBlock1StaleScheduleResultKeepsANewerRefusal(t *testing.T) {
	f := newQ1ScheduleFixture(t, ErrQBlockScheduleFull)
	f.requireNoResponse(f.send(0, true, 32))
	f.cc.scheduleErr = nil
	transfer := f.transfer()
	f.b.q1ReceiveMu.Lock()
	transfer.updated = time.Now().Add(-f.b.config.NonReceiveTimeout)
	f.b.q1ReceiveMu.Unlock()
	f.cc.scheduleHook = func(key string) {
		// The overdue job runs at once, and another transfer takes the slot
		// it frees.
		f.cc.scheduleHook = nil
		job := f.cc.jobs[key]
		delete(f.cc.jobs, key)
		f.cc.scheduleErr = ErrQBlockScheduleFull
		require.ErrorIs(t, job.run(), ErrQBlockScheduleFull)
	}
	f.b.CheckExpirations(time.Now())
	require.Len(t, f.cc.sent, 1)
	require.Empty(t, f.cc.jobs)
	require.True(t, f.transfer().unscheduled)

	f.cc.scheduleErr = nil
	f.b.CheckExpirations(time.Now())
	require.Len(t, f.cc.jobs, 1)
}

// A completed body, kept to replay its response, has no report to send:
// completion forgets the pending one.
func TestQBlock1CompletionForgetsPendingReport(t *testing.T) {
	f := newQ1ScheduleFixture(t, ErrQBlockScheduleFull)
	f.requireNoResponse(f.send(0, true, 32))
	require.True(t, f.transfer().unscheduled)

	require.Equal(t, codes.Changed, f.send(1, false, 32).Code())
	require.True(t, f.transfer().completed)
	require.False(t, f.transfer().unscheduled)
	require.NoError(t, f.transfer().unscheduledErr)

	f.cc.scheduleErr = nil
	f.b.CheckExpirations(time.Now())
	require.Empty(t, f.cc.jobs)
	require.Len(t, f.reported, 1)
}
