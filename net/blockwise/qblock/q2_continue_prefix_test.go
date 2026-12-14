package qblock

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/plgd-dev/go-coap/v3/message"
	"github.com/plgd-dev/go-coap/v3/message/codes"
	"github.com/plgd-dev/go-coap/v3/message/pool"
	"github.com/plgd-dev/go-coap/v3/net/responsewriter"
	"github.com/stretchr/testify/require"
)

// q2PrefixTestRun answers request through handleQBlock2, runs the payload
// jobs scheduled so far once, so that no NON_TIMEOUT passes, and returns the
// NUMs of every payload sent.
func q2PrefixTestRun(t *testing.T, engine *Engine[*qTestTransport], cc *qTestTransport, request *pool.Message, body []byte) []int64 {
	t.Helper()
	return q2PrefixTestRunAt(t, engine, cc, request, SZX16, body)
}

// q2PrefixTestRunAt is q2PrefixTestRun with maxSZX as the largest block size
// the server sends.
func q2PrefixTestRunAt(t *testing.T, engine *Engine[*qTestTransport], cc *qTestTransport, request *pool.Message, maxSZX SZX,
	body []byte,
) []int64 {
	t.Helper()
	writer := responsewriter.New(cc.AcquireMessage(request.Context()), cc)
	defer cc.ReleaseMessage(writer.Message())
	require.NoError(t, engine.handleQBlock2(writer, request, maxSZX, nil,
		func(w *responsewriter.ResponseWriter[*qTestTransport], _ *pool.Message) {
			require.NoError(t, w.SetResponse(codes.Content, message.TextPlain, bytes.NewReader(body)))
		}))
	var nums []int64
	if value, err := writer.Message().GetOptionUint32(message.QBlock2); err == nil {
		_, num, _, err := DecodeQBlockOption(value)
		require.NoError(t, err)
		nums = append(nums, num)
	}
	jobs := cc.jobs
	cc.jobs = make(map[string]qBlockTestJob)
	for _, job := range jobs {
		require.NoError(t, job.run())
	}
	for _, sent := range cc.sent {
		value, err := sent.GetOptionUint32(message.QBlock2)
		require.NoError(t, err)
		_, num, _, err := DecodeQBlockOption(value)
		require.NoError(t, err)
		nums = append(nums, num)
	}
	cc.sent = nil
	return nums
}

// q2PrefixControl is a Q-Block2 option of a request built by qTestRequest.
type q2PrefixControl = struct {
	num  int64
	more bool
}

// newQ2PrefixTest returns an engine and the body of three sets that
// q2PrefixTestRun answers requests with.
func newQ2PrefixTest(t *testing.T) (*Engine[*qTestTransport], *qTestTransport, []byte) {
	t.Helper()
	cc := &qTestTransport{testClient: newTestClient(), jobs: make(map[string]qBlockTestJob)}
	engine := New(cc, func(err error) { t.Error(err) })
	t.Cleanup(engine.CloseQBlockTransfers)
	return engine, cc, bytes.Repeat([]byte{7}, int(SZX16.Size()*3*engine.config.MaxPayloads))
}

// A client whose Continue was lost asks for the missing set without the M
// bit (RFC 9177 Section 4.4) and then sends a Continue for the set after it.
// That Continue must be served: the payloads of the recovered set were sent.
func TestQBlock2ContinueAfterRecoveredSetIsServed(t *testing.T) {
	engine, cc, body := newQ2PrefixTest(t)
	maxPayloads := engine.config.MaxPayloads
	first := q2PrefixTestRun(t, engine, cc, qTestRequest(t, "t0", q2PrefixControl{0, true}), body)
	require.Len(t, first, int(maxPayloads))

	var missing []q2PrefixControl
	for num := maxPayloads; num < 2*maxPayloads; num++ {
		missing = append(missing, q2PrefixControl{num, false})
	}
	recovered := q2PrefixTestRun(t, engine, cc, qTestRequest(t, "t1", missing...), body)
	require.Len(t, recovered, int(maxPayloads))
	require.Equal(t, maxPayloads, recovered[0])

	requireQ2DeferredSetServed(t, engine, cc, qTestRequest(t, "t2", q2PrefixControl{2 * maxPayloads, true}), body)
}

// requireQ2DeferredSetServed checks that request, a Continue for the last set
// of body sent within the recovery window, claims its set instead of being
// dropped as one for a set never sent, and that its deferred job sends the set.
func requireQ2DeferredSetServed(t *testing.T, engine *Engine[*qTestTransport], cc *qTestTransport, request *pool.Message, body []byte) {
	t.Helper()
	maxPayloads := engine.config.MaxPayloads
	q2PrefixTestRun(t, engine, cc, request, body)
	transfer := q2OnlyTransfer(t, engine)
	engine.q2SendMu.Lock()
	sentThrough := transfer.sentThrough
	transfer.recoveryUntil = time.Time{}
	engine.q2SendMu.Unlock()
	require.Equal(t, 2*maxPayloads, sentThrough, "the Continue after a recovered set must be served")
	cc.sent = nil
	require.Equal(t, q2Range(2*maxPayloads, 3*maxPayloads-1), runQ2Jobs(t, cc))
}

// A client that asks for the missing blocks of a set out of order and then
// continues after the set must be served: every payload of the set was sent.
func TestQBlock2ContinueAfterOutOfOrderRecoveryIsServed(t *testing.T) {
	engine, cc, body := newQ2PrefixTest(t)
	maxPayloads := engine.config.MaxPayloads
	require.Len(t, q2PrefixTestRun(t, engine, cc, qTestRequest(t, "t0", q2PrefixControl{0, true}), body), int(maxPayloads))
	// Only the missing-block requests send the next set.
	cc.jobs = make(map[string]qBlockTestJob)

	var later []q2PrefixControl
	for num := maxPayloads + 1; num < 2*maxPayloads; num++ {
		later = append(later, q2PrefixControl{num, false})
	}
	require.Equal(t, q2Range(maxPayloads+1, 2*maxPayloads-1), q2PrefixTestRun(t, engine, cc, qTestRequest(t, "t1", later...), body))
	require.Equal(t, []int64{maxPayloads}, q2PrefixTestRun(t, engine, cc, qTestRequest(t, "t2", q2PrefixControl{maxPayloads, false}), body))

	requireQ2DeferredSetServed(t, engine, cc, qTestRequest(t, "t3", q2PrefixControl{2 * maxPayloads, true}), body)
}

// Every first payload counts as sent, also that of a CON response, whose
// Continues are not checked against the sent prefix. A NON Continue cannot
// reach a transfer that a CON request started: the reliability mode of a body
// does not change (RFC 9177 Section 4.4).
func TestQBlock2ConTransferRecordsFirstPayloadAndRejectsNonContinue(t *testing.T) {
	engine, cc, body := newQ2PrefixTest(t)
	maxPayloads := engine.config.MaxPayloads
	start := qTestRequest(t, "con", q2PrefixControl{0, true})
	start.SetType(message.Confirmable)
	require.Equal(t, q2Range(0, maxPayloads-1), q2PrefixTestRun(t, engine, cc, start, body))
	cc.jobs = make(map[string]qBlockTestJob)
	transfer := q2OnlyTransfer(t, engine)
	engine.q2SendMu.Lock()
	sentPrefix := transfer.sentPrefix
	engine.q2SendMu.Unlock()
	require.Equal(t, maxPayloads-1, sentPrefix)

	request := qTestRequest(t, "con", q2PrefixControl{maxPayloads, true})
	writer := responsewriter.New(cc.AcquireMessage(request.Context()), cc)
	defer cc.ReleaseMessage(writer.Message())
	err := engine.handleQBlock2(writer, request, SZX16, nil, func(*responsewriter.ResponseWriter[*qTestTransport], *pool.Message) {
		t.Error("a Continue is answered from the retained body")
	})
	require.ErrorIs(t, err, errQBlockBadOption)
	require.Empty(t, cc.jobs)
	require.Empty(t, cc.sent)
}

// q2OnlyTransfer returns the single retained transfer of engine. Its fields
// are read with q2SendMu held, and checked once it is released, so that a
// failed check does not leave the lock held for the cleanup.
func q2OnlyTransfer(t *testing.T, engine *Engine[*qTestTransport]) *q2SendTransfer {
	t.Helper()
	engine.q2SendMu.Lock()
	transfers := make([]*q2SendTransfer, 0, len(engine.q2Senders))
	for _, transfer := range engine.q2Senders {
		transfers = append(transfers, transfer)
	}
	engine.q2SendMu.Unlock()
	require.Len(t, transfers, 1)
	return transfers[0]
}

// markSent advances the prefix only over payloads sent without a gap at the
// block size of the first payload, keeps those sent ahead of it within
// maxQBlockPayloads and catches up over them once the gap is filled.
func TestQBlock2MarkSentPrefix(t *testing.T) {
	transfer := &q2SendTransfer{sentPrefix: -1}
	transfer.markSent(SZX16, 0)
	require.Equal(t, int64(0), transfer.sentPrefix)
	transfer.markSent(SZX16, 0)
	require.Equal(t, int64(0), transfer.sentPrefix, "a NUM in the prefix changes nothing")
	require.False(t, transfer.markSent(SZX1024, 1), "the first payload fixes the block size the prefix counts in")
	require.Equal(t, int64(0), transfer.sentPrefix, "a payload at another block size is not recorded")

	transfer.markSent(SZX16, maxQBlockPayloads+1)
	transfer.markSent(SZX16, maxQBlockPayloads)
	require.Equal(t, map[int64]struct{}{maxQBlockPayloads: {}}, transfer.sentAhead,
		"a NUM more than maxQBlockPayloads ahead is not recorded")
	for num := int64(2); num < maxQBlockPayloads; num++ {
		transfer.markSent(SZX16, num)
	}
	require.Equal(t, int64(0), transfer.sentPrefix, "the prefix stops at the gap")

	transfer.markSent(SZX16, 1)
	require.Equal(t, int64(maxQBlockPayloads), transfer.sentPrefix, "the prefix catches up over the payloads sent ahead")
	require.Empty(t, transfer.sentAhead)
}

// q2PrefixRequestAt is qTestRequest with its Q-Block2 options at szx.
func q2PrefixRequestAt(t *testing.T, token string, szx SZX, controls ...q2PrefixControl) *pool.Message {
	t.Helper()
	request := qTestRequest(t, token)
	for _, control := range controls {
		value, err := EncodeQBlockOption(szx, control.num, control.more)
		require.NoError(t, err)
		request.AddOptionUint32(message.QBlock2, value)
	}
	return request
}

// A client may ask for missing blocks at a smaller block size than the one
// the body is sent at (RFC 7959 Section 2.4). Those payloads cover fewer
// bytes than the same NUMs at the size of the body, so they must not count
// for its sent prefix: a later Continue at the size of the body for a set
// whose bytes in front were never sent is dropped, while the Continue for the
// set right after the sent prefix is still served.
func TestQBlock2SmallerSZXRecoveryDoesNotAdvancePrefix(t *testing.T) {
	engine, cc, _ := newQ2PrefixTest(t)
	maxPayloads := engine.config.MaxPayloads
	body := bytes.Repeat([]byte{7}, int(SZX1024.Size()*3*maxPayloads))
	require.Equal(t, q2Range(0, maxPayloads-1),
		q2PrefixTestRunAt(t, engine, cc, q2PrefixRequestAt(t, "t0", SZX1024, q2PrefixControl{0, true}), SZX1024, body))
	// Only the requests below send the next sets.
	cc.jobs = make(map[string]qBlockTestJob)

	var missing []q2PrefixControl
	for num := maxPayloads; num < 2*maxPayloads; num++ {
		missing = append(missing, q2PrefixControl{num, false})
	}
	require.Equal(t, q2Range(maxPayloads, 2*maxPayloads-1),
		q2PrefixTestRunAt(t, engine, cc, q2PrefixRequestAt(t, "t1", SZX16, missing...), SZX1024, body))
	transfer := q2OnlyTransfer(t, engine)
	engine.q2SendMu.Lock()
	sentPrefix := transfer.sentPrefix
	engine.q2SendMu.Unlock()
	require.Equal(t, maxPayloads-1, sentPrefix, "payloads at a smaller SZX must not advance the prefix")

	skipping := q2PrefixRequestAt(t, "t2", SZX1024, q2PrefixControl{2 * maxPayloads, true})
	require.Empty(t, q2PrefixTestRunAt(t, engine, cc, skipping, SZX1024, body),
		"a Continue past sets never sent at the size of the body must be dropped")
	require.Empty(t, cc.jobs)

	// The Continue is deferred while the recovery window of the
	// missing-block request is open, and served at once after it: the
	// window is closed before the jobs run, so that the set is sent in
	// either case.
	next := q2PrefixRequestAt(t, "t3", SZX1024, q2PrefixControl{maxPayloads, true})
	writer := responsewriter.New(cc.AcquireMessage(next.Context()), cc)
	defer cc.ReleaseMessage(writer.Message())
	require.NoError(t, engine.handleQBlock2(writer, next, SZX1024, nil,
		func(w *responsewriter.ResponseWriter[*qTestTransport], _ *pool.Message) {
			require.NoError(t, w.SetResponse(codes.Content, message.TextPlain, bytes.NewReader(body)))
		}))
	engine.q2SendMu.Lock()
	sentThrough := transfer.sentThrough
	transfer.recoveryUntil = time.Time{}
	engine.q2SendMu.Unlock()
	require.Equal(t, maxPayloads, sentThrough, "the Continue right after the sent prefix must be served")
	var sent []*pool.Message
	if _, err := writer.Message().GetOptionUint32(message.QBlock2); err == nil {
		sent = append(sent, writer.Message())
	}
	runQ2Jobs(t, cc)
	sent = append(sent, cc.sent...)
	require.GreaterOrEqual(t, len(sent), int(maxPayloads))
	nums := make([]int64, 0, maxPayloads)
	for _, msg := range sent[:maxPayloads] {
		value, err := msg.GetOptionUint32(message.QBlock2)
		require.NoError(t, err)
		szx, num, _, err := DecodeQBlockOption(value)
		require.NoError(t, err)
		require.Equal(t, SZX1024, szx, "the set must be sent at the size of the body")
		nums = append(nums, num)
	}
	require.Equal(t, q2Range(maxPayloads, 2*maxPayloads-1), nums)
}

// claimQ2Set checks a NUM other than 0 against the progress at sentSZX only:
// at another block size, or before sentSZX is fixed, it is dropped. A request
// for NUM 0 at another block size is claimed, but its set does not count
// for sentThrough, which counts blocks of sentSZX.
func TestQBlock2ClaimSetChecksSentSZX(t *testing.T) {
	cc := &qTestTransport{testClient: newTestClient(), jobs: make(map[string]qBlockTestJob)}
	engine := New(cc, func(err error) { t.Error(err) })
	t.Cleanup(engine.CloseQBlockTransfers)
	const key = "claim"
	transfer := &q2SendTransfer{
		message: pool.NewMessage(context.Background()), mode: message.NonConfirmable,
		sentThrough: -1, sentPrefix: 9, sentSZX: SZX1024, hasSentSZX: true,
		delay: time.Millisecond, expires: time.Now().Add(time.Hour),
	}
	engine.q2SendMu.Lock()
	engine.q2Senders[key] = transfer
	engine.q2SendMu.Unlock()
	state := func() (int64, int) {
		engine.q2SendMu.Lock()
		defer engine.q2SendMu.Unlock()
		return transfer.sentThrough, len(transfer.setClaims)
	}

	claim, handled := engine.claimQ2Set(key, SZX16, 1, message.NonConfirmable)
	require.True(t, handled, "a Continue at another block size than sentSZX must be dropped")
	require.Nil(t, claim.transfer)
	require.Nil(t, claim.finish)
	_, claims := state()
	require.Zero(t, claims)

	claim, handled = engine.claimQ2Set(key, SZX16, 0, message.NonConfirmable)
	require.False(t, handled, "NUM 0 starts at the first byte at any block size")
	require.Same(t, transfer, claim.transfer)
	claim.end(nil)
	sentThrough, claims := state()
	require.Equal(t, int64(-1), sentThrough, "a set at another block size must not count for sentThrough")
	require.Zero(t, claims)

	claim, handled = engine.claimQ2Set(key, SZX1024, 0, message.NonConfirmable)
	require.False(t, handled)
	claim.end(nil)
	sentThrough, _ = state()
	require.Equal(t, int64(0), sentThrough, "a set at sentSZX counts for sentThrough")

	// sentSZX keeps a value that the request matches, SZX16 being the zero
	// value, so that only hasSentSZX drops it.
	engine.q2SendMu.Lock()
	transfer.sentSZX, transfer.hasSentSZX = SZX16, false
	engine.q2SendMu.Unlock()
	claim, handled = engine.claimQ2Set(key, SZX16, 1, message.NonConfirmable)
	require.True(t, handled, "a Continue before sentSZX is fixed must be dropped, whatever its block size")
	require.Nil(t, claim.finish)
}
