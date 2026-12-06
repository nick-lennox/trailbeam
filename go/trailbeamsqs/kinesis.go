package trailbeamsqs

import (
	"regexp"

	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"go.opentelemetry.io/otel/attribute"
)

// Kinesis Data Streams (contract/span-contract-kinesis.md, schema version 4): one trailbeam put_record per entry
// of a PutRecord or PutRecords call (K3). The Lambda wrapper's spans are in kinesislambda.go. A record is keyed by
// its stream, shard and sequence number (K2). Its data is read only to count its bytes (capture is off in this
// module), and its partition key is never read (K6).

const (
	kinesisSchemaVersion = 4
	systemKinesis        = "aws.kinesis"
	spanPutRecord        = "trailbeam put_record"
	kindPutRecord        = "kinesis.put_record"
	kindKinesisReceive   = "kinesis.receive"
	kindKinesisOutcome   = "kinesis.outcome"
	noSequenceNumber     = "NoSequenceNumber" // an entry answered with neither a key nor an error code (K3)

	// maxPutEntries: a PutRecords call gets spans for its first 500 entries only, the most Kinesis takes in one
	// call (K3, QV-881).
	maxPutEntries = 500
)

// Kinesis API patterns (API_PutRecords.html, API_PutRecordsResultEntry.html), as the other packages check them.
var (
	streamPattern      = regexp.MustCompile(`^[a-zA-Z0-9_.-]{1,128}$`)
	streamArnPattern   = regexp.MustCompile(`^arn:aws[a-z-]*:kinesis:[a-z0-9-]{1,32}:[0-9]{12}:stream/([a-zA-Z0-9_.-]{1,128})$`)
	sequencePattern    = regexp.MustCompile(`^(?:0|[1-9][0-9]{0,128})$`)
	errorCodePattern   = regexp.MustCompile(`^[A-Za-z0-9_.:#-]{1,128}$`)
	validStreamOrShard = streamPattern.MatchString // a shard ID has the same pattern as a stream name
)

func validSequence(v string) bool { return sequencePattern.MatchString(v) }

// streamOfArn is the stream name of a stream ARN (arn:aws:kinesis:<region>:<account>:stream/<name>), or "".
func streamOfArn(arn string) string {
	m := streamArnPattern.FindStringSubmatch(arn)
	if m == nil {
		return ""
	}
	return m[1]
}

// recordID is messaging.message.id of a stream record: <ShardId>:<SequenceNumber>, a Lambda record's eventID.
func recordID(shardID, sequenceNumber string) string { return shardID + ":" + sequenceNumber }

// putStream is the stream of a request (K3): StreamName, else the name in StreamARN; the ARN only when it names
// that stream. ok is false when the request has neither valid: it gets no span.
func putStream(streamName, streamArn string) (name, arn string, ok bool) {
	arnName := streamOfArn(streamArn)
	if validStreamOrShard(streamName) {
		if streamName == arnName {
			return streamName, streamArn, true
		}
		return streamName, "", true
	}
	if arnName == "" {
		return "", "", false
	}
	return arnName, streamArn, true
}

// putSpanLimit is how many entries of a put request get spans (K3): the first 500, or only the first when a
// request of more failed as a whole, since its other spans would all say the same (QV-911).
func putSpanLimit(requestEntries int, callFailed bool) int {
	if callFailed && requestEntries > maxPutEntries {
		return 1
	}
	return maxPutEntries
}

// putEntry is one entry of a PutRecord(s) request: its data, nil when it has none. The partition key is not here:
// it is never read (K6).
type putEntry struct{ data []byte }

// putResult is one entry of a PutRecord(s) response.
type putResult struct{ shardID, sequenceNumber, errorCode string }

// putRecordAttrs are the attributes of one trailbeam put_record per entry (K3), in entry order. results is nil
// when the call failed as a whole with callError, and every entry with it. An entry Kinesis accepted carries its
// key; a failed one its error code and no key. An entry with no result gets no span. requestEntries is the number
// of entries in the request: only the first putSpanLimit get spans, and each then carries
// trailbeam.kinesis.entries_dropped.
func putRecordAttrs(batch bool, streamArn string, entries []putEntry, requestEntries int, results []putResult,
	callError string) [][]attribute.KeyValue {
	limit := putSpanLimit(requestEntries, results == nil)
	dropped := requestEntries - limit
	n := len(entries)
	if n > limit {
		n = limit
	}
	var out [][]attribute.KeyValue
	for i := 0; i < n; i++ {
		var r *putResult
		if results != nil {
			if i >= len(results) {
				continue
			}
			r = &results[i]
		}
		a := putString(nil, "trailbeam.kinesis.stream_arn", streamArn)
		if batch {
			a = append(a, attribute.Int64("trailbeam.kinesis.entry_index", int64(i)))
		}
		if dropped > 0 {
			a = append(a, attribute.Int64("trailbeam.kinesis.entries_dropped", int64(dropped)))
		}
		switch {
		case r == nil:
			a = append(a, attribute.String("trailbeam.result", "failed"))
			a = putString(a, "trailbeam.error_code", callError)
		case validStreamOrShard(r.shardID) && validSequence(r.sequenceNumber) && r.errorCode == "":
			a = append(a, attribute.String("trailbeam.result", "ok"),
				attribute.String("messaging.message.id", recordID(r.shardID, r.sequenceNumber)),
				attribute.String("trailbeam.kinesis.shard_id", r.shardID),
				attribute.String("trailbeam.kinesis.sequence_number", r.sequenceNumber))
		default:
			code := r.errorCode
			if !errorCodePattern.MatchString(code) {
				code = noSequenceNumber
			}
			a = append(a, attribute.String("trailbeam.result", "failed"), attribute.String("trailbeam.error_code", code))
		}
		if d := entries[i].data; d != nil {
			a = dataAttrs(a, len(d))
		}
		out = append(out, a)
	}
	return out
}

// dataAttrs: K6 with capture off, the only mode of this module: the data's size, never its contents.
func dataAttrs(a []attribute.KeyValue, size int) []attribute.KeyValue {
	return append(a, attribute.Int64("messaging.message.body.size", int64(size)),
		attribute.String("trailbeam.body.capture_status", "off"))
}

// onPutRecord emits the spans of a PutRecord or PutRecords call, accepted, partly failed or failed as a whole.
func onPutRecord(e emitter, params, result interface{}, err error) {
	code := callError(result, err)
	var (
		streamName, streamArn string
		entries               []putEntry
		requestEntries        int
		results               []putResult
		batch                 bool
	)
	switch p := params.(type) {
	case *kinesis.PutRecordInput:
		streamName, streamArn = str(p.StreamName), str(p.StreamARN)
		entries, requestEntries = []putEntry{{p.Data}}, 1
		if code == "" {
			res, _ := result.(*kinesis.PutRecordOutput)
			results = []putResult{{shardID: str(res.ShardId), sequenceNumber: str(res.SequenceNumber)}}
		}
	case *kinesis.PutRecordsInput:
		batch = true
		streamName, streamArn = str(p.StreamName), str(p.StreamARN)
		requestEntries = len(p.Records)
		// K3: only the entries that get spans are looked at.
		n := requestEntries
		if limit := putSpanLimit(requestEntries, code != ""); n > limit {
			n = limit
		}
		entries = make([]putEntry, n)
		for i := 0; i < n; i++ {
			entries[i] = putEntry{p.Records[i].Data}
		}
		if code == "" {
			res, _ := result.(*kinesis.PutRecordsOutput)
			got := res.Records
			if len(got) > maxPutEntries {
				got = got[:maxPutEntries]
			}
			results = make([]putResult, len(got))
			for i, r := range got {
				results[i] = putResult{str(r.ShardId), str(r.SequenceNumber), str(r.ErrorCode)}
			}
		}
	default:
		return
	}
	name, arn, ok := putStream(streamName, streamArn)
	if !ok {
		return
	}
	for _, a := range putRecordAttrs(batch, arn, entries, requestEntries, results, plainCode(code)) {
		e.r.emitSpan(spanData{
			name: spanPutRecord, kind: kindPutRecord, schema: kinesisSchemaVersion, system: systemKinesis,
			operationType: "send", operation: e.c.operation, source: "client", destination: name,
			issued: e.c.issued, returned: e.returned, start: e.c.start, end: e.end, parent: e.c.getParent(), attrs: a,
		})
	}
}
