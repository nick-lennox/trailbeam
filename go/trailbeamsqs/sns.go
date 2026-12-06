package trailbeamsqs

import (
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	snstypes "github.com/aws/aws-sdk-go-v2/service/sns/types"
	"go.opentelemetry.io/otel/attribute"
)

// SNS publishes (contract revision 3.4, section 21): one trailbeam publish per message SNS accepted, and a
// trailbeam.publish_id message attribute on each message, so a raw-delivery receive can be joined to it.

const (
	kindSNSPublish = "sns.publish"

	publishIDAttribute   = "trailbeam.publish_id"
	snsMaxAttributes     = 10
	snsMaxMessageBytes   = 262144                                       // a topic's default MaximumMessageSize
	injectedBytes        = len(publishIDAttribute) + len("String") + 36 // name, type and a UUID: 62
	skipOff              = "off"
	skipJSONStructure    = "json_structure"
	skipAttributeLimit   = "attribute_limit"
	skipSizeLimit        = "size_limit"
	attrPublishID        = "trailbeam.sns.publish_id"
	attrPublishIDSkipped = "trailbeam.sns.publish_id_skipped"
)

// publishEntry is what section 21.2 reads of one Publish, or of one PublishBatch entry.
type publishEntry struct {
	message, subject, structure *string
	attributes                  map[string]snstypes.MessageAttributeValue
}

// injection is section 21.2's decision for one entry: the publish ID added, or why none was.
type injection struct{ id, skipped string }

func (i injection) attrs(a []attribute.KeyValue) []attribute.KeyValue {
	a = putString(a, attrPublishID, i.id)
	return putString(a, attrPublishIDSkipped, i.skipped)
}

// planInjection decides, for the entries of one Publish (one entry) or PublishBatch call, which get a
// trailbeam.publish_id (section 21.2). newID gives each a fresh ID.
func planInjection(enabled bool, entries []publishEntry, newID func() string) []injection {
	out := make([]injection, len(entries))
	total, adding := 0, 0
	for i, e := range entries {
		others := 0
		for name, a := range e.attributes {
			if name == publishIDAttribute {
				continue // replaced, so not counted
			}
			others++
			total += len(name) + len(aws.ToString(a.DataType)) + len(aws.ToString(a.StringValue)) + len(a.BinaryValue)
		}
		total += len(aws.ToString(e.message)) + len(aws.ToString(e.subject))
		switch {
		case !enabled:
			out[i].skipped = skipOff
		case strings.EqualFold(aws.ToString(e.structure), "json"):
			out[i].skipped = skipJSONStructure
		case others+1 > snsMaxAttributes:
			out[i].skipped = skipAttributeLimit
		default:
			adding++
		}
	}
	// The whole call counts toward one size limit (PublishBatch: "the sum of the individual lengths").
	tooBig := total+injectedBytes*adding > snsMaxMessageBytes
	for i := range out {
		if out[i].skipped != "" {
			continue
		}
		if tooBig {
			out[i].skipped = skipSizeLimit
		} else {
			out[i].id = newID()
		}
	}
	return out
}

// withPublishID is a copy of attrs with trailbeam.publish_id set to id. attrs itself is not changed.
func withPublishID(attrs map[string]snstypes.MessageAttributeValue, id string) map[string]snstypes.MessageAttributeValue {
	out := make(map[string]snstypes.MessageAttributeValue, len(attrs)+1)
	for k, v := range attrs {
		out[k] = v
	}
	out[publishIDAttribute] = snstypes.MessageAttributeValue{DataType: aws.String("String"), StringValue: aws.String(id)}
	return out
}

// injectPublishIDs returns a copy of a Publish or PublishBatch input with the publish IDs added, and the
// decision per entry. The caller's input, entries and attribute maps are never modified.
func injectPublishIDs(enabled bool, params interface{}) (interface{}, []injection) {
	switch p := params.(type) {
	case *sns.PublishInput:
		plan := planInjection(enabled, []publishEntry{{p.Message, p.Subject, p.MessageStructure, p.MessageAttributes}}, newUUID)
		if plan[0].id == "" {
			return params, plan
		}
		cp := *p
		cp.MessageAttributes = withPublishID(p.MessageAttributes, plan[0].id)
		return &cp, plan
	case *sns.PublishBatchInput:
		entries := make([]publishEntry, len(p.PublishBatchRequestEntries))
		for i, e := range p.PublishBatchRequestEntries {
			entries[i] = publishEntry{e.Message, e.Subject, e.MessageStructure, e.MessageAttributes}
		}
		plan := planInjection(enabled, entries, newUUID)
		changed := false
		out := make([]snstypes.PublishBatchRequestEntry, len(p.PublishBatchRequestEntries))
		for i, e := range p.PublishBatchRequestEntries {
			out[i] = e
			if plan[i].id != "" {
				out[i].MessageAttributes = withPublishID(e.MessageAttributes, plan[i].id)
				changed = true
			}
		}
		if !changed {
			return params, plan
		}
		cp := *p
		cp.PublishBatchRequestEntries = out
		return &cp, plan
	}
	return params, nil
}

// topicName is the last : field of a topic ARN.
func topicName(arn string) string { return arn[strings.LastIndex(arn, ":")+1:] }

// publishSpan emits one trailbeam publish (section 21.1).
func (e emitter) publish(topicArn string, attrs []attribute.KeyValue) {
	e.r.emitSpan(spanData{
		name: spanPublish, kind: kindSNSPublish, system: systemSNS, operationType: "send", operation: e.c.operation,
		source: "client", destination: topicName(topicArn), issued: e.c.issued, returned: e.returned,
		start: e.c.start, end: e.end, parent: e.c.getParent(),
		attrs: append([]attribute.KeyValue{attribute.String("aws.sns.topic.arn", topicArn)}, attrs...),
	})
}

// publishAttrs are a publish span's attributes from its request entry and its response.
func publishAttrs(messageID string, e publishEntry, groupID, sequenceNumber string, inj injection) []attribute.KeyValue {
	a := []attribute.KeyValue{attribute.String("messaging.message.id", messageID)}
	a = inj.attrs(a)
	// With MessageStructure json, Message holds one text per protocol: not the size any queue receives.
	if !strings.EqualFold(aws.ToString(e.structure), "json") && e.message != nil {
		a = append(a, attribute.Int64("messaging.message.body.size", int64(len(*e.message))))
	}
	return fifo(a, groupID, sequenceNumber)
}

func onPublish(e emitter, p *sns.PublishInput, res *sns.PublishOutput) {
	id := str(res.MessageId)
	if id == "" {
		return
	}
	var inj injection
	if len(e.c.injected) == 1 {
		inj = e.c.injected[0]
	}
	entry := publishEntry{p.Message, p.Subject, p.MessageStructure, nil}
	e.publish(str(p.TopicArn), publishAttrs(id, entry, str(p.MessageGroupId), str(res.SequenceNumber), inj))
}

func onPublishBatch(e emitter, p *sns.PublishBatchInput, res *sns.PublishBatchOutput) {
	type sent struct {
		entry snstypes.PublishBatchRequestEntry
		inj   injection
	}
	byID := map[string]sent{}
	for i, x := range p.PublishBatchRequestEntries {
		s := sent{entry: x}
		if i < len(e.c.injected) {
			s.inj = e.c.injected[i]
		}
		byID[str(x.Id)] = s
	}
	// Only entries SNS accepted: a failed entry has no span (section 21.1).
	for _, ok := range res.Successful {
		id := str(ok.MessageId)
		if id == "" {
			continue
		}
		s := byID[str(ok.Id)] // matched to the request entry (and its publish ID) with the same Id
		x := s.entry
		a := publishAttrs(id, publishEntry{x.Message, x.Subject, x.MessageStructure, nil}, str(x.MessageGroupId),
			str(ok.SequenceNumber), s.inj)
		a = putString(a, "trailbeam.batch_entry_id", str(ok.Id))
		e.publish(str(p.TopicArn), a)
	}
}
