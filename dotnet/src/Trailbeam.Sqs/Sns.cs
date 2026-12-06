using System;
using System.Collections.Generic;
using System.Text.RegularExpressions;
using Amazon.SimpleNotificationService.Model;

namespace Trailbeam.Sqs
{
    /// <summary>
    /// SNS rules shared by the publish hook and the SNS-to-Lambda wrapper (contract sections 21 and 29), the same as
    /// the Python, Node.js and Java packages make them: the publish ID's injection (21.2) and the checks on an SNS
    /// message's fields (21.3, 29.1).
    /// </summary>
    internal static class Sns
    {
        internal const string SystemName = "aws.sns";
        internal const string PublishIdAttribute = "trailbeam.publish_id";
        internal const int MaxAttributes = 10;
        internal const int MaxMessageBytes = 262144; // the topics' default MaximumMessageSize

        /// <summary>A publish ID's name, <c>String</c> and a 36-character UUID: what one added ID costs (62 bytes).</summary>
        internal static readonly int InjectedBytes = PublishIdAttribute.Length + "String".Length + 36;

        internal const string SkipOff = "off";
        internal const string SkipJsonStructure = "json_structure";
        internal const string SkipAttributeLimit = "attribute_limit";
        internal const string SkipSizeLimit = "size_limit";

        internal const string EnvInject = "TRAILBEAM_SNS_INJECT";

        // [0-9], never \d (Unicode digits), and \z, never $ (which also matches before a final \n), as in the other packages.
        private const RegexOptions Ascii = RegexOptions.CultureInvariant;
        internal static readonly Regex MessageId = new Regex("^[A-Za-z0-9-]{1,100}\\z", Ascii);
        internal static readonly Regex SubscriptionId = new Regex("^[A-Za-z0-9-]{1,100}\\z", Ascii);
        internal static readonly Regex PublishId = new Regex("^[A-Za-z0-9-]{1,64}\\z", Ascii);
        internal static readonly Regex TopicArn = new Regex("^arn:[a-z0-9-]+:sns:[a-z0-9-]+:[0-9]{12}:[A-Za-z0-9_-]{1,256}(?:[.]fifo)?\\z", Ascii);

        /// <summary>Section 21.4: injection is on unless <c>TRAILBEAM_SNS_INJECT</c> is <c>off</c>, <c>false</c>, <c>0</c> or <c>no</c>.</summary>
        internal static bool InjectFromEnv(string? value)
        {
            switch (Capture.AsciiLower((value ?? string.Empty).Trim()))
            {
                case "off":
                case "false":
                case "0":
                case "no":
                    return false;
                default:
                    return true;
            }
        }

        /// <summary>The topic name: the last <c>:</c> field of a topic ARN.</summary>
        internal static string TopicName(string topicArn) => topicArn.Substring(topicArn.LastIndexOf(':') + 1);

        // -- the publish ID (section 21.2) ---------------------------------------------------------------------

        /// <summary>The fields of one message of a <c>Publish</c> or <c>PublishBatch</c> call that 21.2 reads.</summary>
        internal sealed class Entry
        {
            internal Entry(string? message, string? subject, string? messageStructure, Dictionary<string, MessageAttributeValue>? attributes)
            {
                Message = message;
                Subject = subject;
                MessageStructure = messageStructure;
                Attributes = attributes;
            }

            internal string? Message { get; }
            internal string? Subject { get; }
            internal string? MessageStructure { get; }
            internal Dictionary<string, MessageAttributeValue>? Attributes { get; }
        }

        /// <summary>
        /// Section 21.2: per entry of one call, the reason not to add a publish ID (<see cref="SkipOff"/> and the
        /// others), or null to add one. The whole call shares one size limit.
        /// </summary>
        internal static string?[] Decide(bool inject, IReadOnlyList<Entry> entries)
        {
            var reasons = new string?[entries.Count];
            int adding = 0;
            long total = 0;
            for (int i = 0; i < entries.Count; i++)
            {
                Entry e = entries[i];
                total += EntryBytes(e);
                int others = 0;
                if (e.Attributes != null)
                {
                    foreach (string name in e.Attributes.Keys)
                    {
                        if (name != PublishIdAttribute)
                        {
                            others++;
                        }
                    }
                }
                if (!inject)
                {
                    reasons[i] = SkipOff;
                }
                else if (Capture.AsciiLower(e.MessageStructure ?? string.Empty) == "json")
                {
                    reasons[i] = SkipJsonStructure;
                }
                else if (others + 1 > MaxAttributes)
                {
                    reasons[i] = SkipAttributeLimit;
                }
                else
                {
                    adding++;
                }
            }
            if (total + (long)InjectedBytes * adding > MaxMessageBytes)
            {
                for (int i = 0; i < reasons.Length; i++)
                {
                    reasons[i] = reasons[i] ?? SkipSizeLimit;
                }
            }
            return reasons;
        }

        /// <summary>
        /// What one message counts toward SNS's size limit, without a <c>trailbeam.publish_id</c>: <c>Message</c>,
        /// <c>Subject</c>, and each attribute's name, type and value, in UTF-8 bytes.
        /// </summary>
        internal static long EntryBytes(Entry e)
        {
            long n = Utf8(e.Message) + Utf8(e.Subject);
            if (e.Attributes != null)
            {
                foreach (var a in e.Attributes)
                {
                    if (a.Key == PublishIdAttribute)
                    {
                        continue;
                    }
                    n += Utf8(a.Key);
                    if (a.Value != null)
                    {
                        n += Utf8(a.Value.DataType) + Utf8(a.Value.StringValue) + (a.Value.BinaryValue?.Length ?? 0);
                    }
                }
            }
            return n;
        }

        private static long Utf8(string? s) => string.IsNullOrEmpty(s) ? 0 : Capture.Utf8Length(s!);

        /// <summary>
        /// A copy of <paramref name="attributes"/> with a new publish ID (replacing one a republished message carried);
        /// the caller's dictionary and values are not changed. Returns the ID.
        /// </summary>
        internal static Dictionary<string, MessageAttributeValue> WithPublishId(Dictionary<string, MessageAttributeValue>? attributes, out string id)
        {
            var copy = attributes == null
                ? new Dictionary<string, MessageAttributeValue>(StringComparer.Ordinal)
                : new Dictionary<string, MessageAttributeValue>(attributes, attributes.Comparer);
            id = Guid.NewGuid().ToString(); // lower-case "D" format: a UUID v4
            copy[PublishIdAttribute] = new MessageAttributeValue { DataType = "String", StringValue = id };
            return copy;
        }

        // -- an SNS message delivered to a Lambda function (section 29.1) --------------------------------------

        /// <summary>
        /// Section 29.1 (QV-845): <paramref name="value"/> when it is <c>&lt;topic ARN&gt;:&lt;ID&gt;</c> with an ID of 1
        /// to 100 letters, digits and <c>-</c> (SNS's are UUIDs), else null, so that no unbounded or control-character
        /// value is exported. <paramref name="topicArn"/> is the record's valid <c>Sns.TopicArn</c>.
        /// </summary>
        internal static string? SubscriptionArn(string? value, string topicArn)
        {
            if (value == null || value.Length <= topicArn.Length + 1 || !value.StartsWith(topicArn + ":", StringComparison.Ordinal))
            {
                return null;
            }
            return SubscriptionId.IsMatch(value.Substring(topicArn.Length + 1)) ? value : null;
        }

        /// <summary>A record's <c>trailbeam.publish_id</c>: a <c>String</c> attribute of 1 to 64 letters, digits or <c>-</c> (21.3, 29.1).</summary>
        internal static string? PublishIdOf(string? type, string? value) =>
            type == "String" && value != null && PublishId.IsMatch(value) ? value : null;

        /// <summary>
        /// <c>Sns.Timestamp</c> as epoch milliseconds, or null. The Lambda serializer has parsed the record's ISO 8601
        /// text already; a missing one is <see cref="DateTime.MinValue"/>, and 21.3 reads only times from 1970 on.
        /// 21.3 takes only a UTC time written with <c>Z</c>: the serializer marks those <see cref="DateTimeKind.Utc"/>,
        /// one with an offset (even <c>+00:00</c>) <see cref="DateTimeKind.Local"/>, and one with no zone
        /// <see cref="DateTimeKind.Unspecified"/>, so only the first is read (QV-949). Sub-millisecond digits are cut,
        /// not rounded.
        /// </summary>
        internal static long? TimestampMs(DateTime timestamp)
        {
            if (timestamp.Kind != DateTimeKind.Utc)
            {
                return null;
            }
            long ticks = timestamp.Ticks - UnixEpochTicks;
            return ticks < 0 ? (long?)null : ticks / TimeSpan.TicksPerMillisecond;
        }

        private static readonly long UnixEpochTicks = new DateTime(1970, 1, 1, 0, 0, 0, DateTimeKind.Utc).Ticks;
    }
}
