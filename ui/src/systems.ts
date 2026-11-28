/*
  Which messaging system a message is on (QV-308), read from its key as the server writes it
  (server/src/trailbeam/server/systems.py, contract/span-contract-amqp.md A6): an SQS message's key is its message
  ID as SQS gave it; any other system's is `~<system>~<message ID>`, such as `~rabbitmq~order-17`. So an SQS
  message and a RabbitMQ message whose application set the same ID text are two messages, and every page can tell
  which system a message is on from its key alone, with nothing else from the server.

  An SNS message delivered straight to a Lambda function (contract revision 3.8, section 29) is one subscription's
  delivery, `~aws.sns~<subscription ID>:<MessageId>` (else `~aws.sns~<topic ARN>:<function>:<MessageId>`): SNS gives
  every function on a topic the same MessageId, so each function's delivery is a message of its own (QV-844). It is
  on no queue, and it is shown by its MessageId, the part after the key's last `:`.
  A Kinesis Data Streams record (span-contract-kinesis.md K7) is `~aws.kinesis~<stream>:<shardId>:<sequenceNumber>`:
  on no queue either.

  The names are each system's own: "Amazon SQS", "Amazon SNS", "Amazon Kinesis" and "RabbitMQ". Pure: no React, so a server module can import it.
*/

export type MessagingSystem = "aws.sqs" | "rabbitmq" | "aws.sns" | "aws.kinesis";

export const SQS: MessagingSystem = "aws.sqs";
export const RABBITMQ: MessagingSystem = "rabbitmq";
export const SNS: MessagingSystem = "aws.sns";
export const KINESIS: MessagingSystem = "aws.kinesis";

const MARK = "~";
const NAMED: readonly MessagingSystem[] = [RABBITMQ, SQS, SNS, KINESIS];

/** Each system's name, as a badge and a sentence write it. */
export const SYSTEM_NAME: Record<MessagingSystem, string> = { "aws.sqs": "Amazon SQS", rabbitmq: "RabbitMQ", "aws.sns": "Amazon SNS", "aws.kinesis": "Amazon Kinesis" };

/** A system's badge note: what the badge says about where the message's steps come from. */
export const SYSTEM_NOTE: Record<MessagingSystem, string> = {
  "aws.sqs": "An Amazon SQS message. Its steps are SQS calls: SendMessage, ReceiveMessage, DeleteMessage.",
  rabbitmq: "A RabbitMQ message. Its steps are AMQP 0-9-1 methods: basic.publish, basic.deliver, basic.ack. Each queue an exchange routed it to holds its own copy.",
  "aws.sns": "An Amazon SNS message that a topic delivered straight to a Lambda function, with no queue in between. Its steps are the publish, each attempt Lambda made, and the handler's outcome.",
  "aws.kinesis": "A record on an Amazon Kinesis data stream, read by a Lambda function. Its steps are the PutRecord or PutRecords call that wrote it, each time Lambda delivered it to the function, and the handler's outcome. Its ID is the stream, the shard and the sequence number.",
};

/** (system, message ID) of a message key, as systems.split reads it. A key it could not have written is an SQS ID. */
export function splitKey(key: string): [MessagingSystem, string] {
  if (key.startsWith(MARK)) {
    const rest = key.slice(1);
    const at = rest.indexOf(MARK);
    if (at > 0) {
      const system = rest.slice(0, at) as MessagingSystem;
      const id = rest.slice(at + 1);
      if (NAMED.includes(system) && id) return [system, id];
    }
  }
  return [SQS, key];
}

/** The system a message key is on. */
export const systemOf = (key: string | null | undefined): MessagingSystem => (key ? splitKey(key)[0] : SQS);

/** The message ID as its application or AWS set it: a key without its system mark, and an SNS delivery's MessageId. */
export const shownId = (key: string) => {
  const [system, id] = splitKey(key);
  return system === SNS ? id.slice(id.lastIndexOf(":") + 1) : id;
};

/** The system a queue is on, from its URL or flow key: a RabbitMQ queue's is amqp://<host>/<vhost>/<queue> (contract A3). */
export const systemOfQueueUrl = (url: string | null | undefined): MessagingSystem => (url && /^amqps?:\/\//i.test(url) ? RABBITMQ : SQS);

/** Whether a message (a timeline or a list row) is a RabbitMQ message: its `system`, else its key. */
export const isRabbitMq = (m: { message_id?: string | null; system?: string | null }) =>
  m.system === RABBITMQ || systemOf(m.message_id) === RABBITMQ;

/** Whether a message is an SNS message delivered straight to a Lambda function (contract section 29): on no queue. */
export const isSnsDelivery = (m: { message_id?: string | null; system?: string | null }) =>
  m.system === SNS || systemOf(m.message_id) === SNS;

/** Whether a message is a Kinesis Data Streams record (span-contract-kinesis.md K7): on no queue, one shard of a stream. */
export const isKinesisRecord = (m: { message_id?: string | null; system?: string | null }) =>
  m.system === KINESIS || systemOf(m.message_id) === KINESIS;
