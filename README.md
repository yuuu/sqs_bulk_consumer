# sqs_bulk_consumer

A Ruby gem that collects hundreds of messages from an SQS standard queue and hands them to a single handler call.
Only the messages you process successfully are deleted from the queue.

If you process messages one at a time, or up to 10 at a time,
[Shoryuken](https://github.com/ruby-shoryuken/shoryuken) is a better fit.

## Installation

```ruby
gem "sqs_bulk_consumer"
```

## Usage

```ruby
class TelemetryHandler
  def call(batch)
    Telemetry.insert_all(batch.messages.map { |m| JSON.parse(m.body) })
    batch.ack_all
  end
end

SqsBulkConsumer::Consumer.new(
  queue_url: ENV.fetch("INGEST_QUEUE_URL"),
  handler: TelemetryHandler.new,
  ready_check: -> { ActiveRecord::Base.connection.select_value("SELECT 1") }
).run
```

- Call `ack` only after the data is safely stored. SQS redelivers any message you do not `ack`.
- The same message can arrive more than once. Write handlers that give the same result however many times they run.
- `run` continues until the process receives `TERM` or `INT`, or `stop` is called. It finishes the batch in progress before it stops.

### Handling invalid data

```ruby
rejected = batch.ack_each_slice(on: [InvalidRecordError]) do |messages|
  save_all(messages)
end
```

When the block raises one of the `on` errors, the messages are split in half and retried.
The return value is an array of the messages that failed.
Make the block all-or-nothing, for example with a transaction, so that a failure leaves no partial result.
List only errors caused by the data in `on`.

### Batch

| Method | Behavior |
| --- | --- |
| `messages` | The received messages. Each has `id`, `body`, `attributes` (SQS system attributes) and `receive_count` |
| `ack(messages)` | Marks the given messages for deletion |
| `ack_all` | Marks every message for deletion |
| `ack_each_slice(on:) { \|messages\| ... }` | Processes the messages, splitting on failure, and marks the successful ones for deletion |

## Configuration

| Option | Default | Description |
| --- | --- | --- |
| `queue_url` | required | Queue URL. FIFO queues are not supported |
| `handler` | required | An object that responds to `call(batch)` |
| `client` | created automatically | `Aws::SQS::Client` |
| `batch_size` | 500 | Maximum number of messages in a batch |
| `max_batch_bytes` | 20 MB (20 × 1024 × 1024) | Total body size. Collecting stops once it is reached |
| `window` | 2 seconds | How long to keep collecting after the first message arrives. At most half of `visibility_timeout` |
| `min_interval` | 0.5 seconds | Minimum time between the starts of two handler calls |
| `wait_time` | 20 seconds | How long to wait when the queue is empty (an integer, at most 20) |
| `visibility_timeout` | 120 seconds | How long received messages stay hidden from other processes |
| `max_backoff` | 30 seconds | Maximum wait after repeated failures |
| `ready_check` | none | Called before receiving. If it raises, nothing is received |
| `on_idle` | none | Called when the queue was empty |
| `heartbeat_file` | none | A file touched on every cycle |
| `instrumenter` | none | An object that responds to `instrument(name, payload)` |
| `logger` | standard output | A `Logger`-compatible object |

The consumer needs the `sqs:ReceiveMessage` and `sqs:DeleteMessage` IAM permissions.
Configure the dead-letter queue on the SQS queue itself.
On ECS, set `stopTimeout` longer than `wait_time` plus the time your handler takes.

## Monitoring

Pass `ActiveSupport::Notifications` as the `instrumenter` to subscribe to these events. Times are in seconds.

| Event | Payload |
| --- | --- |
| `batch.sqs_bulk_consumer` | `received`, `acked`, `duration`, `newest_message_age` |
| `error.sqs_bulk_consumer` | `error`, `retry_in` |
| `delete_failed.sqs_bulk_consumer` | `count` |
| `slow_batch.sqs_bulk_consumer` | `elapsed`, `visibility_timeout` |

`slow_batch` is sent when more than 80% of `visibility_timeout` has passed between receiving the first message
and the end of the handler call. Past 100%, SQS redelivers messages that are still being processed.
Shorten `window`, lower `batch_size` or raise `visibility_timeout`.

## Development

Requires Ruby 3.2 or later.

```sh
bundle install
bundle exec rake spec

docker compose up -d   # ElasticMQ
bundle exec rake spec:integration
```

If port 9324 is in use, start ElasticMQ with `ELASTICMQ_PORT=9334 docker compose up -d`
and run the specs with `SQS_ENDPOINT=http://127.0.0.1:9334`.

## Releasing

Releases go to RubyGems.org through trusted publishing (`.github/workflows/release.yml`; no API key is stored).

1. Bump `SqsBulkConsumer::VERSION` in `lib/sqs_bulk_consumer/version.rb` and push it to `main`.
2. Run the **Release** workflow from the Actions tab. It runs the specs, tags `v<version>`, pushes the tag and publishes the gem.

## License

[MIT](LICENSE)
