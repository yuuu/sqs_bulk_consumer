# frozen_string_literal: true

RSpec.shared_context "with a consumer" do
  let(:log) { StringIO.new }
  let(:events) { RecordingInstrumenter.new }
  let(:ack_all) { :ack_all.to_proc }

  def build_consumer(client, handler, **options)
    SqsBulkConsumer::Consumer.new(
      queue_url: "https://sqs.example/1/q", handler: handler, client: client, instrumenter: events,
      logger: Logger.new(log), window: 0.2, wait_time: 0, min_interval: 0.01, max_backoff: 0.01, **options
    )
  end

  # Runs the consumer until the condition holds, then stops it.
  def run_until(consumer, timeout: 5)
    thread = Thread.new { consumer.run }
    thread.report_on_exception = false
    Timeout.timeout(timeout) { sleep 0.002 until yield || !thread.alive? }
  ensure
    consumer.stop
    raise "consumer did not stop" unless thread.join(timeout)
  end
end
