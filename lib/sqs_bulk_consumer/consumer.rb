# frozen_string_literal: true

require "fileutils"
require "io/wait"

module SqsBulkConsumer
  # Repeats check, collect, handle, delete and wait until told to stop.
  class Consumer
    INITIAL_BACKOFF = 2
    SLOW_RATIO = 0.8
    SIGNALS = %w[TERM INT].freeze

    def initialize(**options)
      @config = Configuration.new(**options)
      @queue = SqsQueue.new(
        client: @config.client || Aws::SQS::Client.new,
        queue_url: @config.queue_url,
        visibility_timeout: @config.visibility_timeout,
        logger: @config.logger
      )
      @collector = Collector.new(queue: @queue, config: @config, stopping: -> { @stopping })
      @stopping = false
      # Queue#push from a trap does not wake a pop waiting on the same thread, so use a pipe.
      @wakeup_reader, @wakeup_writer = IO.pipe
      @failures = 0
    end

    def run
      with_signal_handlers { run_cycle until @stopping }
    end

    # Stops after finishing the batch in progress. Safe to call from a signal handler.
    def stop
      @stopping = true
      @wakeup_writer.write_nonblock(".", exception: false)
      nil
    end

    private

    def run_cycle
      touch_heartbeat
      @started_at = SqsBulkConsumer.monotonic_now
      error = attempt
      earliest = @started_at + @config.min_interval
      if error
        retry_in = next_backoff
        report_error(error, retry_in)
        earliest = [earliest, SqsBulkConsumer.monotonic_now + retry_in].max
      else
        @failures = 0
      end
      wait_until(earliest)
    end

    # Returns the error if the cycle failed.
    def attempt
      @config.ready_check&.call
      return if @stopping

      batch = @collector.collect
      return process(batch) if batch

      @config.on_idle&.call
      nil
    rescue StandardError => e
      e
    end

    def process(batch)
      age = newest_message_age(batch)
      @started_at = SqsBulkConsumer.monotonic_now
      error = call_handler(batch)
      finished_at = SqsBulkConsumer.monotonic_now
      duration = finished_at - @started_at
      warn_if_slow(finished_at - batch.received_at)

      acked = batch.acked_messages
      delete(acked)
      instrument("batch", received: batch.messages.size, acked: acked.size,
                          duration: duration, newest_message_age: age)
      error
    end

    def call_handler(batch)
      @config.handler.call(batch)
      nil
    rescue StandardError => e
      e
    end

    def delete(messages)
      return if messages.empty?

      failed = @queue.delete(messages)
      instrument("delete_failed", count: failed) if failed.positive?
    end

    # SQS hides a message from the moment it is received, so the time spent collecting counts too.
    def warn_if_slow(elapsed)
      limit = @config.visibility_timeout
      return if elapsed <= limit * SLOW_RATIO

      @config.logger.warn("[sqs_bulk_consumer] slow batch: #{elapsed.round(1)}s since the first receive " \
                          "(visibility_timeout: #{limit}s)")
      instrument("slow_batch", elapsed: elapsed, visibility_timeout: limit)
    end

    def newest_message_age(batch)
      newest = batch.messages.filter_map(&:sent_at).max
      newest && [Time.now - newest, 0.0].max
    end

    def report_error(error, retry_in)
      @config.logger.error("[sqs_bulk_consumer] #{error.class}: #{error.message} (retry in #{retry_in}s)")
      instrument("error", error: error, retry_in: retry_in)
    end

    # A failing instrumenter must not stop the loop.
    def instrument(event, payload)
      @config.instrumenter&.instrument("#{event}.sqs_bulk_consumer", payload)
    rescue StandardError => e
      @config.logger.warn("[sqs_bulk_consumer] instrumenter failed: #{e.class}: #{e.message}")
    end

    def touch_heartbeat
      FileUtils.touch(@config.heartbeat_file) if @config.heartbeat_file
    rescue SystemCallError => e
      @config.logger.warn("[sqs_bulk_consumer] heartbeat failed: #{e.message}")
    end

    def next_backoff
      delay = [INITIAL_BACKOFF * (2**[@failures, 30].min), @config.max_backoff].min
      @failures += 1
      delay
    end

    # Returns early when told to stop.
    def wait_until(time)
      until @stopping
        remaining = time - SqsBulkConsumer.monotonic_now
        break if remaining <= 0

        @wakeup_reader.wait_readable(remaining)
      end
    end

    def with_signal_handlers
      previous = SIGNALS.to_h { |signal| [signal, trap(signal) { stop }] }
      yield
    ensure
      previous&.each { |signal, handler| trap(signal, handler || "DEFAULT") }
    end
  end
end
