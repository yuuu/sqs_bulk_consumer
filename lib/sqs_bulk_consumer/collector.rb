# frozen_string_literal: true

module SqsBulkConsumer
  # Keeps receiving until the count, size or time limit is reached.
  class Collector
    def initialize(queue:, config:, stopping:)
      @queue = queue
      @config = config
      @stopping = stopping
    end

    # Returns nil when the queue is empty.
    def collect
      messages = @queue.receive(max: @config.batch_size, wait: @config.wait_time)
      return if messages.empty?

      received_at = SqsBulkConsumer.monotonic_now
      deadline = received_at + @config.window
      until full?(messages) || @stopping.call
        remaining = deadline - SqsBulkConsumer.monotonic_now
        break if remaining <= 0

        # SQS takes whole seconds. Round down so that we never exceed the window.
        wait = [remaining.floor, @config.wait_time].min
        received = receive_more(messages, wait)
        break if received.nil? || (received.empty? && wait.zero?)

        messages.concat(received)
      end
      Batch.new(messages, received_at: received_at)
    end

    private

    def full?(messages)
      messages.size >= @config.batch_size || messages.sum { |m| m.body.bytesize } >= @config.max_batch_bytes
    end

    # If a later receive fails, still process the messages already received.
    def receive_more(messages, wait)
      @queue.receive(max: @config.batch_size - messages.size, wait: wait)
    rescue StandardError => e
      @config.logger.warn("[sqs_bulk_consumer] receive failed, processing #{messages.size} messages: " \
                          "#{e.class}: #{e.message}")
      nil
    end
  end
end
