# frozen_string_literal: true

module SqsBulkConsumer
  # The messages passed to the handler. Only acked messages are deleted.
  class Batch
    attr_reader :messages, :received_at

    # received_at is the monotonic time at which the first message was received.
    def initialize(messages, received_at: SqsBulkConsumer.monotonic_now)
      @messages = messages.dup.freeze
      @received_at = received_at
      @members = Set.new.compare_by_identity.merge(@messages)
      @acked = Set.new.compare_by_identity
    end

    def ack(messages)
      targets = messages.is_a?(Message) ? [messages] : messages.to_a
      raise ArgumentError, "message does not belong to this batch" unless targets.all? { |m| @members.include?(m) }

      @acked.merge(targets)
      nil
    end

    def ack_all
      ack(messages)
    end

    def acked_messages
      messages.select { |m| @acked.include?(m) }
    end

    # Splits the messages in half and retries when an `on` error is raised. Returns the messages that failed on their own.
    # Any other error propagates; messages acked before it stay acked.
    def ack_each_slice(on:, &block)
      raise ArgumentError, "block is required" unless block

      errors = Array(on)
      raise ArgumentError, "on must not be empty" if errors.empty?

      process_slice(messages.reject { |m| @acked.include?(m) }, errors, &block)
    end

    private

    def process_slice(slice, errors, &block)
      return [] if slice.empty?

      begin
        block.call(slice)
      rescue *errors
        return slice if slice.one?
      else
        ack(slice)
        return []
      end

      slice.each_slice((slice.size / 2.0).ceil).flat_map { |half| process_slice(half, errors, &block) }
    end
  end
end
