# frozen_string_literal: true

require "aws-sdk-sqs"

module SqsBulkConsumer
  # Handles the SQS limit of 10 messages per request.
  class SqsQueue
    MAX_PER_REQUEST = 10

    def initialize(client:, queue_url:, visibility_timeout:, logger:)
      @client = client
      @queue_url = queue_url
      @visibility_timeout = visibility_timeout
      @logger = logger
    end

    def receive(max:, wait:)
      response = @client.receive_message(
        queue_url: @queue_url,
        max_number_of_messages: [max, MAX_PER_REQUEST].min,
        wait_time_seconds: wait,
        visibility_timeout: @visibility_timeout,
        message_system_attribute_names: ["All"]
      )
      (response.messages || []).map do |m|
        Message.new(id: m.message_id, body: m.body, receipt_handle: m.receipt_handle, attributes: m.attributes || {})
      end
    end

    # Returns the number of messages that could not be deleted. Never raises.
    def delete(messages)
      failed = 0
      messages.each_slice(MAX_PER_REQUEST).with_index do |slice, index|
        failed += delete_slice(slice)
      rescue Seahorse::Client::NetworkingError => e
        # While SQS is unreachable, trying the rest would only prolong the wait.
        @logger.warn("[sqs_bulk_consumer] delete failed: #{e.class}: #{e.message}")
        return failed + messages.size - (index * MAX_PER_REQUEST)
      rescue StandardError => e
        @logger.warn("[sqs_bulk_consumer] delete failed: #{e.class}: #{e.message}")
        failed += slice.size
      end
      failed
    end

    private

    def delete_slice(slice)
      # The same message ID can arrive twice, so identify entries by position.
      entries = slice.each_with_index.map { |m, i| { id: i.to_s, receipt_handle: m.receipt_handle } }
      failures = @client.delete_message_batch(queue_url: @queue_url, entries: entries).failed || []
      failures.each do |f|
        @logger.warn("[sqs_bulk_consumer] delete failed: message_id=#{slice[f.id.to_i].id} #{f.code}: #{f.message}")
      end
      failures.size
    end
  end
end
