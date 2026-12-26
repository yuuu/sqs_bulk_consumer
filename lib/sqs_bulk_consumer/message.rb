# frozen_string_literal: true

module SqsBulkConsumer
  # A received message. `attributes` holds the SQS system attributes, such as SentTimestamp.
  class Message
    attr_reader :id, :body, :attributes, :receipt_handle

    def initialize(id:, body:, receipt_handle:, attributes: {})
      @id = id
      @body = body
      @receipt_handle = receipt_handle
      @attributes = attributes
    end

    def receive_count
      attributes["ApproximateReceiveCount"].to_i
    end

    def sent_at
      timestamp = attributes["SentTimestamp"]
      timestamp && Time.at(0, timestamp.to_i, :millisecond)
    end
  end
end
