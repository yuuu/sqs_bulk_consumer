# frozen_string_literal: true

require_relative "sqs_bulk_consumer/version"
require_relative "sqs_bulk_consumer/configuration"
require_relative "sqs_bulk_consumer/message"
require_relative "sqs_bulk_consumer/batch"
require_relative "sqs_bulk_consumer/sqs_queue"
require_relative "sqs_bulk_consumer/collector"
require_relative "sqs_bulk_consumer/consumer"

module SqsBulkConsumer
  def self.monotonic_now
    Process.clock_gettime(Process::CLOCK_MONOTONIC)
  end
end
