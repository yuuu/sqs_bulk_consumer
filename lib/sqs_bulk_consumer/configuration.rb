# frozen_string_literal: true

require "logger"

module SqsBulkConsumer
  class ConfigurationError < ArgumentError; end

  # Holds the settings and validates them at startup.
  class Configuration
    DEFAULTS = {
      client: nil,
      batch_size: 500,
      max_batch_bytes: 20 * 1024 * 1024,
      window: 2,
      min_interval: 0.5,
      wait_time: 20,
      visibility_timeout: 120,
      max_backoff: 30,
      ready_check: nil,
      on_idle: nil,
      heartbeat_file: nil,
      instrumenter: nil,
      logger: nil
    }.freeze

    attr_reader :queue_url, :handler, *DEFAULTS.keys

    def initialize(queue_url:, handler:, **options)
      unknown = options.keys - DEFAULTS.keys
      raise ArgumentError, "unknown keywords: #{unknown.join(", ")}" if unknown.any?

      @queue_url = queue_url
      @handler = handler
      DEFAULTS.merge(options).each { |name, value| instance_variable_set(:"@#{name}", value) }
      @logger ||= Logger.new($stdout)
      validate!
    end

    private

    def validate!
      validate_queue_url
      check(handler.respond_to?(:call), "handler must respond to call(batch)")
      validate_numbers
      %i[ready_check on_idle].each do |name|
        hook = public_send(name)
        check(hook.nil? || hook.respond_to?(:call), "#{name} must respond to call")
      end
      check(instrumenter.nil? || instrumenter.respond_to?(:instrument),
            "instrumenter must respond to instrument(name, payload)")
    end

    def validate_queue_url
      check(queue_url.is_a?(String) && !queue_url.strip.empty?, "queue_url is required")
      check(!queue_url.end_with?(".fifo"), "FIFO queues are not supported")
    end

    def validate_numbers
      integer(:batch_size, 1..)
      integer(:max_batch_bytes, 1..)
      integer(:wait_time, 0..20)            # SQS limit
      integer(:visibility_timeout, 1..43_200) # SQS limit (12 hours)
      number(:window, 0..)
      number(:min_interval, 0..)
      number(:max_backoff, 0..)
      check(window <= visibility_timeout / 2.0,
            "window (#{window}s) must not exceed half of visibility_timeout (#{visibility_timeout}s)")
    end

    def integer(name, range)
      value = public_send(name)
      check(value.is_a?(Integer) && range.cover?(value), "#{name} must be an integer in #{range}: #{value.inspect}")
    end

    def number(name, range)
      value = public_send(name)
      check(value.respond_to?(:to_f) && !value.is_a?(String) && !value.nil? && range.cover?(value),
            "#{name} must be a number in #{range}: #{value.inspect}")
    end

    def check(condition, message)
      raise ConfigurationError, message unless condition
    end
  end
end
