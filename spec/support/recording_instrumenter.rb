# frozen_string_literal: true

class RecordingInstrumenter
  def initialize = @events = []
  def instrument(name, payload) = @events << [name, payload]
  def named(name) = @events.select { |n, _| n == "#{name}.sqs_bulk_consumer" }.map(&:last)
end
