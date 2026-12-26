# frozen_string_literal: true

# Stands in for SQS. Received messages stay hidden and are never redelivered.
class FakeClient
  Response = Struct.new(:messages, :failed)
  Raw = Struct.new(:message_id, :body, :receipt_handle, :attributes)
  Failure = Struct.new(:id, :code, :message)

  attr_reader :receive_requests, :delete_requests, :deleted, :visible
  attr_accessor :on_receive, :on_delete

  def initialize(bodies = [])
    @visible = bodies.each_with_index.map do |body, i|
      Raw.new("id-#{i}", body, "receipt-#{i}",
              { "ApproximateReceiveCount" => "1", "SentTimestamp" => ((Time.now.to_f - 5) * 1000).to_i.to_s })
    end
    @receive_requests = []
    @delete_requests = []
    @deleted = []
    @lock = Mutex.new
  end

  def receive_message(**params)
    @receive_requests << params
    @on_receive&.call(@receive_requests.size)
    sleep 0.001
    Response.new(@visible.shift(params[:max_number_of_messages]), nil)
  end

  def delete_message_batch(entries:, **)
    number = @lock.synchronize { (@delete_requests << entries).size }
    failed = @on_delete&.call(entries, number) || []
    failed_ids = failed.map(&:id)
    @deleted.concat(entries.reject { |e| failed_ids.include?(e[:id]) }.map { |e| e[:receipt_handle] })
    Response.new(nil, failed)
  end
end
