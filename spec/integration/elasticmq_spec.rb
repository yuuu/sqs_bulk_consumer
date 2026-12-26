# frozen_string_literal: true

require "json"
require "securerandom"

# Exercises the real SDK against an SQS-compatible server.
RSpec.describe "ElasticMQ" do
  include_context "with a consumer"

  let(:endpoint) { ENV.fetch("SQS_ENDPOINT", "http://127.0.0.1:9324") }
  let(:client) do
    Aws::SQS::Client.new(endpoint: endpoint, region: "elasticmq", access_key_id: "x", secret_access_key: "x")
  end
  let(:urls) { [] }

  after { urls.each { |url| client.delete_queue(queue_url: url) } }

  def create_queue(attributes = {})
    url = client.create_queue(queue_name: "test-#{SecureRandom.hex(6)}", attributes: attributes).queue_url
    # ElasticMQ returns URLs with its in-container port, so point them at the real endpoint.
    url = URI.join(endpoint, URI(url).path).to_s
    urls << url
    url
  end

  def enqueue(url, bodies)
    bodies.each_slice(10) do |slice|
      entries = slice.each_with_index.map { |body, i| { id: i.to_s, message_body: body } }
      expect(client.send_message_batch(queue_url: url, entries: entries).failed.to_a).to be_empty
    end
  end

  def count(url)
    names = %w[ApproximateNumberOfMessages ApproximateNumberOfMessagesNotVisible]
    client.get_queue_attributes(queue_url: url, attribute_names: names).attributes.values.sum(&:to_i)
  end

  it "processes and deletes 500 messages in bulk" do
    url = create_queue
    bodies = Array.new(500) { |i| "message-#{i}" }
    enqueue(url, bodies)
    batches = []
    subject = build_consumer(client, ->(b) { batches << b.messages; b.ack_all }, queue_url: url, window: 2, wait_time: 1)
    run_until(subject, timeout: 20) { batches.sum(&:size) >= 500 }

    expect(batches.flatten.map(&:body)).to match_array(bodies)
    expect(batches.first.size).to be > 10
    expect(count(url)).to eq 0
    expect(batches.first.first.receive_count).to eq 1
    expect(events.named("batch").first[:newest_message_age]).to be < 30
  end

  it "saves the valid messages and moves the invalid one to the dead-letter queue" do
    invalid = Class.new(StandardError)
    dlq = create_queue
    arn = client.get_queue_attributes(queue_url: dlq, attribute_names: ["QueueArn"]).attributes["QueueArn"]
    url = create_queue("RedrivePolicy" => { deadLetterTargetArn: arn, maxReceiveCount: 2 }.to_json)
    enqueue(url, Array.new(30) { |i| i == 17 ? "bad" : "ok-#{i}" })

    saved = []
    handler = lambda do |batch|
      batch.ack_each_slice(on: [invalid]) do |messages|
        raise invalid if messages.any? { |m| m.body == "bad" }

        saved.concat(messages.map(&:body))
      end
    end
    subject = build_consumer(client, handler, queue_url: url, visibility_timeout: 1, wait_time: 1)
    run_until(subject, timeout: 20) { count(dlq) == 1 }

    expect(saved.uniq.size).to eq 29
    expect(count(url)).to eq 0
  end

  it "receives messages again when they are not acked" do
    url = create_queue
    enqueue(url, %w[a b])
    counts = Hash.new { |h, k| h[k] = [] }
    handler = lambda do |batch|
      batch.messages.each { |m| counts[m.body] << m.receive_count }
      batch.ack(batch.messages.select { |m| m.body == "a" || m.receive_count > 1 })
    end
    subject = build_consumer(client, handler, queue_url: url, visibility_timeout: 1, wait_time: 1)
    run_until(subject, timeout: 20) { counts["b"].size == 2 }
    expect(counts).to eq("a" => [1], "b" => [1, 2])
    expect(count(url)).to eq 0
  end
end
