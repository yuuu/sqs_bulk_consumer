# frozen_string_literal: true

RSpec.describe SqsBulkConsumer::Batch do
  let(:invalid) { Class.new(StandardError) }

  def build(count)
    described_class.new(
      Array.new(count) { |i| SqsBulkConsumer::Message.new(id: "same-id", body: i.to_s, receipt_handle: "r#{i}") }
    )
  end

  describe "#ack" do
    it "marks only the given messages" do
      batch = build(3)
      batch.ack([batch.messages[1]])
      batch.ack(batch.messages[1])
      expect(batch.acked_messages.map(&:body)).to eq ["1"]
    end

    it "rejects messages from another batch" do
      expect { build(1).ack(build(1).messages) }.to raise_error(ArgumentError)
    end
  end

  describe "#ack_all" do
    it "marks every message" do
      batch = build(3)
      batch.ack_all
      expect(batch.acked_messages).to eq batch.messages
    end
  end

  describe "#ack_each_slice" do
    # Required by the spec: one invalid message must not block the rest.
    [1, 2, 3, 7, 16].each do |size|
      it "processes the rest wherever the invalid message is among #{size}" do
        size.times do |bad|
          batch = build(size)
          saved = []
          rejected = batch.ack_each_slice(on: [invalid]) do |messages|
            raise invalid if messages.any? { |m| m.body == bad.to_s }

            saved.concat(messages)
          end
          expect(rejected.map(&:body)).to eq [bad.to_s]
          expect(saved).to eq(batch.messages - rejected)
          expect(batch.acked_messages).to eq saved
        end
      end
    end

    it "needs only a logarithmic number of calls" do
      calls = 0
      build(500).ack_each_slice(on: invalid) do |messages|
        calls += 1
        raise invalid if messages.any? { |m| m.body == "123" }
      end
      expect(calls).to be <= 19
    end

    it "returns every message when all are invalid" do
      batch = build(5)
      expect(batch.ack_each_slice(on: invalid) { raise invalid }).to eq batch.messages
      expect(batch.acked_messages).to be_empty
    end

    it "propagates other errors and keeps earlier acks" do
      batch = build(4)
      expect do
        batch.ack_each_slice(on: invalid) do |messages|
          raise invalid if messages.size == 4
          raise IOError if messages.first.body == "2"
        end
      end.to raise_error(IOError)
      expect(batch.acked_messages.map(&:body)).to eq %w[0 1]
    end

    it "skips messages that are already acked" do
      batch = build(3)
      batch.ack(batch.messages.first)
      seen = []
      batch.ack_each_slice(on: invalid) { |messages| seen.concat(messages.map(&:body)) }
      expect(seen).to eq %w[1 2]
    end
  end
end
