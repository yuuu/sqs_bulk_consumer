# frozen_string_literal: true

RSpec.describe SqsBulkConsumer::Configuration do
  def build(**options)
    described_class.new(queue_url: "https://sqs.example/1/q", handler: ->(_) {}, **options)
  end

  it "has the documented defaults" do
    expect(build).to have_attributes(
      batch_size: 500, max_batch_bytes: 20 * 1024 * 1024, window: 2, min_interval: 0.5,
      wait_time: 20, visibility_timeout: 120, max_backoff: 30, logger: an_instance_of(Logger)
    )
  end

  it "accepts a window of up to half of visibility_timeout" do
    expect { build(window: 60) }.not_to raise_error
    expect { build(window: 7.5, visibility_timeout: 15) }.not_to raise_error
    expect { build(window: 60.1) }.to raise_error(SqsBulkConsumer::ConfigurationError)
  end

  [{ batch_size: 0 }, { batch_size: "5" }, { max_batch_bytes: 0 }, { wait_time: 21 }, { wait_time: 1.5 },
   { visibility_timeout: 0 }, { min_interval: -1 }, { window: nil }, { max_backoff: "1" }, { ready_check: 1 },
   { on_idle: 1 }, { instrumenter: 1 }, { handler: 1 }, { queue_url: "" }, { queue_url: nil },
   { queue_url: "https://sqs.example/1/q.fifo" }].each do |options|
    it "rejects #{options}" do
      expect { build(**options) }.to raise_error(SqsBulkConsumer::ConfigurationError)
    end
  end

  it "rejects unknown options" do
    expect { build(batchsize: 1) }.to raise_error(ArgumentError, /batchsize/)
  end
end
