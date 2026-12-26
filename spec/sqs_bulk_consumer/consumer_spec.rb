# frozen_string_literal: true

require "active_support"
require "active_support/notifications"
require "tmpdir"

RSpec.describe SqsBulkConsumer::Consumer do
  include_context "with a consumer"

  def client_with(count) = FakeClient.new(Array.new(count, &:to_s))

  def now = SqsBulkConsumer.monotonic_now

  describe "collecting" do
    it "receives repeatedly and never exceeds batch_size" do
      client = client_with(60)
      batches = []
      subject = build_consumer(client, ->(b) { batches << b.messages.size; b.ack_all }, batch_size: 25)
      run_until(subject) { client.deleted.size == 60 }
      expect(batches).to eq [25, 25, 10]
      expect(client.receive_requests.first(3).map { |r| r[:max_number_of_messages] }).to eq [10, 10, 5]
      expect(client.delete_requests.map(&:size)).to all(be <= 10)
    end

    it "stops once max_batch_bytes is reached" do
      client = FakeClient.new(Array.new(30) { "x" * 100 })
      batches = []
      subject = build_consumer(client, ->(b) { batches << b.messages.size; b.ack_all }, max_batch_bytes: 1500)
      run_until(subject) { client.deleted.size == 30 }
      expect(batches).to eq [20, 10]
    end

    it "stops when the window closes" do
      client = client_with(1000)
      client.on_receive = ->(_) { sleep 0.05 }
      sizes = []
      run_until(build_consumer(client, ->(b) { sizes << b.messages.size; b.ack_all }, window: 0.2)) { sizes.any? }
      expect(sizes.first).to be_between(20, 60)
    end

    it "retries when the first receive fails" do
      client = client_with(2)
      client.on_receive = ->(n) { raise "network" if n == 1 }
      run_until(build_consumer(client, ack_all)) { client.deleted.size == 2 }
      expect(events.named("error").size).to eq 1
    end

    it "processes the messages already received when a later receive fails" do
      client = client_with(20)
      client.on_receive = ->(n) { raise "network" if n == 2 }
      sizes = []
      run_until(build_consumer(client, ->(b) { sizes << b.messages.size; b.ack_all })) { client.deleted.size == 20 }
      expect(sizes).to eq [10, 10]
    end
  end

  describe "deleting" do
    # Required by the spec: messages that are not acked must not be deleted.
    it "deletes only acked messages" do
      client = client_with(10)
      handled = 0
      handler = ->(b) { b.ack(b.messages.first(3)); handled += 1 }
      run_until(build_consumer(client, handler)) { events.named("batch").any? }
      expect(client.deleted).to eq %w[receipt-0 receipt-1 receipt-2]
      expect(handled).to eq 1
    end

    it "keeps partial acks when the handler raises, then continues" do
      client = client_with(4)
      calls = 0
      handler = lambda do |b|
        calls += 1
        b.ack(b.messages.first)
        raise "boom" if calls == 1
      end
      run_until(build_consumer(client, handler, batch_size: 2)) { client.deleted.size == 2 }
      expect(client.deleted).to eq %w[receipt-0 receipt-2]
      expect(events.named("error").first[:error].message).to eq "boom"
    end

    it "reports failed deletes and continues" do
      client = client_with(40)
      client.on_delete = lambda do |entries, _|
        case entries.first[:receipt_handle]
        when "receipt-0" then raise "delete error"
        when "receipt-10" then [FakeClient::Failure.new(entries.first[:id], "Oops", "nope")]
        end
      end
      run_until(build_consumer(client, ack_all, batch_size: 20)) { client.deleted.size == 29 }
      expect(events.named("delete_failed")).to eq [{ count: 11 }]
      expect(log.string).to include "message_id=id-10 Oops"
    end

    it "skips the remaining deletes after a network error" do
      client = client_with(200)
      client.on_delete = lambda do |_, n|
        raise Seahorse::Client::NetworkingError.new(IOError.new("x")) if n == 1

        sleep 0.05
        nil
      end
      run_until(build_consumer(client, ack_all, batch_size: 200, window: 2)) { events.named("delete_failed").any? }
      expect(client.delete_requests.size).to be <= 5
      expect(events.named("delete_failed")).to eq [{ count: 200 - client.deleted.size }]
    end

    it "sends up to 5 delete requests at a time" do
      client = client_with(205)
      lock = Mutex.new
      running = peak = 0
      client.on_delete = lambda do |*|
        lock.synchronize { peak = [peak, running += 1].max }
        sleep 0.02
        lock.synchronize { running -= 1 }
        nil
      end
      run_until(build_consumer(client, ack_all, batch_size: 205, window: 2)) { events.named("batch").any? }
      expect(peak).to eq 5
      expect(client.deleted).to match_array(Array.new(205) { |i| "receipt-#{i}" })
      expect(events.named("delete_failed")).to be_empty
    end
  end

  describe "pacing" do
    # Required by the spec: nothing is received while the downstream is down.
    it "does not receive while ready_check fails" do
      client = client_with(3)
      checks = 0
      down = true
      subject = build_consumer(client, ack_all, ready_check: -> { checks += 1; raise "db down" if down })
      received_while_down = nil
      run_until(subject) do
        if down && checks >= 5
          received_while_down = client.receive_requests.size
          down = false
        end
        client.deleted.size == 3
      end
      expect(received_while_down).to eq 0
    end

    # Required by the spec: handler calls are never closer together than min_interval.
    it "keeps min_interval between handler starts" do
      client = client_with(50)
      starts = []
      calls = 0
      handler = lambda do |b|
        starts << now
        b.ack_all
        raise "boom" if (calls += 1) == 2 # the interval also holds after a failure
      end
      run_until(build_consumer(client, handler, batch_size: 10, min_interval: 0.08)) { starts.size == 5 }
      expect(starts.each_cons(2).map { |a, b| b - a }).to all(be >= 0.08)
    end

    it "doubles the wait up to max_backoff and resets it after a success" do
      waits = []
      failing = true
      subject = build_consumer(FakeClient.new, ->(_) {}, max_backoff: 30, ready_check: -> { raise "down" if failing })
      allow(subject).to receive(:wait_until) { |time| waits << (time - now).round }
      6.times { subject.send(:run_cycle) }
      failing = false
      subject.send(:run_cycle)
      failing = true
      subject.send(:run_cycle)
      expect(waits).to eq [2, 4, 8, 16, 30, 30, 0, 2]
      expect(events.named("error").map { |e| e[:retry_in] }).to eq [2, 4, 8, 16, 30, 30, 2]
    end
  end

  describe "stopping" do
    # Required by the spec: a stop request must not lose the batch in progress.
    it "finishes the batch in progress" do
      client = client_with(20)
      started = false
      subject = build_consumer(client, ->(b) { started = true; sleep 0.1; b.ack_all }, batch_size: 10)
      run_until(subject) { started }
      expect(client.deleted.size).to eq 10
      expect(client.visible.size).to eq 10
    end

    it "processes what was received when stopped while collecting" do
      client = client_with(30)
      subject = build_consumer(client, ack_all)
      client.on_receive = ->(n) { subject.stop if n == 2 }
      subject.run
      expect(client.deleted.size).to eq 20
      expect(client.receive_requests.size).to eq 2
    end

    %w[TERM INT].each do |signal|
      it "stops on #{signal} without waiting out the current delay" do
        reader, writer = IO.pipe
        pid = fork do
          reader.close
          client = client_with(5)
          # min_interval starts a 30-second wait after the batch
          build_consumer(client, ack_all, min_interval: 30).run
          writer.puts "stopped #{client.deleted.size}"
          writer.flush
        ensure
          exit!(0)
        end
        writer.close
        sleep 0.5
        Process.kill(signal, pid)
        output = Timeout.timeout(5) { reader.read }
        Process.wait(pid)
        expect(output).to eq "stopped 5\n"
      end
    end

    it "restores the previous signal handlers" do
      marker = proc {}
      original = trap("TERM", marker)
      subject = build_consumer(FakeClient.new, ->(_) {}, on_idle: -> { subject.stop })
      subject.run
      expect(trap("TERM", "DEFAULT")).to be marker
    ensure
      trap("TERM", original || "DEFAULT")
    end
  end

  describe "monitoring" do
    it "warns about a slow batch" do
      client = client_with(1)
      subject = build_consumer(client, ->(b) { sleep 0.85; b.ack_all }, visibility_timeout: 1)
      run_until(subject) { client.deleted.any? }
      expect(events.named("slow_batch").first[:visibility_timeout]).to eq 1
      expect(log.string).to include "slow batch"
    end

    it "counts the time spent collecting towards a slow batch" do
      client = client_with(2)
      # The second message arrives late, so collecting takes about 0.45 of the 1-second timeout.
      client.on_receive = ->(n) { sleep 0.45 if n == 2 }
      subject = build_consumer(client, ->(b) { sleep 0.45; b.ack_all }, window: 0.4, visibility_timeout: 1)
      run_until(subject) { events.named("batch").any? }
      expect(events.named("batch").first[:duration]).to be < 0.8
      expect(events.named("slow_batch")).to match [{ elapsed: (be > 0.8), visibility_timeout: 1 }]
    end

    it "does not warn about a batch that finishes in time" do
      run_until(build_consumer(client_with(1), ack_all)) { events.named("batch").any? }
      expect(events.named("slow_batch")).to be_empty
    end

    it "reports each batch" do
      run_until(build_consumer(client_with(3), ->(b) { b.ack(b.messages.first) })) { events.named("batch").any? }
      expect(events.named("batch").first).to match(
        received: 3, acked: 1, duration: (be >= 0), newest_message_age: a_value_within(1).of(5)
      )
    end

    it "works with ActiveSupport::Notifications" do
      received = []
      subscriber = ActiveSupport::Notifications.subscribe(/\.sqs_bulk_consumer\z/) { |event| received << event }
      subject = build_consumer(client_with(1), ack_all, instrumenter: ActiveSupport::Notifications)
      run_until(subject) { received.any? }
      expect(received.first.name).to eq "batch.sqs_bulk_consumer"
    ensure
      ActiveSupport::Notifications.unsubscribe(subscriber)
    end

    it "keeps running when the instrumenter raises" do
      broken = Object.new
      def broken.instrument(*) = raise("broken")
      client = client_with(20)
      run_until(build_consumer(client, ack_all, batch_size: 10, instrumenter: broken)) { client.deleted.size == 20 }
      expect(client.deleted.size).to eq 20
    end

    it "calls on_idle and touches heartbeat_file" do
      Dir.mktmpdir do |dir|
        path = File.join(dir, "alive")
        idles = 0
        subject = build_consumer(FakeClient.new, ->(_) {}, on_idle: -> { idles += 1 }, heartbeat_file: path)
        run_until(subject) { idles >= 2 }
        expect(File).to exist(path)
      end
    end
  end
end
