defmodule PulseStream.BufferBackpressureTest do
  use ExUnit.Case, async: true

  alias PulseStream.Ingestion.Buffer

  test "enforces bounded queue capacity and signals backpressure without unbounded growth" do
    {:ok, pid} = Buffer.start_link(register_default: false, max_buffer_size: 10)

    # Fill up to 60% -> :ok
    batch6 = for i <- 1..6, do: {:tcp, "line-#{i}"}
    assert :ok = Buffer.enqueue_batch(batch6, pid)

    # Push to 80% -> {:backpressure, 0.8}
    batch2 = for i <- 7..8, do: {:tcp, "line-#{i}"}
    assert {:backpressure, ratio} = Buffer.enqueue_batch(batch2, pid)
    assert ratio >= 0.75

    # Attempt to push 5 more into 2 remaining slots -> {:overloaded, 3}
    batch5 = for i <- 9..13, do: {:tcp, "line-#{i}"}
    assert {:overloaded, 3} = Buffer.enqueue_batch(batch5, pid)

    # Verify queue size strictly never exceeds max_buffer_size
    stats = Buffer.stats(pid)
    assert stats.queue_size == 10
    assert stats.max_size == 10

    GenStage.stop(pid)
  end
end
