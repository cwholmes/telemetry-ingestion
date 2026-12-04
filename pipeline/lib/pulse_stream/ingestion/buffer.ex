defmodule PulseStream.Ingestion.Buffer do
  @moduledoc """
  Bounded, demand-driven `GenStage` producer backing the Broadway ingestion pipeline.

  ## Backpressure & OOM Protection
  - Downstream Broadway processors pull events via `handle_demand/2`.
  - When downstream sinks (e.g., S3/SeaweedFS or Rust Zstd compression) slow down,
    demand pauses and incoming events accumulate in the Erlang `:queue` up to
    `max_buffer_size`.
  - Above 75% capacity (`@high_watermark`), `enqueue_batch/2` returns
    `{:backpressure, fill_ratio}` so ThousandIsland TCP and Bandit WebSocket
    handlers throttle reads and push TCP flow control back to upstream producers.
  - At 100% capacity, excess messages are safely shed (incrementing backpressure
    and drop counters) rather than allowing unbounded mailbox/heap growth to OOM
    the ingestion node.
  """
  use GenStage

  alias Broadway.Message
  alias PulseStream.Pipeline.Metrics

  @high_watermark 0.75

  defmodule NoopAcknowledger do
    @behaviour Broadway.Acknowledger

    @impl true
    def ack(_ack_ref, _successful, _failed), do: :ok
  end

  @producer_key {__MODULE__, :producer_pid}

  def start_link(opts) do
    GenStage.start_link(__MODULE__, opts)
  end

  @doc """
  Returns true if the default Broadway-managed ingestion buffer producer is running.
  """
  def alive? do
    case :persistent_term.get(@producer_key, nil) do
      pid when is_pid(pid) -> Process.alive?(pid)
      _ -> false
    end
  end

  @doc """
  Enqueues a list of raw `{source, line}` tuples into the bounded ingestion buffer.

  Returns:
  - `:ok` when buffer utilization is below the high watermark
  - `{:backpressure, fill_ratio}` when buffer utilization >= 75%
  - `{:overloaded, dropped_count}` when buffer is saturated and lines were shed
  """
  def enqueue_batch(lines, server \\ nil) when is_list(lines) do
    case server || :persistent_term.get(@producer_key, nil) do
      nil ->
        {:overloaded, length(lines)}

      target ->
        GenStage.call(target, {:enqueue_batch, lines}, 5_000)
    end
  catch
    :exit, _reason -> {:overloaded, length(lines)}
  end

  def stats(server \\ nil) do
    target = server || :persistent_term.get(@producer_key)
    GenStage.call(target, :stats, 5_000)
  end

  @impl true
  def init(opts) do
    if Keyword.get(opts, :register_default, true) do
      :persistent_term.put(@producer_key, self())
    end

    max_size =
      Keyword.get(
        opts,
        :max_buffer_size,
        Application.get_env(:pulse_stream, :max_buffer_size, 10_000)
      )

    state = %{
      queue: :queue.new(),
      queue_size: 0,
      max_size: max_size,
      demand: 0
    }

    {:producer, state}
  end

  @impl true
  def handle_call({:enqueue_batch, items}, _from, state) do
    available = max(state.max_size - state.queue_size, 0)
    incoming_count = length(items)

    {accepted, dropped} =
      if incoming_count <= available do
        {items, 0}
      else
        {Enum.take(items, available), incoming_count - available}
      end

    accepted_count = length(accepted)
    if accepted_count > 0, do: Metrics.inc_ingested(accepted_count)

    queue =
      Enum.reduce(accepted, state.queue, fn item, q ->
        :queue.in(item, q)
      end)

    new_size = state.queue_size + accepted_count
    state = %{state | queue: queue, queue_size: new_size}

    {events, state} = dispatch_events(state)
    Metrics.set_buffer_depth(state.queue_size)

    fill_ratio =
      if state.max_size > 0 do
        state.queue_size / state.max_size
      else
        1.0
      end

    reply =
      cond do
        dropped > 0 ->
          Metrics.inc_backpressure(1)
          Metrics.inc_dropped(dropped)
          {:overloaded, dropped}

        fill_ratio >= @high_watermark ->
          Metrics.inc_backpressure(1)
          {:backpressure, Float.round(fill_ratio, 2)}

        true ->
          :ok
      end

    {:reply, reply, events, state}
  end

  def handle_call(:stats, _from, state) do
    info = %{
      queue_size: state.queue_size,
      max_size: state.max_size,
      demand: state.demand,
      fill_ratio: if(state.max_size > 0, do: state.queue_size / state.max_size, else: 0.0)
    }

    {:reply, info, [], state}
  end

  @impl true
  def handle_demand(incoming_demand, state) when incoming_demand > 0 do
    state = %{state | demand: state.demand + incoming_demand}
    {events, state} = dispatch_events(state)
    Metrics.set_buffer_depth(state.queue_size)
    {:noreply, events, state}
  end

  defp dispatch_events(%{demand: 0} = state), do: {[], state}
  defp dispatch_events(%{queue_size: 0} = state), do: {[], state}

  defp dispatch_events(state) do
    to_take = min(state.demand, state.queue_size)
    {items, queue} = pop_n(state.queue, to_take, [])

    messages =
      Enum.map(items, fn item ->
        %Message{
          data: item,
          acknowledger: {NoopAcknowledger, :ack_id, :ack_data}
        }
      end)

    new_state = %{
      state
      | queue: queue,
        queue_size: state.queue_size - to_take,
        demand: state.demand - to_take
    }

    {messages, new_state}
  end

  defp pop_n(queue, 0, acc), do: {Enum.reverse(acc), queue}

  defp pop_n(queue, n, acc) do
    case :queue.out(queue) do
      {{:value, item}, rest} -> pop_n(rest, n - 1, [item | acc])
      {:empty, rest} -> {Enum.reverse(acc), rest}
    end
  end
end
