defmodule Sentinel.Probe.SDK.EpochStateTest do
  use ExUnit.Case, async: true

  alias Sentinel.Probe.SDK.Emission.Sequence
  alias Sentinel.Probe.SDK.Otlp.{EpochState, Heartbeat}

  @moduletag :tmp_dir

  defp start_run(previous, outcome) do
    {:ok, sequence} = Sequence.start_link(previous_epoch: previous)

    {:ok, heartbeat} =
      Heartbeat.start_link(sequence: sequence, interval_ms: 0, send: fn _signal -> outcome end)

    {sequence, heartbeat}
  end

  # One process lifetime: take the state, emit one Event, shut down.
  defp run(path, outcome) do
    {:ok, previous} = EpochState.take(path)
    {sequence, heartbeat} = start_run(previous, outcome)
    {:ok, slot} = Sequence.allocate(sequence)
    :ok = Sequence.mark_exported(sequence, slot)
    epoch = Sequence.epoch(sequence)
    reports = Heartbeat.shutdown(heartbeat)
    {:ok, saved} = EpochState.save(path, Sequence.declaration(sequence), reports)
    GenServer.stop(heartbeat)
    GenServer.stop(sequence)
    %{epoch: epoch, predecessor: previous, saved: saved}
  end

  test "an accepted sealed epoch is carried into the next run once", %{tmp_dir: directory} do
    path = Path.join(directory, "epoch")

    first = run(path, :ok)
    assert %{predecessor: nil, saved: true} = first

    # Sentinel refuses the next run's close: nothing is left to claim.
    second = run(path, {:error, :refused})
    assert second.predecessor == first.epoch
    assert second.epoch > first.epoch
    refute second.saved
    refute File.exists?(path)

    assert run(path, :ok).predecessor == nil
  end

  test "an epoch with an unexported slot is not saved", %{tmp_dir: directory} do
    path = Path.join(directory, "epoch")
    {sequence, heartbeat} = start_run(nil, :ok)
    {:ok, _slot} = Sequence.allocate(sequence)
    reports = Heartbeat.shutdown(heartbeat)

    assert EpochState.save(path, Sequence.declaration(sequence), reports) == {:ok, false}
    refute File.exists?(path)
  end

  test "an unreadable file is refused and removed", %{tmp_dir: directory} do
    path = Path.join(directory, "epoch")
    File.write!(path, "0\n")

    assert EpochState.take(path) == {:error, :unreadable}
    assert EpochState.take(path) == {:ok, nil}
  end
end
