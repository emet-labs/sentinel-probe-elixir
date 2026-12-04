defmodule Sentinel.Probe.SDK.Otlp.EpochState do
  @moduledoc """
  Keeps the sealed Sequence Epoch of one run for the next one, so a clean restart
  declares it as its predecessor and needs no `rearm-activation` (EME-490).

  Use one file per source and process, on storage that outlives the process, and
  delete it if Sentinel's store is reset.
  """

  @saved_epoch ~r/\A[1-9][0-9]{0,18}\z/

  @doc """
  Reads and removes the file at `path`. Pass the result as the allocator's
  `:previous_epoch`. It is `{:ok, nil}` when there is no file. On an error the
  run claims no predecessor.
  """
  @spec take(Path.t()) :: {:ok, pos_integer() | nil} | {:error, File.posix() | :unreadable}
  def take(path) do
    case File.read(path) do
      {:ok, content} -> consume(path, String.trim(content))
      {:error, :enoent} -> {:ok, nil}
      {:error, reason} -> {:error, reason}
    end
  end

  @doc """
  Writes the current epoch to `path` if it is sealed with
  `attempted == last_emitted == complete_through` and `reports`, the result of
  `Heartbeat.shutdown/2`, show that Sentinel accepted that close. Call it after
  the span exporter has shut down, with the allocator's declaration from after
  that. Returns `{:ok, true}` when it wrote the file.
  """
  @spec save(Path.t(), map(), [map()]) :: {:ok, boolean()} | {:error, File.posix()}
  def save(path, declaration, reports) do
    if sealed?(declaration) and accepted?(declaration, reports),
      do: write(path, declaration.epoch),
      else: {:ok, false}
  end

  # Removed before use: a claim that cannot be consumed is not made.
  defp consume(path, text) do
    with :ok <- File.rm(path) do
      if Regex.match?(@saved_epoch, text),
        do: {:ok, String.to_integer(text)},
        else: {:error, :unreadable}
    end
  end

  defp sealed?(declaration) do
    declaration[:sealed_at] != nil and
      declaration.complete_through == declaration.last_emitted and
      declaration[:attempted] == declaration.last_emitted
  end

  defp accepted?(declaration, reports) do
    Enum.all?(reports, & &1.accepted) and
      Enum.any?(reports, fn report ->
        report.sequence_epoch == declaration.epoch and
          report.complete_through == declaration.last_emitted
      end)
  end

  defp write(path, epoch) do
    temporary = "#{path}.tmp"

    with :ok <- File.write(temporary, "#{epoch}\n"),
         :ok <- File.chmod(temporary, 0o600),
         :ok <- File.rename(temporary, path) do
      {:ok, true}
    end
  end
end
