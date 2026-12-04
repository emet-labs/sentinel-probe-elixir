defmodule Sentinel.Probe.SDK.Otlp.Receiver do
  @moduledoc """
  OTLP/HTTP log receiver. It binds `127.0.0.1` on an ephemeral port unless
  told otherwise (`:ip`, `:port`); a containerised Probe binds `{0, 0, 0, 0}`
  and a fixed port so Sentinel can reach it. The receiver has no
  authentication: bind a non-loopback address only on a network you trust.

  `POST /v1/logs` decodes `Verdict`, `EventFilter`, and `DecideResponse`.
  The body is protobuf bytes. Identity and gzip are accepted. An unspecified
  decision action is an error and is not delivered to the gate: the export is
  refused with a 400, every pending decision wait for its request id fails at
  once, and later asks for the id fail until a valid answer replaces it. An
  empty export stores nothing.
  """

  use GenServer

  alias Sentinel.Model.V1.EventFilter
  alias Sentinel.Probe.SDK.Client.FilterStore
  alias Sentinel.Probe.SDK.Otlp.{Codec, Http}

  @timeout 5_000

  defstruct [
    :listen,
    :port,
    :acceptor,
    verdicts: [],
    filters: [],
    decisions: %{},
    decision_errors: %{},
    waiters: %{},
    filter_store: nil,
    writer_monitor: nil,
    decision_timer: nil,
    persist_path: nil
  ]

  @typedoc """
  Arms the expiry of one decision wait. Called in the waiting process with the
  wait in milliseconds and the wait's reference; on expiry it must send
  `{:decision_timeout, ref}` to that process. Returns a function that disarms
  it.
  """
  @type decision_timer :: (non_neg_integer(), reference() -> (-> any()))

  @doc """
  Starts the receiver.

    * `:ip` — the bind address as an `:inet` tuple or an address string
      (`{127, 0, 0, 1}` by default; `{0, 0, 0, 0}` for a container).
    * `:port` — the listen port (`0`, an ephemeral port, by default).
    * `:decision_timer` — replaces the timer `await_decision/3` arms for a
      wait (see `t:decision_timer/0`). The default is `Process.send_after/3`.
      A test supplies its own so a wait runs without a wall clock.
    * `:persist_path` — a file the latest Event Filter is written to as it arrives and
      restored from at start. Sentinel pushes a Filter only when one is published, so a
      Probe that restarts would otherwise hold no Filter (and acknowledge epoch 0) until
      the next publish. A missing or unreadable file restores nothing.
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts \\ []) do
    GenServer.start_link(__MODULE__, opts)
  end

  @doc """
  Stops the receiver and closes the socket. A pending `await_decision/3` returns
  `{:error, :closed}`, and so does a later one: the stored answers go with the
  process.
  """
  @spec stop(GenServer.server()) :: :ok
  def stop(server), do: GenServer.stop(server)

  @doc "The loopback port."
  @spec port(GenServer.server()) :: non_neg_integer()
  def port(server), do: GenServer.call(server, :port)

  @doc "Origin Sentinel should use as `SENTINEL_PROBE_LOG_URL`'s host."
  @spec origin(GenServer.server()) :: String.t()
  def origin(server), do: "http://127.0.0.1:#{port(server)}"

  @doc "Verdicts received so far, oldest first."
  @spec verdicts(GenServer.server()) :: [struct()]
  def verdicts(server), do: GenServer.call(server, :verdicts)

  @doc "Event Filters received so far, oldest first."
  @spec filters(GenServer.server()) :: [EventFilter.t()]
  def filters(server), do: GenServer.call(server, :filters)

  @doc """
  Returns the `DecideResponse` stored for `request_id`.

  A stored response (the latest for the id) is returned at once and kept for
  later asks. A refused one (an unspecified action) is
  `{:error, {:decision_refused, reason}}` until a valid answer replaces it.
  `timeout_ms` of `0` or less does not wait: a missing response is
  `{:error, :timeout}`. A positive timeout waits only until that budget, then
  times out; any number of asks may wait on one id. A stopped receiver is
  `{:error, :closed}`, for a pending ask and a later one. The gate uses this
  instead of the Decide RPC.
  """
  @spec await_decision(GenServer.server(), String.t(), integer()) ::
          {:ok, struct()} | {:error, :timeout | :closed | {:decision_refused, term()}}
  def await_decision(server, request_id, timeout_ms)
      when is_binary(request_id) and is_integer(timeout_ms) do
    case lookup(server, request_id) do
      {:ok, response} ->
        {:ok, response}

      {:refused, reason} ->
        {:error, {:decision_refused, reason}}

      :closed ->
        {:error, :closed}

      :missing when timeout_ms <= 0 ->
        {:error, :timeout}

      :missing ->
        wait(server, request_id, timeout_ms)
    end
  end

  defp lookup(server, request_id) do
    GenServer.call(server, {:lookup_decision, request_id})
  catch
    :exit, _ -> :closed
  end

  @doc """
  Replaces the filter store when an Event Filter log arrives.

  Received Filters are handed to the store's writer (`FilterStore.set_async/2`)
  in arrival order, so the receiver never waits on a Filter apply. A Filter is
  visible in the store shortly after its log is acknowledged, not at the same
  instant.
  """
  @spec attach_filter_store(GenServer.server(), FilterStore.t()) :: :ok
  def attach_filter_store(server, %FilterStore{} = store) do
    GenServer.call(server, {:attach_filter_store, store})
  end

  @impl true
  def init(opts) do
    with {:ok, ip} <- bind_ip(Keyword.get(opts, :ip, {127, 0, 0, 1})),
         {:ok, port} <- bind_port(Keyword.get(opts, :port, 0)),
         listen_opts = [:binary, packet: :raw, active: false, ip: ip, reuseaddr: true],
         {:ok, listen} <- :gen_tcp.listen(port, listen_opts) do
      {:ok, port} = :inet.port(listen)
      parent = self()

      acceptor =
        spawn_link(fn ->
          receive do
            :go -> accept_loop(listen, parent)
          end
        end)

      :ok = :gen_tcp.controlling_process(listen, acceptor)
      send(acceptor, :go)
      timer = Keyword.get(opts, :decision_timer, &send_after_timer/2)
      persist_path = Keyword.get(opts, :persist_path)

      {:ok,
       %__MODULE__{
         listen: listen,
         port: port,
         acceptor: acceptor,
         decision_timer: timer,
         persist_path: persist_path,
         filters: restore_filter(persist_path)
       }}
    else
      {:error, reason} -> {:stop, reason}
    end
  end

  defp restore_filter(nil), do: []

  defp restore_filter(path) do
    case File.read(path) do
      {:ok, bytes} when bytes != "" -> [Protobuf.decode(bytes, EventFilter)]
      _ -> []
    end
  rescue
    _ -> []
  end

  defp persist_filter(nil, _filter), do: :ok

  defp persist_filter(path, filter) do
    tmp = path <> ".tmp"
    File.mkdir_p!(Path.dirname(path))
    File.write!(tmp, IO.iodata_to_binary(Protobuf.encode(filter)))
    File.rename!(tmp, path)
  rescue
    _ -> :ok
  end

  defp bind_ip(ip) when is_tuple(ip) and tuple_size(ip) in [4, 8], do: {:ok, ip}

  defp bind_ip(host) when is_binary(host) do
    case :inet.parse_address(String.to_charlist(host)) do
      {:ok, ip} -> {:ok, ip}
      {:error, _} -> {:error, {:invalid_bind_ip, host}}
    end
  end

  defp bind_ip(other), do: {:error, {:invalid_bind_ip, other}}

  defp bind_port(port) when is_integer(port) and port in 0..65_535, do: {:ok, port}
  defp bind_port(other), do: {:error, {:invalid_bind_port, other}}

  @impl true
  def terminate(_reason, %__MODULE__{acceptor: acceptor}) do
    if is_pid(acceptor) and Process.alive?(acceptor), do: Process.exit(acceptor, :shutdown)
    :ok
  end

  @impl true
  def handle_call(:port, _from, state), do: {:reply, state.port, state}
  def handle_call(:verdicts, _from, state), do: {:reply, Enum.reverse(state.verdicts), state}
  def handle_call(:filters, _from, state), do: {:reply, Enum.reverse(state.filters), state}

  def handle_call({:lookup_decision, request_id}, _from, state) do
    {:reply, stored(state, request_id), state}
  end

  def handle_call({:attach_filter_store, store}, _from, state) do
    if state.writer_monitor, do: Process.demonitor(state.writer_monitor, [:flush])
    {:reply, :ok, replay_filters(%{state | filter_store: store})}
  end

  def handle_call({:ingest, bytes}, _from, state) do
    case Codec.decode_probe_logs(bytes) do
      {:ok, records} ->
        {:reply, :ok, apply_records(records, state)}

      {:error, {:decision_refused, request_id, reason} = error} ->
        {:reply, {:error, error}, refuse(state, request_id, reason)}

      {:error, reason} ->
        {:reply, {:error, reason}, state}
    end
  end

  def handle_call({:notify, request_id, waiter, ref}, _from, state) do
    case stored(state, request_id) do
      {:ok, response} ->
        send(waiter, {:decision, ref, response})
        {:reply, {:ok, state.decision_timer}, state}

      {:refused, reason} ->
        send(waiter, {:decision_error, ref, reason})
        {:reply, {:ok, state.decision_timer}, state}

      :missing ->
        waiters = Map.update(state.waiters, request_id, [{waiter, ref}], &[{waiter, ref} | &1])
        {:reply, {:ok, state.decision_timer}, %{state | waiters: waiters}}
    end
  end

  @impl true
  def handle_cast({:cancel_wait, ref}, state) do
    # An id left with no waiter is dropped, so expired asks leave no entry behind.
    waiters =
      Enum.reduce(state.waiters, %{}, fn {request_id, entries}, acc ->
        case Enum.reject(entries, fn {_waiter, entry} -> entry == ref end) do
          [] -> acc
          kept -> Map.put(acc, request_id, kept)
        end
      end)

    {:noreply, %{state | waiters: waiters}}
  end

  # The attached store's writer died, so Filters still queued in it are lost.
  # Replay every received Filter to the restarted writer; the epoch order keeps
  # the highest one, so the replay cannot downgrade the store.
  @impl true
  def handle_info({:DOWN, ref, :process, _pid, _reason}, %{writer_monitor: ref} = state) do
    {:noreply, replay_filters(state)}
  end

  def handle_info(_message, state), do: {:noreply, state}

  # Monitors the store's writer (starting it if needed), then hands it every
  # Filter received so far in arrival order. The store keeps the highest
  # epoch, so a fresh store never takes a stale last-received Filter.
  # set_async: the writer applies them, so this server never waits on a Filter
  # apply while decisions are being registered and delivered.
  #
  # A store deleted with FilterStore.delete/1 is detached instead: replaying
  # into it, or starting its writer, would bring it back.
  defp replay_filters(%{filter_store: store} = state) do
    if FilterStore.deleted?(store) do
      %{state | filter_store: nil, writer_monitor: nil}
    else
      monitor = Process.monitor(FilterStore.writer(store))
      state.filters |> Enum.reverse() |> Enum.each(&FilterStore.set_async(store, &1))
      %{state | writer_monitor: monitor}
    end
  end

  # A refusal is checked first: it is cleared whenever a valid answer is stored.
  defp stored(state, request_id) do
    case Map.fetch(state.decision_errors, request_id) do
      {:ok, reason} ->
        {:refused, reason}

      :error ->
        case Map.fetch(state.decisions, request_id) do
          {:ok, response} -> {:ok, response}
          :error -> :missing
        end
    end
  end

  # A refused DecideResponse whose request id matched: every pending wait for the
  # id fails at once, and the refusal stays until a valid answer replaces it.
  defp refuse(state, request_id, reason) do
    state.waiters
    |> Map.get(request_id, [])
    |> Enum.each(fn {waiter, ref} -> send(waiter, {:decision_error, ref, reason}) end)

    %{
      state
      | waiters: Map.delete(state.waiters, request_id),
        decision_errors: Map.put(state.decision_errors, request_id, reason)
    }
  end

  defp apply_records(records, state) do
    Enum.reduce(records, state, fn
      {:verdict, verdict}, state ->
        %{state | verdicts: [verdict | state.verdicts]}

      {:event_filter, filter}, state ->
        if state.filter_store, do: FilterStore.set_async(state.filter_store, filter)
        persist_filter(state.persist_path, filter)
        %{state | filters: [filter | state.filters]}

      {:decide, response}, state ->
        deliver(state.waiters[response.request_id] || [], response)
        waiters = Map.delete(state.waiters, response.request_id)
        decisions = Map.put(state.decisions, response.request_id, response)
        errors = Map.delete(state.decision_errors, response.request_id)
        %{state | decisions: decisions, decision_errors: errors, waiters: waiters}
    end)
  end

  defp deliver(waiters, response) do
    Enum.each(waiters, fn {waiter, ref} -> send(waiter, {:decision, ref, response}) end)
  end

  # Registers the waiter, then arms one timer for exactly `timeout_ms`, so an
  # answer or expiry delivered while arming still finds the waiter. The server
  # is monitored first, so a receiver stopped mid-wait fails the wait with
  # `{:error, :closed}` instead of leaving the caller to exit on a dead server.
  # The server is resolved to a pid first: `Process.monitor/1` takes no
  # `{:global, _}` or `{:via, _, _}` name, and an unregistered name is closed.
  defp wait(server, request_id, timeout_ms) do
    case GenServer.whereis(server) do
      pid when is_pid(pid) -> wait_on(pid, request_id, timeout_ms)
      _not_running -> {:error, :closed}
    end
  end

  defp wait_on(server, request_id, timeout_ms) do
    ref = make_ref()
    mref = Process.monitor(server)

    case notify(server, request_id, ref) do
      {:ok, timer} ->
        disarm = timer.(timeout_ms, ref)
        outcome = await(server, request_id, ref, mref)
        disarm.()
        flush_timeout(ref)
        outcome

      :closed ->
        Process.demonitor(mref, [:flush])
        {:error, :closed}
    end
  end

  defp notify(server, request_id, ref) do
    GenServer.call(server, {:notify, request_id, self(), ref})
  catch
    :exit, _ -> :closed
  end

  defp await(server, request_id, ref, mref) do
    receive do
      {:decision, ^ref, response} ->
        Process.demonitor(mref, [:flush])
        {:ok, response}

      {:decision_error, ^ref, reason} ->
        Process.demonitor(mref, [:flush])
        {:error, {:decision_refused, reason}}

      {:DOWN, ^mref, :process, _pid, _reason} ->
        {:error, :closed}

      {:decision_timeout, ^ref} ->
        Process.demonitor(mref, [:flush])
        GenServer.cast(server, {:cancel_wait, ref})

        # An answer stored before this re-read still wins (an allowed difference
        # at the instant of expiry; see the decision_wait conformance README).
        outcome =
          case lookup(server, request_id) do
            {:ok, response} -> {:ok, response}
            {:refused, reason} -> {:error, {:decision_refused, reason}}
            _missing_or_closed -> {:error, :timeout}
          end

        # The lookup reply follows the cancel, so an answer or refusal the server
        # sent this ref before cancelling is already here; it must not stay.
        flush_answer(ref)
        outcome
    end
  end

  defp flush_answer(ref) do
    receive do
      {:decision, ^ref, _response} -> :ok
      {:decision_error, ^ref, _reason} -> :ok
    after
      0 -> :ok
    end
  end

  # A timeout that fired before it was disarmed must not stay in the caller's
  # mailbox. `after 0` only inspects the mailbox; it does not wait.
  defp flush_timeout(ref) do
    receive do
      {:decision_timeout, ^ref} -> :ok
    after
      0 -> :ok
    end
  end

  defp send_after_timer(timeout_ms, ref) do
    timer = Process.send_after(self(), {:decision_timeout, ref}, timeout_ms)
    fn -> Process.cancel_timer(timer) end
  end

  defp accept_loop(listen, server) do
    case :gen_tcp.accept(listen) do
      {:ok, socket} ->
        handle_socket(socket, server)
        accept_loop(listen, server)

      {:error, :closed} ->
        :ok

      {:error, _} ->
        :ok
    end
  end

  defp handle_socket(socket, server) do
    response =
      case Http.read_message(socket, @timeout) do
        {:ok, header, body} -> dispatch(server, header, body)
        {:error, reason} -> http_response(400, inspect(reason))
      end

    _ = :gen_tcp.send(socket, response)
    _ = :gen_tcp.close(socket)
  end

  defp dispatch(server, header, body) do
    headers = Http.header_map(header)

    cond do
      Http.request_line(header) != {"POST", "/v1/logs"} ->
        http_response(404, "not found")

      not protobuf?(headers["content-type"]) ->
        http_response(415, "OTLP/HTTP requires application/x-protobuf")

      true ->
        case inflate(headers["content-encoding"], body) do
          {:ok, bytes} ->
            case GenServer.call(server, {:ingest, bytes}, @timeout) do
              :ok -> http_response(200, "")
              {:error, reason} -> http_response(400, inspect(reason))
            end

          {:error, reason} ->
            http_response(400, inspect(reason))
        end
    end
  end

  defp protobuf?(nil), do: false

  defp protobuf?(type) do
    type
    |> String.split(";")
    |> List.first()
    |> String.trim()
    |> String.downcase() ==
      "application/x-protobuf"
  end

  defp inflate(nil, body), do: {:ok, body}
  defp inflate("identity", body), do: {:ok, body}
  defp inflate("gzip", body), do: gunzip(body)
  defp inflate(other, _body), do: {:error, {:unsupported_encoding, other}}

  defp gunzip(body) do
    {:ok, :zlib.gunzip(body)}
  rescue
    error -> {:error, {:gzip, Exception.message(error)}}
  end

  defp http_response(status, body) do
    reason =
      case status do
        200 -> "OK"
        400 -> "Bad Request"
        404 -> "Not Found"
        415 -> "Unsupported Media Type"
        _ -> "Error"
      end

    [
      "HTTP/1.1 ",
      Integer.to_string(status),
      " ",
      reason,
      "\r\nContent-Length: ",
      Integer.to_string(byte_size(body)),
      "\r\nConnection: close\r\n\r\n",
      body
    ]
  end
end
