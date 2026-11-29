defmodule Sentinel.Probe.SDK.Otlp.Bearer do
  @moduledoc """
  The `Authorization: Bearer` header a Probe presents to Sentinel (#457, #705).

  The token is the client credential Sentinel requires when its operator
  configured API authentication (`SENTINEL_API_TOKENS_FILE`). Absent (`nil`), no
  header is sent: a loopback Sentinel without a token file accepts
  unauthenticated exports.

  The check is load-bearing here: `Sentinel.Probe.SDK.Otlp.Http` writes header
  lines onto the socket as given, so a token with CR or LF would split the
  request.

  ## Redaction (#717)

  Every option that takes a token accepts a binary or a
  `Sentinel.Probe.SDK.Otlp.Bearer.Secret` built by `secret/1`. The SDK wraps a
  binary token as soon as it sees one: `Processor.start_link/1` returns its
  config with the token wrapped, and the `AsyncExporter` and `Heartbeat` child
  specs and process states hold only the wrapped form, so `inspect/2`,
  `:sys.get_state/1` and supervisor and crash reports print
  `#Sentinel.Probe.SDK.Otlp.Bearer.Secret<redacted>`.

  The limit: a config map, keyword list or hand-written child spec the host
  builds with a plain binary holds the host's own copy before the SDK sees it.
  Build the token with `secret/1` to keep it out of those as well. A crash
  dump or `:erlang.term_to_binary/1` serialises the closure's environment and
  so still carries the token.
  """

  defmodule Secret do
    @moduledoc """
    A bearer token that never prints (#717). It holds the validated token
    behind a zero-arity closure, which `inspect/2` shows as a function even
    with `structs: false`, and its `Inspect` implementation prints
    `#Sentinel.Probe.SDK.Otlp.Bearer.Secret<redacted>`. It implements no
    `String.Chars`, so interpolating it raises instead of leaking. Build one
    with `Sentinel.Probe.SDK.Otlp.Bearer.secret/1`; read it with
    `Sentinel.Probe.SDK.Otlp.Bearer.reveal/1`.
    """

    @enforce_keys [:reveal]
    defstruct [:reveal]

    @opaque t :: %__MODULE__{reveal: (-> String.t())}

    defimpl Inspect do
      def inspect(_secret, _opts), do: "#Sentinel.Probe.SDK.Otlp.Bearer.Secret<redacted>"
    end
  end

  # RFC 6750 b64token: 1*( ALPHA / DIGIT / "-" / "." / "_" / "~" / "+" / "/" ) *"=",
  # the same check Sentinel applies.
  @b64token ~r/\A[A-Za-z0-9\-._~+\/]+=*\z/

  @typedoc "A bearer token option: absent, a binary, or a wrapped `Secret`."
  @type token :: nil | String.t() | Secret.t()

  @doc """
  Validates `token` and wraps it as a `Secret`. `nil` stays `nil` and a
  `Secret` is returned as is. Raises `ArgumentError` as `headers!/1` does; the
  message never carries the token.
  """
  @spec secret(token()) :: nil | Secret.t()
  def secret(nil), do: nil
  def secret(%Secret{} = secret), do: secret

  def secret(token) do
    trimmed = validate!(token)
    %Secret{reveal: fn -> trimmed end}
  end

  @doc "The token a `Secret` holds, trimmed; a binary is returned as is."
  @spec reveal(token()) :: nil | String.t()
  def reveal(nil), do: nil
  def reveal(%Secret{reveal: reveal}), do: reveal.()
  def reveal(token) when is_binary(token), do: token

  @doc """
  The header list for `token`: `[]` for `nil`, otherwise
  `[{"authorization", "Bearer " <> trimmed}]`. `token` may be a binary or a
  `Secret`.

  Raises `ArgumentError` when `token` is blank or not an RFC 6750 `b64token`, so
  a misconfigured Probe fails at construction, not on its first refused export.
  The message never carries the token.
  """
  @spec headers!(token()) :: [{String.t(), String.t()}]
  def headers!(nil), do: []
  def headers!(%Secret{reveal: reveal}), do: headers!(reveal.())
  def headers!(token), do: [{"authorization", "Bearer " <> validate!(token)}]

  defp validate!(token) when is_binary(token) do
    trimmed = String.trim(token)

    cond do
      trimmed == "" ->
        raise ArgumentError, "bearer token must not be blank"

      not Regex.match?(@b64token, trimmed) ->
        raise ArgumentError, "bearer token must be an RFC 6750 b64token"

      true ->
        trimmed
    end
  end

  defp validate!(_token), do: raise(ArgumentError, "bearer token must be a string")

  @doc false
  # Wraps the token in a keyword list's `:bearer_token` and in its `:otlp`
  # map's `bearer_token`, so a child spec or a process state built from it
  # holds no binary.
  @spec wrap_opts(keyword()) :: keyword()
  def wrap_opts(opts) when is_list(opts) do
    opts
    |> wrap_key(:bearer_token)
    |> then(fn opts ->
      case Keyword.fetch(opts, :otlp) do
        {:ok, %{} = otlp} -> Keyword.put(opts, :otlp, wrap_map(otlp))
        _ -> opts
      end
    end)
  end

  @doc false
  @spec wrap_map(map()) :: map()
  def wrap_map(%{bearer_token: token} = map), do: %{map | bearer_token: secret(token)}
  def wrap_map(map), do: map

  defp wrap_key(opts, key) do
    case Keyword.fetch(opts, key) do
      {:ok, token} -> Keyword.put(opts, key, secret(token))
      :error -> opts
    end
  end
end
