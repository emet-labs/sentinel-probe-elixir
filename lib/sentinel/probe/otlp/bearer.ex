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
  """

  # RFC 6750 b64token: 1*( ALPHA / DIGIT / "-" / "." / "_" / "~" / "+" / "/" ) *"=",
  # the same check Sentinel applies.
  @b64token ~r/\A[A-Za-z0-9\-._~+\/]+=*\z/

  @doc """
  The header list for `token`: `[]` for `nil`, otherwise
  `[{"authorization", "Bearer " <> trimmed}]`.

  Raises `ArgumentError` when `token` is blank or not an RFC 6750 `b64token`, so
  a misconfigured Probe fails at construction, not on its first refused export.
  The message never carries the token.
  """
  @spec headers!(nil | String.t()) :: [{String.t(), String.t()}]
  def headers!(nil), do: []

  def headers!(token) when is_binary(token) do
    trimmed = String.trim(token)

    cond do
      trimmed == "" ->
        raise ArgumentError, "bearer token must not be blank"

      not Regex.match?(@b64token, trimmed) ->
        raise ArgumentError, "bearer token must be an RFC 6750 b64token"

      true ->
        [{"authorization", "Bearer " <> trimmed}]
    end
  end

  def headers!(_token), do: raise(ArgumentError, "bearer token must be a string")
end
