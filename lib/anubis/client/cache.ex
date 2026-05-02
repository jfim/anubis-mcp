defmodule Anubis.Client.Cache do
  @moduledoc false

  alias Anubis.Client.JSONSchemaConverter

  @doc """
  Creates a fresh, owner-private ETS table for caching tool output validators.

  The returned tid must be stored on the owning GenServer's state and
  passed to all subsequent cache operations. Because the table is unnamed
  and `:private`, it is automatically reclaimed when the owning process
  dies and cannot collide with other clients regardless of `client_info.name`.
  """
  @spec new_table() :: :ets.tid()
  def new_table do
    :ets.new(:tool_validators, [:set, :private, read_concurrency: true])
  end

  @doc """
  Stores tool output validators in the cache.
  Clears existing validators before storing new ones.
  """
  @spec put_tool_validators(:ets.tid(), list(map())) :: :ok
  def put_tool_validators(tid, tools) when is_list(tools) do
    :ets.delete_all_objects(tid)

    tools
    |> Enum.filter(& &1["outputSchema"])
    |> Enum.flat_map(&fetch_tool_validator/1)
    |> then(&:ets.insert(tid, &1))

    :ok
  end

  defp fetch_tool_validator(%{"outputSchema" => s, "name" => name}) when is_map(s) do
    case JSONSchemaConverter.validator(s) do
      {:ok, validator} -> [{name, validator}]
      {:error, _errors} -> []
    end
  end

  @doc """
  Gets a tool output validator from the cache.
  """
  @spec get_tool_validator(:ets.tid(), tool_name :: String.t()) ::
          JSONSchemaConverter.validator() | nil
  def get_tool_validator(tid, tool_name) when is_binary(tool_name) do
    case :ets.lookup(tid, tool_name) do
      [{^tool_name, validator}] -> validator
      [] -> nil
    end
  end

  @doc """
  Clears all tool validators from the cache.
  """
  @spec clear_tool_validators(:ets.tid()) :: :ok
  def clear_tool_validators(tid) do
    :ets.delete_all_objects(tid)
    :ok
  end
end
