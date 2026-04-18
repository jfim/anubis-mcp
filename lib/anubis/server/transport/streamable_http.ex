defmodule Anubis.Server.Transport.StreamableHTTP do
  @moduledoc """
  StreamableHTTP transport implementation for MCP servers.

  This module manages SSE (Server-Sent Events) connections for server-to-client
  communication. In the refactored architecture, request handling is done directly
  by Session processes - this module only manages SSE handlers and notifications.

  ## Features

  - SSE handler registration for server-to-client push
  - Automatic handler cleanup on disconnect
  - Keepalive messages to maintain connections
  - Notification broadcasting to connected clients

  ## Usage

  StreamableHTTP is typically started through the server supervisor:

      Anubis.Server.start_link(MyServer, [],
        transport: :streamable_http,
        streamable_http: [port: 4000]
      )

  For integration with existing Phoenix/Plug applications:

      # In your router
      forward "/mcp", Anubis.Server.Transport.StreamableHTTP.Plug,
        server: MyApp.MCPServer
  """

  @behaviour Anubis.Transport.Behaviour

  use GenServer
  use Anubis.Logging

  import Peri

  alias Anubis.Telemetry
  alias Anubis.Transport.Behaviour, as: Transport

  @type t :: GenServer.server()

  # Maximum number of past events retained per session for
  # Last-Event-ID replay.
  @event_buffer_size 64

  @typedoc """
  StreamableHTTP transport options

  - `:server` - The server module (required)
  - `:name` - Name for registering the GenServer (required)
  """
  @type option ::
          {:server, GenServer.server()}
          | {:name, GenServer.name()}
          | GenServer.option()

  defschema(:parse_options, [
    {:server, {:required, Anubis.get_schema(:process_name)}},
    {:name, {:required, {:custom, &Anubis.genserver_name/1}}},
    {:registry, {:atom, {:default, Anubis.Server.Registry}}},
    {:task_supervisor, {:required, {:custom, &Anubis.genserver_name/1}}},
    {:keepalive, {:boolean, {:default, true}}},
    {:keepalive_interval, {:integer, {:default, 5_000}}}
  ])

  @impl Transport
  @spec start_link(Enumerable.t(option())) :: GenServer.on_start()
  def start_link(opts) do
    opts = parse_options!(opts)
    {name, opts} = Keyword.pop!(opts, :name)

    GenServer.start_link(__MODULE__, Map.new(opts), name: name)
  end

  @impl Transport
  def send_message(transport, message, opts) when is_binary(message) do
    GenServer.call(transport, {:send_message, message}, opts[:timeout])
  end

  @impl Transport
  @spec shutdown(GenServer.server()) :: :ok
  def shutdown(transport) do
    GenServer.cast(transport, :shutdown)
  end

  @impl Transport
  def supported_protocol_versions, do: ["2025-03-26", "2025-06-18"]

  @doc """
  Registers the calling process as the SSE handler for a session.

  Called by the Plug when establishing an SSE connection. If `last_event_id`
  is provided (from the client's `Last-Event-ID` request header), any
  events in the session's buffer with id > last_event_id are replayed to
  the new handler immediately after registration. On a chunk-write
  failure, any events known to have failed delivery are also replayed
  unconditionally.
  """
  @spec register_sse_handler(GenServer.server(), String.t(), non_neg_integer() | nil) ::
          :ok | {:error, term()}
  def register_sse_handler(transport, session_id, last_event_id \\ nil) do
    GenServer.call(transport, {:register_sse_handler, session_id, self(), last_event_id}, 5000)
  end

  @doc """
  Unregisters the SSE handler for a session. Called when the SSE connection closes.
  """
  @spec unregister_sse_handler(GenServer.server(), String.t(), pid() | nil) :: :ok
  def unregister_sse_handler(transport, session_id, expected_pid \\ nil) do
    GenServer.cast(transport, {:unregister_sse_handler, session_id, expected_pid})
  end

  @doc """
  Returns the SSE handler pid for a session, or `nil` if none is connected.
  """
  @spec get_sse_handler(GenServer.server(), String.t()) :: pid() | nil
  def get_sse_handler(transport, session_id) do
    GenServer.call(transport, {:get_sse_handler, session_id})
  end

  @doc """
  Routes a message to a specific session's SSE handler for server-to-client push.
  """
  @spec route_to_session(GenServer.server(), String.t(), binary()) ::
          :ok | {:error, term()}
  def route_to_session(transport, session_id, message) do
    GenServer.call(transport, {:route_to_session, session_id, message})
  end

  @doc """
  Reports that a chunk write failed for the given event. The transport
  keeps the event in its buffer and will replay it on the next handler
  registration even if the client doesn't send a `Last-Event-ID` header.
  """
  @spec report_send_failure(GenServer.server(), String.t(), non_neg_integer()) :: :ok
  def report_send_failure(transport, session_id, event_id) do
    GenServer.cast(transport, {:report_send_failure, session_id, event_id})
  end

  @doc """
  Flags every currently-buffered event for this session as needing replay
  on the next handler registration, even if the client reconnects without
  a `Last-Event-ID` header. Called when the handler dies with no way to
  know which events the client actually received (keepalive chunk-write
  failure, handler process `:DOWN`, etc.).
  """
  @spec flag_session_unacked(GenServer.server(), String.t()) :: :ok
  def flag_session_unacked(transport, session_id) do
    GenServer.cast(transport, {:flag_session_unacked, session_id})
  end

  @doc """
  Clears event state for a session. Called when a session is terminated
  (e.g., DELETE /mcp) so we don't retain its event buffer indefinitely.
  """
  @spec forget_session(GenServer.server(), String.t()) :: :ok
  def forget_session(transport, session_id) do
    GenServer.cast(transport, {:forget_session, session_id})
  end

  # GenServer implementation

  @impl GenServer
  def init(%{server: server} = opts) do
    Process.flag(:trap_exit, true)

    state = %{
      server: server,
      registry: opts.registry,
      task_supervisor: opts.task_supervisor,
      sse_handlers: %{},
      # Per-session event state for Last-Event-ID replay support.
      # event_counters tracks the next id to assign (per session).
      # event_buffers is a ring buffer of the last @event_buffer_size
      # events per session, each stored as {event_id, message}.
      # last_failed_event_ids tracks the smallest event_id whose chunk
      # write failed server-side since the last successful handover;
      # events from that id onward are replayed on the next reconnect
      # even if the client sends no Last-Event-ID (belt and suspenders
      # for the handler-death race where the client never notices the
      # drop).
      event_counters: %{},
      event_buffers: %{},
      last_failed_event_ids: %{},
      keepalive_interval: opts.keepalive_interval,
      keepalive_enabled: opts.keepalive
    }

    if should_keepalive?(state) do
      schedule_keepalive(state.keepalive_interval)
    end

    Logger.metadata(mcp_transport: :streamable_http, mcp_server: server)

    Logging.transport_event("starting", %{
      transport: :streamable_http,
      server: server
    })

    Telemetry.execute(
      Telemetry.event_transport_init(),
      %{system_time: System.system_time()},
      %{transport: :streamable_http, server: server}
    )

    {:ok, state}
  end

  @impl GenServer
  def handle_call({:register_sse_handler, session_id, pid, last_event_id}, _from, state) do
    sse_handlers =
      case Map.get(state.sse_handlers, session_id) do
        {^pid, old_ref} ->
          Process.demonitor(old_ref, [:flush])
          state.sse_handlers

        {old_pid, old_ref} ->
          Process.demonitor(old_ref, [:flush])
          send(old_pid, :close_sse)
          state.sse_handlers

        nil ->
          state.sse_handlers
      end

    ref = Process.monitor(pid)
    sse_handlers = Map.put(sse_handlers, session_id, {pid, ref})

    Logging.transport_event("sse_handler_registered", %{
      session_id: session_id,
      handler_pid: inspect(pid),
      last_event_id: last_event_id
    })

    # Replay any buffered events the client may not have received. The
    # replay cutoff is the max of:
    #  - the Last-Event-ID header sent by the client (what it claims to
    #    have received), and
    #  - one less than any known server-side send failure (to re-send
    #    events we know didn't make it, even when the client didn't send
    #    a Last-Event-ID).
    cutoff = replay_cutoff(state, session_id, last_event_id)
    buffer = Map.get(state.event_buffers, session_id, [])
    to_replay = for {id, msg} <- buffer, id > cutoff, do: {id, msg}

    Logging.transport_event("sse_replay_evaluation", %{
      session_id: session_id,
      last_event_id: last_event_id,
      cutoff: cutoff,
      buffer_event_ids: for({id, _} <- buffer, do: id),
      last_failed_event_id: Map.get(state.last_failed_event_ids, session_id),
      would_replay: for({id, _} <- to_replay, do: id)
    })

    if to_replay != [] do
      Logging.transport_event("sse_replay_buffered", %{
        session_id: session_id,
        count: length(to_replay),
        cutoff: cutoff,
        handler_pid: inspect(pid)
      })

      for {id, msg} <- to_replay, do: send(pid, {:sse_message, id, msg})
    end

    last_failed_event_ids = Map.delete(state.last_failed_event_ids, session_id)

    new_state = %{
      state
      | sse_handlers: sse_handlers,
        last_failed_event_ids: last_failed_event_ids
    }

    # Start keepalive when first SSE handler is registered
    # This fixes the bug where keepalive never starts if server has no handlers at init
    if map_size(state.sse_handlers) == 0 and should_keepalive?(new_state) do
      schedule_keepalive(new_state.keepalive_interval)
    end

    {:reply, :ok, new_state}
  end

  @impl GenServer
  def handle_call({:get_sse_handler, session_id}, _from, state) do
    case Map.get(state.sse_handlers, session_id) do
      {pid, _ref} -> {:reply, pid, state}
      nil -> {:reply, nil, state}
    end
  end

  @impl GenServer
  def handle_call({:route_to_session, session_id, message}, _from, state) do
    case Map.get(state.sse_handlers, session_id) do
      {pid, _ref} ->
        if Process.alive?(pid) do
          {event_id, state} = assign_event_id(state, session_id)
          state = buffer_event(state, session_id, event_id, message)
          send(pid, {:sse_message, event_id, message})
          {:reply, :ok, state}
        else
          {:reply, {:error, :no_sse_handler}, state}
        end

      nil ->
        {:reply, {:error, :no_sse_handler}, state}
    end
  end

  @impl GenServer
  def handle_call({:send_message, message}, _from, state) do
    Logging.transport_event("broadcast_notification", %{
      message_size: byte_size(message),
      active_handlers: map_size(state.sse_handlers)
    })

    state =
      Enum.reduce(state.sse_handlers, state, fn {session_id, {pid, _ref}}, acc ->
        {event_id, acc} = assign_event_id(acc, session_id)
        acc = buffer_event(acc, session_id, event_id, message)
        send(pid, {:sse_message, event_id, message})
        acc
      end)

    {:reply, :ok, state}
  end

  @impl GenServer
  def handle_cast({:report_send_failure, session_id, event_id}, state) do
    last_failed_event_ids =
      Map.update(state.last_failed_event_ids, session_id, event_id, fn prev ->
        min(prev, event_id)
      end)

    Logging.transport_event("sse_send_failure_recorded", %{
      session_id: session_id,
      event_id: event_id
    })

    {:noreply, %{state | last_failed_event_ids: last_failed_event_ids}}
  end

  @impl GenServer
  def handle_cast({:flag_session_unacked, session_id}, state) do
    {:noreply, flag_session_unacked_state(state, session_id)}
  end

  @impl GenServer
  def handle_cast({:forget_session, session_id}, state) do
    {:noreply,
     %{
       state
       | event_buffers: Map.delete(state.event_buffers, session_id),
         event_counters: Map.delete(state.event_counters, session_id),
         last_failed_event_ids: Map.delete(state.last_failed_event_ids, session_id)
     }}
  end

  @impl GenServer
  def handle_cast({:unregister_sse_handler, session_id}, state) do
    handle_cast({:unregister_sse_handler, session_id, nil}, state)
  end

  @impl GenServer
  def handle_cast({:unregister_sse_handler, session_id, expected_pid}, state) do
    sse_handlers =
      case Map.get(state.sse_handlers, session_id) do
        {pid, _ref} when is_pid(expected_pid) and pid != expected_pid ->
          state.sse_handlers

        {_pid, ref} ->
          Process.demonitor(ref, [:flush])
          Map.delete(state.sse_handlers, session_id)

        nil ->
          state.sse_handlers
      end

    {:noreply, %{state | sse_handlers: sse_handlers}}
  end

  @impl GenServer
  def handle_cast(:shutdown, state) do
    Logging.transport_event("shutdown", %{transport: :streamable_http}, level: :info)

    for {_session_id, {pid, _ref}} <- state.sse_handlers do
      send(pid, :close_sse)
    end

    Telemetry.execute(
      Telemetry.event_transport_disconnect(),
      %{system_time: System.system_time()},
      %{transport: :streamable_http, reason: :shutdown}
    )

    {:stop, :normal, state}
  end

  @impl GenServer
  def handle_info({:DOWN, ref, :process, pid, reason}, state) do
    {downed_sessions, sse_handlers} =
      Enum.reduce(state.sse_handlers, {[], %{}}, fn
        {session_id, {handler_pid, monitor_ref}}, {downed, kept}
        when handler_pid == pid and monitor_ref == ref ->
          {[session_id | downed], kept}

        {session_id, handler}, {downed, kept} ->
          {downed, Map.put(kept, session_id, handler)}
      end)

    state =
      Enum.reduce(downed_sessions, %{state | sse_handlers: sse_handlers}, fn session_id, acc ->
        Logging.transport_event("sse_handler_down", %{
          session_id: session_id,
          reason: inspect(reason)
        })

        flag_session_unacked_state(acc, session_id)
      end)

    {:noreply, state}
  end

  def handle_info(:send_keepalive, state) do
    for {_session_id, {pid, _ref}} <- state.sse_handlers do
      send(pid, :sse_keepalive)
    end

    if should_keepalive?(state) do
      schedule_keepalive(state.keepalive_interval)
    end

    {:noreply, state}
  end

  def handle_info(msg, state) do
    Logging.transport_event("unknown handle_info message", msg, level: :warning)
    {:noreply, state}
  end

  @impl GenServer
  def terminate(reason, _state) do
    Telemetry.execute(
      Telemetry.event_transport_terminate(),
      %{system_time: System.system_time()},
      %{transport: :streamable_http, reason: reason}
    )

    :ok
  end

  # Schedules the next SSE keepalive message.
  #
  # Sends a `:send_keepalive` message to self() after the specified interval.
  # This is used to maintain active SSE connections by preventing idle timeouts.
  #
  # ## Parameters
  #   * `interval` - Time in milliseconds until next keepalive
  defp schedule_keepalive(interval) do
    Process.send_after(self(), :send_keepalive, interval)
  end

  # Determines whether SSE keepalive messages should be sent.
  #
  # Returns `true` if keepalive is enabled and there are active SSE handlers,
  # `false` otherwise. This prevents unnecessary keepalive scheduling when
  # no clients are connected or keepalive is disabled.
  #
  # ## Parameters
  #   * `state` - The GenServer state containing keepalive config and handlers
  defp should_keepalive?(state) do
    state.keepalive_enabled and not Enum.empty?(state.sse_handlers)
  end

  # Marks every buffered event for this session as needing replay on the
  # next handler registration by setting last_failed_event_ids to the
  # smallest buffered event id. No-op if the buffer is empty or if an
  # earlier (smaller) failure is already recorded.
  defp flag_session_unacked_state(state, session_id) do
    case Map.get(state.event_buffers, session_id, []) do
      [] ->
        state

      [{first_id, _} | _] ->
        last_failed_event_ids =
          Map.update(state.last_failed_event_ids, session_id, first_id, fn prev ->
            min(prev, first_id)
          end)

        Logging.transport_event("sse_session_flagged_unacked", %{
          session_id: session_id,
          from_event_id: first_id
        })

        %{state | last_failed_event_ids: last_failed_event_ids}
    end
  end

  defp assign_event_id(state, session_id) do
    id = Map.get(state.event_counters, session_id, 0)
    {id, %{state | event_counters: Map.put(state.event_counters, session_id, id + 1)}}
  end

  defp buffer_event(state, session_id, event_id, message) do
    buffer =
      state.event_buffers
      |> Map.get(session_id, [])
      |> Kernel.++([{event_id, message}])
      |> Enum.take(-@event_buffer_size)

    %{state | event_buffers: Map.put(state.event_buffers, session_id, buffer)}
  end

  # Smallest event_id we need to replay (exclusive). The client's
  # Last-Event-ID tells us what it thinks it has. last_failed_event_ids,
  # if set, tells us about a server-side delivery failure — any event id
  # >= that value needs to be replayed regardless.
  defp replay_cutoff(state, session_id, nil) do
    case Map.fetch(state.last_failed_event_ids, session_id) do
      {:ok, failed} -> failed - 1
      :error -> :infinity
    end
  end

  defp replay_cutoff(state, session_id, client_last) when is_integer(client_last) do
    case Map.fetch(state.last_failed_event_ids, session_id) do
      {:ok, failed} -> min(client_last, failed - 1)
      :error -> client_last
    end
  end
end
