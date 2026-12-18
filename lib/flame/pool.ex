defmodule FLAME.Pool.RunnerState do
  @moduledoc false

  # `seq` is the order the runner joined the pool in, so a `:pack` pool can break
  # a tie in favour of the older runner. Monitor refs and map order say nothing
  # about age.
  defstruct count: nil, pid: nil, monitor_ref: nil, seq: nil
end

defmodule FLAME.Pool.WaitingState do
  @moduledoc false

  defstruct from: nil, monitor_ref: nil, deadline: nil
end

defmodule FLAME.Pool.Caller do
  @moduledoc false

  defstruct checkout_ref: nil, monitor_ref: nil, runner_ref: nil
end

defmodule FLAME.Pool do
  @moduledoc """
  Manages a pool of `FLAME.Runner` processes.

  Pools support elastic growth and shrinking of the number of runners.

  ## Examples

      children = [
        ...,
        {FLAME.Pool, name: MyRunner, min: 1, max: 10, max_concurrency: 100}
      ]

  See `start_link/1` for supported options.

  `:max` and `:max_concurrency` can be changed on a running pool with
  `update_limits/3`.

  ## Cordoning runners

  A runner can be fenced off from new checkouts with `cordon_runner/3` and
  opened again with `uncordon_runner/3`.

  A cordon stops new checkouts, not ones already granted: a checkout granted
  just before the cordon can still start its child after `cordon_runner/3`
  returns. Existing children stay on the runner, and nothing is booted, stopped
  or moved by cordoning.

  A cordoned runner idles out under its own idle rule: a demand-booted runner
  uses `:idle_shutdown_after`, while a `:min` or `grow/2` runner uses
  `:min_idle_shutdown_after` (default `:infinity`), so it stays up until
  uncordoned or its owner exits.

  A cordoned runner still counts toward `:max` and its children stay counted
  against `:max_concurrency`. When the other runners are full and `:max` has
  not been reached, the pool boots another runner; at `:max`, callers wait.

  The calling process is the cordon's owner. Another process may uncordon the
  runner, and the owner is not notified when that happens. An owner moving work
  off a runner should re-assert ownership with `cordon_runner/3` (which is
  idempotent for the owner) before each move and stop on
  `{:error, :already_cordoned}` or `{:error, :not_found}`.

  `cordon_runner/3` and `uncordon_runner/3` are `GenServer.call/3` calls to the
  pool: a call that times out may still be applied afterwards, and a call to a
  pool that is not running exits like any other pool call. Cordons live in the
  pool process, so a pool restart drops every cordon. A cordon whose owner is
  on another node drops on a network split like any owner exit.

  ## TODO
  [ ] interface to configure min at runtime

  """
  use GenServer

  require Logger

  alias FLAME.{Pool, Runner, Queue, CodeSync}
  alias FLAME.Pool.{RunnerState, WaitingState, Caller}

  @default_max_concurrency 100
  @boot_timeout 30_000
  @idle_shutdown_after 30_000
  @async_boot_debounce 1_000
  @max_restore_delay 60_000
  @placements [:spread, :pack]

  defstruct name: nil,
            runner_sup: nil,
            task_sup: nil,
            terminator_sup: nil,
            child_placement_sup: nil,
            boot_timeout: nil,
            idle_shutdown_after: nil,
            min_idle_shutdown_after: nil,
            min: nil,
            max: nil,
            max_concurrency: nil,
            placement: :spread,
            runner_seq: 0,
            callers: %{},
            waiting: Queue.new(),
            runners: %{},
            cordons: %{},
            pending_runners: %{},
            runner_opts: [],
            on_grow_start: nil,
            on_grow_end: nil,
            on_shrink: nil,
            async_boot_timer: nil,
            restore_min?: false,
            on_min_short: nil,
            restore_timer: nil,
            restore_delay: @async_boot_debounce,
            restore_refs: MapSet.new(),
            growers: %{},
            track_resources: false,
            base_sync_stream: nil

  @doc """
  Boots one more runner in the pool `name`, up to its `:max`, and returns
  `{:ok, runner_pid}` once it is up or `{:error, reason}` if it could not boot.
  Returns `{:error, :max_runners}` without booting when the pool is full.

  The runner is booted like a `:min` runner: it honours `:min_idle_shutdown_after`
  rather than `:idle_shutdown_after`, so a runner grown ahead of moving work onto
  it is not shut down as idle before the work arrives. With the default
  `:min_idle_shutdown_after` of `:infinity` it stays up until it is stopped, so a
  caller that grows the pool to replace a runner is expected to stop that runner.

  `timeout` bounds only the caller's wait. Timing out does not cancel the boot,
  except that in a `:restore_min` pool every boot is stopped at `:boot_timeout`,
  and the caller then gets `{:error, reason}`.

  The growth callbacks receive `reason: :grow` in their metadata.
  """
  def grow(name, timeout \\ :infinity) do
    GenServer.call(name, :grow, timeout)
  end

  @doc """
  Changes `:max` and/or `:max_concurrency` on the running pool `name`.

  `opts` takes `:max` (an integer of at least 1) and `:max_concurrency` (an
  integer of at least 1, or `:infinity`). A key left out stays as it is. Any other
  key or value returns `{:error, reason}` and changes nothing. Returns `:ok` on
  success.

  No runner is stopped and no child is moved. A runner already above a lowered
  `:max_concurrency` keeps its work and takes no more until it falls below the
  cap. Boots already in flight finish and count toward `:max`.

  After a raise, callers already waiting are served on runners that now have room.
  If waiting callers still have no room, one more runner is booted (through the
  same debounced path as any demand boot) when `:max` allows it.
  """
  def update_limits(name, opts, timeout \\ 5_000) do
    GenServer.call(name, {:update_limits, opts}, timeout)
  end

  @doc """
  Fences `runner_pid` off from new checkouts in `pool`.

  The runner keeps the children and checkouts it already has, still counts
  toward `:max`, and still counts its checkouts against `:max_concurrency`.
  Nothing is booted, stopped or moved.

  The calling process becomes the cordon's owner and is monitored by the pool.
  If the owner exits, the cordon is dropped and waiting callers are served.

  Returns:

    * `:ok` if the runner was cordoned, or was already cordoned by the calling
      process (idempotent, taking no extra monitor)
    * `{:error, :already_cordoned}` if another process holds the cordon
    * `{:error, :not_found}` if `pool` does not hold `runner_pid`

  """
  def cordon_runner(pool, runner_pid, timeout \\ 5_000) when is_pid(runner_pid) do
    GenServer.call(pool, {:cordon_runner, runner_pid}, timeout)
  end

  @doc """
  Removes the cordon from `runner_pid` in `pool` so it accepts new checkouts
  again, and serves waiting callers that now fit.

  Any process may uncordon a runner. When the caller is not the cordon's owner,
  the pool logs at `:notice`.

  Returns `:ok`, or `{:error, :not_cordoned}` when the runner is not cordoned
  or `pool` does not hold `runner_pid`.
  """
  def uncordon_runner(pool, runner_pid, timeout \\ 5_000) when is_pid(runner_pid) do
    GenServer.call(pool, {:uncordon_runner, runner_pid}, timeout)
  end

  def child_spec(opts) do
    %{
      id: {__MODULE__, Keyword.fetch!(opts, :name)},
      start: {FLAME.Pool.Supervisor, :start_link, [opts]},
      type: :supervisor
    }
  end

  @doc """
  Starts a pool of runners.

  ## Options

    * `:name` - The name of the pool, for example: `MyApp.FFMPegRunner`

    * `:min` - The minimum number of runners to keep in the pool at all times.
      For "scale to zero" behavior you may pass `0`. When starting as a flame child,
      the `:min` will be forced to zero to avoid recursively starting backend resources.

    * `:max` - The maximum number of runners to elastically grow to in the pool.

    * `:max_concurrency` - The maximum number of concurrent executions per runner before
      booting new runners or queueing calls. Defaults to `100`.

    * `:placement` - How a checkout picks among the runners that have room. One of:

        * `:spread` - the runner with the fewest checkouts. Work is spread evenly
          over every runner. The default.

        * `:pack` - the runner with the most checkouts that is still below
          `:max_concurrency`, the older runner on a tie. Work fills one runner before
          the next, so a lightly used runner stops taking new work and can drain and
          idle down. An empty `:min` runner, or one booted by `grow/2`, is chosen
          last, so it can stay empty while older runners have room. With an
          `:infinity` `:max_concurrency` every runner has room, so all work goes to
          the oldest runner.

      Either way, when no runner has room the pool boots another runner up to
      `:max`, or the caller waits, as before. The same choice is made for a new
      checkout, for a waiting caller served when a checkout ends, and for waiting
      callers served when a new runner comes up.

    * `:single_use` - if `true`, runners will be terminated after each call completes.
      Defaults `false`.

    * `:backend` - The backend to use. Defaults to the configured `:flame, :backend` or
      `FLAME.LocalBackend` if not configured.

    * `:log` - The log level to use for verbose logging. Defaults to `false`.

    * `:timeout` - The time to allow functions to execute on a remote node. Defaults to 30 seconds.
      This value is also used as the default `FLAME.call/3` timeout for the caller.

    * `:boot_timeout` - The time to allow for booting and connecting to a remote node.
      Defaults to 30 seconds.

    * `:shutdown_timeout` - The time to allow for graceful shutdown on the remote node.
      Defaults to 30 seconds.

    * `:idle_shutdown_after` - The amount of time and function check to idle a remote node
      down after a period of inactivity. Defaults to 30 seconds. A tuple may also be passed
      to check a specific condition, for example:

          {10_000, fn -> Supervisor.which_children(MySup) == []}

    * `:min_idle_shutdown_after` - The same behavior of `:idle_shutdown_after`, but applied
      to the the `:min` pool runners. Defaults to `:infinity`.

    * `:restore_min` - When `true`, a running runner that goes down unexpectedly and leaves
      the pool below `:min` is replaced, with a growing pause between failed attempts.
      A demand boot while the pool is below `:min` boots a `:min` runner, which does not
      idle out.
      Only applies when `:min_idle_shutdown_after` is `:infinity` and runners are not
      `:single_use`, since those pools let their `:min` runners exit on purpose.
      Such a pool also starts when some of its `:min` runners fail to boot or outlast
      `:boot_timeout`: those runners are stopped, an error is logged, and the restore
      boots the missing runners in the background. Every boot in such a pool, demand
      and `grow/2` included, is stopped once the whole boot outlasts `:boot_timeout`.
      Defaults to `false`.

    * `:on_min_short` - The optional 1-arity function called when a `:restore_min` pool
      starts with fewer than `:min` runners. It runs inside the pool's `init/1`, and
      anything it raises is logged and ignored. It receives a map with:

        * `:name` - The name of the pool
        * `:count` - The number of runners that booted
        * `:min` - The configured `:min`
        * `:failures` - One of `:timeout` or `:exit` per runner that did not boot

    * `:on_grow_start` - The optional function to be called when the pool starts booting a new
      runner beyond the configured `:min`. The function receives a map with the following metadata:

        * `:name` - The name of the pool
        * `:count` - The number of runners the pool is attempting to grow to
        * `:pid` - The pid of the async process that is booting the new runner
        * `:reason` - Why the runner is booting: `:demand` (callers are waiting),
          `:grow` (`grow/2`) or `:restore` (a running runner went down and left the
          pool below `:min`; this boot is not growth beyond `:min`)

     * `:on_grow_end` - The optional 2-arity function to be called when the pool growth process completes.
      The 2-arity function receives either `:ok` or `{:exit, reason}`, and map with the following metadata:

        * `:name` - The name of the pool
        * `:count` - The number of runners the pool is now at
        * `:reason` - `:demand`, `:grow` or `:restore`, as for `:on_grow_start`
        * `:pid` - The pid of the async process that attempted to boot the new runner

    * `:on_shrink` - The optional function to be called when the pool shrinks.
      The function receives a map with the following metadata:

        * `:name` - The name of the pool
        * `:count` - The number of runners the pool is attempting to shrink to

    * `:track_resources` - When true, traverses the returned results from FLAME
     operations looking for resources that implement the `FLAME.Trackable` protocol
     and make sure the FLAME node does not terminate until the tracked resources are removed.
     Defaults `false`.

    * `:code_sync` – The optional list of options to enable copying and syncing code paths
      from the parent node to the runner node. Disabled by default. The options are:

      * `:start_apps` – Either a boolean or a list of specific OTP application names to start
        when the runner boots. When `true`, all applications currently running on the parent node
        are sent to the runner node to be started. Defaults to `false`. When set to `true`,
        `copy_apps` will also be set to `true` if not explicitly set to `false`.

      * `:copy_apps` – The boolean flag to copy all the application artifacts and their beam
        files from the parent node to the runner node on boot. Defaults `false`.
        When passing `start_apps: true`, automatically sets `copy_paths: true`.

      * `:copy_paths` – The list of arbitrary paths to copy from the parent node to the runner
        node on boot. Defaults to `[]`.

      * `:sync_beams` – A list of specific beam code paths to sync to the runner node. Useful
        when you want to sync specific beam code paths from the parent after sending all code
        paths from `:copy_apps` on initial boot. For example, with `copy_apps: true`,
        and `sync_beams: ["/home/app/.cache/.../ebin"]`, all the code from the parent will be
        copied on boot, but only the specific beam files will be synced on subsequent calls.
        With `copy_apps: false`, and `sync_beams: ["/home/app/.cache/.../ebin"]`,
        only the specific beam files will be synced on boot and for subsequent calls.
        Defaults to `[]`.

      * `:verbose` – If `true`, the pool will log verbose information about the code sync process.
        Defaults to `false`.

      * `:compress` – If `true`, the copy_apps, copy_paths, and sync_beams will be compressed
        before sending. Provides savings in network payload size at the cost of CPU time.
        Defaults to `true`.

      For example, in [Livebook](https://livebook.dev/), to start a pool with code sync enabled:

          Mix.install([:kino, :flame])

          Kino.start_child!(
            {FLAME.Pool,
              name: :my_flame,
              code_sync: [
                start_apps: true,
                sync_beams: [Path.join(System.tmp_dir!(), "livebook_runtime")]
              ],
              min: 1,
              max: 1,
              max_concurrency: 10,
              backend: {FLAME.FlyBackend,
                cpu_kind: "performance", cpus: 4, memory_mb: 8192,
                token: System.fetch_env!("FLY_API_TOKEN"),
                env: Map.take(System.get_env(), ["LIVEBOOK_COOKIE"]),
              },
              idle_shutdown_after: :timer.minutes(5)}
          )
  """
  def start_link(opts) do
    Keyword.validate!(opts, [
      :name,
      :runner_sup,
      :task_sup,
      :cleaner,
      :terminator_sup,
      :child_placement_sup,
      :idle_shutdown_after,
      :min_idle_shutdown_after,
      :restore_min,
      :on_min_short,
      :min,
      :max,
      :max_concurrency,
      :backend,
      :log,
      :single_use,
      :timeout,
      :boot_timeout,
      :shutdown_timeout,
      :on_grow_start,
      :on_grow_end,
      :on_shrink,
      :code_sync,
      :track_resources,
      :placement
    ])

    placement = Keyword.get(opts, :placement, :spread)

    unless placement in @placements do
      raise ArgumentError,
            "expected :placement to be one of #{inspect(@placements)}, got: #{inspect(placement)}"
    end

    Keyword.validate!(opts[:code_sync] || [], [
      :get_path,
      :extract_dir,
      :tmp_dir,
      :copy_apps,
      :copy_paths,
      :sync_beams,
      :start_apps,
      :verbose,
      :compress,
      :chunk_size
    ])

    GenServer.start_link(__MODULE__, opts, name: Keyword.fetch!(opts, :name))
  end

  @doc """
  Calls a function in a remote runner for the given `FLAME.Pool`.

  See `FLAME.call/3` for more information.
  """
  def call(name, func, opts \\ []) when is_function(func, 0) and is_list(opts) do
    caller_pid = self()
    do_call(name, func, caller_pid, opts)
  end

  defp do_call(name, func, caller_pid, opts) when is_pid(caller_pid) do
    caller_checkout!(name, opts, :call, [name, func, opts], fn runner_pid,
                                                               remaining_timeout,
                                                               track_resources ->
      opts =
        opts
        |> Keyword.put_new(:timeout, remaining_timeout)
        |> Keyword.put_new(:track_resources, track_resources)

      {:cancel, :ok, Runner.call(runner_pid, caller_pid, func, opts)}
    end)
  end

  @doc """
  Casts a function to a remote runner for the given `FLAME.Pool`.

  See `FLAME.cast/3` for more information.
  """
  def cast(name, func, opts) when is_function(func, 0) and is_list(opts) do
    %{task_sup: task_sup} = lookup_meta(name)

    caller_pid = self()
    opts = Keyword.put_new(opts, :timeout, :infinity)

    # we don't care about the result so don't copy it back to the caller
    wrapped = fn ->
      func.()
      :ok
    end

    {:ok, _pid} =
      Task.Supervisor.start_child(task_sup, fn -> do_call(name, wrapped, caller_pid, opts) end)

    :ok
  end

  @doc """
  See `FLAME.place_child/3` for more information.
  """
  def place_child(name, child_spec, opts) do
    caller_checkout!(name, opts, :place_child, [name, child_spec, opts], fn runner_pid,
                                                                            remaining_timeout,
                                                                            track_resources ->
      place_opts =
        opts
        |> Keyword.put(:track_resources, track_resources)
        |> Keyword.put_new(:timeout, remaining_timeout)
        |> Keyword.put_new(:link, true)

      case Runner.place_child(runner_pid, child_spec, place_opts) do
        {{:ok, child_pid}, _trackable_pids = []} = result ->
          # we are placing the link back on the parent node, but we are protected
          # from racing the link on the child FLAME because the terminator on
          # the remote flame is monitoring the caller and will terminator the child
          # if we go away
          if Keyword.fetch!(place_opts, :link), do: Process.link(child_pid)
          {:cancel, {:replace, [child_pid]}, result}

        {:error, _reason} = result ->
          {:cancel, :ok, result}
      end
    end)
  end

  defp caller_checkout!(name, opts, fun_name, args, func) do
    %{boot_timeout: boot_timeout, track_resources: track_resources} = lookup_meta(name)
    timeout = opts[:timeout] || boot_timeout
    track_resources = Keyword.get(opts, :track_resources, track_resources)
    pid = Process.whereis(name) || exit({:noproc, {__MODULE__, fun_name, args}})
    ref = Process.monitor(pid)
    {start_time, deadline} = deadline(timeout)

    # Manually implement call to avoid double monitor.
    # Auto-connect is asynchronous. But we still use :noconnect to make sure
    # we send on the monitored connection, and not trigger a new auto-connect.
    Process.send(pid, {:"$gen_call", {self(), ref}, {:checkout, deadline}}, [:noconnect])

    receive do
      {^ref, runner_pid} ->
        try do
          Process.demonitor(ref, [:flush])
          remaining_timeout = remaining_timeout(opts, start_time)
          func.(runner_pid, remaining_timeout, track_resources)
        catch
          kind, reason ->
            send_cancel(pid, ref, :catch)
            :erlang.raise(kind, reason, __STACKTRACE__)
        else
          {:cancel, :ok, {result, [_ | _] = trackable_pids}} ->
            send_cancel(pid, ref, {:replace, trackable_pids})
            result

          {:cancel, reason, {result, [] = _trackable_pids}} ->
            send_cancel(pid, ref, reason)
            result
        end

      {:DOWN, ^ref, _, _, reason} ->
        exit({reason, {__MODULE__, fun_name, args}})
    after
      timeout ->
        send_cancel(pid, ref, :timeout)
        Process.demonitor(ref, [:flush])
        exit({:timeout, {__MODULE__, fun_name, args}})
    end
  end

  defp send_cancel(pid, ref, reason) when is_pid(pid) and is_reference(ref) do
    send(pid, {:cancel, ref, self(), reason})
  end

  defp remaining_timeout(opts, mono_start) do
    case Keyword.fetch(opts, :timeout) do
      {:ok, :infinity = inf} ->
        inf

      {:ok, nil} ->
        nil

      {:ok, ms} when is_integer(ms) ->
        elapsed_ms =
          System.convert_time_unit(System.monotonic_time() - mono_start, :native, :millisecond)

        ms - elapsed_ms

      :error ->
        nil
    end
  end

  defp lookup_meta(name) do
    :ets.lookup_element(name, :meta, 2)
  end

  @impl true
  def init(opts) do
    name = Keyword.fetch!(opts, :name)
    task_sup = Keyword.fetch!(opts, :task_sup)
    boot_timeout = Keyword.get(opts, :boot_timeout, @boot_timeout)
    track_resources = Keyword.get(opts, :track_resources, false)
    :ets.new(name, [:set, :public, :named_table, read_concurrency: true])

    :ets.insert(
      name,
      {:meta, %{boot_timeout: boot_timeout, task_sup: task_sup, track_resources: track_resources}}
    )

    terminator_sup = Keyword.fetch!(opts, :terminator_sup)
    cleaner = Keyword.fetch!(opts, :cleaner)
    child_placement_sup = Keyword.fetch!(opts, :child_placement_sup)
    runner_opts = runner_opts(opts, terminator_sup)
    min = Keyword.fetch!(opts, :min)

    # we must avoid recursively booting remote runners if we are a child
    min =
      if FLAME.Parent.get() do
        0
      else
        min
      end

    base_sync_stream =
      if code_sync_opts = opts[:code_sync] do
        code_sync =
          code_sync_opts
          |> CodeSync.new()
          |> CodeSync.compute_changed_paths()

        %CodeSync.PackagedStream{} = parent_stream = CodeSync.package_to_stream(code_sync)

        :ok = FLAME.Pool.Cleaner.watch_path(cleaner, parent_stream.stream.path)

        parent_stream
      end

    state = %Pool{
      runner_sup: Keyword.fetch!(opts, :runner_sup),
      task_sup: task_sup,
      terminator_sup: terminator_sup,
      child_placement_sup: child_placement_sup,
      name: name,
      min: min,
      max: Keyword.fetch!(opts, :max),
      boot_timeout: boot_timeout,
      idle_shutdown_after: Keyword.get(opts, :idle_shutdown_after, @idle_shutdown_after),
      min_idle_shutdown_after: Keyword.get(opts, :min_idle_shutdown_after, :infinity),
      restore_min?:
        Keyword.get(opts, :restore_min, false) and
          Keyword.get(opts, :min_idle_shutdown_after, :infinity) == :infinity and
          not Keyword.get(opts, :single_use, false),
      max_concurrency: Keyword.get(opts, :max_concurrency, @default_max_concurrency),
      placement: Keyword.get(opts, :placement, :spread),
      on_min_short: opts[:on_min_short],
      on_grow_start: opts[:on_grow_start],
      on_grow_end: opts[:on_grow_end],
      on_shrink: opts[:on_shrink],
      track_resources: track_resources,
      runner_opts: runner_opts,
      base_sync_stream: base_sync_stream
    }

    {:ok, boot_runners(state)}
  end

  defp runner_opts(opts, terminator_sup) do
    defaults = [terminator_sup: terminator_sup, log: Keyword.get(opts, :log, false)]

    runner_opts =
      Keyword.take(
        opts,
        [
          :backend,
          :log,
          :single_use,
          :timeout,
          :boot_timeout,
          :shutdown_timeout,
          :idle_shutdown_after,
          :code_sync
        ]
      )

    case Keyword.fetch(opts, :backend) do
      {:ok, {backend, opts}} ->
        Keyword.put(runner_opts, :backend, {backend, Keyword.merge(opts, defaults)})

      {:ok, backend} ->
        Keyword.put(runner_opts, :backend, {backend, defaults})

      :error ->
        backend = FLAME.Backend.impl()
        backend_opts = Application.get_env(:flame, backend) || []
        Keyword.put(runner_opts, :backend, {backend, Keyword.merge(backend_opts, defaults)})
    end
  end

  @impl true
  def handle_info({:DOWN, _ref, :process, _pid, _reason} = msg, %Pool{} = state) do
    {:noreply, handle_down(state, msg)}
  end

  def handle_info({ref, {:ok, pid}}, %Pool{} = state) when is_reference(ref) do
    {:noreply, handle_runner_async_up(state, pid, ref)}
  end

  # A boot task that returned an error rather than crashing, handled as the task
  # going down with that reason. `start_child_runner/3` catches a boot's exit and
  # returns it here, so every failed demand, grow and restore boot arrives this way.
  def handle_info({ref, {:error, reason}}, %Pool{} = state)
      when is_reference(ref) and is_map_key(state.pending_runners, ref) do
    Process.demonitor(ref, [:flush])
    pid = Map.fetch!(state.pending_runners, ref)
    {:noreply, handle_down(state, {:DOWN, ref, :process, pid, reason})}
  end

  # Demand is checked again when the timer fires: `grow/2` or a restore may have
  # taken the capacity this retry was scheduled for.
  def handle_info(:async_boot_continue, %Pool{} = state) do
    state = %{state | async_boot_timer: nil}

    if has_unmet_servicable_demand?(state) do
      {:noreply, async_boot_runner(state)}
    else
      {:noreply, state}
    end
  end

  def handle_info(:restore_min, %Pool{} = state) do
    {:noreply, restore_min(%{state | restore_timer: nil})}
  end

  def handle_info({:cancel, ref, caller_pid, reason}, state) do
    case reason do
      # The caller's runner went down before this arrived: `drop_child_runner/2`
      # already removed the checkout, and the placed children died with the
      # runner, so there is nothing to hand the slot to. Matching on the pid
      # alone keeps a stale ref for a pid with a newer lease on the old path.
      {:replace, _child_pids} when not is_map_key(state.callers, caller_pid) ->
        log_late_cancel(state, caller_pid, :replace)
        {:noreply, state}

      {:replace, child_pids} ->
        {:noreply, replace_caller(state, ref, caller_pid, child_pids)}

      reason when reason in [:ok, :timeout, :catch] ->
        {:noreply, checkin_runner(state, ref, caller_pid, reason)}
    end
  end

  @impl true
  def handle_call({:checkout, deadline}, from, state) do
    {:noreply, checkout_runner(state, deadline, from)}
  end

  def handle_call(:grow, from, %Pool{} = state) do
    if runner_count(state) >= state.max do
      {:reply, {:error, :max_runners}, state}
    else
      {ref, state} = start_async_boot(state, floor_runner_opts(state), :grow)
      {:noreply, %{state | growers: Map.put(state.growers, ref, from)}}
    end
  end

  def handle_call({:update_limits, opts}, _from, %Pool{} = state) do
    case validate_limits(opts) do
      {:ok, limits} ->
        state = struct!(state, limits)
        state = serve_waiting_on_room(state)

        state =
          if has_unmet_servicable_demand?(state),
            do: schedule_async_boot_runner(state),
            else: state

        {:reply, :ok, state}

      {:error, reason} ->
        {:reply, {:error, reason}, state}
    end
  end

  def handle_call({:cordon_runner, runner_pid}, {caller_pid, _tag}, %Pool{} = state) do
    case find_runner_ref(state, runner_pid) do
      nil ->
        {:reply, {:error, :not_found}, state}

      runner_ref ->
        case state.cordons do
          %{^runner_ref => %{owner: ^caller_pid}} ->
            {:reply, :ok, state}

          %{^runner_ref => _other} ->
            {:reply, {:error, :already_cordoned}, state}

          %{} ->
            monitor = Process.monitor(caller_pid)
            cordon = %{owner: caller_pid, monitor: monitor}
            {:reply, :ok, %{state | cordons: Map.put(state.cordons, runner_ref, cordon)}}
        end
    end
  end

  def handle_call({:uncordon_runner, runner_pid}, {caller_pid, _tag}, %Pool{} = state) do
    with runner_ref when is_reference(runner_ref) <- find_runner_ref(state, runner_pid),
         {%{owner: owner, monitor: monitor}, cordons} <- Map.pop(state.cordons, runner_ref) do
      Process.demonitor(monitor, [:flush])

      if caller_pid != owner do
        Logger.notice(
          "FLAME pool #{inspect(state.name)} uncordoned runner #{inspect(runner_pid)} " <>
            "by #{inspect(caller_pid)} (owned by #{inspect(owner)})"
        )
      end

      state = serve_waiting_on_room(%{state | cordons: cordons})
      {:reply, :ok, state}
    else
      _ ->
        {:reply, {:error, :not_cordoned}, state}
    end
  end

  defp find_runner_ref(%Pool{runners: runners}, runner_pid) do
    Enum.find_value(runners, fn
      {ref, %RunnerState{pid: ^runner_pid}} -> ref
      _ -> nil
    end)
  end

  defp validate_limits(opts) when is_list(opts) do
    if Keyword.keyword?(opts) do
      Enum.reduce_while(opts, {:ok, %{}}, fn
        {:max, max}, {:ok, acc} when is_integer(max) and max >= 1 ->
          {:cont, {:ok, Map.put(acc, :max, max)}}

        {:max_concurrency, :infinity}, {:ok, acc} ->
          {:cont, {:ok, Map.put(acc, :max_concurrency, :infinity)}}

        {:max_concurrency, mc}, {:ok, acc} when is_integer(mc) and mc >= 1 ->
          {:cont, {:ok, Map.put(acc, :max_concurrency, mc)}}

        {key, value}, _acc when key in [:max, :max_concurrency] ->
          {:halt, {:error, {:invalid_limit, key, value}}}

        {key, _value}, _acc ->
          {:halt, {:error, {:unknown_option, key}}}
      end)
    else
      {:error, {:invalid_options, opts}}
    end
  end

  defp validate_limits(opts), do: {:error, {:invalid_options, opts}}

  # Serves waiting callers on runners that have room, through the same selector
  # as every checkout, so no runner is taken past `:max_concurrency`. The runner
  # is chosen before the caller is popped, so a caller is never taken off the
  # queue without a runner to go to. Placement does not matter here.
  defp serve_waiting_on_room(%Pool{} = state) do
    with %RunnerState{} = runner <- select_runner(state),
         {%WaitingState{} = next, state} <- pop_next_waiting_caller(state) do
      state
      |> reply_runner_checkout(runner, next.from, next.monitor_ref)
      |> serve_waiting_on_room()
    else
      nil -> state
      {nil, state} -> state
    end
  end

  defp runner_count(state) do
    map_size(state.runners) + map_size(state.pending_runners)
  end

  defp waiting_count(%Pool{waiting: %Queue{} = waiting}) do
    Queue.size(waiting)
  end

  # The runner the next checkout goes to, or `nil` when no uncordoned runner has
  # room. Cordoned runners are excluded first.
  #
  # `:spread` is upstream's rule, unchanged: the runner with the fewest checkouts,
  # if it has room.
  #
  # `:pack` filters to the runners with room first, then takes the fullest, the
  # older runner on a tie. Taking the fullest without the filter would pick a
  # full runner while another had room.
  #
  # `count < :infinity` holds for any count (a number sorts before an atom), so
  # with an `:infinity` `:max_concurrency` every uncordoned runner has room.
  defp select_runner(%Pool{placement: :spread} = state) do
    runners = Map.drop(state.runners, Map.keys(state.cordons))

    if map_size(runners) == 0 do
      nil
    else
      {_ref, min} = Enum.min_by(runners, fn {_, %RunnerState{count: count}} -> count end)
      if min.count < state.max_concurrency, do: min
    end
  end

  defp select_runner(%Pool{placement: :pack} = state) do
    state.runners
    |> Map.drop(Map.keys(state.cordons))
    |> Map.values()
    |> Enum.filter(&(&1.count < state.max_concurrency))
    |> Enum.min_by(&{-&1.count, &1.seq}, fn -> nil end)
  end

  defp await_downs(child_pids) do
    if MapSet.size(child_pids) == 0 do
      :ok
    else
      receive do
        {:DOWN, _ref, :process, pid, _reason} -> await_downs(MapSet.delete(child_pids, pid))
      end
    end
  end

  defp replace_caller(%Pool{} = state, checkout_ref, caller_pid, [_ | _] = child_pids) do
    # replace caller with child pid and do not inc concurrency counts since we are replacing
    %{^caller_pid => %Caller{checkout_ref: ^checkout_ref} = caller} = state.callers
    Process.demonitor(caller.monitor_ref, [:flush])

    # if we have more than 1 child pid, such as for multiple trackables returned for a single
    # call, we monitor all of them under a new process and the new process takes the slot in the
    # pool. When all trackables are finished, the new process goes down and frees the slot.
    child_pid =
      case child_pids do
        [child_pid] ->
          child_pid

        [_ | _] ->
          {:ok, child_pid} =
            Task.Supervisor.start_child(state.task_sup, fn ->
              Enum.each(child_pids, &Process.monitor(&1))
              await_downs(MapSet.new(child_pids))
            end)

          child_pid
      end

    new_caller = %Caller{
      checkout_ref: checkout_ref,
      monitor_ref: Process.monitor(child_pid),
      runner_ref: caller.runner_ref
    }

    new_callers =
      state.callers
      |> Map.delete(caller_pid)
      |> Map.put(child_pid, new_caller)

    %{state | callers: new_callers}
  end

  # A warning, not a raise: the pool stays up, and the log shows how often a
  # check-in races its runner going down.
  defp log_late_cancel(%Pool{} = state, caller_pid, reason) do
    Logger.warning(
      "FLAME pool #{inspect(state.name)} ignored a #{inspect(reason)} check-in from " <>
        "#{inspect(caller_pid)}: its runner had already gone down"
    )
  end

  defp checkin_runner(state, ref, caller_pid, reason)
       when is_reference(ref) and is_pid(caller_pid) do
    case state.callers do
      %{^caller_pid => %Caller{checkout_ref: ^ref} = caller} ->
        Process.demonitor(caller.monitor_ref, [:flush])
        drop_caller(state, caller_pid, caller)

      # the only way to race a checkin is if the caller has expired while still in the
      # waiting state and checks in on the timeout before we lease it a runner.
      %{} when reason == :timeout ->
        maybe_drop_waiting(state, caller_pid)

      # The caller's runner went down first: `drop_child_runner/2` already
      # removed and killed it, and this check-in was in the mailbox before the
      # kill. There is nothing left to check in. Raising here took the whole
      # pool down when a runner stopped under load (seen on staging
      # 2026-11-24). Only when the pool holds no lease for this pid at all: a
      # stale ref for a pid with a newer lease still raises, as before.
      callers when reason in [:ok, :catch] and not is_map_key(callers, caller_pid) ->
        log_late_cancel(state, caller_pid, reason)
        state

      %{} ->
        raise ArgumentError,
              "expected to checkin runner for #{inspect(caller_pid)} that does not exist"
    end
  end

  defp checkout_runner(%Pool{} = state, deadline, from) do
    runner = select_runner(state)
    runner_count = runner_count(state)

    cond do
      runner ->
        reply_runner_checkout(state, runner, from, nil)

      runner_count < state.max ->
        if state.async_boot_timer ||
             pending_capacity(state) > waiting_count(state) do
          waiting_in(state, deadline, from)
        else
          state
          |> async_boot_runner()
          |> waiting_in(deadline, from)
        end

      true ->
        waiting_in(state, deadline, from)
    end
  end

  defp reply_runner_checkout(state, %RunnerState{} = runner, from, monitor_ref) do
    # we pass monitor_ref down from waiting so we don't need to remonitor if already monitoring
    {from_pid, checkout_ref} = from

    caller_monitor_ref =
      if monitor_ref do
        monitor_ref
      else
        Process.monitor(from_pid)
      end

    GenServer.reply(from, runner.pid)

    new_caller = %Caller{
      checkout_ref: checkout_ref,
      monitor_ref: caller_monitor_ref,
      runner_ref: runner.monitor_ref
    }

    new_state = %{state | callers: Map.put(state.callers, from_pid, new_caller)}

    inc_runner_count(new_state, runner.monitor_ref)
  end

  defp waiting_in(%Pool{} = state, deadline, {pid, _tag} = from) do
    ref = Process.monitor(pid)
    waiting = %WaitingState{from: from, monitor_ref: ref, deadline: deadline}
    %{state | waiting: Queue.insert(state.waiting, waiting, pid)}
  end

  # A pool that restores its `:min` does not need the whole floor to start. A floor
  # runner that fails or outlasts `:boot_timeout` is stopped, the pool starts with
  # the runners that came up, and the restore boots the rest in the background.
  # Without `:restore_min` nothing would refill the floor, so those pools keep the
  # strict start below.
  defp boot_runners(%Pool{restore_min?: true, min: min} = state) when min > 0 do
    boot_floor_tolerant(state)
  end

  defp boot_runners(%Pool{} = state) do
    if state.min > 0 do
      # start min runners, and do not idle them down regardless of idle configuration
      # unless `:min_idle_shutdown_after` not infinity
      # TODO: allow % threshold of failed min's to continue startup?
      0..(state.min - 1)
      |> Task.async_stream(
        fn _ -> start_child_runner(state, idle_shutdown_after: state.min_idle_shutdown_after) end,
        max_concurrency: 10,
        timeout: state.boot_timeout
      )
      |> Enum.reduce(state, fn
        {:ok, {:ok, pid}}, acc ->
          {_runner, new_acc} = put_runner(acc, pid)
          new_acc

        {:exit, reason}, _acc ->
          raise "failed to boot runner: #{inspect(reason)}"

        # A boot that exited, caught by `start_child_runner/3`. The reason is left
        # out: a backend's error can carry credentials.
        {:ok, {:error, _reason}}, _acc ->
          raise "failed to boot runner"
      end)
    else
      state
    end
  end

  # The runners are started here, in the pool, so the pool holds every pid and can
  # stop the ones whose boot did not finish: a boot task killed on timeout leaves
  # its runner booting, and a runner nobody tracks would keep its machine forever.
  # The boots run in unlinked tasks, so a boot that exits (a dropped connection)
  # or times out returns a result instead of taking `init/1` down with it.
  # Starting a runner locally (the backend's `init`) still fails the start, as a
  # configuration error should.
  defp boot_floor_tolerant(%Pool{} = state) do
    floor = state.min
    opts = Keyword.merge(state.runner_opts, floor_runner_opts(state))

    pids =
      for i <- 1..floor//1 do
        spec = %{
          id: Module.concat(state.name, "Runner#{i}"),
          start: {FLAME.Runner, :start_link, [opts]},
          restart: :temporary
        }

        {:ok, pid} = DynamicSupervisor.start_child(state.runner_sup, spec)
        pid
      end

    {state, failures} =
      state.task_sup
      |> Task.Supervisor.async_stream_nolink(
        pids,
        &boot_floor_runner(&1, state.base_sync_stream),
        max_concurrency: 10,
        timeout: state.boot_timeout,
        on_timeout: :kill_task
      )
      # Lazily, so a runner whose boot failed is stopped as its result arrives
      # rather than after the whole floor has been waited on.
      |> Stream.zip(pids)
      |> Enum.reduce({state, []}, fn
        {{:ok, :ok}, pid}, {acc, failures} ->
          {_runner, acc} = put_runner(acc, pid)
          {acc, failures}

        {result, pid}, {acc, failures} ->
          _ = DynamicSupervisor.terminate_child(state.runner_sup, pid)
          {acc, [failure_kind(result) | failures]}
      end)

    if failures == [] do
      state
    else
      failures = Enum.reverse(failures)

      # This line carries only the kind of each failure, never its reason: a
      # backend's error can carry request headers, and those can hold
      # credentials. A Runner that crashes logs its own report, outside this.
      Logger.error(
        "#{inspect(state.name)} started with #{map_size(state.runners)} of #{floor} min runners; " <>
          "#{length(failures)} failed to boot (#{Enum.join(failures, ", ")}), " <>
          "restoring min in the background"
      )

      notify_min_short(state, failures)

      # Booted now rather than after the restore's debounce, so a caller that
      # arrives at once waits on a floor runner instead of booting an idling one.
      # Should a caller still find the pool short (the replacement failed too),
      # its demand boot takes the floor runner's idle policy (`async_boot_runner/1`).
      restore_min(state)
    end
  end

  defp notify_min_short(%Pool{on_min_short: nil}, _failures), do: :ok

  defp notify_min_short(%Pool{on_min_short: callback} = state, failures) do
    callback.(%{
      name: state.name,
      count: map_size(state.runners),
      min: state.min,
      failures: failures
    })
  rescue
    error -> Logger.error("on_min_short raised #{inspect(error.__struct__)}")
  catch
    kind, _reason -> Logger.error("on_min_short failed with #{kind}")
  end

  # A boot that exits is caught here rather than left to crash its task: the
  # task's crash report would print the exit reason.
  defp boot_floor_runner(pid, base_sync_stream) do
    Runner.remote_boot(pid, base_sync_stream)
  catch
    :exit, reason -> {:error, {:exit, reason}}
  end

  # The pool's own deadline, or the backend's or Runner's deadline reached first.
  defp failure_kind({:exit, :timeout}), do: :timeout
  defp failure_kind({:ok, {:error, {:exit, {:timeout, _call}}}}), do: :timeout
  # A backend that returns `{:error, :timeout}` stops its Runner with this reason.
  defp failure_kind({:ok, {:error, {:exit, {{:shutdown, :timeout}, _call}}}}), do: :timeout
  defp failure_kind(_result), do: :exit

  defp schedule_async_boot_runner(%Pool{} = state) do
    if state.async_boot_timer, do: Process.cancel_timer(state.async_boot_timer)
    timer = Process.send_after(self(), :async_boot_continue, @async_boot_debounce)
    %{state | async_boot_timer: timer}
  end

  # A demand boot while a `:restore_min` pool is below `:min` fills a missing
  # `:min` runner, so it is booted as one: it does not idle out, and the restore,
  # which counts it, never has to put the slot back.
  defp async_boot_runner(%Pool{} = state) do
    runner_opts =
      if state.restore_min? and runner_count(state) < restore_floor(state),
        do: floor_runner_opts(state),
        else: []

    {_ref, state} = start_async_boot(state, runner_opts, :demand)
    state
  end

  defp start_async_boot(
         %Pool{on_grow_start: on_grow_start, name: name} = state,
         runner_opts,
         reason
       ) do
    new_count = runner_count(state) + 1

    # In a `:restore_min` pool every boot gets the floor boot's deadline. The
    # restore counts pending boots of any kind, so one that never answers would
    # hold a slot the restore thinks is filled, and the floor would stay short
    # with no restore scheduled. Failed, it frees the slot and the restore boots
    # it again. Other pools keep upstream's unbounded wait.
    deadline = if state.restore_min?, do: state.boot_timeout

    task =
      Task.Supervisor.async_nolink(state.task_sup, fn ->
        if on_grow_start,
          do: on_grow_start.(%{count: new_count, name: name, pid: self(), reason: reason})

        start_child_runner(state, runner_opts, deadline)
      end)

    new_pending = Map.put(state.pending_runners, task.ref, task.pid)
    {task.ref, %{state | pending_runners: new_pending}}
  end

  # A runner that stands in for a `:min` runner is booted the way `boot_runners/1`
  # boots them, so it is not shut down as idle before work is placed on it.
  defp floor_runner_opts(%Pool{} = state) do
    [idle_shutdown_after: state.min_idle_shutdown_after]
  end

  # Brings the pool back up to `:min` after a running runner went down or a
  # replacement failed to boot. The first attempt waits the usual debounce; each
  # failed restore doubles the wait, up to a minute, so a backend that keeps
  # failing is not asked for machines in a tight loop. A restore that comes up
  # with the pool back at `:min` resets it.
  defp schedule_restore_min(%Pool{} = state) do
    if state.restore_min? and runner_count(state) < restore_floor(state) and
         is_nil(state.restore_timer) do
      timer = Process.send_after(self(), :restore_min, state.restore_delay)
      %{state | restore_timer: timer}
    else
      state
    end
  end

  # A pool given a `:min` above its `:max` is restored only up to `:max`.
  defp restore_floor(%Pool{} = state), do: min(state.min, state.max)

  # Boots only the deficit, counting pending boots, so the pool never passes
  # `:min` (and so never `:max`) through a restore.
  defp restore_min(%Pool{} = state) do
    missing = restore_floor(state) - runner_count(state)

    if missing > 0 do
      Enum.reduce(1..missing, state, fn _, acc ->
        {ref, acc} = start_async_boot(acc, floor_runner_opts(acc), :restore)
        %{acc | restore_refs: MapSet.put(acc.restore_refs, ref)}
      end)
    else
      state
    end
  end

  defp boot_reason(%Pool{} = state, ref) do
    cond do
      is_map_key(state.growers, ref) -> :grow
      MapSet.member?(state.restore_refs, ref) -> :restore
      true -> :demand
    end
  end

  # A restore boot finished. On failure the next restore waits longer; on success
  # with the pool back at `:min`, the wait is reset.
  defp settle_restore(%Pool{} = state, ref, result) do
    if MapSet.member?(state.restore_refs, ref) do
      state = %{state | restore_refs: MapSet.delete(state.restore_refs, ref)}

      case result do
        :ok when map_size(state.runners) >= min(state.min, state.max) ->
          %{state | restore_delay: @async_boot_debounce}

        :ok ->
          state

        :error ->
          %{state | restore_delay: min(state.restore_delay * 2, @max_restore_delay)}
      end
    else
      state
    end
  end

  defp start_child_runner(%Pool{} = state, runner_opts, timeout \\ nil) do
    opts = Keyword.merge(state.runner_opts, runner_opts)
    name = Module.concat(state.name, "Runner#{map_size(state.runners) + 1}")

    spec = %{
      id: name,
      start: {FLAME.Runner, :start_link, [opts]},
      restart: :temporary
    }

    {:ok, pid} = DynamicSupervisor.start_child(state.runner_sup, spec)

    try do
      case Runner.remote_boot(pid, state.base_sync_stream, timeout) do
        :ok -> {:ok, pid}
        {:error, reason} -> {:error, reason}
      end
    catch
      # Caught, so the boot task returns the reason rather than crashing with it
      # (a crash report would print it). The reason is passed on unwrapped, as
      # the task's exit used to carry it. A runner still booting past the
      # deadline is stopped, so no machine is left behind.
      :exit, reason ->
        _ = DynamicSupervisor.terminate_child(state.runner_sup, pid)
        {:error, reason}
    end
  end

  defp put_runner(%Pool{} = state, pid) when is_pid(pid) do
    ref = Process.monitor(pid)
    seq = state.runner_seq + 1
    runner = %RunnerState{count: 0, pid: pid, monitor_ref: ref, seq: seq}

    new_state = %{
      state
      | runners: Map.put(state.runners, runner.monitor_ref, runner),
        runner_seq: seq
    }

    {runner, new_state}
  end

  defp inc_runner_count(%Pool{} = state, ref) do
    new_runners =
      Map.update!(state.runners, ref, fn %RunnerState{} = runner ->
        %{runner | count: runner.count + 1}
      end)

    %{state | runners: new_runners}
  end

  defp dec_runner_count(%Pool{} = state, ref) do
    new_runners =
      Map.update!(state.runners, ref, fn %RunnerState{} = runner ->
        %{runner | count: runner.count - 1}
      end)

    %{state | runners: new_runners}
  end

  defp drop_child_runner(%Pool{} = state, runner_ref) when is_reference(runner_ref) do
    %{^runner_ref => %RunnerState{}} = state.runners
    Process.demonitor(runner_ref, [:flush])

    {cordon, cordons} = Map.pop(state.cordons, runner_ref)
    if cordon, do: Process.demonitor(cordon.monitor, [:flush])

    # kill all callers that still had a checkout for this runner
    new_state =
      Enum.reduce(state.callers, state, fn
        {caller_pid, %Caller{monitor_ref: ref, runner_ref: ^runner_ref}}, acc ->
          Process.demonitor(ref, [:flush])
          Process.exit(caller_pid, :kill)
          %{acc | callers: Map.delete(acc.callers, caller_pid)}

        {_caller_pid, %Caller{}}, acc ->
          acc
      end)

    maybe_on_shrink(%{
      new_state
      | runners: Map.delete(new_state.runners, runner_ref),
        cordons: cordons
    })
  end

  defp drop_caller(%Pool{} = state, caller_pid, %Caller{} = caller) when is_pid(caller_pid) do
    new_state = %{state | callers: Map.delete(state.callers, caller_pid)}

    new_state
    |> dec_runner_count(caller.runner_ref)
    |> call_next_waiting_caller()
  end

  defp maybe_drop_waiting(%Pool{} = state, caller_pid) when is_pid(caller_pid) do
    %{state | waiting: Queue.delete_by_key(state.waiting, caller_pid)}
  end

  defp pop_next_waiting_caller(%Pool{} = state) do
    result =
      Queue.pop_until(state.waiting, fn _pid, %WaitingState{} = waiting ->
        %WaitingState{from: {pid, _}, monitor_ref: ref, deadline: deadline} = waiting
        # we don't need to reply to waiting callers because they will either have died
        # or execeeded their own deadline handled by receive + after
        if Process.alive?(pid) and not deadline_expired?(deadline) do
          true
        else
          Process.demonitor(ref, [:flush])
          false
        end
      end)

    case result do
      {nil, %Queue{} = new_waiting} -> {nil, %{state | waiting: new_waiting}}
      {{_pid, %WaitingState{} = first}, %Queue{} = rest} -> {first, %{state | waiting: rest}}
    end
  end

  defp call_next_waiting_caller(%Pool{} = state) do
    case select_runner(state) do
      %RunnerState{} = runner ->
        case pop_next_waiting_caller(state) do
          {nil, new_state} ->
            new_state

          {%WaitingState{} = first, new_state} ->
            reply_runner_checkout(new_state, runner, first.from, first.monitor_ref)
        end

      nil ->
        boot_for_waiting_callers(state)
    end
  end

  defp boot_for_waiting_callers(%Pool{} = state) do
    if is_nil(state.async_boot_timer) and has_unmet_servicable_demand?(state),
      do: async_boot_runner(state),
      else: state
  end

  defp drop_owner_cordons(%Pool{cordons: cordons} = state, ref) do
    owner_pid =
      Enum.find_value(cordons, fn
        {_runner_ref, %{monitor: ^ref, owner: owner_pid}} -> owner_pid
        _ -> nil
      end)

    if is_nil(owner_pid) do
      state
    else
      {dropped, remaining} =
        Enum.split_with(cordons, fn {_runner_ref, %{owner: owner}} -> owner == owner_pid end)

      Enum.each(dropped, fn {runner_ref, %{monitor: monitor}} ->
        if monitor != ref, do: Process.demonitor(monitor, [:flush])
        %RunnerState{pid: runner_pid} = Map.fetch!(state.runners, runner_ref)

        Logger.notice(
          "FLAME pool #{inspect(state.name)} dropped cordon on runner #{inspect(runner_pid)} " <>
            "after owner #{inspect(owner_pid)} exited"
        )
      end)

      serve_waiting_on_room(%{state | cordons: Map.new(remaining)})
    end
  end

  defp handle_down(%Pool{} = state, {:DOWN, ref, :process, pid, reason}) do
    state = maybe_drop_waiting(state, pid)

    state =
      case state.callers do
        %{^pid => %Caller{monitor_ref: ^ref} = caller} ->
          drop_caller(state, pid, caller)

        %{} ->
          state
      end

    state = drop_owner_cordons(state, ref)

    state =
      case state.runners do
        # A runner that idled out was meant to go; only an unexpected exit is replaced
        # for `:min`. Either way, a runner leaving frees a slot below `:max`, so check
        # for serviceable demand before scheduling `:min` restore so a demand boot
        # filling the floor is counted and never doubled by a restore.
        %{^ref => _} when reason == {:shutdown, :idle} ->
          state |> drop_child_runner(ref) |> boot_for_waiting_callers()

        %{^ref => _} ->
          state
          |> drop_child_runner(ref)
          |> boot_for_waiting_callers()
          |> schedule_restore_min()

        %{} ->
          state
      end

    case state.pending_runners do
      %{^ref => _} ->
        boot_reason = boot_reason(state, ref)
        state = %{state | pending_runners: Map.delete(state.pending_runners, ref)}
        state = state |> reply_grower(ref, {:error, reason}) |> settle_restore(ref, :error)
        # we rate limit this to avoid many failed async boot attempts
        state =
          if has_unmet_servicable_demand?(state) do
            state
            |> maybe_on_grow_end(pid, {:exit, reason}, boot_reason)
            |> schedule_async_boot_runner()
          else
            maybe_on_grow_end(state, pid, {:exit, reason}, boot_reason)
          end

        schedule_restore_min(state)

      %{} ->
        state
    end
  end

  defp reply_grower(%Pool{} = state, ref, reply) do
    case Map.pop(state.growers, ref) do
      {nil, _growers} ->
        state

      {from, growers} ->
        GenServer.reply(from, reply)
        %{state | growers: growers}
    end
  end

  defp maybe_on_grow_end(%Pool{on_grow_end: on_grow_end} = state, pid, result, boot_reason) do
    new_count = runner_count(state)
    meta = %{count: new_count, name: state.name, pid: pid, reason: boot_reason}

    case result do
      :ok -> if on_grow_end, do: on_grow_end.(:ok, meta)
      {:exit, reason} -> if on_grow_end, do: on_grow_end.({:exit, reason}, meta)
    end

    state
  end

  defp maybe_on_shrink(%Pool{} = state) do
    new_count = runner_count(state)
    if state.on_shrink, do: state.on_shrink.(%{count: new_count, name: state.name})

    state
  end

  defp has_unmet_servicable_demand?(%Pool{} = state) do
    waiting_count(state) > pending_capacity(state) and runner_count(state) < state.max
  end

  # How many waiting callers the runners still booting will take. With an
  # `:infinity` `:max_concurrency`, one pending runner takes them all.
  defp pending_capacity(%Pool{max_concurrency: :infinity} = state) do
    if map_size(state.pending_runners) > 0, do: :infinity, else: 0
  end

  defp pending_capacity(%Pool{} = state) do
    map_size(state.pending_runners) * state.max_concurrency
  end

  defp handle_runner_async_up(%Pool{} = state, pid, ref) when is_pid(pid) and is_reference(ref) do
    %{^ref => task_pid} = state.pending_runners
    Process.demonitor(ref, [:flush])

    boot_reason = boot_reason(state, ref)
    new_state = %{state | pending_runners: Map.delete(state.pending_runners, ref)}
    {runner, new_state} = put_runner(new_state, pid)
    new_state = maybe_on_grow_end(new_state, task_pid, :ok, boot_reason)
    new_state = new_state |> reply_grower(ref, {:ok, pid}) |> settle_restore(ref, :ok)

    serve_waiting_on_new_runner(new_state, runner)
  end

  # A `:pack` pool serves each waiting caller through `select_runner/1`, the same
  # choice as every other checkout. Today the new runner is the only one with
  # room here: callers wait only when every runner is full, and a freed slot goes
  # straight to a waiter. Going through the selector keeps that true should an
  # older runner ever have room. The runner is chosen before the caller is
  # popped, so a caller is never taken off the queue without a runner to go to.
  defp serve_waiting_on_new_runner(%Pool{placement: :pack} = state, _runner) do
    with %RunnerState{} = runner <- select_runner(state),
         {%WaitingState{} = next, state} <- pop_next_waiting_caller(state) do
      state
      |> reply_runner_checkout(runner, next.from, next.monitor_ref)
      |> serve_waiting_on_new_runner(runner)
    else
      nil -> state
      {nil, state} -> state
    end
  end

  # Bypasses `select_runner/1`; this is safe only because a runner that has just
  # booted cannot be cordoned yet.
  defp serve_waiting_on_new_runner(%Pool{placement: :spread} = new_state, runner) do
    # pop waiting callers up to max_concurrency, but we must handle:
    # 1. the case where we have no waiting callers
    # 2. the case where we process a DOWN for the new runner as we pop DOWNs
    #   looking for fresh waiting
    # 3. if we still have waiting callers at the end, boot more runners if we have capacity
    # `Stream.iterate/2` rather than a range: `:max_concurrency` may be `:infinity`,
    # and the `i <= acc.max_concurrency` check below bounds a finite one.
    Enum.reduce_while(Stream.iterate(1, &(&1 + 1)), new_state, fn i, acc ->
      with {:ok, %RunnerState{} = runner} <- Map.fetch(acc.runners, runner.monitor_ref),
           true <- i <= acc.max_concurrency do
        case pop_next_waiting_caller(acc) do
          {%WaitingState{} = next, acc} ->
            {:cont, reply_runner_checkout(acc, runner, next.from, next.monitor_ref)}

          {nil, acc} ->
            {:halt, acc}
        end
      else
        _ -> {:halt, acc}
      end
    end)
  end

  defp deadline(timeout) when is_integer(timeout) do
    t1 = System.monotonic_time()
    {t1, t1 + System.convert_time_unit(timeout, :millisecond, :native)}
  end

  defp deadline(:infinity) do
    {System.monotonic_time(), :infinity}
  end

  defp deadline_expired?(deadline) when is_integer(deadline) do
    System.monotonic_time() >= deadline
  end

  defp deadline_expired?(:infinity), do: false
end
