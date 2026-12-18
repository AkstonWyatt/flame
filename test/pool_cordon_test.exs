defmodule FLAME.PoolCordonTest do
  # `FLAME.Pool.cordon_runner/3` and `uncordon_runner/3`. Runners are told apart
  # by the order they joined the pool (`RunnerState.seq`). Each placed child
  # holds one checkout on its runner until it is killed or the test process exits.
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog

  alias FLAME.Pool

  setup config do
    if runner = config[:runner] do
      start_supervised!({Pool, Keyword.merge(runner, name: config.test)})
      {:ok, pool_pid: Process.whereis(config.test)}
    else
      :ok
    end
  end

  defp place(config, test_pid \\ self()) do
    child =
      Task.child_spec(fn ->
        ref = Process.monitor(test_pid)
        receive do: ({:DOWN, ^ref, _, _, _} -> :ok)
      end)

    {:ok, pid} = FLAME.place_child(config.test, child, link: false)
    pid
  end

  defp place_async(config) do
    test_pid = self()
    Task.async(fn -> place(config, test_pid) end)
  end

  defp runner_of(pool_pid, child) do
    state = :sys.get_state(pool_pid)
    %{runner_ref: ref} = Map.fetch!(state.callers, child)
    Map.fetch!(state.runners, ref).seq
  end

  defp runner_pid(pool_pid, seq) do
    pool_pid
    |> :sys.get_state()
    |> Map.fetch!(:runners)
    |> Map.values()
    |> Enum.find(&(&1.seq == seq))
    |> Map.fetch!(:pid)
  end

  defp counts(pool_pid) do
    pool_pid
    |> :sys.get_state()
    |> Map.fetch!(:runners)
    |> Map.values()
    |> Enum.sort_by(& &1.seq)
    |> Enum.map(& &1.count)
  end

  defp waiting(pool_pid), do: FLAME.Queue.size(:sys.get_state(pool_pid).waiting)

  defp monitors_on(pool_pid, target_pid) do
    {:monitors, monitors} = Process.info(pool_pid, :monitors)
    Enum.count(monitors, &(&1 == {:process, target_pid}))
  end

  defp release(pool_pid, child) do
    Process.exit(child, :kill)
    wait_for(fn -> not is_map_key(:sys.get_state(pool_pid).callers, child) end)
  end

  defp shape(config, pool_pid, limit, shape) do
    children = for _ <- 1..(limit * length(shape)), do: place(config)
    assert counts(pool_pid) == List.duplicate(limit, length(shape))

    by_runner = Enum.group_by(children, &runner_of(pool_pid, &1))

    shape
    |> Enum.with_index(1)
    |> Enum.each(fn {count, seq} ->
      by_runner
      |> Map.fetch!(seq)
      |> Enum.take(limit - count)
      |> Enum.each(&release(pool_pid, &1))
    end)

    assert counts(pool_pid) == shape
    by_runner
  end

  defp cordon_from_owner(pool, runner_pids) do
    parent = self()

    owner =
      spawn(fn ->
        ref = Process.monitor(parent)
        Enum.each(List.wrap(runner_pids), fn pid -> :ok = Pool.cordon_runner(pool, pid) end)
        send(parent, {:cordoned, self()})
        receive do: ({:DOWN, ^ref, _, _, _} -> :ok)
      end)

    assert_receive {:cordoned, ^owner}, 5_000
    owner
  end

  defp hold_boot(test_pid, opts \\ []) do
    boots = Keyword.get(opts, :boots)

    fn %{pid: boot} ->
      if boots, do: :atomics.add_get(boots, 1, 1)
      send(test_pid, {:booting, boot})

      receive do
        :release -> :ok
      after
        10_000 -> :ok
      end
    end
  end

  defp has_message?(pid, matcher) do
    {:messages, messages} = Process.info(pid, :messages)
    Enum.any?(messages, matcher)
  end

  defp wait_for(fun, tries \\ 100) do
    cond do
      fun.() ->
        :ok

      tries == 0 ->
        flunk("condition not met in time")

      true ->
        Process.sleep(20)
        wait_for(fun, tries - 1)
    end
  end

  describe "selection and placement" do
    @tag runner: [min: 3, max: 3, max_concurrency: 4, placement: :pack]
    test ":pack skips cordoned runners, including the fullest with room",
         %{pool_pid: pool_pid} = config do
      shape(config, pool_pid, 4, [3, 2, 1])

      # :pack would pick runner 1 (fullest with room)
      assert :ok = Pool.cordon_runner(config.test, runner_pid(pool_pid, 1))
      assert runner_of(pool_pid, place(config)) == 2

      # :pack would now pick runner 2 (count 3 vs runner 3's count 1)
      assert :ok = Pool.cordon_runner(config.test, runner_pid(pool_pid, 2))
      assert runner_of(pool_pid, place(config)) == 3
      assert counts(pool_pid) == [3, 3, 2]
    end

    @tag runner: [min: 3, max: 3, max_concurrency: 4, placement: :spread]
    test ":spread skips cordoned runners, including the emptiest",
         %{pool_pid: pool_pid} = config do
      shape(config, pool_pid, 4, [3, 1, 0])

      # :spread would pick runner 3 (emptiest)
      assert :ok = Pool.cordon_runner(config.test, runner_pid(pool_pid, 3))
      assert runner_of(pool_pid, place(config)) == 2

      # :spread would now pick runner 2 (count 2 vs runner 1's count 3)
      assert :ok = Pool.cordon_runner(config.test, runner_pid(pool_pid, 2))
      assert runner_of(pool_pid, place(config)) == 1
      assert counts(pool_pid) == [4, 2, 0]
    end

    @tag runner: [min: 2, max: 2, max_concurrency: 2, placement: :pack]
    test "existing children stay counted and a full runner stays full after uncordon",
         %{pool_pid: pool_pid} = config do
      by_runner = shape(config, pool_pid, 2, [2, 1])
      first_runner = runner_pid(pool_pid, 1)

      assert :ok = Pool.cordon_runner(config.test, first_runner)
      assert Enum.all?(Map.fetch!(by_runner, 1), &Process.alive?/1)
      assert counts(pool_pid) == [2, 1]

      assert :ok = Pool.uncordon_runner(config.test, first_runner)
      assert counts(pool_pid) == [2, 1]

      # runner 1 is still at max_concurrency, so the placement goes to runner 2
      assert runner_of(pool_pid, place(config)) == 2
      assert counts(pool_pid) == [2, 2]

      # another caller must wait until a child on runner 1 ends
      task = place_async(config)
      wait_for(fn -> waiting(pool_pid) == 1 end)

      [first_runner_child | _] = Map.fetch!(by_runner, 1)
      release(pool_pid, first_runner_child)
      assert runner_of(pool_pid, Task.await(task)) == 1
      assert counts(pool_pid) == [2, 2]
    end

    @tag runner: [min: 2, max: 3, max_concurrency: 2, placement: :spread]
    test "with other runners full below :max, boots a new runner instead of using the cordoned one",
         %{pool_pid: pool_pid} = config do
      shape(config, pool_pid, 2, [1, 2])
      assert :ok = Pool.cordon_runner(config.test, runner_pid(pool_pid, 1))

      assert runner_of(pool_pid, place(config)) == 3
      assert counts(pool_pid) == [1, 2, 1]
    end

    for placement <- [:spread, :pack] do
      @tag runner: [min: 1, max: 2, max_concurrency: 2, placement: placement]
      test "#{placement}: single cordoned runner below :max boots another without raising",
           %{pool_pid: pool_pid} = config do
        assert :ok = Pool.cordon_runner(config.test, runner_pid(pool_pid, 1))

        assert runner_of(pool_pid, place(config)) == 2
        assert Process.whereis(config.test) == pool_pid
        assert counts(pool_pid) == [0, 1]
      end

      @tag runner: [min: 1, max: 1, max_concurrency: 2, placement: placement]
      test "#{placement}: single cordoned runner at :max queues the caller without raising",
           %{pool_pid: pool_pid} = config do
        runner = runner_pid(pool_pid, 1)
        assert :ok = Pool.cordon_runner(config.test, runner)

        task = place_async(config)
        wait_for(fn -> waiting(pool_pid) == 1 end)
        assert Process.whereis(config.test) == pool_pid
        assert counts(pool_pid) == [0]

        assert :ok = Pool.uncordon_runner(config.test, runner)
        assert runner_of(pool_pid, Task.await(task)) == 1
        assert counts(pool_pid) == [1]
      end
    end
  end

  describe "uncordon_runner/3" do
    @tag runner: [min: 2, max: 2, max_concurrency: 4, placement: :pack]
    test ":pack makes the uncordoned runner eligible for the next placement",
         %{pool_pid: pool_pid} = config do
      shape(config, pool_pid, 4, [3, 1])
      first_runner = runner_pid(pool_pid, 1)

      assert :ok = Pool.cordon_runner(config.test, first_runner)
      assert runner_of(pool_pid, place(config)) == 2
      assert counts(pool_pid) == [3, 2]

      assert :ok = Pool.uncordon_runner(config.test, first_runner)
      assert runner_of(pool_pid, place(config)) == 1
      assert counts(pool_pid) == [4, 2]
    end

    @tag runner: [min: 2, max: 2, max_concurrency: 4, placement: :spread]
    test ":spread makes the uncordoned runner eligible for the next placement",
         %{pool_pid: pool_pid} = config do
      shape(config, pool_pid, 4, [3, 1])
      second_runner = runner_pid(pool_pid, 2)

      assert :ok = Pool.cordon_runner(config.test, second_runner)
      assert runner_of(pool_pid, place(config)) == 1
      assert counts(pool_pid) == [4, 1]

      assert :ok = Pool.uncordon_runner(config.test, second_runner)
      assert runner_of(pool_pid, place(config)) == 2
      assert counts(pool_pid) == [4, 2]
    end

    @tag runner: [min: 2, max: 2, max_concurrency: 2, placement: :spread]
    test "at :max, waiting caller is served when the cordoned runner is uncordoned",
         %{pool_pid: pool_pid} = config do
      shape(config, pool_pid, 2, [1, 2])
      first_runner = runner_pid(pool_pid, 1)
      assert :ok = Pool.cordon_runner(config.test, first_runner)

      task = place_async(config)
      wait_for(fn -> waiting(pool_pid) == 1 end)

      assert :ok = Pool.uncordon_runner(config.test, first_runner)
      assert runner_of(pool_pid, Task.await(task)) == 1
      assert counts(pool_pid) == [2, 2]
    end

    @tag runner: [min: 1, max: 1, max_concurrency: 2]
    test "non-owner uncordon removes the owner monitor and logs at :notice",
         %{pool_pid: pool_pid} = config do
      runner = runner_pid(pool_pid, 1)
      owner = cordon_from_owner(config.test, runner)
      assert monitors_on(pool_pid, owner) == 1

      log =
        capture_log([level: :notice], fn ->
          assert :ok = Pool.uncordon_runner(config.test, runner)
        end)

      assert :sys.get_state(pool_pid).cordons == %{}
      assert monitors_on(pool_pid, owner) == 0

      assert log =~
               ~r/\[notice\].*uncordoned runner #{Regex.escape(inspect(runner))}.*#{Regex.escape(inspect(owner))}/
    end
  end

  describe "return values" do
    @tag runner: [min: 1, max: 1, max_concurrency: 2]
    test "cordon and uncordon return expected results and avoid duplicate monitors",
         %{pool_pid: pool_pid} = config do
      runner = runner_pid(pool_pid, 1)

      assert {:error, :not_found} = Pool.cordon_runner(config.test, self())
      assert {:error, :not_cordoned} = Pool.uncordon_runner(config.test, runner)
      assert {:error, :not_cordoned} = Pool.uncordon_runner(config.test, self())

      assert :ok = Pool.cordon_runner(config.test, runner)
      assert monitors_on(pool_pid, self()) == 1

      # idempotent for the same owner: no second monitor
      assert :ok = Pool.cordon_runner(config.test, runner)
      assert monitors_on(pool_pid, self()) == 1

      # another process gets :already_cordoned
      other_result = Task.async(fn -> Pool.cordon_runner(config.test, runner) end) |> Task.await()
      assert other_result == {:error, :already_cordoned}
      assert monitors_on(pool_pid, self()) == 1
    end
  end

  describe "owner lifecycle" do
    @tag runner: [min: 1, max: 1, max_concurrency: 2]
    test "owner dying drops its cordon, logs at :notice, serves waiters, and allows re-cordoning",
         %{pool_pid: pool_pid} = config do
      runner = runner_pid(pool_pid, 1)
      owner = cordon_from_owner(config.test, runner)

      task = place_async(config)
      wait_for(fn -> waiting(pool_pid) == 1 end)

      log =
        capture_log([level: :notice], fn ->
          Process.exit(owner, :kill)

          wait_for(fn ->
            :sys.get_state(pool_pid).cordons == %{} and monitors_on(pool_pid, owner) == 0
          end)
        end)

      assert runner_of(pool_pid, Task.await(task)) == 1
      assert :sys.get_state(pool_pid).cordons == %{}
      assert monitors_on(pool_pid, owner) == 0

      assert log =~
               ~r/\[notice\].*dropped cordon on runner #{Regex.escape(inspect(runner))}.*#{Regex.escape(inspect(owner))}/

      # a new process can cordon the runner after the previous owner died
      assert :ok = Pool.cordon_runner(config.test, runner)
      assert monitors_on(pool_pid, self()) == 1
    end

    @tag runner: [min: 2, max: 2, max_concurrency: 2]
    test "owner holding two cordons dies and both cordons drop",
         %{pool_pid: pool_pid} = config do
      first_runner = runner_pid(pool_pid, 1)
      second_runner = runner_pid(pool_pid, 2)
      owner = cordon_from_owner(config.test, [first_runner, second_runner])

      assert map_size(:sys.get_state(pool_pid).cordons) == 2
      assert monitors_on(pool_pid, owner) == 2

      capture_log([level: :notice], fn ->
        Process.exit(owner, :kill)

        wait_for(fn ->
          :sys.get_state(pool_pid).cordons == %{} and monitors_on(pool_pid, owner) == 0
        end)
      end)

      assert :sys.get_state(pool_pid).cordons == %{}
      assert monitors_on(pool_pid, owner) == 0
      assert runner_of(pool_pid, place(config)) in [1, 2]
      assert runner_of(pool_pid, place(config)) in [1, 2]
      assert counts(pool_pid) == [1, 1]
    end

    @tag runner: [min: 2, max: 2, max_concurrency: 2]
    test "owner holding two cordons drops both on the first :DOWN and flushes the second monitor",
         %{pool_pid: pool_pid} = config do
      first_runner = runner_pid(pool_pid, 1)
      second_runner = runner_pid(pool_pid, 2)
      owner = cordon_from_owner(config.test, [first_runner, second_runner])

      assert map_size(:sys.get_state(pool_pid).cordons) == 2
      assert monitors_on(pool_pid, owner) == 2

      test_pid = self()

      :sys.install(
        pool_pid,
        {fn acc, event, _state ->
           case {acc, event} do
             {_, {:in, {:DOWN, ref, :process, ^owner, _reason}}} ->
               ref

             {ref, {:noreply, state}} when is_reference(ref) ->
               send(
                 test_pid,
                 {:handled_owner_down, ref, state.cordons, monitors_on(self(), owner)}
               )

               nil

             _ ->
               nil
           end
         end, nil}
      )

      log =
        capture_log([level: :notice], fn ->
          :sys.suspend(pool_pid)
          Process.exit(owner, :kill)

          wait_for(fn ->
            {:messages, messages} = Process.info(pool_pid, :messages)
            Enum.count(messages, &match?({:DOWN, _, :process, ^owner, :killed}, &1)) == 2
          end)

          :sys.resume(pool_pid)

          assert_receive {:handled_owner_down, _ref, cordons_after_first, monitors_after_first},
                         5_000

          assert cordons_after_first == %{}
          assert monitors_after_first == 0
          # Synchronize past the mailbox to confirm no stale second :DOWN arrived
          assert :sys.get_state(pool_pid).cordons == %{}
        end)

      refute_received {:handled_owner_down, _, _, _}
      assert monitors_on(pool_pid, owner) == 0

      assert log =~
               ~r/\[notice\].*dropped cordon on runner #{Regex.escape(inspect(first_runner))}.*#{Regex.escape(inspect(owner))}/

      assert log =~
               ~r/\[notice\].*dropped cordon on runner #{Regex.escape(inspect(second_runner))}.*#{Regex.escape(inspect(owner))}/

      assert :ok = Pool.cordon_runner(config.test, first_runner)
      assert :ok = Pool.cordon_runner(config.test, second_runner)
    end

    @tag runner: [min: 1, max: 1, max_concurrency: 1]
    test "owner that also holds a checkout dies and leaves pool state consistent",
         %{pool_pid: pool_pid} = config do
      runner = runner_pid(pool_pid, 1)
      parent = self()

      child_spec =
        Task.child_spec(fn ->
          ref = Process.monitor(parent)
          :ok = Pool.cordon_runner(config.test, runner)
          send(parent, {:dual_ready, self()})
          receive do: ({:DOWN, ^ref, _, _, _} -> :ok)
        end)

      {:ok, dual} = FLAME.place_child(config.test, child_spec, link: false)
      assert_receive {:dual_ready, ^dual}, 5_000

      state = :sys.get_state(pool_pid)
      assert is_map_key(state.callers, dual)
      assert map_size(state.cordons) == 1
      assert monitors_on(pool_pid, dual) == 2
      assert counts(pool_pid) == [1]

      waiter = place_async(config)
      wait_for(fn -> waiting(pool_pid) == 1 end)

      capture_log([level: :notice], fn ->
        Process.exit(dual, :kill)

        wait_for(fn ->
          state = :sys.get_state(pool_pid)

          state.cordons == %{} and not is_map_key(state.callers, dual) and
            monitors_on(pool_pid, dual) == 0
        end)
      end)

      next_child = Task.await(waiter)
      assert runner_of(pool_pid, next_child) == 1

      state = :sys.get_state(pool_pid)
      refute is_map_key(state.callers, dual)
      assert state.cordons == %{}
      assert monitors_on(pool_pid, dual) == 0
      assert counts(pool_pid) == [1]

      release(pool_pid, next_child)
      state = :sys.get_state(pool_pid)
      assert state.callers == %{}
      assert counts(pool_pid) == [0]
    end
  end

  describe "waiting callers and queue integrity" do
    @tag runner: [min: 2, max: 2, max_concurrency: 2, placement: :pack]
    test "child ending on cordoned runner keeps waiter order, single monitor, and skips cordoned runner",
         %{pool_pid: pool_pid} = config do
      by_runner = shape(config, pool_pid, 2, [2, 2])
      first_runner = runner_pid(pool_pid, 1)
      assert :ok = Pool.cordon_runner(config.test, first_runner)

      first_waiter = place_async(config)
      wait_for(fn -> waiting(pool_pid) == 1 end)
      second_waiter = place_async(config)
      wait_for(fn -> waiting(pool_pid) == 2 end)

      assert monitors_on(pool_pid, first_waiter.pid) == 1
      assert monitors_on(pool_pid, second_waiter.pid) == 1

      # child ends on cordoned runner 1: pool is at :max, uncordoned runner 2 is full
      release(pool_pid, hd(Map.fetch!(by_runner, 1)))
      assert counts(pool_pid) == [1, 2]
      assert waiting(pool_pid) == 2
      assert monitors_on(pool_pid, first_waiter.pid) == 1
      assert monitors_on(pool_pid, second_waiter.pid) == 1

      # freeing a slot on uncordoned runner 2 serves first_waiter first (kept queue position)
      release(pool_pid, hd(Map.fetch!(by_runner, 2)))
      assert runner_of(pool_pid, Task.await(first_waiter)) == 2
      assert waiting(pool_pid) == 1
      assert counts(pool_pid) == [1, 2]

      # uncordoning runner 1 serves second_waiter
      assert :ok = Pool.uncordon_runner(config.test, first_runner)
      assert runner_of(pool_pid, Task.await(second_waiter)) == 1
      assert counts(pool_pid) == [2, 2]
    end

    @tag runner: [min: 1, max: 1, max_concurrency: 1, placement: :spread]
    test "when the only free slot is on a cordoned runner below :max, boots a runner for the waiter",
         %{pool_pid: pool_pid} = config do
      by_runner = shape(config, pool_pid, 1, [1])
      first_runner = runner_pid(pool_pid, 1)
      assert :ok = Pool.cordon_runner(config.test, first_runner)

      first_waiter = place_async(config)
      wait_for(fn -> waiting(pool_pid) == 1 end)
      second_waiter = place_async(config)
      wait_for(fn -> waiting(pool_pid) == 2 end)

      # Raising :max boots one runner after the debounce, serving first_waiter and
      # leaving second_waiter queued below :max with no pending boot or timer.
      assert :ok = Pool.update_limits(config.test, max: 3)
      assert runner_of(pool_pid, Task.await(first_waiter, 5_000)) == 2
      assert waiting(pool_pid) == 1
      state = :sys.get_state(pool_pid)
      assert state.pending_runners == %{}
      assert state.async_boot_timer == nil

      # child ends on cordoned runner 1 -> only free slot is cordoned, boots runner 3 immediately
      release(pool_pid, hd(Map.fetch!(by_runner, 1)))
      child = Task.await(second_waiter, 5_000)
      assert runner_of(pool_pid, child) == 3
      assert counts(pool_pid) == [0, 1, 1]
    end

    for placement <- [:spread, :pack] do
      test "#{placement}: a runner booting while another is cordoned takes waiting callers",
           config do
        start_supervised!(
          {Pool,
           name: config.test,
           min: 1,
           max: 2,
           max_concurrency: 2,
           placement: unquote(placement),
           on_grow_start: hold_boot(self())}
        )

        pool_pid = Process.whereis(config.test)
        assert :ok = Pool.cordon_runner(config.test, runner_pid(pool_pid, 1))

        tasks = for _ <- 1..2, do: place_async(config)
        assert_receive {:booting, boot}, 5_000
        wait_for(fn -> waiting(pool_pid) == 2 end)

        send(boot, :release)
        placed = Task.await_many(tasks, 5_000)
        assert Enum.map(placed, &runner_of(pool_pid, &1)) == [2, 2]
        assert counts(pool_pid) == [0, 2]
      end
    end

    @tag runner: [min: 2, max: 2, max_concurrency: 1, placement: :spread]
    test "update_limits/3 raised while a cordoned runner has room does not hand it a caller",
         %{pool_pid: pool_pid} = config do
      shape(config, pool_pid, 1, [1, 1])
      first_runner = runner_pid(pool_pid, 1)
      assert :ok = Pool.cordon_runner(config.test, first_runner)

      first_waiter = place_async(config)
      wait_for(fn -> waiting(pool_pid) == 1 end)
      second_waiter = place_async(config)
      wait_for(fn -> waiting(pool_pid) == 2 end)

      assert :ok = Pool.update_limits(config.test, max_concurrency: 2)

      # uncordoned runner 2 takes one waiter; cordoned runner 1 gets none
      assert runner_of(pool_pid, Task.await(first_waiter)) == 2
      assert counts(pool_pid) == [1, 2]
      assert waiting(pool_pid) == 1

      assert :ok = Pool.uncordon_runner(config.test, first_runner)
      assert runner_of(pool_pid, Task.await(second_waiter)) == 1
      assert counts(pool_pid) == [2, 2]
    end
  end

  describe "boot scheduling and debounce" do
    test "frees on a cordoned runner with no timer boot immediately on the first free without starting a debounce",
         config do
      start_supervised!(
        {Pool,
         name: config.test,
         min: 1,
         max: 1,
         max_concurrency: 5,
         placement: :spread,
         on_grow_start: hold_boot(self())}
      )

      pool_pid = Process.whereis(config.test)
      by_runner = shape(config, pool_pid, 5, [5])
      first_runner = runner_pid(pool_pid, 1)
      assert :ok = Pool.cordon_runner(config.test, first_runner)

      first_batch = for _ <- 1..5, do: place_async(config)
      wait_for(fn -> waiting(pool_pid) == 5 end)
      last_waiter = place_async(config)
      wait_for(fn -> waiting(pool_pid) == 6 end)

      assert :ok = Pool.update_limits(config.test, max: 3)
      assert_receive {:booting, first_boot}, 2_500
      send(first_boot, :release)

      assert Enum.map(Task.await_many(first_batch, 5_000), &runner_of(pool_pid, &1)) == [
               2,
               2,
               2,
               2,
               2
             ]

      state = :sys.get_state(pool_pid)
      assert state.pending_runners == %{}
      assert state.async_boot_timer == nil
      assert waiting(pool_pid) == 1

      [first_child | rest] = Map.fetch!(by_runner, 1)

      # First free starts the boot immediately (matching checkout_runner/3)
      release(pool_pid, first_child)
      assert_receive {:booting, boot}, 500
      assert :sys.get_state(pool_pid).async_boot_timer == nil

      # Subsequent frees while the boot is pending do not start another boot or set a timer
      for child <- rest do
        release(pool_pid, child)
        state = :sys.get_state(pool_pid)
        assert map_size(state.pending_runners) == 1
        assert state.async_boot_timer == nil
        assert waiting(pool_pid) == 1
        assert monitors_on(pool_pid, last_waiter.pid) == 1
      end

      send(boot, :release)
      assert runner_of(pool_pid, Task.await(last_waiter, 5_000)) == 3
      assert counts(pool_pid) == [0, 5, 1]
    end

    test "free on a cordoned runner inside a debounce window does not reset the running async_boot_timer",
         config do
      test_pid = self()
      attempts = :atomics.new(1, [])

      fail_first_boot = fn %{pid: boot} ->
        case :atomics.add_get(attempts, 1, 1) do
          1 ->
            send(test_pid, {:boot_attempt, 1, boot})

            receive do
              :fail -> exit({:shutdown, :failed_boot})
            after
              10_000 -> exit({:shutdown, :failed_boot})
            end

          2 ->
            send(test_pid, {:boot_started, boot})
            :ok
        end
      end

      start_supervised!(
        {Pool,
         name: config.test,
         min: 1,
         max: 2,
         max_concurrency: 2,
         placement: :spread,
         on_grow_start: fail_first_boot,
         on_grow_end: fn result, _meta -> send(test_pid, {:boot_ended, result}) end}
      )

      pool_pid = Process.whereis(config.test)
      by_runner = shape(config, pool_pid, 2, [2])
      assert :ok = Pool.cordon_runner(config.test, runner_pid(pool_pid, 1))

      waiter = place_async(config)
      assert_receive {:boot_attempt, 1, boot_pid}, 5_000
      wait_for(fn -> waiting(pool_pid) == 1 end)

      [first_child, _second_child] = Map.fetch!(by_runner, 1)
      waiter_pid = waiter.pid

      :sys.install(
        pool_pid,
        {fn acc, event, _state ->
           case {acc, event} do
             {_, {:in, {:DOWN, _ref, :process, pid, _reason}}}
             when pid in [boot_pid, first_child] ->
               pid

             {pid, {:noreply, state}} when is_pid(pid) ->
               send(test_pid, {:after_down, pid, state, monitors_on(self(), waiter_pid)})
               nil

             _ ->
               nil
           end
         end, nil}
      )

      # Queue the boot failure :DOWN and then the child exit :DOWN while the pool is
      # suspended, so the child exit is guaranteed to run inside the debounce window.
      :sys.suspend(pool_pid)
      send(boot_pid, :fail)
      wait_for(fn -> has_message?(pool_pid, &match?({:DOWN, _, :process, ^boot_pid, _}, &1)) end)
      Process.exit(first_child, :kill)

      wait_for(fn ->
        has_message?(pool_pid, &match?({:DOWN, _, :process, ^first_child, :killed}, &1))
      end)

      :sys.resume(pool_pid)

      assert_receive {:boot_ended, {:exit, {:shutdown, :failed_boot}}}, 5_000
      assert_receive {:after_down, ^boot_pid, state_after_fail, _}, 5_000
      assert_receive {:after_down, ^first_child, state_after_free, waiter_monitors}, 5_000

      assert is_reference(state_after_fail.async_boot_timer)
      assert state_after_free.async_boot_timer == state_after_fail.async_boot_timer
      assert state_after_free.pending_runners == %{}
      assert FLAME.Queue.size(state_after_free.waiting) == 1
      assert waiter_monitors == 1

      # Original debounce fires and serves the waiter on a single retry
      assert_receive {:boot_started, _}, 2_500
      assert runner_of(pool_pid, Task.await(waiter, 5_000)) == 2
      assert counts(pool_pid) == [1, 1]
      assert :atomics.get(attempts, 1) == 2
    end

    test "no cordon: frees on an over-cap runner below :max boot immediately without resetting a timer",
         config do
      start_supervised!(
        {Pool,
         name: config.test,
         min: 1,
         max: 1,
         max_concurrency: 10,
         placement: :spread,
         on_grow_start: hold_boot(self())}
      )

      pool_pid = Process.whereis(config.test)
      by_runner = shape(config, pool_pid, 10, [10])
      assert :ok = Pool.update_limits(config.test, max_concurrency: 2)

      first_batch = for _ <- 1..2, do: place_async(config)
      wait_for(fn -> waiting(pool_pid) == 2 end)
      last_waiter = place_async(config)
      wait_for(fn -> waiting(pool_pid) == 3 end)

      assert :ok = Pool.update_limits(config.test, max: 3)
      assert_receive {:booting, first_boot}, 2_500
      send(first_boot, :release)
      assert Enum.map(Task.await_many(first_batch, 5_000), &runner_of(pool_pid, &1)) == [2, 2]

      state = :sys.get_state(pool_pid)
      assert state.pending_runners == %{}
      assert state.async_boot_timer == nil
      assert waiting(pool_pid) == 1

      [first_child | rest] = Map.fetch!(by_runner, 1)

      # First free leaves runner 1 at count 9 (>= max_concurrency 2) and boots immediately
      release(pool_pid, first_child)
      assert_receive {:booting, boot}, 500
      assert :sys.get_state(pool_pid).async_boot_timer == nil

      # More frees while over cap and boot is pending keep the single boot and single monitor
      for child <- Enum.take(rest, 5) do
        release(pool_pid, child)
        state = :sys.get_state(pool_pid)
        assert map_size(state.pending_runners) == 1
        assert state.async_boot_timer == nil
        assert monitors_on(pool_pid, last_waiter.pid) == 1
      end

      send(boot, :release)
      assert runner_of(pool_pid, Task.await(last_waiter, 5_000)) == 3
      assert counts(pool_pid) == [4, 2, 1]
    end

    @tag runner: [min: 2, max: 3, max_concurrency: 2, placement: :spread]
    test "boundary: free on a cordoned runner below :max with no waiting callers does not boot or set timer",
         %{pool_pid: pool_pid} = config do
      by_runner = shape(config, pool_pid, 2, [2, 2])
      assert :ok = Pool.cordon_runner(config.test, runner_pid(pool_pid, 1))

      Process.exit(runner_pid(pool_pid, 2), :kill)
      wait_for(fn -> map_size(:sys.get_state(pool_pid).runners) == 1 end)

      release(pool_pid, hd(Map.fetch!(by_runner, 1)))
      state = :sys.get_state(pool_pid)
      assert map_size(state.runners) == 1
      assert state.pending_runners == %{}
      assert state.async_boot_timer == nil
    end

    test "boundary: free on a cordoned runner does not start a second boot when pending_capacity equals waiting count",
         config do
      boots = :atomics.new(1, [])

      start_supervised!(
        {Pool,
         name: config.test,
         min: 2,
         max: 3,
         max_concurrency: 2,
         placement: :spread,
         on_grow_start: hold_boot(self(), boots: boots)}
      )

      pool_pid = Process.whereis(config.test)
      by_runner = shape(config, pool_pid, 2, [2, 2])
      assert :ok = Pool.cordon_runner(config.test, runner_pid(pool_pid, 1))
      assert :ok = Pool.update_limits(config.test, max_concurrency: 1)

      # waiter boots 1 runner immediately (pending_capacity == 1 == waiting)
      waiter = place_async(config)
      assert_receive {:booting, boot}, 500
      wait_for(fn -> waiting(pool_pid) == 1 end)

      # killing runner 2 leaves runner_count (1 + 1 pending) < max (3)
      Process.exit(runner_pid(pool_pid, 2), :kill)
      wait_for(fn -> map_size(:sys.get_state(pool_pid).runners) == 1 end)

      # freeing children on cordoned runner 1 while waiting == pending_capacity == 1
      # must not boot a second runner even though runner_count < max
      for child <- Map.fetch!(by_runner, 1) do
        release(pool_pid, child)
        state = :sys.get_state(pool_pid)
        assert Map.values(state.pending_runners) == [boot]
        assert state.async_boot_timer == nil
      end

      send(boot, :release)
      assert runner_of(pool_pid, Task.await(waiter, 5_000)) == 3
      state = :sys.get_state(pool_pid)
      assert map_size(state.runners) == 2
      assert state.pending_runners == %{}
      assert :atomics.get(boots, 1) == 1
      assert counts(pool_pid) == [0, 1]
    end

    test ":async_boot_continue clears timer without booting when uncordon met demand before it fired",
         config do
      boots = :atomics.new(1, [])

      start_supervised!(
        {Pool,
         name: config.test,
         min: 1,
         max: 1,
         max_concurrency: 1,
         on_grow_start: fn _ -> :atomics.add_get(boots, 1, 1) end}
      )

      pool_pid = Process.whereis(config.test)
      runner = runner_pid(pool_pid, 1)
      assert :ok = Pool.cordon_runner(config.test, runner)

      waiter = place_async(config)
      wait_for(fn -> waiting(pool_pid) == 1 end)

      # Queue update_limits then uncordon_runner while suspended so uncordon runs
      # immediately after the timer is scheduled, well inside the debounce window.
      :sys.suspend(pool_pid)
      update = Task.async(fn -> Pool.update_limits(config.test, max: 2) end)

      wait_for(fn ->
        has_message?(pool_pid, &match?({:"$gen_call", _, {:update_limits, [max: 2]}}, &1))
      end)

      uncordon = Task.async(fn -> Pool.uncordon_runner(config.test, runner) end)

      wait_for(fn ->
        has_message?(pool_pid, &match?({:"$gen_call", _, {:uncordon_runner, ^runner}}, &1))
      end)

      :sys.resume(pool_pid)

      assert :ok = Task.await(update, 5_000)
      assert :ok = Task.await(uncordon, 5_000)
      assert runner_of(pool_pid, Task.await(waiter, 5_000)) == 1

      wait_for(fn -> is_nil(:sys.get_state(pool_pid).async_boot_timer) end, 150)
      state = :sys.get_state(pool_pid)
      assert map_size(state.runners) == 1
      assert state.pending_runners == %{}
      assert :atomics.get(boots, 1) == 0
    end
  end

  describe "runner exit cleanup" do
    test "cordoned demand runner with no children idles out, drops cordon and monitor, and boots nothing with no waiter",
         config do
      boots = :atomics.new(1, [])

      start_supervised!(
        {Pool,
         name: config.test,
         min: 1,
         max: 2,
         max_concurrency: 1,
         idle_shutdown_after: 300,
         on_grow_start: fn _ -> :atomics.add_get(boots, 1, 1) end}
      )

      pool_pid = Process.whereis(config.test)

      # fill the floor runner so the next placement boots a demand runner
      place(config)
      demand_child = place(config)
      assert runner_of(pool_pid, demand_child) == 2
      assert :atomics.get(boots, 1) == 1

      demand = runner_pid(pool_pid, 2)
      assert :ok = Pool.cordon_runner(config.test, demand)
      assert monitors_on(pool_pid, self()) == 1

      ref = Process.monitor(demand)
      release(pool_pid, demand_child)
      assert_receive {:DOWN, ^ref, :process, ^demand, {:shutdown, :idle}}, 2_000

      wait_for(fn -> map_size(:sys.get_state(pool_pid).runners) == 1 end)
      state = :sys.get_state(pool_pid)
      assert state.cordons == %{}
      assert state.pending_runners == %{}
      assert state.async_boot_timer == nil
      assert monitors_on(pool_pid, self()) == 0
      assert :atomics.get(boots, 1) == 1
    end

    @tag runner: [min: 1, max: 2, max_concurrency: 1, idle_shutdown_after: 300]
    test "cordoned demand runner idling out at :max boots a runner for a waiting caller",
         %{pool_pid: pool_pid} = config do
      # fill the floor runner so the next placement boots a demand runner
      place(config)
      demand_child = place(config)
      assert runner_of(pool_pid, demand_child) == 2

      demand = runner_pid(pool_pid, 2)
      assert :ok = Pool.cordon_runner(config.test, demand)
      assert monitors_on(pool_pid, self()) == 1

      # third caller queues because the pool is at :max
      waiter = place_async(config)
      wait_for(fn -> waiting(pool_pid) == 1 end)

      ref = Process.monitor(demand)
      release(pool_pid, demand_child)
      assert_receive {:DOWN, ^ref, :process, ^demand, {:shutdown, :idle}}, 2_000

      waiter_child = Task.await(waiter, 5_000)
      assert runner_of(pool_pid, waiter_child) == 3

      state = :sys.get_state(pool_pid)
      assert state.cordons == %{}
      assert state.pending_runners == %{}
      assert state.async_boot_timer == nil
      assert monitors_on(pool_pid, self()) == 0
      assert counts(pool_pid) == [1, 1]
    end

    @tag runner: [restore_min: true, min: 1, max: 2, max_concurrency: 2]
    test "cordoned runner with children crashes in a restore_min pool and replacement is not cordoned",
         %{pool_pid: pool_pid} = config do
      runner = runner_pid(pool_pid, 1)
      place(config)
      assert counts(pool_pid) == [1]

      assert :ok = Pool.cordon_runner(config.test, runner)
      assert monitors_on(pool_pid, self()) == 1

      Process.exit(runner, :kill)

      wait_for(
        fn ->
          match?([%{pid: pid}] when pid != runner, Map.values(:sys.get_state(pool_pid).runners))
        end,
        200
      )

      state = :sys.get_state(pool_pid)
      assert state.cordons == %{}
      assert state.callers == %{}
      assert monitors_on(pool_pid, self()) == 0
      assert runner_of(pool_pid, place(config)) == 2
    end

    @tag runner: [min: 2, max: 2, max_concurrency: 1]
    test "uncordoned runner crashing at :max while another runner is cordoned boots a runner for a waiting caller",
         %{pool_pid: pool_pid} = config do
      by_runner = shape(config, pool_pid, 1, [1, 1])
      first_runner = runner_pid(pool_pid, 1)
      second_runner = runner_pid(pool_pid, 2)

      release(pool_pid, hd(Map.fetch!(by_runner, 1)))
      assert :ok = Pool.cordon_runner(config.test, first_runner)

      waiter = place_async(config)
      wait_for(fn -> waiting(pool_pid) == 1 end)

      Process.exit(second_runner, :kill)

      waiter_child = Task.await(waiter, 4_000)
      assert runner_of(pool_pid, waiter_child) == 3

      state = :sys.get_state(pool_pid)
      assert map_size(state.runners) == 2
      assert state.pending_runners == %{}
      assert state.async_boot_timer == nil
      assert counts(pool_pid) == [0, 1]
    end

    test "boundary: uncordoned runner crashing with no waiting caller boots nothing", config do
      boots = :atomics.new(1, [])

      start_supervised!(
        {Pool,
         name: config.test,
         min: 2,
         max: 2,
         max_concurrency: 1,
         on_grow_start: fn _ -> :atomics.add_get(boots, 1, 1) end}
      )

      pool_pid = Process.whereis(config.test)
      by_runner = shape(config, pool_pid, 1, [1, 1])
      release(pool_pid, hd(Map.fetch!(by_runner, 1)))
      assert :ok = Pool.cordon_runner(config.test, runner_pid(pool_pid, 1))

      Process.exit(runner_pid(pool_pid, 2), :kill)
      wait_for(fn -> map_size(:sys.get_state(pool_pid).runners) == 1 end)

      state = :sys.get_state(pool_pid)
      assert state.pending_runners == %{}
      assert state.async_boot_timer == nil
      assert :atomics.get(boots, 1) == 0
      assert counts(pool_pid) == [0]
    end

    test "uncordoned runner crashing at :max in a restore_min pool boots once for a waiting caller",
         config do
      boots = :atomics.new(1, [])

      start_supervised!(
        {Pool,
         name: config.test,
         restore_min: true,
         min: 2,
         max: 2,
         max_concurrency: 1,
         on_grow_start: hold_boot(self(), boots: boots)}
      )

      pool_pid = Process.whereis(config.test)
      by_runner = shape(config, pool_pid, 1, [1, 1])
      first_runner = runner_pid(pool_pid, 1)
      second_runner = runner_pid(pool_pid, 2)

      release(pool_pid, hd(Map.fetch!(by_runner, 1)))
      assert :ok = Pool.cordon_runner(config.test, first_runner)

      waiter = place_async(config)
      wait_for(fn -> waiting(pool_pid) == 1 end)

      Process.exit(second_runner, :kill)

      assert_receive {:booting, boot}, 1_000
      state = :sys.get_state(pool_pid)
      assert map_size(state.pending_runners) == 1
      assert state.restore_timer == nil
      assert state.async_boot_timer == nil

      send(boot, :release)
      waiter_child = Task.await(waiter, 4_000)
      assert runner_of(pool_pid, waiter_child) == 3

      state = :sys.get_state(pool_pid)
      assert map_size(state.runners) == 2
      assert state.pending_runners == %{}
      assert state.restore_timer == nil
      assert :atomics.get(boots, 1) == 1
      assert counts(pool_pid) == [0, 1]
    end
  end
end
