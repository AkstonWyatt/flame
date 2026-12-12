defmodule FLAME.PoolPlacementTest do
  # The `:placement` option. Runners are told apart by the order they joined
  # the pool (`RunnerState.seq`): the `:min` runners boot in order, so in a
  # `min: 3` pool they are 1, 2 and 3. Each placed child holds one checkout on
  # its runner until it is killed.
  use ExUnit.Case, async: true

  alias FLAME.Pool

  setup config do
    if runner = config[:runner] do
      start_supervised!({Pool, Keyword.merge(runner, name: config.test)})
      {:ok, pool_pid: Process.whereis(config.test)}
    else
      :ok
    end
  end

  def slow_grow_start(_meta), do: Process.sleep(300)

  # The child lives until it is killed or the test process exits (callers in a
  # task pass the test process), so a runner's
  # Terminator is not left waiting on it when the pool stops.
  defp place(config, test_pid \\ self()) do
    child =
      Task.child_spec(fn ->
        ref = Process.monitor(test_pid)
        receive do: ({:DOWN, ^ref, _, _, _} -> :ok)
      end)

    {:ok, pid} = FLAME.place_child(config.test, child, link: false)
    pid
  end

  # The join order of the runner the child was placed on.
  defp runner_of(pool_pid, child) do
    state = :sys.get_state(pool_pid)
    %{runner_ref: ref} = Map.fetch!(state.callers, child)
    Map.fetch!(state.runners, ref).seq
  end

  # Checkouts per runner, oldest first.
  defp counts(pool_pid) do
    pool_pid
    |> :sys.get_state()
    |> Map.fetch!(:runners)
    |> Map.values()
    |> Enum.sort_by(& &1.seq)
    |> Enum.map(& &1.count)
  end

  defp release(pool_pid, child) do
    Process.exit(child, :kill)
    wait_for(fn -> not is_map_key(:sys.get_state(pool_pid).callers, child) end)
  end

  # Fills every runner to the limit, then releases children until each runner
  # holds the count in `shape` (oldest first).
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

  describe "start_link/1" do
    @tag runner: [min: 0, max: 1]
    test "defaults to :spread", %{pool_pid: pool_pid} do
      assert :sys.get_state(pool_pid).placement == :spread
    end

    for bad <- [:fill, "pack", nil] do
      test "rejects placement #{inspect(bad)}", config do
        assert_raise ArgumentError, ~r/:placement/, fn ->
          Pool.start_link(
            name: Module.concat(config.test, "Bad"),
            min: 0,
            max: 1,
            placement: unquote(bad)
          )
        end
      end
    end
  end

  describe "start under a supervisor" do
    test "a bad placement fails the start", config do
      assert {:error, _} =
               start_supervised({Pool, name: config.test, min: 0, max: 1, placement: :fill})
    end
  end

  describe ":pack" do
    # The issue's table, at a limit of 4 rather than 500:
    # 500, 450, 50 -> the second; 499, 450, 50 -> the first; 500, 500, 50 -> the third.
    for {shape, expected} <- [{[4, 3, 1], 2}, {[3, 2, 1], 1}, {[4, 4, 1], 3}] do
      @tag runner: [min: 3, max: 3, max_concurrency: 4, placement: :pack]
      test "with #{inspect(shape)} places on runner #{expected}",
           %{pool_pid: pool_pid} = config do
        shape(config, pool_pid, 4, unquote(shape))
        assert runner_of(pool_pid, place(config)) == unquote(expected)
      end
    end

    @tag runner: [min: 0, max: 3, max_concurrency: 4, placement: :pack]
    test "fills one runner before booting the next", %{pool_pid: pool_pid} = config do
      for _ <- 1..4, do: place(config)
      assert counts(pool_pid) == [4]

      assert runner_of(pool_pid, place(config)) == 2
      assert runner_of(pool_pid, place(config)) == 2
      assert counts(pool_pid) == [4, 2]
    end

    @tag runner: [min: 3, max: 3, max_concurrency: 4, placement: :pack]
    test "every runner full and the pool at max: the caller waits for a slot",
         %{pool_pid: pool_pid} = config do
      by_runner = shape(config, pool_pid, 4, [4, 4, 4])

      test_pid = self()
      task = Task.async(fn -> place(config, test_pid) end)
      wait_for(fn -> FLAME.Queue.size(:sys.get_state(pool_pid).waiting) == 1 end)
      assert counts(pool_pid) == [4, 4, 4]

      # released capacity goes to the waiting caller
      [child | _] = Map.fetch!(by_runner, 3)
      release(pool_pid, child)
      assert runner_of(pool_pid, Task.await(task)) == 3
      assert counts(pool_pid) == [4, 4, 4]
    end

    @tag runner: [min: 3, max: 4, max_concurrency: 4, placement: :pack]
    test "every runner full below max: boots another runner and places on it",
         %{pool_pid: pool_pid} = config do
      shape(config, pool_pid, 4, [4, 4, 4])
      assert runner_of(pool_pid, place(config)) == 4
      assert counts(pool_pid) == [4, 4, 4, 1]
    end

    @tag runner: [min: 3, max: 3, max_concurrency: 4, placement: :pack]
    test "a tie goes to the older runner", %{pool_pid: pool_pid} = config do
      shape(config, pool_pid, 4, [1, 3, 3])
      assert runner_of(pool_pid, place(config)) == 2

      shape_now = counts(pool_pid)
      assert shape_now == [1, 4, 3]
      assert runner_of(pool_pid, place(config)) == 3
    end

    # Map order usually matches boot order, so the join order is reversed
    # against it here: the tie must be broken by `seq`, not by iteration.
    @tag runner: [min: 3, max: 3, max_concurrency: 4, placement: :pack]
    test "a tie is broken by join order, not map order", %{pool_pid: pool_pid} = config do
      :sys.replace_state(pool_pid, fn state ->
        refs = state.runners |> Map.keys() |> Enum.sort()

        runners =
          refs
          |> Enum.with_index()
          |> Map.new(fn {ref, i} -> {ref, %{state.runners[ref] | seq: length(refs) - i}} end)

        %{state | runners: runners}
      end)

      # the first runner in map order is now the newest
      assert (:sys.get_state(pool_pid).runners |> Map.values() |> hd()).seq == 3

      assert runner_of(pool_pid, place(config)) == 1
    end

    @tag runner: [min: 3, max: 3, max_concurrency: 4, placement: :pack]
    test "a tie among all runners goes to the oldest", %{pool_pid: pool_pid} = config do
      assert counts(pool_pid) == [0, 0, 0]
      assert runner_of(pool_pid, place(config)) == 1
    end

    @tag runner: [
           min: 1,
           max: 2,
           max_concurrency: 2,
           placement: :pack,
           on_grow_start: &__MODULE__.slow_grow_start/1
         ]
    test "callers queued on a pending boot go to the new runner, the rest wait for a slot",
         %{pool_pid: pool_pid} = config do
      first = for _ <- 1..2, do: place(config)
      assert counts(pool_pid) == [2]

      test_pid = self()
      tasks = for _ <- 1..3, do: Task.async(fn -> place(config, test_pid) end)
      wait_for(fn -> map_size(:sys.get_state(pool_pid).runners) == 2 end)

      # the new runner takes two; the third caller waits, the pool being at max
      wait_for(fn -> counts(pool_pid) == [2, 2] end)
      wait_for(fn -> FLAME.Queue.size(:sys.get_state(pool_pid).waiting) == 1 end)

      release(pool_pid, hd(first))
      placed = Enum.map(tasks, &Task.await/1)
      assert placed |> Enum.map(&runner_of(pool_pid, &1)) |> Enum.sort() == [1, 2, 2]
      assert counts(pool_pid) == [2, 2]
    end

    @tag runner: [min: 2, max: 2, max_concurrency: :infinity, placement: :pack]
    test "with :infinity concurrency every placement goes to the oldest runner",
         %{pool_pid: pool_pid} = config do
      children = for _ <- 1..5, do: place(config)
      assert Enum.map(children, &runner_of(pool_pid, &1)) == [1, 1, 1, 1, 1]
      assert counts(pool_pid) == [5, 0]
    end

    @tag runner: [min: 3, max: 3, max_concurrency: 4, placement: :pack]
    test "the fullest runner goes down: the next fullest with room takes the placement",
         %{pool_pid: pool_pid} = config do
      shape(config, pool_pid, 4, [2, 3, 1])

      # the runner the next placement would take goes down; :spread would pick 3
      state = :sys.get_state(pool_pid)
      %{pid: victim} = state.runners |> Map.values() |> Enum.find(&(&1.seq == 2))
      Process.exit(victim, :kill)
      wait_for(fn -> map_size(:sys.get_state(pool_pid).runners) == 2 end)

      assert Process.whereis(config.test) == pool_pid
      assert runner_of(pool_pid, place(config)) == 1
    end

    @tag runner: [
           min: 1,
           max: 2,
           max_concurrency: 1,
           placement: :pack,
           on_grow_start: &__MODULE__.slow_grow_start/1
         ]
    test "a runner goes down while a caller waits on a pending boot: the caller is served",
         %{pool_pid: pool_pid} = config do
      place(config)
      assert counts(pool_pid) == [1]

      test_pid = self()
      task = Task.async(fn -> place(config, test_pid) end)
      wait_for(fn -> FLAME.Queue.size(:sys.get_state(pool_pid).waiting) == 1 end)

      %{pid: victim} = :sys.get_state(pool_pid).runners |> Map.values() |> hd()
      Process.exit(victim, :kill)

      child = Task.await(task)
      assert runner_of(pool_pid, child) == 2
      assert Process.whereis(config.test) == pool_pid
    end

    # Forced, since the pool never reaches this state on its own today: an older
    # runner with room while a caller waits on a pending boot. The caller still
    # goes to the fullest runner with room, not to the new one.
    @tag runner: [
           min: 1,
           max: 2,
           max_concurrency: 2,
           placement: :pack,
           on_grow_start: &__MODULE__.slow_grow_start/1
         ]
    test "a runner coming up serves its waiting callers through the same choice",
         %{pool_pid: pool_pid} = config do
      for _ <- 1..2, do: place(config)

      test_pid = self()
      task = Task.async(fn -> place(config, test_pid) end)
      wait_for(fn -> FLAME.Queue.size(:sys.get_state(pool_pid).waiting) == 1 end)

      # runner 1 shows a free slot without serving the waiter
      :sys.replace_state(pool_pid, fn state ->
        runners = Map.new(state.runners, fn {ref, r} -> {ref, %{r | count: r.count - 1}} end)
        %{state | runners: runners}
      end)

      assert runner_of(pool_pid, Task.await(task)) == 1
    end
  end

  describe ":spread" do
    @tag runner: [min: 3, max: 3, max_concurrency: 4, placement: :spread]
    test "places on the runner with the fewest checkouts", %{pool_pid: pool_pid} = config do
      shape(config, pool_pid, 4, [4, 3, 1])
      assert runner_of(pool_pid, place(config)) == 3
    end

    @tag runner: [min: 2, max: 2, max_concurrency: :infinity]
    test "the default spreads over every runner", %{pool_pid: pool_pid} = config do
      for _ <- 1..4, do: place(config)
      assert counts(pool_pid) == [2, 2]
    end

    @tag runner: [
           min: 1,
           max: 2,
           max_concurrency: 2,
           on_grow_start: &__MODULE__.slow_grow_start/1
         ]
    test "callers queued on a pending boot go to the new runner, as before",
         %{pool_pid: pool_pid} = config do
      for _ <- 1..2, do: place(config)

      test_pid = self()
      tasks = for _ <- 1..2, do: Task.async(fn -> place(config, test_pid) end)
      placed = Enum.map(tasks, &Task.await/1)
      assert Enum.map(placed, &runner_of(pool_pid, &1)) == [2, 2]
      assert counts(pool_pid) == [2, 2]
    end
  end
end
