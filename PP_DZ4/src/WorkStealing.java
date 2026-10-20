import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.Vector;
import java.util.concurrent.BlockingDeque;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.IntStream;

public class WorkStealing {

    enum TaskDistribution {
        UNIFORM,
        PERIODIC,
        PARETO
    }

    interface Shutdownable{
        void shutdown();
    }

    public interface ShutdownableExecutor extends Shutdownable, Executor{}
    static class FixedThreadPoolExecutor implements ShutdownableExecutor {
        private final ExecutorService executor;

        FixedThreadPoolExecutor(int threads) {
            executor = Executors.newFixedThreadPool(threads);
        }

        @Override
        public void execute(Runnable command) {
            executor.execute(command);
        }

        @Override
        public void shutdown() {
            executor.shutdown();
            boolean interrupted = false;
            while (!executor.isTerminated()) {
                try {
                    executor.awaitTermination(1, TimeUnit.DAYS);
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
            if (interrupted) Thread.currentThread().interrupt();
        }
    }

    static class ThreadPerTaskExecutor implements ShutdownableExecutor{
        List<Thread> threads = new ArrayList<>();
        @Override
        public void execute(Runnable command) {
            var t = new Thread(command);
            threads.add(t);
            t.start();
        }
        public void shutdown(){
            threads.forEach(t -> {try {t.join();} catch (InterruptedException e) {throw new RuntimeException(e);}});
        }
    }

    static class RoundRobinExecutor implements ShutdownableExecutor {

        protected static final Runnable EXIT_TASK = () -> {};

        AtomicInteger counter = new AtomicInteger(0);

        List<Thread> threads;
        Vector<BlockingDeque<Runnable>> tasks;
        volatile boolean isShuttingDown = false;

        RoundRobinExecutor(int threads){
            Supplier<IntStream> stream = () -> IntStream.iterate(0, x->x<threads, x->x+1);
            tasks = new Vector<>(
                    stream.get()
                            .mapToObj(x-> new LinkedBlockingDeque<Runnable>())
                            .toList());
            this.threads = stream.get()
                    .mapToObj(this::spawnThread)
                    .toList();
            this.threads.forEach(Thread::start);
        }

        Thread spawnThread(int id){
            return new Thread(() ->
            {
                while (true) {
                    Runnable task;
                    try {
                        task = tasks.get(id).takeFirst();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                    if (task == EXIT_TASK)
                        return;
                    task.run();
                }
            }
            );
        }

        @Override
        public void shutdown() {
            synchronized (this) {
                if (!isShuttingDown) {
                    isShuttingDown = true;
                    tasks.forEach(queue -> queue.addLast(EXIT_TASK));
                }
            }
            threads.forEach(t -> {
                try {
                    t.join();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(e);
                }
            });
        }

        @Override
        public synchronized void execute(Runnable command) {
            if (isShuttingDown)
                throw new RejectedExecutionException("Executor is shutting down");
            tasks.get(counter.addAndGet(1) % threads.size()).addLast(command);
        }
    }

    static class WorkStealingExecutor extends RoundRobinExecutor {

        WorkStealingExecutor(int threads) {
            super(threads);
        }

        @Override
        Thread spawnThread(int id) {
            return new Thread(() -> {
                while (true) {
                    Runnable task = tasks.get(id).pollFirst();
                    if (task == null)
                        task = stealTask(id);

                    if (task == null) {
                        try {
                            task = tasks.get(id).pollFirst(1, TimeUnit.MILLISECONDS);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            return;
                        }
                        if (task == null)
                            continue;
                    }

                    if (task == EXIT_TASK) {
                        task = stealTask(id);
                        if (task == null)
                            return;
                        tasks.get(id).addLast(EXIT_TASK);
                    }

                    task.run();
                }
            });
        }

        private Runnable stealTask(int thiefId) {
            for (int offset = 1; offset < tasks.size(); offset++) {
                var queue = tasks.get((thiefId + offset) % tasks.size());
                var task = queue.pollLast();

                if (task == EXIT_TASK) {
                    task = queue.pollLast();
                    queue.addLast(EXIT_TASK);
                }

                if (task != null)
                    return task;
            }
            return null;
        }
    }

    // Меньше задач, чтобы ThreadPerTask не создавал 100000 потоков.
    static final int THREAD_NUMBER = 10;
    static final int TASK_NUMBER = 2_000;
    static final int TARGET_OPTIMAL_FULL_TIME = 500; // ms

    static final int MEAN_TASK_TIME =  (int) Math.round((TARGET_OPTIMAL_FULL_TIME + 0d) / TASK_NUMBER * THREAD_NUMBER); //ms
    static final int LOWER_TASK_TIME_BOUND = 0;
    static final int HIGHER_TASK_TIME_BOUND = MEAN_TASK_TIME * 2+1;
    static final int ESTIMATED_OPTIMAL_TIME = MEAN_TASK_TIME * TASK_NUMBER / THREAD_NUMBER;
    static final long TARGET_TOTAL_TASK_TIME = (long) TARGET_OPTIMAL_FULL_TIME * THREAD_NUMBER;
    static final long RANDOM_SEED = 42;
    static final double PARETO_SHAPE = 1.5;
    static final int PARETO_RAW_MAX_TASK_TIME = MEAN_TASK_TIME * 100;

    static volatile long blackHoleResult;
    static final long ITERATIONS_PER_UNIT = 50_000;

    static void blackHole(long difficulty) {
        long value = 123456789;
        for (long i = 0; i < difficulty; i++) {
            value ^= value >>> 12;
            value ^= value << 25;
            value ^= value >>> 27;
            value *= 0x2545F4914F6CDD1DL;
        }
        // Результат используется, чтобы JVM не убрала вычисления.
        blackHoleResult = value;
    }

    static Runnable createTask(int duration, boolean useBlackHole) {
        return () -> {
            if (useBlackHole) {
                blackHole(duration * ITERATIONS_PER_UNIT);
            } else {
                try {
                    Thread.sleep(duration);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(e);
                }
            }
        };
    }

    static int createTaskDuration(TaskDistribution distribution, int taskId, Random random) {
        return switch (distribution) {
            case UNIFORM -> random.nextInt(LOWER_TASK_TIME_BOUND, HIGHER_TASK_TIME_BOUND);
            case PERIODIC -> taskId % THREAD_NUMBER == 0
                    ? MEAN_TASK_TIME * THREAD_NUMBER
                    : 0;
            case PARETO -> {
                var scale = MEAN_TASK_TIME * (PARETO_SHAPE - 1) / PARETO_SHAPE;
                var duration = scale / Math.pow(1 - random.nextDouble(), 1 / PARETO_SHAPE);
                yield (int) Math.min(Math.round(duration), PARETO_RAW_MAX_TASK_TIME);
            }
        };
    }

    static int[] createTaskDurations(TaskDistribution distribution) {
        var random = new Random(RANDOM_SEED);
        var durations = new int[TASK_NUMBER];

        long totalDuration = 0;
        for (int taskId = 0; taskId < TASK_NUMBER; taskId++) {
            durations[taskId] = createTaskDuration(distribution, taskId, random);
            totalDuration += durations[taskId];
        }

        double scale = (double) TARGET_TOTAL_TASK_TIME / totalDuration;
        double remainder = 0;
        long normalizedTotal = 0;
        for (int taskId = 0; taskId < TASK_NUMBER; taskId++) {
            double scaledDuration = durations[taskId] * scale + remainder;
            durations[taskId] = (int) scaledDuration;
            remainder = scaledDuration - durations[taskId];
            normalizedTotal += durations[taskId];
        }

        for (int taskId = 0; normalizedTotal < TARGET_TOTAL_TASK_TIME; taskId++) {
            durations[taskId % TASK_NUMBER]++;
            normalizedTotal++;
        }
        for (int taskId = 0; normalizedTotal > TARGET_TOTAL_TASK_TIME; taskId++) {
            int index = taskId % TASK_NUMBER;
            if (durations[index] > 0) {
                durations[index]--;
                normalizedTotal--;
            }
        }

        return durations;
    }

    static Vector<Runnable> createTasks(TaskDistribution distribution, boolean useBlackHole){
        var durations = createTaskDurations(distribution);
        return new Vector<>(
                IntStream
                        .iterate(0, x -> x < TASK_NUMBER, x -> x + 1)
                        .mapToObj(x -> createTask(durations[x], useBlackHole))
                        .toList()
        );
    }

    public record Pair<A,B>(A first, B second){};

    public static Pair<Long, Long> measureExecutor(ShutdownableExecutor executor, TaskDistribution distribution, boolean useBlackHole){
        var tasks = createTasks(distribution, useBlackHole);
        var start = System.nanoTime();
        tasks.forEach(executor::execute);
        var submissionEnd = System.nanoTime();
        executor.shutdown();
        var finish = System.nanoTime();
        return new Pair<>(submissionEnd - start, finish - start);
    }

    static void printResult(String name, Pair<Long, Long> result) {
        System.out.printf(java.util.Locale.ROOT, "%-18s submit: %9.3f ms, total: %9.3f ms%n",
                name, result.first() / 1_000_000.0, result.second() / 1_000_000.0);
    }

    /*
    Замеры: Linux, Java 17, AMD EPYC 9V74, 8 доступных процессоров.
    2000 задач, в пулах 10 потоков. Один запуск, время в мс.
    В таблице полное время, включая подачу задач и ожидание завершения.

    Нагрузка    Распределение   ThreadPerTask  RoundRobin  WorkStealing  FixedThreadPool
    SLEEP       UNIFORM              476.977       555.026       522.529       527.021
    SLEEP       PERIODIC             292.800      5039.935       508.826       512.226
    SLEEP       PARETO               670.828       624.797       575.356       579.450
    BLACK_HOLE  UNIFORM              436.556       112.988        88.740        95.574
    BLACK_HOLE  PERIODIC             334.561       727.591        97.094        87.601
    BLACK_HOLE  PARETO               493.789       150.502       109.015       126.112

    На PERIODIC длинные задачи попадают в одну очередь RoundRobin,
    поэтому он сильно отстаёт. WorkStealing может забрать задачи у занятого
    потока, а FixedThreadPool берёт их из общей очереди.

    ThreadPerTask может выполнять больше 10 задач одновременно, что помогает
    на sleep. На вычислениях создание отдельных потоков обходится дороже,
    поэтому пулы быстрее. WorkStealing и FixedThreadPool дали близкое время.

    blackHole выполняет difficulty итераций, сложность O(difficulty).
    Число итераций считается как duration * 50000. Это не миллисекунды,
    поэтому абсолютные времена sleep и blackHole напрямую не сравниваются.
    Создание объекта исполнителя не входит в замер. У FixedThreadPool
    потоки создаются при execute, у двух других пулов — в конструкторе.
    Для более точного сравнения нужно несколько запусков.
    */
    public static void main(String[] args) {
        // Прогрев blackHole перед замерами.
        for (int i = 0; i < 2000; i++) blackHole(10000);

        for (boolean useBlackHole : new boolean[]{false, true}) {
            System.out.println(useBlackHole ? "BLACK_HOLE" : "SLEEP");
            for (var distribution : TaskDistribution.values()) {
                System.out.println("Task distribution: " + distribution);
                printResult("ThreadPerTask", measureExecutor(
                        new ThreadPerTaskExecutor(), distribution, useBlackHole));
                printResult("RoundRobin", measureExecutor(
                        new RoundRobinExecutor(THREAD_NUMBER), distribution, useBlackHole));
                printResult("WorkStealing", measureExecutor(
                        new WorkStealingExecutor(THREAD_NUMBER), distribution, useBlackHole));
                printResult("FixedThreadPool", measureExecutor(
                        new FixedThreadPoolExecutor(THREAD_NUMBER), distribution, useBlackHole));
            }
        }
    }
}
