import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

public class LogAnalysisAssignment {
    public record LogEntry(String method, String path, int status,
                           long responseBytes, long durationMillis) {}
    public record LogFile(Path path) {}
    public record PathStatistics(long requests, long successful, long errors,
                                 long responseBytes, long totalDurationMillis,
                                 long maxDurationMillis) {}
    public record Report(long totalRequests, long successfulRequests,
                         long errorRequests, long responseBytes, long maxDurationMillis) {}
    public record FileError(Path file, String message) {}
    public record AnalysisResult(Report report, Map<String, PathStatistics> paths,
                                 long processedFiles, long completedFiles, long skippedFiles,
                                 long readLines, long validRecords, long damagedRecords,
                                 long readErrors, int activeFiles, int maxActiveFiles,
                                 List<FileError> failedFiles, boolean stopped) {}

    public static final class StopSignal {
        private volatile boolean stopped;
        public void stop() { stopped = true; }
        public boolean isStopped() { return stopped; }
    }

    public static LogEntry parse(String line) {
        if (line == null || line.isBlank()) {
            throw new IllegalArgumentException("Пустая строка");
        }
        String[] parts = line.trim().split("\\s+");
        if (parts.length != 5) {
            throw new IllegalArgumentException("Ожидалось 5 полей, получено " + parts.length);
        }
        try {
            int status = Integer.parseInt(parts[2]);
            long bytes = Long.parseLong(parts[3]);
            long duration = Long.parseLong(parts[4]);
            if (!parts[0].matches("[A-Z]+") || !parts[1].startsWith("/")) {
                throw new IllegalArgumentException("Некорректный метод или URL");
            }
            if (status < 200 || status > 599 || bytes < 0 || duration < 0) {
                throw new IllegalArgumentException("Недопустимый статус, объём или время");
            }
            return new LogEntry(parts[0], parts[1], status, bytes, duration);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Некорректное числовое поле: " + line, e);
        }
    }

    public static final class LogFileLines {
        private LogFileLines() {}
        public static LineIterator iterator(Path path) {
            try {
                return new LineIterator(Files.newBufferedReader(path, StandardCharsets.UTF_8));
            } catch (IOException e) {
                throw new UncheckedIOException("Cannot open " + path, e);
            }
        }
        public static final class LineIterator implements Iterator<String>, AutoCloseable {
            private final BufferedReader reader;
            private String nextLine;
            private boolean loaded;
            private boolean closed;
            private LineIterator(BufferedReader reader) { this.reader = reader; }
            @Override
            public boolean hasNext() {
                if (closed) return false;
                if (!loaded) {
                    try {
                        nextLine = reader.readLine();
                        loaded = true;
                        if (nextLine == null) close();
                    } catch (IOException e) {
                        throw new UncheckedIOException(e);
                    }
                }
                return nextLine != null;
            }
            @Override
            public String next() {
                if (!hasNext()) throw new NoSuchElementException();
                String result = nextLine;
                nextLine = null;
                loaded = false;
                return result;
            }
            @Override
            public void close() throws IOException {
                if (!closed) {
                    closed = true;
                    nextLine = null;
                    reader.close();
                }
            }
        }
    }

    private static final class MutableStatistics {
        private long requests, successful, errors, bytes, duration, maxDuration;
        synchronized void add(LogEntry entry) {
            requests++;
            if (entry.status() < 400) successful++;
            else errors++;
            bytes += entry.responseBytes();
            duration += entry.durationMillis();
            maxDuration = Math.max(maxDuration, entry.durationMillis());
        }
        synchronized PathStatistics snapshot() {
            return new PathStatistics(requests, successful, errors, bytes, duration, maxDuration);
        }
    }

    private interface Accumulator {
        void add(LogEntry entry);
        Map<String, PathStatistics> snapshot();
    }

    private static final class GlobalAccumulator implements Accumulator {
        private final Map<String, MutableStatistics> data = new TreeMap<>();
        @Override
        public synchronized void add(LogEntry entry) {
            data.computeIfAbsent(entry.path(), key -> new MutableStatistics()).add(entry);
        }
        @Override
        public synchronized Map<String, PathStatistics> snapshot() {
            Map<String, PathStatistics> result = new TreeMap<>();
            data.forEach((path, value) -> result.put(path, value.snapshot()));
            return result;
        }
    }

    private static final class PathAccumulator implements Accumulator {
        private final ConcurrentHashMap<String, MutableStatistics> data = new ConcurrentHashMap<>();
        @Override
        public void add(LogEntry entry) {
            data.computeIfAbsent(entry.path(), key -> new MutableStatistics()).add(entry);
        }
        @Override
        public Map<String, PathStatistics> snapshot() {
            Map<String, PathStatistics> result = new TreeMap<>();
            data.forEach((path, value) -> result.put(path, value.snapshot()));
            return result;
        }
    }

    private static final class Counters {
        final AtomicLong processed = new AtomicLong();
        final AtomicLong completed = new AtomicLong();
        final AtomicLong skipped = new AtomicLong();
        final AtomicLong lines = new AtomicLong();
        final AtomicLong valid = new AtomicLong();
        final AtomicLong damaged = new AtomicLong();
        final AtomicLong readErrors = new AtomicLong();
        final AtomicInteger active = new AtomicInteger();
        final AtomicInteger maxActive = new AtomicInteger();
        final ConcurrentLinkedQueue<FileError> failed = new ConcurrentLinkedQueue<>();

        void enter() {
            int current = active.incrementAndGet();
            int previous = maxActive.get();
            while (current > previous && !maxActive.compareAndSet(previous, current)) {
                previous = maxActive.get();
            }
        }
    }

    private static void process(LogFile file, Accumulator accumulator, Counters counters,
                                Semaphore semaphore, StopSignal stop) {
        boolean acquired = false;
        boolean started = false;
        try {
            if (stop.isStopped()) return;
            semaphore.acquire();
            acquired = true;
            if (stop.isStopped()) return;
            started = true;
            counters.enter();
            try (var lines = LogFileLines.iterator(file.path())) {
                while (!stop.isStopped() && !Thread.currentThread().isInterrupted()) {
                    if (!lines.hasNext()) {
                        counters.completed.incrementAndGet();
                        break;
                    }
                    String line = lines.next();
                    counters.lines.incrementAndGet();
                    LogEntry entry;
                    try {
                        entry = parse(line);
                    } catch (IllegalArgumentException e) {
                        counters.damaged.incrementAndGet();
                        continue;
                    }
                    accumulator.add(entry);
                    counters.valid.incrementAndGet();
                }
            }
        } catch (InterruptedException e) {
            stop.stop();
            Thread.currentThread().interrupt();
        } catch (UncheckedIOException | IOException e) {
            counters.readErrors.incrementAndGet();
            counters.failed.add(new FileError(file.path(), e.toString()));
        } finally {
            if (started) {
                counters.active.decrementAndGet();
                counters.processed.incrementAndGet();
            } else {
                counters.skipped.incrementAndGet();
            }
            if (acquired) semaphore.release();
        }
    }

    public static AnalysisResult analyze(List<LogFile> files, int threads, int limit,
                                         String mode, StopSignal stop) throws InterruptedException {
        if (threads < 1 || limit < 1) throw new IllegalArgumentException("Потоки и лимит должны быть > 0");
        List<LogFile> input = List.copyOf(files);
        Accumulator accumulator = switch (mode) {
            case "global" -> new GlobalAccumulator();
            case "path", "sequential" -> new PathAccumulator();
            default -> throw new IllegalArgumentException("Режим: sequential, global или path");
        };
        Counters counters = new Counters();
        Semaphore semaphore = new Semaphore(limit);
        if (mode.equals("sequential")) {
            for (LogFile file : input) {
                if (Thread.interrupted()) throw new InterruptedException();
                process(file, accumulator, counters, semaphore, stop);
            }
        } else {
            ExecutorService executor = Executors.newFixedThreadPool(threads);
            List<Future<?>> futures = new ArrayList<>();
            Throwable failure = null;
            boolean interrupted = false;
            try {
                for (LogFile file : input) {
                    futures.add(executor.submit(() -> process(file, accumulator, counters, semaphore, stop)));
                }
                executor.shutdown();
                for (Future<?> future : futures) {
                    try {
                        future.get();
                    } catch (ExecutionException e) {
                        if (failure == null) failure = e.getCause();
                    }
                }
            } catch (InterruptedException e) {
                interrupted = true;
                stop.stop();
            } finally {
                if (!executor.isShutdown() || interrupted) {
                    stop.stop();
                    executor.shutdownNow();
                }
                boolean finished = false;
                while (!finished) {
                    try {
                        finished = executor.awaitTermination(1, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        interrupted = true;
                        stop.stop();
                        executor.shutdownNow();
                    }
                }
            }
            if (interrupted) {
                Thread.currentThread().interrupt();
                throw new InterruptedException("Анализ прерван");
            }
            if (failure != null) throw new IllegalStateException("Ошибка задачи", failure);
        }
        Map<String, PathStatistics> paths = accumulator.snapshot();
        long requests = 0, successful = 0, errors = 0, bytes = 0, max = 0;
        for (PathStatistics value : paths.values()) {
            requests += value.requests();
            successful += value.successful();
            errors += value.errors();
            bytes += value.responseBytes();
            max = Math.max(max, value.maxDurationMillis());
        }
        List<FileError> failed = new ArrayList<>(counters.failed);
        failed.sort((a, b) -> a.file().toString().compareTo(b.file().toString()));
        return new AnalysisResult(new Report(requests, successful, errors, bytes, max),
                Collections.unmodifiableMap(paths), counters.processed.get(), counters.completed.get(),
                counters.skipped.get(), counters.lines.get(), counters.valid.get(), counters.damaged.get(),
                counters.readErrors.get(), counters.active.get(), counters.maxActive.get(),
                List.copyOf(failed), stop.isStopped());
    }

    public static final class GenerateLogs {
        private static final String[] METHODS = {"GET", "POST", "PUT", "DELETE"};
        private static final String[] PATHS = {"/", "/index.html", "/login", "/api/users",
                "/api/orders", "/api/products", "/search", "/health"};
        private static final int[] STATUSES = {200, 200, 200, 201, 204, 301, 400, 401, 404, 500};
        private GenerateLogs() {}
        public static void generate(Path directory, int files, int lines) throws IOException {
            generate(directory, files, lines, 0);
        }
        public static void generate(Path directory, int files, int lines, int urlCount) throws IOException {
            if (files < 0 || lines < 0 || urlCount < 0) throw new IllegalArgumentException("Отрицательное количество");
            Files.createDirectories(directory);
            Random random = new Random(42);
            for (int id = 0; id < files; id++) {
                try (BufferedWriter writer = Files.newBufferedWriter(
                        directory.resolve("access-%03d.log".formatted(id)), StandardCharsets.UTF_8)) {
                    for (int line = 0; line < lines; line++) {
                        String method = METHODS[random.nextInt(METHODS.length)];
                        String path = urlCount == 0 ? PATHS[random.nextInt(PATHS.length)]
                                : "/url/" + random.nextInt(urlCount);
                        int status = STATUSES[random.nextInt(STATUSES.length)];
                        long bytes = 100L + random.nextInt(100_000);
                        long duration = 1L + random.nextInt(500);
                        writer.write("%s %s %d %d %d%n".formatted(method, path, status, bytes, duration));
                    }
                }
            }
        }
    }

    public static List<LogFile> findFiles(Path directory) throws IOException {
        try (var paths = Files.list(directory)) {
            return paths.filter(path -> path.getFileName().toString().endsWith(".log"))
                    .sorted().map(LogFile::new).toList();
        }
    }

    private static void print(AnalysisResult result) {
        System.out.println(result.report());
        System.out.printf("Файлы: начато=%d, до EOF=%d, пропущено=%d, ошибки чтения=%d%n",
                result.processedFiles(), result.completedFiles(), result.skippedFiles(), result.readErrors());
        System.out.printf("Строки=%d, корректные=%d, повреждённые=%d%n",
                result.readLines(), result.validRecords(), result.damagedRecords());
        System.out.printf("Активные=%d, максимум=%d, остановлен=%s%n",
                result.activeFiles(), result.maxActiveFiles(), result.stopped());
        System.out.println("URL\trequests\tsuccess\terrors\tbytes\ttotal ms\tmax ms");
        result.paths().forEach((path, s) -> System.out.printf("%s\t%d\t%d\t%d\t%d\t%d\t%d%n", path,
                s.requests(), s.successful(), s.errors(), s.responseBytes(), s.totalDurationMillis(), s.maxDurationMillis()));
        result.failedFiles().forEach(error -> System.out.println("Ошибка файла: " + error));
    }

    private static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }

    private static void verify(AnalysisResult result, int limit) {
        require(result.readLines() == result.validRecords() + result.damagedRecords(), "Строки");
        require(result.report().totalRequests() == result.validRecords(), "Запросы");
        require(result.activeFiles() == 0 && result.maxActiveFiles() <= limit, "Семафор");
        for (PathStatistics value : result.paths().values()) {
            require(value.requests() == value.successful() + value.errors(), "Статусы");
            require(value.maxDurationMillis() <= value.totalDurationMillis(), "Время");
        }
    }

    private static void selfCheck() throws Exception {
        Path directory = Files.createTempDirectory("pp5-check-");
        try {
            GenerateLogs.generate(directory, 3, 7);
            List<LogFile> files = findFiles(directory);
            AnalysisResult reference = analyze(files, 1, 1, "sequential", new StopSignal());
            require(reference.readLines() == 21 && reference.completedFiles() == 3, "Генератор");
            for (String mode : List.of("global", "path")) {
                for (int limit : new int[]{1, 4}) {
                    AnalysisResult result = analyze(files, 4, limit, mode, new StopSignal());
                    verify(result, limit);
                    require(reference.report().equals(result.report()) && reference.paths().equals(result.paths()), "Отчёты");
                }
            }
            require(parse(" GET   /x  399 0 0 ").status() == 399, "Разбор");
            for (String line : List.of("", "GET / 200 1", "GET / abc 1 1", "GET / 200 -1 2", "GET / 100 1 1")) {
                boolean rejected = false;
                try { parse(line); } catch (IllegalArgumentException e) { rejected = true; }
                require(rejected, "Принята повреждённая строка");
            }
            Path extra = directory.resolve("extra.log");
            Files.writeString(extra, "GET /test 200 10 2\nbroken\nGET /test 500 20 3\n");
            List<LogFile> damaged = new ArrayList<>(files);
            damaged.add(new LogFile(extra));
            damaged.add(new LogFile(directory.resolve("missing.log")));
            Path invalid = directory.resolve("invalid.log");
            Files.write(invalid, new byte[]{(byte) 0xC3, 0x28});
            damaged.add(new LogFile(invalid));
            AnalysisResult partial = analyze(damaged, 4, 2, "path", new StopSignal());
            verify(partial, 2);
            require(partial.validRecords() == 23 && partial.damagedRecords() == 1 && partial.readErrors() == 2,
                    "Частичный отчёт");
            StopSignal stopped = new StopSignal();
            stopped.stop();
            AnalysisResult empty = analyze(files, 4, 1, "path", stopped);
            verify(empty, 1);
            require(empty.readLines() == 0 && empty.skippedFiles() == 3, "Остановка до запуска");
            require(analyze(List.of(), 4, 2, "path", new StopSignal()).readLines() == 0, "Пустой список");
            try (var iterator = LogFileLines.iterator(extra)) {
                require(iterator.hasNext() && iterator.hasNext(), "hasNext");
                require(iterator.next().equals("GET /test 200 10 2"), "Первая строка");
                iterator.next(); iterator.next();
                require(!iterator.hasNext(), "EOF");
                boolean exhausted = false;
                try { iterator.next(); } catch (NoSuchElementException e) { exhausted = true; }
                require(exhausted, "next после EOF");
            }
            System.out.println("OK: генератор, парсер, оба аккумулятора, семафор, ошибки, остановка, итератор");
        } finally {
            try (var paths = Files.walk(directory)) {
                for (Path path : paths.sorted(java.util.Comparator.reverseOrder()).toList()) Files.delete(path);
            }
        }
    }

    private static void benchmark(Path directory) throws Exception {
        List<LogFile> files = findFiles(directory);
        AnalysisResult reference = analyze(files, 1, 1, "sequential", new StopSignal());
        System.out.println("mode,threads,limit,milliseconds,maxActive");
        for (String mode : List.of("global", "path")) {
            for (int threads : new int[]{1, 4}) {
                for (int limit : new int[]{1, 4}) {
                    analyze(files, threads, limit, mode, new StopSignal());
                    long[] times = new long[3];
                    int maxActive = 0;
                    for (int run = 0; run < times.length; run++) {
                        long start = System.nanoTime();
                        AnalysisResult result = analyze(files, threads, limit, mode, new StopSignal());
                        times[run] = System.nanoTime() - start;
                        verify(result, limit);
                        require(reference.paths().equals(result.paths()) && reference.report().equals(result.report()), "Эталон");
                        maxActive = Math.max(maxActive, result.maxActiveFiles());
                    }
                    java.util.Arrays.sort(times);
                    System.out.printf(java.util.Locale.ROOT, "%s,%d,%d,%.3f,%d%n",
                            mode, threads, limit, times[1] / 1_000_000.0, maxActive);
                }
            }
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length == 0) {
            System.out.println("generate <directory> <files> <lines> [urlCount]");
            System.out.println("analyze <directory> [threads=4] [limit=4] [path|global|sequential] [stopAfterMs]");
            System.out.println("check | bench <directory>");
            return;
        }
        switch (args[0]) {
            case "generate" -> {
                Path directory = Path.of(args.length > 1 ? args[1] : "logs");
                GenerateLogs.generate(directory, args.length > 2 ? Integer.parseInt(args[2]) : 20,
                        args.length > 3 ? Integer.parseInt(args[3]) : 1000,
                        args.length > 4 ? Integer.parseInt(args[4]) : 0);
                System.out.println("Generated logs in " + directory);
            }
            case "check" -> selfCheck();
            case "bench" -> benchmark(Path.of(args[1]));
            case "analyze" -> {
                Path directory = Path.of(args.length > 1 ? args[1] : "logs");
                int threads = args.length > 2 ? Integer.parseInt(args[2]) : 4;
                int limit = args.length > 3 ? Integer.parseInt(args[3]) : 4;
                String mode = args.length > 4 ? args[4] : "path";
                StopSignal stop = new StopSignal();
                Thread timer = null;
                if (args.length > 5) {
                    long delay = Long.parseLong(args[5]);
                    if (delay < 0) throw new IllegalArgumentException("Отрицательная задержка");
                    timer = new Thread(() -> {
                        try { Thread.sleep(delay); stop.stop(); }
                        catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                    }, "stop-timer");
                    timer.start();
                }
                try {
                    long start = System.nanoTime();
                    print(analyze(findFiles(directory), threads, limit, mode, stop));
                    System.out.printf(java.util.Locale.ROOT, "Время: %.3f ms%n", (System.nanoTime() - start) / 1_000_000.0);
                } finally {
                    if (timer != null) { timer.interrupt(); timer.join(); }
                }
            }
            default -> throw new IllegalArgumentException("Неизвестная команда: " + args[0]);
        }
    }
}
