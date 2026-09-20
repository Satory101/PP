public class Main {


    static double f(double x) {
        double sinX = Math.sin(x);
        double cosX = Math.cos(x);

        return Math.exp(sinX) * Math.sqrt(x + 1.0)
                + Math.log(x + 1.0) * cosX * cosX
                + Math.sin(x * x);
    }


    static double calculatePart(
            double l, double dx, int start, int end) {

        double sum = 0.0;

        for (int i = start; i < end; i++) {
            double x = l + i * dx;
            sum += f(x);
        }

        return sum * dx;
    }


    static double posl(double l, double h, int n) {
        double dx = (h - l) / n;
        return calculatePart(l, dx, 0, n);
    }


    static double parallel(
            double l, double h, int n, int threadCount)
            throws InterruptedException {

        double dx = (h - l) / n;

        Thread[] threads = new Thread[threadCount];
        double[] results = new double[threadCount];

        for (int t = 0; t < threadCount; t++) {
            final int index = t;
            final int start =
                    (int) ((long) t * n / threadCount);
            final int end =
                    (int) ((long) (t + 1) * n / threadCount);

            threads[t] = new Thread(() -> {
                results[index] =
                        calculatePart(l, dx, start, end);
            });

            threads[t].start();
        }


        for (Thread thread : threads) {
            thread.join();
        }

        double total = 0.0;

        for (double result : results) {
            total += result;
        }

        return total;
    }

    public static void main(String[] args)
            throws InterruptedException {

        double l = 0.0;
        double h = 100.0;
        int n = 10000000;
        int threadCount = 4;




        long startSequential = System.nanoTime();

        double resultSequential = posl(l, h, n);

        long timeSequential =
                System.nanoTime() - startSequential;


        long startParallel = System.nanoTime();

        double resultParallel =
                parallel(l, h, n, threadCount);

        long timeParallel =
                System.nanoTime() - startParallel;


        double msSequential = timeSequential / 1000000.0;
        double msParallel = timeParallel / 1000000.0;

        double speedup = (double) timeSequential / timeParallel;

        System.out.println("Количество отрезков: " + n);
        System.out.println("Количество потоков: " + threadCount);

        System.out.println("\nПоследовательное вычисление:");
        System.out.println("Интеграл: " + resultSequential);
        System.out.println("Время: "+ msSequential);

        System.out.println("\nПараллельное вычисление:");
        System.out.println("Интеграл: " + resultParallel);
        System.out.println("Время: "+ msParallel);

        System.out.println("Ускорение: "+ speedup);
    }
}