class Barrier {
    private int remaining;

    public Barrier(int n) {
        if (n < 1) {
            throw new IllegalArgumentException("n must be positive");
        }
        remaining = n;
    }

    public synchronized void await() throws InterruptedException {
        if (remaining == 0) {
            return;
        }

        remaining--;
        if (remaining == 0) {
            notifyAll();
        } else {
            while (remaining > 0) {
                wait();
            }
        }
    }
}

public class Main {
    public static void main(String[] args) {
        int n = 3;
        Barrier barrier = new Barrier(n);

        for (int i = 1; i <= n; i++) {
            int id = i;
            Thread thread = new Thread(() -> {
                try {
                    System.out.println("Thread " + id + " before barrier");
                    barrier.await();
                    System.out.println("Thread " + id + " after barrier");
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            thread.start();
        }
    }
}
