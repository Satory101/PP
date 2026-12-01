import java.util.ArrayDeque;
import java.util.Deque;
import java.util.concurrent.locks.LockSupport;

class MySemaphore {
    private final Object lock = new Object();

    private static class Request {
        final Thread thread;
        final int count;

        Request(Thread thread, int count) {
            this.thread = thread;
            this.count = count;
        }
    }

    private final Deque<Request> waiters = new ArrayDeque<>();
    private int permits;

    public MySemaphore(int permits) {
        if (permits < 0) {
            throw new IllegalArgumentException("permits must be >= 0");
        }
        this.permits = permits;
    }

    public void acquire(int n) throws InterruptedException {
        if (n < 0) {
            throw new IllegalArgumentException("n must be >= 0");
        }
        if (Thread.interrupted()) {
            throw new InterruptedException();
        }
        if (n == 0) {
            return;
        }
        Request request = new Request(Thread.currentThread(), n);

        synchronized (lock) {
            waiters.addLast(request);
        }

        while (true) {
            synchronized (lock) {
                if (Thread.interrupted()) {
                    waiters.remove(request);
                    wakeFirstIfPossible();
                    throw new InterruptedException();
                }

                if (waiters.peekFirst() == request && permits >= n) {
                    waiters.removeFirst();

                    permits -= n;
                    wakeFirstIfPossible();
                    return;
                }
            }


            LockSupport.park(this);
        }
    }

    public void release(int n) {
        if (n < 0) {
            throw new IllegalArgumentException("n must be >= 0");
        }
        synchronized (lock) {
            permits = Math.addExact(permits, n);
            wakeFirstIfPossible();
        }
    }


    private void wakeFirstIfPossible() {
        Request first = waiters.peekFirst();
        if (first != null && permits >= first.count) {
            LockSupport.unpark(first.thread);
        }
    }
}

public class Main {
    public static void main(String[] args) throws InterruptedException {
        MySemaphore semaphore = new MySemaphore(3);
        Thread[] workers = new Thread[5];

        for (int i = 0; i < workers.length; i++) {
            final int needed = i % 2 + 1;
            workers[i] = new Thread(() -> {
                String name = Thread.currentThread().getName();
                try {
                    semaphore.acquire(needed);
                    try {
                        System.out.println(name + " entered, permits = " + needed);
                        Thread.sleep(400);
                    } finally {
                        System.out.println(name + " leaving");
                        semaphore.release(needed);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }, "Worker-" + (i + 1));
            workers[i].start();
        }

        for (Thread worker : workers) {
            worker.join();
        }
    }
}
