import javax.swing.ImageIcon;
import javax.swing.JFrame;
import javax.swing.JLabel;
import javax.swing.SwingUtilities;
import java.awt.Color;
import java.awt.image.BufferedImage;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

public class Main {

    private static final int WIDTH = 1000;
    private static final int HEIGHT = 800;
    private static final int MAX_ITERATIONS = 1000;
    private static final int THREAD_COUNT = 4;

    private static int calculatePixel(int x, int y) {
        double cx = -2.5 + 3.5 * x / (WIDTH - 1);
        double cy = 1.4 - 2.8 * y / (HEIGHT - 1);

        double zx = 0;
        double zy = 0;
        int iteration = 0;

        while (zx * zx + zy * zy <= 4 && iteration < MAX_ITERATIONS) {
            double nextX = zx * zx - zy * zy + cx;
            zy = 2 * zx * zy + cy;
            zx = nextX;
            iteration++;
        }

        if (zx * zx + zy * zy <= 4) {
            return Color.BLACK.getRGB();
        }

        return Color.HSBtoRGB(iteration / 100.0f, 0.8f, 1.0f);
    }

    public static void main(String[] args) throws Exception {
        int[] pixels = new int[WIDTH * HEIGHT];
        ExecutorService pool = Executors.newFixedThreadPool(THREAD_COUNT);
        List<Future<?>> results = new ArrayList<>();

        long start = System.nanoTime();

        try {
            for (int i = 0; i < THREAD_COUNT; i++) {
                int threadId = i;

                results.add(pool.submit(() -> {
                    for (int y = threadId; y < HEIGHT; y += THREAD_COUNT) {
                        for (int x = 0; x < WIDTH; x++) {
                            pixels[y * WIDTH + x] = calculatePixel(x, y);
                        }
                    }
                }));
            }

            for (Future<?> result : results) {
                result.get();
            }
        } finally {
            pool.shutdown();
        }

        long time = (System.nanoTime() - start) / 1_000_000;

        System.out.println("Потоков: " + THREAD_COUNT);
        System.out.println("Рассчитано пикселей: " + pixels.length);
        System.out.println("Время вычисления: " + time + " мс");

        BufferedImage image = new BufferedImage(
                WIDTH, HEIGHT, BufferedImage.TYPE_INT_RGB);

        image.setRGB(0, 0, WIDTH, HEIGHT, pixels, 0, WIDTH);

        SwingUtilities.invokeLater(() -> {
            JFrame window = new JFrame("Множество Мандельброта");
            window.setDefaultCloseOperation(JFrame.EXIT_ON_CLOSE);
            window.add(new JLabel(new ImageIcon(image)));
            window.pack();
            window.setLocationRelativeTo(null);
            window.setVisible(true);
        });
    }
}