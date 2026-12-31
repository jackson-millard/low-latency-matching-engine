package queue;

public class Benchmark {
    private static final int ITERATIONS = 1000000;
    private static final Integer PAYLOAD = 42;

    public static void main(String[] args) throws InterruptedException {
        SpscQueue<Integer> queue = new SpscQueue<Integer>(65536);

        long start = System.nanoTime();

        Thread producer = new Thread(() -> {
            for (int i = 0; i < ITERATIONS; i++) {
                while (!queue.offer(PAYLOAD)) {
                    Thread.onSpinWait();
                }
            }
        });

        Thread consumer = new Thread(() -> {
            for (int i = 0; i < ITERATIONS; i++) {
                while (queue.poll() == null) {
                    Thread.onSpinWait();
                }
            }
        });

        producer.start();
        consumer.start();

        producer.join();
        consumer.join();

        long end = System.nanoTime();
        long duration = end - start;
        System.out.println("Time taken: " + duration + " nanoseconds");
    }
}
