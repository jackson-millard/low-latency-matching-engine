package queue;

import java.lang.invoke.VarHandle;
import java.lang.invoke.MethodHandles;

abstract class LhsPadding {
    long p1, p2, p3, p4, p5, p6, p7;
}

abstract class ProducerFields extends LhsPadding {
    long producerIndex;
    long cachedConsumerIndex;
}

abstract class MidPadding extends ProducerFields {
    long p8, p9, p10, p11, p12, p13, p14;
}

abstract class ConsumerFields extends MidPadding {
    long consumerIndex;
    long cachedProducerIndex;
}

abstract class RhsPadding extends ConsumerFields {
    long p15, p16, p17, p18, p19, p20, p21;
}

public class SpscQueue<T> extends RhsPadding {

    private static final VarHandle PRODUCER_INDEX;
    private static final VarHandle CONSUMER_INDEX;

    static {
        try {
            PRODUCER_INDEX = MethodHandles.lookup().findVarHandle(ProducerFields.class, "producerIndex", long.class);
            CONSUMER_INDEX = MethodHandles.lookup().findVarHandle(ConsumerFields.class, "consumerIndex", long.class);
        } catch (NoSuchFieldException | IllegalAccessException e) {
            throw new Error(e);
        }
    }

    private final T[] buffer;
    private final int mask;
    private final int capacity;

    @SuppressWarnings("unchecked")
    public SpscQueue(int requestedCapacity) {
        if (requestedCapacity <= 0) {
            throw new IllegalArgumentException("Capacity must be greater than 0");
        }
        
        this.capacity = 1 << (32 - Integer.numberOfLeadingZeros(requestedCapacity - 1));
        this.buffer = (T[]) new Object[this.capacity];
        this.mask = this.capacity - 1;
    }

    /**
     * Adds the given value to the queue.
     * @param value The value to add to the queue.
     * @return True if the value was added to the queue, false if the queue is full.
     */
    public boolean offer(T value) {
        if (value == null) {
            throw new NullPointerException("Value cannot be null");
        }

        long currentProducer = this.producerIndex;
        long wrapPointer = currentProducer - this.capacity;

        if (this.cachedConsumerIndex == wrapPointer) {
            long realConsumer = (long) CONSUMER_INDEX.getAcquire(this);
            if (realConsumer <= wrapPointer) {
                return false;
            }
            this.cachedConsumerIndex = realConsumer;    
        }

        this.buffer[(int) currentProducer & this.mask] = value;
        PRODUCER_INDEX.setRelease(this, currentProducer + 1);
        return true;
    }
    
    /**
     * Removes and returns the value from the queue.
     * @return The value from the queue, or null if the queue is empty.
     */
    public T poll() {
        long currentConsumer = this.consumerIndex;

        if (currentConsumer >= this.cachedProducerIndex) {
            long realProducer = (long) PRODUCER_INDEX.getAcquire(this);
            if (realProducer <= currentConsumer) {
                return null;
            }
            this.cachedProducerIndex = realProducer;
        }

        int slot = (int) currentConsumer & this.mask;
        T value = this.buffer[slot];
        this.buffer[slot] = null;
        CONSUMER_INDEX.setRelease(this, currentConsumer + 1);
        return value;
    }
}
