package site.elven.remoting.common;

import java.util.concurrent.atomic.AtomicInteger;

public class RequestIdGenerator {
    private static final AtomicInteger ATOMIC = new AtomicInteger(0);
    public static int getAndIncrement() {
        return ATOMIC.getAndIncrement();
    }
}
