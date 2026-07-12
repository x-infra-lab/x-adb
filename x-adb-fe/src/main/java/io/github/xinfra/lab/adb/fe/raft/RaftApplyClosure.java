package io.github.xinfra.lab.adb.fe.raft;

import com.alipay.sofa.jraft.Closure;
import com.alipay.sofa.jraft.Status;

import java.util.concurrent.CountDownLatch;

public class RaftApplyClosure implements Closure {

    private final CountDownLatch latch = new CountDownLatch(1);
    private volatile Status status;

    @Override
    public void run(Status status) {
        this.status = status;
        latch.countDown();
    }

    public void await() throws InterruptedException {
        latch.await();
    }

    public Status getStatus() {
        return status;
    }

    public boolean isOk() {
        return status != null && status.isOk();
    }
}
