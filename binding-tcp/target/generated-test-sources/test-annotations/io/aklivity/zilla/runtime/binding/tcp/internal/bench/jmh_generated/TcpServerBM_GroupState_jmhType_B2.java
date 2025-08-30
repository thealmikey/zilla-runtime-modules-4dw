package io.aklivity.zilla.runtime.binding.tcp.internal.bench.jmh_generated;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
public class TcpServerBM_GroupState_jmhType_B2 extends TcpServerBM_GroupState_jmhType_B1 {
    public volatile int setupTrialMutex;
    public volatile int tearTrialMutex;
    public final static AtomicIntegerFieldUpdater<TcpServerBM_GroupState_jmhType_B2> setupTrialMutexUpdater = AtomicIntegerFieldUpdater.newUpdater(TcpServerBM_GroupState_jmhType_B2.class, "setupTrialMutex");
    public final static AtomicIntegerFieldUpdater<TcpServerBM_GroupState_jmhType_B2> tearTrialMutexUpdater = AtomicIntegerFieldUpdater.newUpdater(TcpServerBM_GroupState_jmhType_B2.class, "tearTrialMutex");

    public volatile int setupIterationMutex;
    public volatile int tearIterationMutex;
    public final static AtomicIntegerFieldUpdater<TcpServerBM_GroupState_jmhType_B2> setupIterationMutexUpdater = AtomicIntegerFieldUpdater.newUpdater(TcpServerBM_GroupState_jmhType_B2.class, "setupIterationMutex");
    public final static AtomicIntegerFieldUpdater<TcpServerBM_GroupState_jmhType_B2> tearIterationMutexUpdater = AtomicIntegerFieldUpdater.newUpdater(TcpServerBM_GroupState_jmhType_B2.class, "tearIterationMutex");

    public volatile int setupInvocationMutex;
    public volatile int tearInvocationMutex;
    public final static AtomicIntegerFieldUpdater<TcpServerBM_GroupState_jmhType_B2> setupInvocationMutexUpdater = AtomicIntegerFieldUpdater.newUpdater(TcpServerBM_GroupState_jmhType_B2.class, "setupInvocationMutex");
    public final static AtomicIntegerFieldUpdater<TcpServerBM_GroupState_jmhType_B2> tearInvocationMutexUpdater = AtomicIntegerFieldUpdater.newUpdater(TcpServerBM_GroupState_jmhType_B2.class, "tearInvocationMutex");

    public volatile boolean readyTrial;
    public volatile boolean readyIteration;
    public volatile boolean readyInvocation;
}
