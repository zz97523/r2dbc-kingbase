package io.r2dbc.kingbase.util;

import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

import java.util.concurrent.ForkJoinPool;

/** Shared worker pool for startup work that may access the OS or a synchronous logger. */
public final class StartupScheduler {

    // Submitting to boundedElastic can park the I/O thread on its scheduled queue lock.
    // Use a separate pool so authentication never occupies the application's common pool.
    private static final Scheduler INSTANCE = Schedulers.fromExecutor(new ForkJoinPool(
        Math.max(2, Math.min(16, Runtime.getRuntime().availableProcessors())),
        ForkJoinPool.defaultForkJoinWorkerThreadFactory, null, true));

    private StartupScheduler() {
    }

    public static Scheduler instance() {
        return INSTANCE;
    }
}
