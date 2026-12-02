package io.github.grishagrigorov.executors;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.grishagrigorov.executors.throttling.AdmissionPolicy;
import io.github.grishagrigorov.executors.throttling.MaxConcurrencyPolicy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Tests for blocking from inside a pool task — the nested-executor pattern where a task
 * running on the pool creates its own executor, submits work to it, and waits.
 *
 * <p>This only works if the pool can compensate for the blocked worker. Without
 * compensation, a batch of parent tasks large enough to saturate the pool leaves no
 * worker free to run any child task, and every parent waits out its full timeout.</p>
 *
 * <p>There are two places a worker can park. {@code waitForCompletion()} blocks in
 * {@code CompletableFuture.join()}, which is a {@code ManagedBlocker} inside the JDK, so it is
 * compensated without this library doing anything; {@code awaitTermination(...)} is tested
 * here to establish that the same holds for it. The throttle's admission wait is a
 * <em>timed</em> {@code Condition.await}, which the JDK does not compensate, so
 * {@code ThrottledExecutor} wraps that wait in
 * {@link java.util.concurrent.ForkJoinPool#managedBlock} itself.</p>
 */
class NestedBlockingTests {

    /** Mirrors the executor's own pool sizing so the pool can be reliably saturated. */
    private static int poolSize() {
        final int available = Runtime.getRuntime().availableProcessors();
        final int reduced = available - 2;
        return reduced <= 2 ? available : reduced;
    }

    /**
     * Saturates the pool with parent tasks that each block in
     * {@code child.awaitTermination(...)}, and requires every one of them to see its
     * child actually finish.
     *
     * <p>If the pool cannot compensate, all workers sit blocked, no child task ever gets
     * scheduled, and every {@code awaitTermination} returns {@code false} at timeout.</p>
     */
    @Test
    @DisplayName("awaitTermination from inside pool tasks does not starve their children")
    void awaitTerminationFromInsidePoolTasksShouldNotDeadlock() {

        // One more than the pool holds, to guarantee saturation.
        final int parentCount = poolSize() + 1;
        final ThrottledExecutor parent = new ThrottledExecutor("NestedParent");
        final List<CompletableFuture<Boolean>> results = new ArrayList<>();

        for (int i = 0; i < parentCount; i++) {
            final int index = i;
            results.add(parent.submit((Callable<Boolean>) () -> {

                final ThrottledExecutor child = new ThrottledExecutor("NestedChild-" + index);
                child.submit((Runnable) () -> sleep(300));
                child.shutdown();

                return child.awaitTermination(5, TimeUnit.SECONDS);
            }));
        }

        parent.waitForCompletion();

        for (int i = 0; i < results.size(); i++) {
            assertThat(results.get(i).join())
                    .as("parent task %d blocked in awaitTermination — its child must still "
                            + "get a worker and finish, which requires pool compensation", i)
                    .isTrue();
        }
    }

    /**
     * Saturates the pool with parent tasks that each park in the <em>throttle admission
     * wait</em> of a nested {@code submitThrottled}, and requires the nested work to finish.
     *
     * <p>Every worker is inside a parent before any of them submits. The policy lets one
     * nested task through and refuses the rest, so the admitted task is queued for a worker
     * while every worker is parked waiting for a completion only that task can deliver. The
     * parents are plain submissions and hold no throttle claim, so the re-entrancy exemption
     * does not apply: the only way out is the pool replacing a parked worker.</p>
     *
     * <p>Pinned to {@code FORK_JOIN}: the virtual backend has no worker ceiling to hit. A
     * failure here leaves the shared pool's workers parked for the rest of the JVM.</p>
     */
    @Test
    @DisplayName("the throttle admission wait inside pool tasks does not starve the nested tasks")
    void throttleAdmissionWaitFromInsidePoolTasksShouldNotDeadlock() {

        final int parentCount = poolSize() + 1;
        final CountDownLatch everyWorkerIsInsideAParent = new CountDownLatch(poolSize());
        final AdmissionPolicy oneAtATime = new MaxConcurrencyPolicy(1);
        final AtomicInteger nestedRan = new AtomicInteger();

        final ThrottledExecutor root = ThrottledExecutor.withBackend("AdmissionParent", ExecutorBackend.FORK_JOIN);

        for (int i = 0; i < parentCount; i++) {
            final int index = i;
            root.submit((Runnable) () -> {

                everyWorkerIsInsideAParent.countDown();
                awaitQuietly(everyWorkerIsInsideAParent);

                final List<ThrottledTask<Runnable>> nested = List.of(
                        ThrottledTask.of(nestedRan::incrementAndGet, 1, "nested-a-" + index),
                        ThrottledTask.of(nestedRan::incrementAndGet, 1, "nested-b-" + index));

                root.newChild("AdmissionChild-" + index).submitThrottled(nested, oneAtATime);
            });
        }

        final WaitResult result = root.waitForCompletion(Duration.ofSeconds(20));

        assertThat(result.complete())
                .as("every worker parked waiting for throttle admission — the admitted nested task "
                        + "must still get a worker, which requires pool compensation; still "
                        + "outstanding: %s", result.outstanding())
                .isTrue();
        assertThat(nestedRan.get()).isEqualTo(parentCount * 2);
    }

    /** A timeout must be reported as a timeout, and must not cancel the running task. */
    @Test
    @DisplayName("awaitTermination returns false on timeout without cancelling the task")
    void awaitTerminationShouldReturnFalseOnTimeout() throws InterruptedException {

        final ThrottledExecutor executor = new ThrottledExecutor("TimeoutCase");
        final CompletableFuture<Void> slow = executor.submit((Runnable) () -> sleep(3_000));
        executor.shutdown();

        assertThat(executor.awaitTermination(200, TimeUnit.MILLISECONDS))
                .as("the task needs 3s; a 200ms wait must report false")
                .isFalse();

        assertThat(slow.isCancelled())
                .as("awaitTermination timing out must not cancel the in-flight task")
                .isFalse();
    }

    /** Tasks that failed are still terminated — an exceptional batch is a finished batch. */
    @Test
    @DisplayName("awaitTermination returns true when tasks failed exceptionally")
    void awaitTerminationShouldReturnTrueWhenTasksFailedExceptionally() throws InterruptedException {

        final ThrottledExecutor executor = new ThrottledExecutor("FailedBatch");
        executor.submit((Runnable) () -> {
            throw new IllegalStateException("deliberate failure");
        });
        executor.shutdown();

        assertThat(executor.awaitTermination(10, TimeUnit.SECONDS))
                .as("a failed task is a completed task")
                .isTrue();
    }

    /** Nothing submitted means nothing to wait for. */
    @Test
    @DisplayName("awaitTermination on an empty executor returns immediately")
    void awaitTerminationOnAnEmptyExecutorShouldReturnImmediately() throws InterruptedException {

        final ThrottledExecutor executor = new ThrottledExecutor("EmptyCase");
        executor.shutdown();

        final long startNanos = System.nanoTime();
        final boolean terminated = executor.awaitTermination(10, TimeUnit.SECONDS);
        final long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);

        assertThat(terminated).isTrue();
        assertThat(elapsedMillis)
                .as("an empty executor must not wait")
                .isLessThan(1_000L);
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
