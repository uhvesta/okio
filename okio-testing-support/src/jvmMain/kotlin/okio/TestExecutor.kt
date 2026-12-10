/*
 * Copyright (C) 2025 Square, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package okio

import app.cash.burst.TestFunction
import app.cash.burst.TestInterceptor
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.Executors
import java.util.concurrent.Future
import java.util.concurrent.ScheduledExecutorService
import java.util.concurrent.ScheduledFuture
import java.util.concurrent.ThreadFactory
import java.util.concurrent.TimeUnit
import kotlin.time.Duration

/**
 * Manages a `ExecutorService` and shuts it down after the test.
 */
class TestExecutor(
  private val corePoolSize: Int = 0,
) : TestInterceptor {
  lateinit var executorService: ScheduledExecutorService
    private set

  fun <T> submit(task: () -> T): Future<T> = executorService.submit<T>(task)

  fun <T> schedule(delay: Duration, command: () -> T): ScheduledFuture<T> =
    executorService.schedule(command, delay.inWholeNanoseconds, TimeUnit.NANOSECONDS)

  override fun intercept(testFunction: TestFunction) {
    val createdThreads = CopyOnWriteArrayList<Thread>()
    val delegateFactory = when {
      isLoom -> newVirtualThreadFactory()
      else -> Executors.defaultThreadFactory()
    }
    val trackingFactory = ThreadFactory { runnable ->
      delegateFactory.newThread(runnable).also { createdThreads += it }
    }
    executorService = Executors.newScheduledThreadPool(corePoolSize, trackingFactory)
    var testFailed = false
    try {
      testFunction()
    } catch (t: Throwable) {
      testFailed = true
      throw t
    } finally {
      if (testFailed) {
        executorService.shutdownNow()
        executorService.awaitTermination(5, TimeUnit.SECONDS)
        for (thread in createdThreads) {
          thread.join(1_000)
        }
      } else {
        executorService.shutdown()
        check(executorService.awaitTermination(30, TimeUnit.SECONDS)) {
          "TestExecutor timed out waiting for tasks to terminate"
        }
        // ScheduledThreadPoolExecutor transitions to TERMINATED before its worker threads finish
        // exiting Thread.run(); join them so no worker thread outlives the test.
        for (thread in createdThreads) {
          thread.join(5_000)
          check(!thread.isAlive) {
            "TestExecutor timed out waiting for worker thread ${thread.name} to exit"
          }
        }
      }
    }
  }

  private companion object {
    val isLoom = System.getProperty("loomEnabled").toBoolean()

    fun newVirtualThreadFactory(): ThreadFactory {
      val threadBuilder = Thread::class.java.getMethod("ofVirtual").invoke(null)
      return Class.forName("java.lang.Thread\$Builder").getMethod("factory")
        .invoke(threadBuilder) as ThreadFactory
    }
  }
}
