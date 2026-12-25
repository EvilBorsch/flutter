// Copyright 2013 The Flutter Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file.

#define FML_USED_ON_EMBEDDER

#include "flutter/fml/message_loop.h"

#include <atomic>
#include <iostream>
#include <random>
#include <thread>
#include <vector>

#include "flutter/fml/build_config.h"
#include "flutter/fml/concurrent_message_loop.h"
#include "flutter/fml/synchronization/count_down_latch.h"
#include "flutter/fml/synchronization/waitable_event.h"
#include "flutter/fml/task_runner.h"
#include "flutter/fml/thread.h"
#include "flutter/fml/time/chrono_timestamp_provider.h"
#include "gtest/gtest.h"

#if FML_OS_LINUX
#include <sys/resource.h>
#include <ctime>
#endif  // FML_OS_LINUX

TEST(MessageLoop, GetCurrent) {
  std::thread thread([]() {
    fml::MessageLoop::EnsureInitializedForCurrentThread();
    ASSERT_TRUE(fml::MessageLoop::GetCurrent().GetTaskRunner());
  });
  thread.join();
}

TEST(MessageLoop, DifferentThreadsHaveDifferentLoops) {
  fml::MessageLoop* loop1 = nullptr;
  fml::AutoResetWaitableEvent latch1;
  fml::AutoResetWaitableEvent term1;
  std::thread thread1([&loop1, &latch1, &term1]() {
    fml::MessageLoop::EnsureInitializedForCurrentThread();
    loop1 = &fml::MessageLoop::GetCurrent();
    latch1.Signal();
    term1.Wait();
  });

  fml::MessageLoop* loop2 = nullptr;
  fml::AutoResetWaitableEvent latch2;
  fml::AutoResetWaitableEvent term2;
  std::thread thread2([&loop2, &latch2, &term2]() {
    fml::MessageLoop::EnsureInitializedForCurrentThread();
    loop2 = &fml::MessageLoop::GetCurrent();
    latch2.Signal();
    term2.Wait();
  });
  latch1.Wait();
  latch2.Wait();
  ASSERT_FALSE(loop1 == loop2);
  term1.Signal();
  term2.Signal();
  thread1.join();
  thread2.join();
}

TEST(MessageLoop, CanRunAndTerminate) {
  bool started = false;
  bool terminated = false;
  std::thread thread([&started, &terminated]() {
    fml::MessageLoop::EnsureInitializedForCurrentThread();
    auto& loop = fml::MessageLoop::GetCurrent();
    ASSERT_TRUE(loop.GetTaskRunner());
    loop.GetTaskRunner()->PostTask([&terminated]() {
      fml::MessageLoop::GetCurrent().Terminate();
      terminated = true;
    });
    loop.Run();
    started = true;
  });
  thread.join();
  ASSERT_TRUE(started);
  ASSERT_TRUE(terminated);
}

TEST(MessageLoop, NonDelayedTasksAreRunInOrder) {
  const size_t count = 100;
  bool started = false;
  bool terminated = false;
  std::thread thread([&started, &terminated, count]() {
    fml::MessageLoop::EnsureInitializedForCurrentThread();
    auto& loop = fml::MessageLoop::GetCurrent();
    size_t current = 0;
    for (size_t i = 0; i < count; i++) {
      loop.GetTaskRunner()->PostTask([&terminated, i, &current]() {
        ASSERT_EQ(current, i);
        current++;
        if (count == i + 1) {
          fml::MessageLoop::GetCurrent().Terminate();
          terminated = true;
        }
      });
    }
    loop.Run();
    ASSERT_EQ(current, count);
    started = true;
  });
  thread.join();
  ASSERT_TRUE(started);
  ASSERT_TRUE(terminated);
}

TEST(MessageLoop, DelayedTasksAtSameTimeAreRunInOrder) {
  const size_t count = 100;
  bool started = false;
  bool terminated = false;
  std::thread thread([&started, &terminated, count]() {
    fml::MessageLoop::EnsureInitializedForCurrentThread();
    auto& loop = fml::MessageLoop::GetCurrent();
    size_t current = 0;
    const auto now_plus_some =
        fml::ChronoTicksSinceEpoch() + fml::TimeDelta::FromMilliseconds(2);
    for (size_t i = 0; i < count; i++) {
      loop.GetTaskRunner()->PostTaskForTime(
          [&terminated, i, &current]() {
            ASSERT_EQ(current, i);
            current++;
            if (count == i + 1) {
              fml::MessageLoop::GetCurrent().Terminate();
              terminated = true;
            }
          },
          now_plus_some);
    }
    loop.Run();
    ASSERT_EQ(current, count);
    started = true;
  });
  thread.join();
  ASSERT_TRUE(started);
  ASSERT_TRUE(terminated);
}

TEST(MessageLoop, CheckRunsTaskOnCurrentThread) {
  fml::RefPtr<fml::TaskRunner> runner;
  fml::AutoResetWaitableEvent latch;
  std::thread thread([&runner, &latch]() {
    fml::MessageLoop::EnsureInitializedForCurrentThread();
    auto& loop = fml::MessageLoop::GetCurrent();
    runner = loop.GetTaskRunner();
    latch.Signal();
    ASSERT_TRUE(loop.GetTaskRunner()->RunsTasksOnCurrentThread());
  });
  latch.Wait();
  ASSERT_TRUE(runner);
  ASSERT_FALSE(runner->RunsTasksOnCurrentThread());
  thread.join();
}

TEST(MessageLoop, TaskObserverFire) {
  bool started = false;
  bool terminated = false;
  std::thread thread([&started, &terminated]() {
    fml::MessageLoop::EnsureInitializedForCurrentThread();
    const size_t count = 25;
    auto& loop = fml::MessageLoop::GetCurrent();
    size_t task_count = 0;
    size_t obs_count = 0;
    auto obs = [&obs_count]() { obs_count++; };
    for (size_t i = 0; i < count; i++) {
      loop.GetTaskRunner()->PostTask([&terminated, i, &task_count]() {
        ASSERT_EQ(task_count, i);
        task_count++;
        if (count == i + 1) {
          fml::MessageLoop::GetCurrent().Terminate();
          terminated = true;
        }
      });
    }
    loop.AddTaskObserver(0, obs);
    loop.Run();
    ASSERT_EQ(task_count, count);
    ASSERT_EQ(obs_count, count);
    started = true;
  });
  thread.join();
  ASSERT_TRUE(started);
  ASSERT_TRUE(terminated);
}

TEST(MessageLoop, ConcurrentMessageLoopHasNonZeroWorkers) {
  auto loop = fml::ConcurrentMessageLoop::Create(
      0u /* explicitly specify zero workers */);
  ASSERT_GT(loop->GetWorkerCount(), 0u);
}

TEST(MessageLoop, CanCreateAndShutdownConcurrentMessageLoopsOverAndOver) {
  for (size_t i = 0; i < 10; ++i) {
    auto loop = fml::ConcurrentMessageLoop::Create(i + 1);
    ASSERT_EQ(loop->GetWorkerCount(), i + 1);
  }
}

TEST(MessageLoop, CanCreateConcurrentMessageLoop) {
  auto loop = fml::ConcurrentMessageLoop::Create();
  auto task_runner = loop->GetTaskRunner();
  const size_t kCount = 10;
  fml::CountDownLatch latch(kCount);
  std::mutex thread_ids_mutex;
  std::set<std::thread::id> thread_ids;
  for (size_t i = 0; i < kCount; ++i) {
    task_runner->PostTask([&]() {
      std::this_thread::sleep_for(std::chrono::seconds(1));
      std::cout << "Ran on thread: " << std::this_thread::get_id() << std::endl;
      {
        std::scoped_lock lock(thread_ids_mutex);
        thread_ids.insert(std::this_thread::get_id());
      }
      latch.CountDown();
    });
  }
  latch.Wait();
  ASSERT_GE(thread_ids.size(), 1u);
}

TEST(MessageLoop, WakesForEveryTaskPostedWhileItGoesToSleep) {
  fml::Thread thread("loop");
  auto runner = thread.GetTaskRunner();
  std::minstd_rand random(1);
  for (size_t i = 0; i < 50000; i++) {
    fml::AutoResetWaitableEvent ran;
    runner->PostTask([&ran]() { ran.Signal(); });
    ASSERT_FALSE(ran.WaitWithTimeout(fml::TimeDelta::FromSeconds(10)))
        << "The loop slept through task " << i;
    // Post the next task at varying points of the loop's way back to sleep.
    for (volatile uint32_t spin = random() % 2000; spin > 0; spin = spin - 1) {
    }
  }
}

TEST(MessageLoop, DelayedTasksFromManyThreadsAllRunAndNeverEarly) {
  constexpr size_t kThreads = 4;
  constexpr size_t kTasksPerThread = 500;
  fml::Thread thread("loop");
  auto runner = thread.GetTaskRunner();
  std::atomic<size_t> early = 0;
  fml::CountDownLatch latch(kThreads * kTasksPerThread);
  std::vector<std::thread> posters;
  for (size_t t = 0; t < kThreads; t++) {
    posters.emplace_back([&, t]() {
      std::minstd_rand random(t + 1);
      for (size_t i = 0; i < kTasksPerThread; i++) {
        const auto target = fml::TimePoint::Now() +
                            fml::TimeDelta::FromMicroseconds(random() % 50000);
        runner->PostTaskForTime(
            [&, target]() {
              if (fml::TimePoint::Now() < target) {
                early++;
              }
              latch.CountDown();
            },
            target);
      }
    });
  }
  for (auto& poster : posters) {
    poster.join();
  }
  latch.Wait();
  EXPECT_EQ(early, 0u);
}

TEST(MessageLoop, EarlierDeadlineReplacesTheOneTheLoopSleepsFor) {
  fml::Thread thread("loop");
  auto runner = thread.GetTaskRunner();
  runner->PostDelayedTask([]() { FAIL() << "An hour has not passed."; },
                          fml::TimeDelta::FromSeconds(3600));
  // Let the loop fall asleep for the hour.
  std::this_thread::sleep_for(std::chrono::milliseconds(20));
  fml::AutoResetWaitableEvent ran;
  runner->PostDelayedTask([&ran]() { ran.Signal(); },
                          fml::TimeDelta::FromMilliseconds(20));
  EXPECT_FALSE(ran.WaitWithTimeout(fml::TimeDelta::FromSeconds(10)));
}

TEST(MessageLoop, TerminateFromAnotherThreadEndsTheLoopAtAnyPoint) {
  std::minstd_rand random(1);
  for (size_t i = 0; i < 2000; i++) {
    fml::MessageLoop* loop = nullptr;
    fml::AutoResetWaitableEvent ready;
    fml::AutoResetWaitableEvent terminated;
    std::thread thread([&]() {
      fml::MessageLoop::EnsureInitializedForCurrentThread();
      loop = &fml::MessageLoop::GetCurrent();
      loop->GetTaskRunner()->PostTask([&ready]() { ready.Signal(); });
      loop->Run();
      // The loop belongs to this thread: keep it until Terminate returned.
      terminated.Wait();
    });
    ready.Wait();
    for (volatile uint32_t spin = random() % 5000; spin > 0; spin = spin - 1) {
    }
    loop->Terminate();
    terminated.Signal();
    thread.join();
  }
}

#if FML_OS_LINUX

namespace {

struct ThreadUsage {
  int64_t cpu_us = 0;
  int64_t waits = 0;
};

// What the loop's thread has used so far.
ThreadUsage GetUsage(const fml::RefPtr<fml::TaskRunner>& runner) {
  ThreadUsage usage;
  fml::AutoResetWaitableEvent latch;
  runner->PostTask([&]() {
    timespec cpu = {};
    ::clock_gettime(CLOCK_THREAD_CPUTIME_ID, &cpu);
    rusage resources = {};
    ::getrusage(RUSAGE_THREAD, &resources);
    usage.cpu_us = cpu.tv_sec * 1000000 + cpu.tv_nsec / 1000;
    usage.waits = resources.ru_nvcsw;
    latch.Signal();
  });
  latch.Wait();
  return usage;
}

// The loop must not poll while it has nothing to run: neither CPU time nor
// repeated short waits.
void ExpectSleeps(const fml::RefPtr<fml::TaskRunner>& runner,
                  const char* state) {
  const ThreadUsage before = GetUsage(runner);
  std::this_thread::sleep_for(std::chrono::milliseconds(300));
  const ThreadUsage after = GetUsage(runner);
  EXPECT_LT(after.cpu_us - before.cpu_us, 10000) << state;
  EXPECT_LT(after.waits - before.waits, 10) << state;
}

}  // namespace

TEST(MessageLoop, SleepsWhileNothingIsDue) {
  fml::Thread thread("loop");
  auto runner = thread.GetTaskRunner();
  ExpectSleeps(runner, "no task was ever delayed");

  // Deadlines that have passed run once and leave nothing behind.
  fml::CountDownLatch passed(3);
  const auto count_down = [&passed]() { passed.CountDown(); };
  runner->PostTaskForTime(
      count_down, fml::TimePoint::Now() - fml::TimeDelta::FromSeconds(1));
  runner->PostTaskForTime(count_down, fml::TimePoint());
  runner->PostTaskForTime(count_down, fml::TimePoint::Now());
  passed.Wait();
  ExpectSleeps(runner, "all deadlines have passed");

  runner->PostTaskForTime(
      []() {}, fml::TimePoint::Max() - fml::TimeDelta::FromNanoseconds(1));
  ExpectSleeps(runner, "the only deadline is as far away as can be");

  runner->PostDelayedTask([]() {}, fml::TimeDelta::FromSeconds(3600));
  ExpectSleeps(runner, "the next deadline is an hour away");
}

// Deadlines stop with CLOCK_MONOTONIC while the device is suspended; the
// loop's clock has to be the one its wait takes the deadline in.
TEST(MessageLoop, DeadlinesAreMonotonicClockTimes) {
  timespec monotonic = {};
  ::clock_gettime(CLOCK_MONOTONIC, &monotonic);
  const auto now = fml::TimePoint::Now().ToEpochDelta();
  const auto expected = fml::TimeDelta::FromTimespec(monotonic);
  EXPECT_LT((now - expected).ToMilliseconds(), 100);
  EXPECT_GE((now - expected).ToNanoseconds(), 0);
}

#endif  // FML_OS_LINUX
