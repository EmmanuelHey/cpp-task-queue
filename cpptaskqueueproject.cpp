#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <functional>
#include <future>
#include <iomanip>
#include <iostream>
#include <memory>
#include <mutex>
#include <optional>
#include <queue>
#include <random>
#include <sstream>
#include <stdexcept>
#include <thread>
#include <type_traits>
#include <vector>

class TaskQueue {
public:
    explicit TaskQueue(std::size_t thread_count)
        : stop_(false), pending_tasks_(0) {
        if (thread_count == 0) {
            throw std::invalid_argument("thread_count must be greater than 0");
        }

        workers_.reserve(thread_count);
        for (std::size_t i = 0; i < thread_count; ++i) {
            workers_.emplace_back([this, i] { worker_loop(i); });
        }
    }

    TaskQueue(const TaskQueue&) = delete;
    TaskQueue& operator=(const TaskQueue&) = delete;

    ~TaskQueue() {
        shutdown();
    }

    template <typename Func, typename... Args>
    auto submit(Func&& func, Args&&... args)
        -> std::future<typename std::invoke_result_t<Func, Args...>> {
        using ReturnType = typename std::invoke_result_t<Func, Args...>;

        auto task = std::make_shared<std::packaged_task<ReturnType()>>(
            std::bind(std::forward<Func>(func), std::forward<Args>(args)...)
        );

        std::future<ReturnType> result = task->get_future();

        {
            std::lock_guard<std::mutex> lock(queue_mutex_);
            if (stop_) {
                throw std::runtime_error("cannot submit task to stopped queue");
            }

            tasks_.push([task]() { (*task)(); });
            ++pending_tasks_;
        }

        queue_cv_.notify_one();
        return result;
    }

    void wait_until_idle() {
        std::unique_lock<std::mutex> lock(done_mutex_);
        done_cv_.wait(lock, [this] {
            return pending_tasks_.load() == 0 && active_workers_.load() == 0;
        });
    }

    void shutdown() {
        {
            std::lock_guard<std::mutex> lock(queue_mutex_);
            if (stop_) {
                return;
            }
            stop_ = true;
        }

        queue_cv_.notify_all();

        for (auto& worker : workers_) {
            if (worker.joinable()) {
                worker.join();
            }
        }
    }

private:
    void worker_loop(std::size_t worker_id) {
        (void)worker_id;

        while (true) {
            std::function<void()> task;

            {
                std::unique_lock<std::mutex> lock(queue_mutex_);
                queue_cv_.wait(lock, [this] {
                    return stop_ || !tasks_.empty();
                });

                if (stop_ && tasks_.empty()) {
                    return;
                }

                task = std::move(tasks_.front());
                tasks_.pop();
                ++active_workers_;
            }

            task();

            {
                std::lock_guard<std::mutex> lock(done_mutex_);
                --active_workers_;
                --pending_tasks_;
            }

            done_cv_.notify_all();
        }
    }

    std::vector<std::thread> workers_;
    std::queue<std::function<void()>> tasks_;

    std::mutex queue_mutex_;
    std::condition_variable queue_cv_;
    bool stop_;

    std::mutex done_mutex_;
    std::condition_variable done_cv_;
    std::atomic<std::size_t> pending_tasks_;
    std::atomic<std::size_t> active_workers_{0};
};

struct BenchmarkResult {
    std::string label;
    std::size_t task_count;
    std::size_t thread_count;
    long long total_ms;
    double throughput;
};

long long simulated_work(int input) {
    volatile long long total = 0;
    for (int i = 0; i < input; ++i) {
        total += (i % 7) * (i % 13);
    }
    return total;
}

BenchmarkResult run_benchmark(std::size_t thread_count, std::size_t task_count, int work_size) {
    TaskQueue queue(thread_count);
    std::vector<std::future<long long>> futures;
    futures.reserve(task_count);

    const auto start = std::chrono::steady_clock::now();

    for (std::size_t i = 0; i < task_count; ++i) {
        futures.push_back(queue.submit(simulated_work, work_size + static_cast<int>(i % 300)));
    }

    long long checksum = 0;
    for (auto& future : futures) {
        checksum += future.get();
    }

    queue.wait_until_idle();
    const auto end = std::chrono::steady_clock::now();

    const auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(end - start).count();
    const double throughput = elapsed_ms == 0 ? 0.0 : static_cast<double>(task_count) / (static_cast<double>(elapsed_ms) / 1000.0);

    if (checksum == 0) {
        std::cerr << "unexpected checksum\n";
    }

    std::ostringstream label;
    label << thread_count << " worker";
    if (thread_count != 1) {
        label << "s";
    }

    return BenchmarkResult{label.str(), task_count, thread_count, elapsed_ms, throughput};
}

void print_result(const BenchmarkResult& result) {
    std::cout << std::left << std::setw(12) << result.label
              << " | tasks: " << std::setw(6) << result.task_count
              << " | time: " << std::setw(6) << result.total_ms << " ms"
              << " | throughput: " << std::fixed << std::setprecision(2)
              << result.throughput << " tasks/sec\n";
}

int main() {
    try {
        const std::size_t task_count = 12000;
        const int work_size = 30000;
        const std::vector<std::size_t> thread_counts = {1, 2, 4, 8};

        std::cout << "Multithreaded Task Queue Benchmark\n";
        std::cout << "----------------------------------\n";

        for (std::size_t thread_count : thread_counts) {
            BenchmarkResult result = run_benchmark(thread_count, task_count, work_size);
            print_result(result);
        }

        std::cout << "\nDone.\n";
    } catch (const std::exception& ex) {
        std::cerr << "Error: " << ex.what() << '\n';
        return 1;
    }

    return 0;
}


