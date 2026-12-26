#include "flow_workload.h"

int main(int argc, char **argv)
{
    try
    {
        auto options = flow_bench::options(argc, argv);
        asio::io_context io(1);
        flow_bench::Benchmark benchmark(io, std::move(options));
        auto result = asio::co_spawn(io, benchmark.run(), asio::use_future);
        io.run();
        result.get();
    }
    catch (const std::exception &error)
    {
        std::cerr << "[FAIL] " << error.what() << '\n';
        return 1;
    }
}
