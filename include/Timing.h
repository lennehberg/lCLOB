#include <chrono>

namespace timing {
    using Clock = std::chrono::steady_clock;

    inline double elapsedMS(Clock::time_point start) {
        return std::chrono::duration<double, std::milli>(
            Clock::now() - start
        ).count();
    }

    inline auto unixMS() {
        return std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch()
        ).count();
    }
}
