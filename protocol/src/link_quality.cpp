#include "link_quality.h"

#include <algorithm>
#include <cmath>
#include <nlohmann/json.hpp>
#include <stdexcept>

namespace
{
constexpr double ln2 = 0.6931471805599453;
constexpr double normal_quantile_95 = 1.6448536269514715;
constexpr auto success_expiry = std::chrono::seconds(45);
constexpr auto history_reset_interval = std::chrono::minutes(30);
constexpr double maximum_reported_cost = 1e9;

bool in_range(double value, double maximum) noexcept
{
    return value >= 0.0 && value <= maximum;
}
} // namespace

nlohmann::json quality_json(const LinkQuality::Summary &quality)
{
    return {{"cost", quality.cost ? nlohmann::json(*quality.cost) : nlohmann::json(nullptr)},
            {"confidence", quality.confidence},
            {"usable", quality.usable}};
}

LinkQuality::Summary parse_quality(const nlohmann::json &value)
{
    const auto cost = value.find("cost");
    const auto confidence = value.find("confidence");
    const auto usable = value.find("usable");
    if (value.size() != 3 || cost == value.end() || confidence == value.end() || usable == value.end() ||
        !usable->is_boolean())
    {
        throw std::invalid_argument("Invalid link quality object");
    }
    const auto number = [](const nlohmann::json &field, double maximum) {
        if (!field.is_number())
        {
            throw std::invalid_argument("Link quality requires a number");
        }
        const auto result = field.get<double>();
        if (!in_range(result, maximum))
        {
            throw std::invalid_argument("Link quality number is out of range");
        }
        return result;
    };
    LinkQuality::Summary result;
    result.confidence = number(*confidence, 1.0);
    result.usable = usable->get<bool>();
    if (!cost->is_null())
    {
        result.cost = number(*cost, maximum_reported_cost);
    }
    else if (result.usable)
    {
        throw std::invalid_argument("Usable link quality requires a cost");
    }
    return result;
}

bool LinkQuality::Summary::routable(std::chrono::milliseconds age) const noexcept
{
    return usable && cost && age >= std::chrono::milliseconds::zero() && age < success_expiry;
}

std::optional<double> routing_cost(const LinkQuality::Summary &quality, std::chrono::milliseconds age) noexcept
{
    using namespace std::chrono_literals;
    if (!quality.routable(age))
    {
        return std::nullopt;
    }
    double freshness = 1.0;
    if (age > 25s)
    {
        const double aging = std::chrono::duration<double>(age - 25s).count() / 20.0;
        freshness += 0.5 * aging * aging;
    }
    return *quality.cost * freshness + 5.0 * (1.0 - quality.confidence);
}

void LinkQuality::record(bool success, double rtt_ms, Clock::time_point now) noexcept
{
    if ((success && !in_range(rtt_ms, 60000.0)) || (completed_ && now < last_sample_))
    {
        return;
    }
    const auto elapsed = completed_ ? std::chrono::duration<double>(now - last_sample_).count() : 0.0;
    if (!completed_ || elapsed >= std::chrono::duration<double>(history_reset_interval).count())
    {
        first_sample_ = now;
        ema_ = {};
        consecutive_failures_ = 0;
    }
    const auto decay = std::exp(-ln2 * elapsed / half_life.count());
    const auto score = success ? std::min(rtt_ms, static_cast<double>(scoring_timeout.count()))
                               : static_cast<double>(scoring_timeout.count());
    ema_.completed_weight = decay * ema_.completed_weight + 1.0;
    ema_.received_weight = decay * ema_.received_weight + (success ? 1.0 : 0.0);
    ema_.rtt_sum = decay * ema_.rtt_sum + (success ? rtt_ms : 0.0);
    ema_.rtt_square_sum = decay * ema_.rtt_square_sum + (success ? rtt_ms * rtt_ms : 0.0);
    ema_.score_sum = decay * ema_.score_sum + score;
    ema_.score_square_sum = decay * ema_.score_square_sum + score * score;
    last_sample_ = now;
    ++completed_;
    if (!success)
    {
        ++consecutive_failures_;
        return;
    }
    ++received_;
    consecutive_failures_ = 0;
    last_success_ = now;
}

LinkQuality::Assessment LinkQuality::assess(Clock::time_point now) const noexcept
{
    Assessment result;
    result.total_completed = completed_;
    result.total_received = received_;
    if (received_ && now >= last_success_)
    {
        result.last_success_age = std::chrono::duration_cast<std::chrono::milliseconds>(now - last_success_);
    }
    if (!completed_ || now < last_sample_)
    {
        return result;
    }
    auto &metrics = result.metrics;
    const auto idle = std::chrono::duration<double>(now - last_sample_).count();
    metrics.loss_rate = std::clamp(1.0 - ema_.received_weight / ema_.completed_weight, 0.0, 1.0);
    if (ema_.received_weight < 1e-9 || metrics.loss_rate >= 1.0)
    {
        return result;
    }
    const auto mean = ema_.rtt_sum / ema_.received_weight;
    const auto variance = std::max(0.0, ema_.rtt_square_sum / ema_.received_weight - mean * mean);
    metrics.rtt = RttMetrics{mean, std::sqrt(variance)};

    const auto maximum = static_cast<double>(scoring_timeout.count());
    const auto score_mean = std::clamp(ema_.score_sum / ema_.completed_weight, 0.0, maximum);
    const auto score_variance = std::max(0.0, ema_.score_square_sum / ema_.completed_weight - score_mean * score_mean);
    double cost = score_mean;
    if (score_mean > 0.0 && score_variance > 0.0)
    {
        static const auto maximum_variation = std::sqrt(std::expm1(normal_quantile_95 * normal_quantile_95));
        const auto variation = std::min(std::sqrt(score_variance) / score_mean, maximum_variation);
        const auto log_deviation = std::sqrt(std::log1p(variation * variation));
        cost = std::min(
            maximum, score_mean * std::exp(normal_quantile_95 * log_deviation - 0.5 * log_deviation * log_deviation));
    }
    const auto coverage = std::chrono::duration<double>(last_sample_ - first_sample_).count();
    const auto time_confidence = std::clamp(coverage / half_life.count(), 0.0, 1.0);
    const auto evidence_target = 0.8 * 0.5 * half_life.count() / ln2;
    const auto sample_weight = ema_.completed_weight * std::exp(-ln2 * idle / half_life.count());
    result.quality.confidence = std::min(time_confidence, sample_weight / evidence_target);
    result.quality.cost = cost;
    result.quality.usable = metrics.loss_rate < 0.5 && consecutive_failures_ < 5 &&
                            result.last_success_age < success_expiry && idle < 15.0;
    return result;
}
