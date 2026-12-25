#ifndef PROXY_DUAL_INDEX_MAP_H
#define PROXY_DUAL_INDEX_MAP_H

#include <cstddef>
#include <map>
#include <unordered_map>
#include <utility>
#include <vector>

/**
 * @brief Own entries by unique primary key and group them by a required secondary key.
 * @details The caller serializes access. Only whole secondary groups can be erased.
 */
template <class PrimaryKey, class SecondaryKey, class Value>
class DualIndexMap
{
  public:
    struct Entry
    {
        SecondaryKey secondary;
        Value value;
    };

    DualIndexMap() = default;
    DualIndexMap(const DualIndexMap &) = delete;
    DualIndexMap &operator=(const DualIndexMap &) = delete;

    /**
     * @brief Find a primary key or construct its value if the secondary group has capacity.
     * @param limit Maximum group size for this insertion. Zero permits lookup only.
     * @return Existing or newly inserted entry, or nullptr if a new entry would exceed the limit.
     */
    template <class... Args>
    const Entry *try_emplace(const PrimaryKey &primary, const SecondaryKey &secondary, std::size_t limit, Args &&...args)
    {
        const auto pos = primary_.lower_bound(primary);
        if (pos != primary_.end() && !primary_.key_comp()(primary, pos->first))
            return &pos->second;
        if (!limit)
            return nullptr;

        const auto [group, created] = groups_.try_emplace(secondary);
        if (group->second.size() >= limit)
            return nullptr;

        auto item = primary_.end();
        try
        {
            item = primary_.emplace_hint(pos, primary, Entry{secondary, Value{std::forward<Args>(args)...}});
            group->second.push_back(item);
        }
        catch (...)
        {
            if (item != primary_.end())
                primary_.erase(item);
            if (created)
                groups_.erase(group);
            throw;
        }
        return &item->second;
    }

    /** @brief Borrow both the secondary key and value until their group is erased or the map is cleared. */
    const Entry *find(const PrimaryKey &primary) const
    {
        const auto item = primary_.find(primary);
        return item == primary_.end() ? nullptr : &item->second;
    }

    /** @brief Remove one group, notifying the caller before each entry is destroyed. */
    template <class Function> void erase_secondary(const SecondaryKey &secondary, Function &&on_remove)
    {
        const auto group = groups_.find(secondary);
        if (group == groups_.end())
            return;
        for (auto item : group->second)
        {
            // Throwing after a partial erase would leave dangling iterators in the group.
            static_assert(noexcept(on_remove(item->first, std::as_const(item->second.value))));
            on_remove(item->first, std::as_const(item->second.value));
            primary_.erase(item);
        }
        groups_.erase(group);
    }

    /** @brief Visit primary keys and values in primary-key order without modifying either index. */
    template <class Function> void for_each(Function &&visit) const
    {
        for (const auto &[primary, entry] : primary_)
            visit(primary, entry.value);
    }

    std::size_t size() const noexcept
    {
        return primary_.size();
    }

    std::size_t group_size(const SecondaryKey &secondary) const
    {
        const auto group = groups_.find(secondary);
        return group == groups_.end() ? 0 : group->second.size();
    }

    void clear() noexcept
    {
        groups_.clear();
        primary_.clear();
    }

  private:
    // Map insertion and erasure of other entries preserve all stored iterators.
    using Primary = std::map<PrimaryKey, Entry>;
    using Group = std::vector<typename Primary::iterator>;
    Primary primary_;
    std::unordered_map<SecondaryKey, Group> groups_;
};

#endif // PROXY_DUAL_INDEX_MAP_H
