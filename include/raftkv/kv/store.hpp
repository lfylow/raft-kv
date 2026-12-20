#pragma once

#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>

namespace raftkv::kv {
class KvStore {
public:
    bool set(const std::string& key, const std::string& value);
    std::optional<std::string> get(const std::string& key) const;
    bool del(const std::string& key);
    std::string snapshot() const;
    void restore(const std::string& image);

private:
    mutable std::mutex mu_;
    std::unordered_map<std::string, std::string> data_;
    size_t bytes_ = 0;
};
} // namespace raftkv::kv
