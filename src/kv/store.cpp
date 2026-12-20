#include "raftkv/kv/store.hpp"
#include "raftkv/codec.hpp"

namespace raftkv::kv {

bool KvStore::set(const std::string& key, const std::string& value) {
    std::lock_guard lock(mu_);
    auto it = data_.find(key);
    // Capacity is part of the replicated state machine, including both length fields.
    size_t total = bytes_ + value.size();
    if (it == data_.end())
        total += 16 + key.size();
    else
        total -= it->second.size();
    if (total > max_snapshot) return false;
    data_[key] = value;
    bytes_ = total;
    return true;
}

std::optional<std::string> KvStore::get(const std::string& key) const {
    std::lock_guard lock(mu_);
    auto it = data_.find(key);
    if (it == data_.end()) return std::nullopt;
    return it->second;
}

bool KvStore::del(const std::string& key) {
    std::lock_guard lock(mu_);
    auto it = data_.find(key);
    if (it == data_.end()) return false;
    bytes_ -= 16 + key.size() + it->second.size();
    data_.erase(it);
    return true;
}

std::string KvStore::snapshot() const {
    std::lock_guard lock(mu_);
    Writer w;
    w.data.reserve(bytes_);
    for (const auto& [key, value] : data_) {
        w.bytes(key);
        w.bytes(value);
    }
    return std::move(w.data);
}

void KvStore::restore(const std::string& image) {
    if (image.size() > max_snapshot) throw Invalid();
    Reader r{image};
    decltype(data_) data;
    while (!r.data.empty()) {
        auto key = r.bytes(max_command);
        auto value = r.bytes(max_command);
        if (key.empty() || key.size() + value.size() + 5 > max_command ||
            key.find_first_of("\t\r\n\0", 0, 4) != std::string::npos ||
            value.find_first_of("\t\r\n\0", 0, 4) != std::string::npos ||
            key.find(' ') != std::string::npos ||
            !data.emplace(std::move(key), std::move(value)).second)
            throw Invalid();
    }
    std::lock_guard lock(mu_);
    data_.swap(data);
    bytes_ = image.size();
}

} // namespace raftkv::kv
