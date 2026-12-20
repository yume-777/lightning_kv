#pragma once

#include "lightning/object_pool.hpp"

#include <cstddef>
#include <optional>
#include <random>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

namespace lightning {
 
// 有序集合：基于哈希表与带 span 跨度的跳表实现，节点由 ObjectPool 统一复用
class ZSet {
public:
    ZSet();
    ~ZSet();

    ZSet(const ZSet&) = delete;
    ZSet& operator=(const ZSet&) = delete;

    // 新增成员返回 true；若成员已存在则更新分数并返回 false
    bool add(std::string member, double score);

    // 删除成员，存在并删除返回 true，不存在返回 false
    bool remove(const std::string& member);

    // O(1) 查询成员分数
    std::optional<double> score(const std::string& member) const;

    // O(log N) 查询成员 0-based 排名（按 score 升序，同分按 member 字典序）
    std::optional<std::size_t> rank(const std::string& member) const;

    // O(log N + K) 返回非负 0-based 闭区间 [start, stop] 内的 (member, score)（负数下标换算由上层处理）
    std::vector<std::pair<std::string, double>> range(std::size_t start, std::size_t stop) const;

    std::size_t size() const;

private:
    static constexpr int kMaxLevel = 16;

    struct Node {
        std::string member;
        double score;
        std::vector<Node*> next;
        std::vector<std::size_t> span;

        Node(std::string m, double s, int lvl)
        : member(std::move(m)),
        score(s),
        next(static_cast<std::size_t>(lvl), nullptr),
        span(static_cast<std::size_t>(lvl), 0) {}

        bool less_than(double s, const std::string& m) const;
        bool equals(double s, const std::string& m) const;
    };

    int random_level();
    void insert_node(const std::string& member, double score);
    bool erase_node(const std::string& member, double score);

    ObjectPool<Node> node_pool_;
    Node* head_;
    int level_;
    std::mt19937 rng_;
    std::unordered_map<std::string, double> dict_;
};

} // namespace lightning

