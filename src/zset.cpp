
#include "lightning/zset.hpp"
#include <tuple>
#include <algorithm>

using namespace lightning;
using std::size_t;

ZSet::ZSet() : head_(node_pool_.create("", 0.0, kMaxLevel)), level_(1), rng_(42) {}

// 析构时通过对象池回收全部跳表节点与哨兵头节点
ZSet::~ZSet()
{
    Node* cur = head_;
    while (cur->next[0] != nullptr)
    {
        Node* tmp = cur->next[0]->next[0];
        node_pool_.destroy(cur->next[0]);
        cur->next[0] = tmp;
    }
    node_pool_.destroy(cur);
}


// 新增成员返回 true；若成员已存在则更新分数并返回 false
bool ZSet::add(std::string member, double score)
{
    auto it = dict_.find(member);
    if(it==dict_.end())
    {
        insert_node(member,score);
        dict_.emplace(std::move(member),score);
        return true;
    }
    if(it->second!=score)
    {
        erase_node(member,it->second);
        it->second = score;
        insert_node(member,score);
    }
    return false;
}

// 删除成员，存在并删除返回 true，不存在返回 false
bool ZSet::remove(const std::string& member)
{
    auto it = dict_.find(member);
    if(it==dict_.end())
    {
        return false;
    }
    erase_node(member,it->second);
    dict_.erase(it);
    return true;
}

// O(1) 查询成员分数
std::optional<double> ZSet::score(const std::string& member) const
{
    auto it = dict_.find(member);
    if(it==dict_.end())return std::nullopt;
    return it->second;
}

// O(log N) 查询成员 0-based 排名（按 score 升序，同分按 member 字典序）
std::optional<size_t> ZSet::rank(const std::string& member) const
{
    auto it = dict_.find(member);
    if(it==dict_.end())return std::nullopt;
    size_t cur_pos = 0;
    double score = it->second;
    Node* cur = head_;
    for (int i = level_ - 1; i >= 0; i--)
    {
        while (cur->next[i] != nullptr && cur->next[i]->less_than(score, member))
        {
            cur_pos += cur->span[i];
            cur = cur->next[i];
        }
    }
    return cur_pos;
}

// O(log N + K) 返回 0-based 闭区间 [start, stop] 内的 (member, score)
std::vector<std::pair<std::string, double>> ZSet::range(size_t start, size_t stop) const
{
    if(dict_.size()==0)return {};
    stop = std::min(stop,dict_.size()-1);
    if(start>stop)return {};
    size_t cur_pos = 0;
    Node* cur = head_;
    for (int i = level_ - 1; i >= 0; i--)
    {
        while (cur->next[i]!=nullptr && cur->span[i]+cur_pos<=start+1)
        {
            cur_pos += cur->span[i];
            cur = cur->next[i];
        }
    }
    std::vector<std::pair<std::string, double>> vec;
    vec.reserve(stop-start+1);
    for(size_t i=start;i<=stop;i++)
    {
        vec.emplace_back(cur->member,cur->score);
        cur = cur->next[0];
    }
    return vec;
}

size_t ZSet::size() const
{
    return dict_.size();
}

// 按 1/4 晋升概率随机生成新节点层高（上限 kMaxLevel）
int ZSet::random_level()
{
    int lvl = 1;
    while ((rng_() & 3) == 0 && lvl < kMaxLevel) { ++lvl; }
    return lvl;
}

// 向跳表插入新节点：逐层定位前驱并记录跨度，分配随机层高节点后更新各层指针与 span
void ZSet::insert_node(const std::string& member, double score)
{
    Node* upd[kMaxLevel]{};
    size_t pos[kMaxLevel]{};
    Node* cur = head_;
    size_t cur_pos = 0;
    for (int i = level_ - 1; i >= 0; i--)
    {
        while (cur->next[i] != nullptr && cur->next[i]->less_than(score, member))
        {
            cur_pos += cur->span[i];
            cur = cur->next[i];
        }
        upd[i] = cur;
        pos[i] = cur_pos;
    }
    int lvl = random_level();
    Node* node = node_pool_.create(member, score, lvl);
    if (lvl > level_)
    {
        for (int i = level_; i < lvl; i++)
        {
            upd[i] = head_;
            pos[i] = 0;
        }
        level_ = lvl;
    }
    for (int i = 0; i < lvl; i++)
    {
        node->next[i] = upd[i]->next[i];
        upd[i]->next[i] = node;
        size_t dis = pos[0] - pos[i];
        node->span[i] = (node->next[i] != nullptr) ? upd[i]->span[i]-dis : 0;
        upd[i]->span[i] = dis+1;
    }
    for(int i=lvl;i<level_;i++)
    {
        if(upd[i]->next[i]!=nullptr)upd[i]->span[i]++;
    }
}

// 从跳表移除目标节点：逐层断开连接并合并 span 跨度，归还节点回对象池并收缩空层
bool ZSet::erase_node(const std::string& member, double score)
{
    Node* upd[kMaxLevel]{};
    Node* cur = head_;
    for (int i = level_ - 1; i >= 0; i--)
    {
        while (cur->next[i] != nullptr && cur->next[i]->less_than(score, member))
        {
            cur = cur->next[i];
        }
        upd[i] = cur;
    }
    if(cur->next[0]==nullptr || !cur->next[0]->equals(score,member))return false;
    Node* targ = cur->next[0];
    for(int i=level_-1;i>=0;i--)
    {
        if(upd[i]->next[i]==nullptr)continue;
        if(upd[i]->next[i]==targ)
        {
            upd[i]->span[i] = (targ->next[i]==nullptr) ? 0 : upd[i]->span[i] + targ->span[i]-1;
            upd[i]->next[i] = targ->next[i];
        }
        else upd[i]->span[i]--;
    }
    node_pool_.destroy(targ);
    while(level_>1&&head_->next[level_-1]==nullptr)level_--;
    return true;
}

bool ZSet::Node::less_than(double s, const std::string& m) const
{
    return std::tie(score, member) < std::tie(s, m);
}

bool ZSet::Node::equals(double s, const std::string& m) const
{
    return std::tie(score, member) == std::tie(s, m);
}
