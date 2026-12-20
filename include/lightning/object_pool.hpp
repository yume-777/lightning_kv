#pragma once

#include <cstddef>
#include <memory>
#include <new>
#include <utility>
#include <vector>

namespace lightning {

// 泛型定长分块对象内存池（基于 Placement new 与嵌入式空闲链表）
// 生命周期要求：调用方在销毁 ObjectPool 前需通过 destroy() 回收所有存活对象
template <typename T, std::size_t BlockSize = 64>
class ObjectPool {
    static_assert(BlockSize > 0, "BlockSize must be > 0");

public:
    ObjectPool() = default;
    ~ObjectPool() = default; // blocks_ 中的 unique_ptr<Slot[]> 自动释放全部批发块

    ObjectPool(const ObjectPool&) = delete;
    ObjectPool& operator=(const ObjectPool&) = delete;

    // 从空闲链表 O(1) 取出槽位并原地构造 T 对象（链表为空时自动批量扩容）
    template <typename... Args>
    T* create(Args&&... args) {
        if(free_head_ == nullptr)allocate_block();
        Slot* slot = free_head_;
        free_head_ = free_head_->next;
        T* obj = new(slot->storage) T(std::forward<Args>(args)...);
        in_use_++;
        return obj;
    }

    // 显式析构对象并将槽位 O(1) 头插归还至空闲链表（空指针安全）
    void destroy(T* ptr) {
        if(ptr == nullptr)return;
        ptr->~T();
        auto* slot = reinterpret_cast<Slot*>(ptr);
        slot->next = free_head_;
        free_head_ = slot;
        in_use_--;
    }

    // 当前已向系统批发的内存块数量
    std::size_t block_count() const noexcept { return blocks_.size(); }

    // 当前正在使用（尚未 destroy）的存活对象数量
    std::size_t in_use() const noexcept { return in_use_; }

private:
    union Slot {
        Slot* next;                                  // 空闲时：串联成单链表
        alignas(T) unsigned char storage[sizeof(T)]; // 占用时：存放 T 的原始对齐字节
    };

    // 向堆一次性申请 BlockSize 个连续槽位，并全部串入空闲链表
    void allocate_block() {
        auto block = std::make_unique<Slot[]>(BlockSize);
        for(std::size_t i=0;i<BlockSize;i++)
        {
            block[i].next = free_head_;
            free_head_ = &block[i];
        }
        blocks_.push_back(std::move(block));
    }

    Slot* free_head_ = nullptr;
    std::vector<std::unique_ptr<Slot[]>> blocks_;
    std::size_t in_use_ = 0;
};

} // namespace lightning
