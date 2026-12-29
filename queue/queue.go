// Package queue 保留独立的并发先进先出队列。任务调度请使用 handler.JobHandler。
package queue

import (
	"errors"
	"math"
	"sync"
)

// Node 保存一个排队元素。调用方不得直接修改链表。
type Node struct {
	Item any
	Next *Node
}

// Queue 通过互斥锁保护链表和计数。零值可用，使用后不可复制。
type Queue struct {
	sync.Mutex
	Count    int32
	Capacity int32
	Head     *Node
	Last     *Node
}

// NewQueue 初始化容量为 math.MaxInt32 的队列。
func NewQueue() *Queue {
	head := &Node{}
	return &Queue{Capacity: math.MaxInt32, Head: head, Last: head}
}

// Put 将非 nil 元素加入队尾，容量已满时返回错误。
func (q *Queue) Put(item any) error {
	if item == nil {
		return errors.New("nil queue item")
	}
	q.Lock()
	defer q.Unlock()
	if q.Head == nil {
		q.Head = &Node{}
		q.Last = q.Head
		if q.Capacity == 0 {
			q.Capacity = math.MaxInt32
		}
	}
	if q.Count >= q.Capacity {
		return errors.New("queue capacity exceeded")
	}
	q.Last.Next = &Node{Item: item}
	q.Last = q.Last.Next
	q.Count++
	return nil
}

// Poll 取出队首元素，空队列返回 false 和 nil。
func (q *Queue) Poll() (bool, any) {
	q.Lock()
	defer q.Unlock()
	if q.Count == 0 {
		return false, nil
	}
	node := q.Head.Next
	item := node.Item
	node.Item = nil
	q.Head = node
	q.Count--
	return true, item
}

// Clear 丢弃所有元素并保留队列容量。
func (q *Queue) Clear() {
	q.Lock()
	defer q.Unlock()
	if q.Head == nil {
		return
	}
	q.Head.Next = nil
	q.Last = q.Head
	q.Count = 0
}

// HasNext 返回检查时队列是否非空，不会预留元素。
func (q *Queue) HasNext() bool {
	q.Lock()
	defer q.Unlock()
	return q.Count > 0
}
