#pragma once

#include "NetworkQueue.h"
#include <CryMemory/CryMemoryManager.h>
#include <CryThreading/CryInterlocked.h>
#include <CryThreading/CigCriticalSection.h>
#include <atomic>
#include <cstdint>

class CMemoryBufferQueue
{
public:
	struct SMemoryBlock
	{
		SInterlockedLinkedListEntry m_freeListEntry{};
		alignas(64) std::atomic<uint32_t> m_writePos{ 0 };
		CMemoryBufferQueue* m_owner = nullptr;
		alignas(64) std::atomic<uint32_t> m_referenceCount{ 0 };
		int64_t m_data[2048]{};
	};

	struct SMemoryBlockPtr
	{
		SMemoryBlock* m_pBlock = nullptr;
		uint64_t m_salt = 0;
	};

	struct SMemoryBufferHeader
	{
		SNetworkQueueEntry m_next;
		SMemoryBlock* m_pBlock = nullptr;
	};

	CMemoryBufferQueue() = default;
	~CMemoryBufferQueue();

	bool Empty() const;
	SMemoryBufferHeader* AllocateMemoryBuffer(size_t numBytes);
	bool EnqueueMemoryBuffer(SMemoryBufferHeader* pBuffer);
	SMemoryBufferHeader* DequeueMemoryBuffer();

	static void ReleaseMemoryBuffer(SMemoryBufferHeader* pBuffer);

private:
	SMemoryBlock* AcquireFreeOrNewBlock();
	void ReturnBlockToFreeList(SMemoryBlock* pBlock);

	SMemoryBlockPtr m_currentBlock;
	CIGCriticalSection m_lock;
	alignas(16) CNetworkQueue m_queue;
	alignas(16) SInterlockedLinkedListHeader m_freeBlocksStack{};
	alignas(64) std::atomic<uint32_t> m_debugNumAllocatedBlocks{ 0 };
	alignas(64) std::atomic<uint32_t> m_debugNumFreeBlocks{ 0 };
};
