#include "StdAfx.h"
#include "MemoryBufferQueue.h"
#include <CryCore/Assert/CigAssert.h>
#include <intrin.h>

CMemoryBufferQueue::~CMemoryBufferQueue()
{
	if (m_currentBlock.m_pBlock != nullptr)
	{
		SMemoryBlock* pCurrent = m_currentBlock.m_pBlock;
		if (pCurrent->m_referenceCount.fetch_sub(1, std::memory_order_acq_rel) == 1)
		{
			pCurrent->m_owner->ReturnBlockToFreeList(pCurrent);
		}
		m_currentBlock.m_pBlock = nullptr;
	}

	if (m_debugNumFreeBlocks.load(std::memory_order_relaxed) != m_debugNumAllocatedBlocks.load(std::memory_order_relaxed))
	{
		__debugbreak();
	}

	int64_t expected[2]{};
	_InterlockedCompareExchange128(reinterpret_cast<volatile int64_t*>(&m_freeBlocksStack), 0, 0, expected);

	while (expected[0] != 0)
	{
		if (_InterlockedCompareExchange128(reinterpret_cast<volatile int64_t*>(&m_freeBlocksStack), expected[1] + 1, 0, expected))
		{
			SMemoryBlock* pBlock = reinterpret_cast<SMemoryBlock*>(expected[0]);
			while (pBlock != nullptr)
			{
				SMemoryBlock* pNext = reinterpret_cast<SMemoryBlock*>(pBlock->m_freeListEntry.pNext);
				pBlock->m_freeListEntry.pNext = nullptr;
				if (pBlock->m_referenceCount.load(std::memory_order_relaxed) != 0)
				{
					__debugbreak();
				}
				CryModuleMemalignFree(pBlock);
				pBlock = pNext;
			}
			break;
		}
	}
}

bool CMemoryBufferQueue::Empty() const
{
	return m_queue.Empty();
}

void CMemoryBufferQueue::ReturnBlockToFreeList(SMemoryBlock* pBlock)
{
	if (m_debugNumFreeBlocks.fetch_add(1, std::memory_order_relaxed) + 1 == 0)
	{
		__debugbreak();
	}
	cigInterlockedPushEntry(m_freeBlocksStack, pBlock->m_freeListEntry);
}

CMemoryBufferQueue::SMemoryBlock* CMemoryBufferQueue::AcquireFreeOrNewBlock()
{
	while (true)
	{
		int64_t expected[2]{};
		_InterlockedCompareExchange128(reinterpret_cast<volatile int64_t*>(&m_freeBlocksStack), 0, 0, expected);
		while (expected[0] != 0)
		{
			SMemoryBlock* pCandidate = reinterpret_cast<SMemoryBlock*>(expected[0]);
			const int64_t nextPtr = reinterpret_cast<int64_t>(pCandidate->m_freeListEntry.pNext);
			if (_InterlockedCompareExchange128(reinterpret_cast<volatile int64_t*>(&m_freeBlocksStack), expected[1] + 1, nextPtr, expected))
			{
				if (m_debugNumFreeBlocks.fetch_sub(1, std::memory_order_relaxed) == 0)
				{
					__debugbreak();
				}
				pCandidate->m_writePos.store(0, std::memory_order_relaxed);
				if (pCandidate->m_referenceCount.fetch_add(1, std::memory_order_relaxed) + 1 == 0)
				{
					__debugbreak();
				}
				return pCandidate;
			}
		}

		void* pRaw = CryModuleMemalign(sizeof(SMemoryBlock), alignof(SMemoryBlock));
		SMemoryBlock* pNewBlock = nullptr;
		if (pRaw != nullptr)
		{
			pNewBlock = new (pRaw) SMemoryBlock();
			pNewBlock->m_owner = this;
		}

		if (m_debugNumAllocatedBlocks.fetch_add(1, std::memory_order_relaxed) + 1 == 0)
		{
			__debugbreak();
		}
		if (m_debugNumFreeBlocks.fetch_add(1, std::memory_order_relaxed) + 1 == 0)
		{
			__debugbreak();
		}

		int64_t pushExpected[2]{};
		_InterlockedCompareExchange128(reinterpret_cast<volatile int64_t*>(&m_freeBlocksStack), 0, 0, pushExpected);
		while (true)
		{
			SMemoryBlock* pHead = reinterpret_cast<SMemoryBlock*>(pushExpected[0]);
			if (pNewBlock == pHead)
			{
				__debugbreak();
			}
			pNewBlock->m_freeListEntry.pNext = reinterpret_cast<SInterlockedLinkedListEntry*>(pHead);
			if (_InterlockedCompareExchange128(
					reinterpret_cast<volatile int64_t*>(&m_freeBlocksStack),
					pushExpected[1] + 1,
					reinterpret_cast<int64_t>(pNewBlock),
					pushExpected))
			{
				break;
			}
		}
	}
}

CMemoryBufferQueue::SMemoryBufferHeader* CMemoryBufferQueue::AllocateMemoryBuffer(size_t numBytes)
{
	if (numBytes == 0)
	{
		return nullptr;
	}

	const uint32_t numSlots = static_cast<uint32_t>((numBytes + sizeof(SMemoryBufferHeader) + 7) >> 3);
	if (numSlots > 2048)
	{
		__debugbreak();
	}

	CryAutoLock<CIGCriticalSection> lock(m_lock, __FUNCSIG__, true);

	int64_t expected[2]{};
	_InterlockedCompareExchange128(reinterpret_cast<volatile int64_t*>(&m_currentBlock), 0, 0, expected);
	SMemoryBlock* pBlock = reinterpret_cast<SMemoryBlock*>(expected[0]);
	uint64_t salt = static_cast<uint64_t>(expected[1]);

	uint32_t slotOffset = 0;
	while (true)
	{
		if (pBlock != nullptr)
		{
			slotOffset = pBlock->m_writePos.fetch_add(numSlots, std::memory_order_relaxed);
			if (slotOffset + numSlots < 2048)
			{
				break;
			}
		}

		SMemoryBlock* pNewBlock = AcquireFreeOrNewBlock();
		int64_t swapExpected[2] = { reinterpret_cast<int64_t>(pBlock), static_cast<int64_t>(salt) };
		if (!_InterlockedCompareExchange128(
				reinterpret_cast<volatile int64_t*>(&m_currentBlock),
				static_cast<int64_t>(salt + 1),
				reinterpret_cast<int64_t>(pNewBlock),
				swapExpected))
		{
			if (pNewBlock->m_referenceCount.fetch_sub(1, std::memory_order_acq_rel) == 1)
			{
				pNewBlock->m_owner->ReturnBlockToFreeList(pNewBlock);
			}
			pBlock = reinterpret_cast<SMemoryBlock*>(swapExpected[0]);
			salt = static_cast<uint64_t>(swapExpected[1]);
			continue;
		}

		if (pBlock != nullptr && pBlock->m_referenceCount.fetch_sub(1, std::memory_order_acq_rel) == 1)
		{
			pBlock->m_owner->ReturnBlockToFreeList(pBlock);
		}

		pBlock = pNewBlock;
		++salt;
	}

	SMemoryBufferHeader* pHeader = reinterpret_cast<SMemoryBufferHeader*>(&pBlock->m_data[slotOffset]);
	pHeader->m_next.m_pNext = nullptr;
	pHeader->m_pBlock = pBlock;
	if (pBlock->m_referenceCount.fetch_add(1, std::memory_order_relaxed) + 1 == 0)
	{
		__debugbreak();
	}

	return pHeader;
}

bool CMemoryBufferQueue::EnqueueMemoryBuffer(SMemoryBufferHeader* pBuffer)
{
	if (pBuffer == nullptr || pBuffer->m_pBlock == nullptr || pBuffer->m_pBlock->m_owner != this)
	{
		return false;
	}
	return m_queue.Enqueue(pBuffer->m_next);
}

CMemoryBufferQueue::SMemoryBufferHeader* CMemoryBufferQueue::DequeueMemoryBuffer()
{
	return reinterpret_cast<SMemoryBufferHeader*>(m_queue.Dequeue());
}

void CMemoryBufferQueue::ReleaseMemoryBuffer(SMemoryBufferHeader* pBuffer)
{
	if (pBuffer->m_next.m_pNext != nullptr || pBuffer->m_pBlock == nullptr)
	{
		__debugbreak();
	}

	SMemoryBlock* pBlock = pBuffer->m_pBlock;
	if (pBlock->m_data > reinterpret_cast<const int64_t*>(pBuffer)
		|| reinterpret_cast<const int64_t*>(pBuffer) >= &pBlock->m_data[2048])
	{
		__debugbreak();
	}

	if (pBlock->m_referenceCount.fetch_sub(1, std::memory_order_acq_rel) == 1)
	{
		pBlock->m_owner->ReturnBlockToFreeList(pBlock);
	}
}
