#pragma once

#include <CryCore/Assert/CigAssert.h>
#include <CryThreading/CigCriticalSection.h>

struct SNetworkQueueEntry
{
	SNetworkQueueEntry* m_pNext = nullptr;
};

class CNetworkQueue
{
public:
	CNetworkQueue() = default;

	~CNetworkQueue()
	{
		if (!Empty())
		{
			__debugbreak();
		}
	}

	bool Empty() const
	{
		CryAutoLock<CIGCriticalSection> lock(m_lock, "bool __cdecl CNetworkQueue::Empty(void) const", true);
		return m_pHead == nullptr;
	}

	bool Enqueue(SNetworkQueueEntry& entry)
	{
		if (entry.m_pNext != nullptr)
		{
			return false;
		}

		CryAutoLock<CIGCriticalSection> lock(m_lock, "bool __cdecl CNetworkQueue::Enqueue(struct SNetworkQueueEntry &)", true);
		if (m_pTail == &entry)
		{
			return false;
		}

		if (m_pTail != nullptr)
		{
			m_pTail->m_pNext = &entry;
		}
		else
		{
			if (m_pHead != nullptr)
			{
				__debugbreak();
			}
			m_pHead = &entry;
		}

		m_pTail = &entry;
		return true;
	}

	SNetworkQueueEntry* Dequeue()
	{
		CryAutoLock<CIGCriticalSection> lock(m_lock, "struct SNetworkQueueEntry *__cdecl CNetworkQueue::Dequeue(void)", true);
		SNetworkQueueEntry* pEntry = m_pHead;
		if (pEntry == nullptr)
		{
			return nullptr;
		}

		SNetworkQueueEntry* pNext = pEntry->m_pNext;
		m_pHead = pNext;
		if (pNext == nullptr)
		{
			m_pTail = nullptr;
		}
		pEntry->m_pNext = nullptr;
		return pEntry;
	}

private:
	mutable CIGCriticalSection m_lock;
	SNetworkQueueEntry* m_pHead = nullptr;
	SNetworkQueueEntry* m_pTail = nullptr;
};
