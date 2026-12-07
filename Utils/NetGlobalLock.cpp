#include "StdAfx.h"
#include "NetGlobalLock.h"
#include <CryCore/Assert/CigAssert.h>
#include <CrySystem/ICigProfile.h>
#include <CrySystem/ISystem.h>
#include <CryThreading/CigThreadInfoBlock.h>

static thread_local int tls_threadRecursionCount = 0;

bool CNetGlobalLock::IsHoldingWriteLock(LockOwner owner) const
{
	return m_lock.m_eWriteLockOwner == owner;
}

bool CNetGlobalLock::IsHoldingWriteLock() const
{
	return m_lock.m_eWriteLockOwner == SThreadInfoBlock::Get()->eActiveOwnerId;
}

bool CNetGlobalLock::IsWriteLocked() const
{
	return m_lock.m_eWriteLockOwner != LockOwner::NO_OWNER;
}

void CNetGlobalLock::RLock(const cig::static_function_name& caller, const char* sLockName, bool bAllowFiberPreempt)
{
	PreLock();
	m_lock.RLock(caller, sLockName, bAllowFiberPreempt);
	if (SThreadInfoBlock::Get()->bIsMainThread
		&& m_mainThreadWantsLock.load(std::memory_order_relaxed) != 0
		&& SThreadInfoBlock::Get()->pFiberInfoBlock == nullptr)
	{
		m_mainThreadWantsLock.store(0, std::memory_order_seq_cst);
		g_cigWakeByAddressAllFunc(static_cast<void*>(&m_mainThreadWantsLock));
	}
}

void CNetGlobalLock::RUnlock()
{
	m_lock.RUnlock();
}

void CNetGlobalLock::WLock_CrossThread(const cig::static_function_name& caller, bool bAllowFiberPreempt)
{
	bool bClearOnExit = false;
	if (SThreadInfoBlock::Get()->bIsMainThread && SThreadInfoBlock::Get()->pFiberInfoBlock == nullptr)
	{
		bClearOnExit = true;
		m_mainThreadWantsLock.store(1, std::memory_order_seq_cst);
	}

	m_lock.WLock_CrossThread(caller, bAllowFiberPreempt);

	if (bClearOnExit)
	{
		m_mainThreadWantsLock.store(0, std::memory_order_seq_cst);
		g_cigWakeByAddressAllFunc(static_cast<void*>(&m_mainThreadWantsLock));
	}
}

void CNetGlobalLock::WUnlock_CrossThread()
{
	m_lock.WUnlock_CrossThread();
}

void CNetGlobalLock::WLock(const cig::static_function_name& caller, const char* sLockName, bool bAllowFiberPreempt)
{
	PreLock();
	m_lock.WLock(caller, sLockName, bAllowFiberPreempt);
	if (SThreadInfoBlock::Get()->bIsMainThread
		&& m_mainThreadWantsLock.load(std::memory_order_relaxed) != 0
		&& SThreadInfoBlock::Get()->pFiberInfoBlock == nullptr)
	{
		m_mainThreadWantsLock.store(0, std::memory_order_seq_cst);
		g_cigWakeByAddressAllFunc(static_cast<void*>(&m_mainThreadWantsLock));
	}
}

void CNetGlobalLock::WUnlock()
{
	m_lock.WUnlock();
	if (SThreadInfoBlock::Get()->pFiberInfoBlock == nullptr)
	{
		CRY_ASSERT_MESSAGE(tls_threadRecursionCount > 0, "Recursion count underflow");
		--tls_threadRecursionCount;
	}
}

void CNetGlobalLock::PreLock()
{
	if (SThreadInfoBlock::Get()->pFiberInfoBlock == nullptr)
	{
		++tls_threadRecursionCount;
		CRY_ASSERT_MESSAGE(tls_threadRecursionCount > 0, "Recursion count overflow");
		if (tls_threadRecursionCount == 1)
		{
			if (SThreadInfoBlock::Get()->bIsMainThread)
			{
				m_mainThreadWantsLock.store(1, std::memory_order_seq_cst);
			}
			else
			{
				CIG_PROFILE_SECTION(PROFILE_NETWORK, "NetGlobalLock: Wait MT to lock");
				uint32_t expectedWantsLock = 1;
				g_cigWaitOnAddressFunc(static_cast<volatile void*>(&m_mainThreadWantsLock), &expectedWantsLock, sizeof(expectedWantsLock), 0xFFFFFFFF);
			}
		}
	}
}
