#pragma once

#include <CryCore/StaticFunctionName.h>
#include <CryThreading/CigRWLock.h>
#include <atomic>
#include <cstdint>

class CNetGlobalLock
{
public:
	bool IsHoldingWriteLock(LockOwner owner) const;
	bool IsHoldingWriteLock() const;
	bool IsWriteLocked() const;

	void RLock(const cig::static_function_name& caller, const char* sLockName = "", bool bAllowFiberPreempt = true);
	void RUnlock();

	void WLock_CrossThread(const cig::static_function_name& caller, bool bAllowFiberPreempt = true);
	void WUnlock_CrossThread();

	void WLock(const cig::static_function_name& caller, const char* sLockName = "", bool bAllowFiberPreempt = true);
	void WUnlock();

private:
	void PreLock();

	std::atomic<uint32_t> m_mainThreadWantsLock{ 0 };
	CIGRWLock m_lock;
};
