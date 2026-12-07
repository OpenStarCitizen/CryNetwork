#pragma once

#include <CryCore/Assert/CigAssert.h>
#include <CryThreading/CigConcurrentAccessCheck.h>
#include <cstdint>
#include <cstring>
#include <new>
#include <thread>
#include <utility>
#include <Windows.h>

template <typename T>
class CThreadSafeCircularBuffer
{
public:
	struct SAtomicData
	{
		uint32_t m_count;
		uint32_t m_endIndex;
	};

	CThreadSafeCircularBuffer(uint32_t capacity, void* pStorage, const char* accessCheckName = "CThreadSafeCircularBuffer")
		: m_capacity(capacity)
		, m_pStorage(pStorage)
		, m_atomicData{ 0, 0 }
		, m_sharedAccessCheck(accessCheckName)
	{
	}

	template <typename... Args>
	bool try_emplace(Args&&... args)
	{
		CIGSharedAccessCheckReader readGuard(m_sharedAccessCheck);

		volatile int64_t* pAtomicRaw = reinterpret_cast<volatile int64_t*>(&m_atomicData);
		int64_t expectedRaw = *pAtomicRaw;

		while (true)
		{
			const uint32_t currentCount = static_cast<uint32_t>(expectedRaw & 0xFFFFFFFFULL);
			const uint32_t currentEndIndex = static_cast<uint32_t>(static_cast<uint64_t>(expectedRaw) >> 32);
			const uint32_t nextCount = currentCount + 1;
			if (nextCount > m_capacity)
			{
				return false;
			}

			const uint32_t nextEndIndex = (currentEndIndex + 1) % m_capacity;
			const int64_t desiredRaw = static_cast<int64_t>(nextCount) | (static_cast<int64_t>(nextEndIndex) << 32);
			const int64_t previousRaw = _InterlockedCompareExchange64(pAtomicRaw, desiredRaw, expectedRaw);
			if (previousRaw == expectedRaw)
			{
				T* pElements = static_cast<T*>(m_pStorage);
				new (&pElements[currentEndIndex]) T(std::forward<Args>(args)...);
				return true;
			}

			expectedRaw = previousRaw;
		}
	}

	uint32_t size() const
	{
		return m_atomicData.m_count;
	}

	uint32_t capacity() const
	{
		return m_capacity;
	}

private:
	const uint32_t m_capacity;
	void* const m_pStorage;
	SAtomicData m_atomicData;
	mutable CIGSharedAccessCheck m_sharedAccessCheck;
};
