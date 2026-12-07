#include "StdAfx.h"
#include "NetTimer.h"
#include <CryCore/Assert/CigAssert.h>
#include <CrySystem/ICigProfile.h>
#include <CrySystem/ISystem.h>
#include <CrySystem/ITimer.h>
#include <CryThreading/CigThreadInfoBlock.h>
#include <algorithm>
#include <climits>

SNetTimerConfig::SNetTimerConfig(StartupConfig::IConfigManager* pManager)
	: StartupConfig::IConfig(pManager, "net", "timer", "Net Timer Configuration")
	, max_iterations(this, "max_iterations", 10)
	, max_timers_per_update(this, "max_timers_per_update", 1000000)
	, update_timeout(this, "update_timeout", 1000.0f)
{
}

static StartupConfig::SAutoRegisterConfig<SNetTimerConfig> g_AutoRegConfigSNetTimerConfig;

CNetTimer::CNetTimer()
	: CNetTimer(CigFunction<void()>())
{
}

CNetTimer::CNetTimer(CigFunction<void()>&& wakeup)
	: m_config(&gEnv->pStartupConfig->GetConfig<SNetTimerConfig>())
	, m_wakeup(std::move(wakeup))
{
	m_queue.m_nextTimeout.SetValue(INT64_MAX);
	m_queue.m_lastTimeout = gEnv->pTimer->GetAsyncTime();
	m_queue.m_numTimersQueued = 0;
	m_expired.m_addedEarlyTimeoutDuringExecution = false;

	m_queue.m_buckets.resize(128);
	for (SBucket& bucket : m_queue.m_buckets)
	{
		bucket.m_callbacks.reserve(1024);
		bucket.m_scheduledTimes.reserve(1024);
	}
	m_expired.m_executionList.reserve(2048);
}

CNetTimer::~CNetTimer() = default;

void CNetTimer::AddTimer(CTimeValue scheduledTime, CigFixedSizeFunction<192, 0, void(CTimeValue)>&& callback)
{
	if (!callback)
	{
		return;
	}

	CryAutoLock<CIGCriticalSection> queueLock(m_queue.m_lock, "void __cdecl CNetTimer::AddTimer(class CTimeValue,class CigFixedSizeFunction<192,0,void __cdecl(class CTimeValue)> &&)", true);

	CTimeValue clampedTime = scheduledTime;
	if (clampedTime < m_queue.m_lastTimeout)
	{
		clampedTime = m_queue.m_lastTimeout;
	}

	const size_t bucketIndex = static_cast<size_t>(clampedTime.GetValue() / 400000LL) % m_queue.m_buckets.size();
	SBucket& bucket = m_queue.m_buckets[bucketIndex];
	bucket.m_scheduledTimes.push_back(scheduledTime);
	bucket.m_callbacks.push_back(std::move(callback));
	++m_queue.m_numTimersQueued;

	if (clampedTime < m_queue.m_nextTimeout)
	{
		m_queue.m_nextTimeout = clampedTime;
		if (m_expired.m_lock.m_eLockOwner == SThreadInfoBlock::Get()->eActiveOwnerId)
		{
			m_expired.m_addedEarlyTimeoutDuringExecution = true;
			return;
		}

		queueLock.Unlock();
		if (m_wakeup)
		{
			m_wakeup();
		}
	}
}

void CNetTimer::UpdateBucket(SBucket& bucket, CTimeValue now)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);
	CRY_ASSERT_MESSAGE(
		bucket.m_callbacks.size() == bucket.m_scheduledTimes.size(),
		"Pre-condition failure: num callbacks[%zu] != num times[%zu]",
		bucket.m_callbacks.size(),
		bucket.m_scheduledTimes.size());

	size_t idx = 0;
	while (idx < bucket.m_scheduledTimes.size())
	{
		const CTimeValue scheduledTime = bucket.m_scheduledTimes[idx];
		if (scheduledTime > now)
		{
			if (scheduledTime < m_queue.m_nextTimeout)
			{
				m_queue.m_nextTimeout = scheduledTime;
			}
			++idx;
			continue;
		}

		m_expired.m_executionList.emplace_back(scheduledTime, std::move(bucket.m_callbacks[idx]));

		const size_t lastIdx = bucket.m_scheduledTimes.size() - 1;
		if (idx != lastIdx)
		{
			bucket.m_callbacks[idx] = std::move(bucket.m_callbacks[lastIdx]);
			bucket.m_scheduledTimes[idx] = bucket.m_scheduledTimes[lastIdx];
		}

		bucket.m_callbacks.pop_back();
		bucket.m_scheduledTimes.pop_back();
		--m_queue.m_numTimersQueued;
	}

	CRY_ASSERT_MESSAGE(
		bucket.m_callbacks.size() == bucket.m_scheduledTimes.size(),
		"Post-condition failure: num callbacks[%zu] != num times[%zu]",
		bucket.m_callbacks.size(),
		bucket.m_scheduledTimes.size());
}

std::pair<uint32_t, CTimeValue> CNetTimer::ExecuteCallbacks()
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	uint32_t executedCount = 0;
	CTimeValue earliestTime;
	earliestTime.SetValue(INT64_MIN);

	if (!m_expired.m_executionList.empty())
	{
		CRY_ASSERT(m_expired.m_lock.IsLocked());
		m_queue.m_lock.Unlock();

		{
			CIG_PROFILE_SECTION(PROFILE_NETWORK, "Sort Callbacks");
			std::sort(
				m_expired.m_executionList.begin(),
				m_expired.m_executionList.end(),
				[](const std::pair<CTimeValue, CigFixedSizeFunction<192, 0, void(CTimeValue)>>& lhs,
					const std::pair<CTimeValue, CigFixedSizeFunction<192, 0, void(CTimeValue)>>& rhs)
				{
					return lhs.first < rhs.first;
				});
			earliestTime = m_expired.m_executionList.front().first;
		}

		for (std::pair<CTimeValue, CigFixedSizeFunction<192, 0, void(CTimeValue)>>& entry : m_expired.m_executionList)
		{
			entry.second(entry.first);
		}

		executedCount = static_cast<uint32_t>(m_expired.m_executionList.size());
		m_expired.m_executionList.clear();

		CIGCriticalSection::SLockContext lockCtx;
		(void)lockCtx;
		m_queue.m_lock.Lock("struct std::pair<unsigned int,class CTimeValue> __cdecl CNetTimer::ExecuteCallbacks(void)", true);
	}

	return std::make_pair(executedCount, earliestTime);
}

void CNetTimer::Update()
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	CryAutoLock<CIGCriticalSection> expiredLock(m_expired.m_lock, "void __cdecl CNetTimer::Update(void)", true);
	CryAutoLock<CIGCriticalSection> queueLock(m_queue.m_lock, "void __cdecl CNetTimer::Update(void)", true);

	m_expired.m_addedEarlyTimeoutDuringExecution = false;

	uint32_t iterations = 0;
	uint32_t expiredCount = 0;
	CTimeValue maxDelay;
	maxDelay.SetValue(0);

	CTimeValue now = gEnv->pTimer->GetAsyncTime();
	const CTimeValue deadline = now + CTimeValue(static_cast<double>(m_config->update_timeout.Get()));

	if (m_queue.m_nextTimeout <= now)
	{
		while (iterations < static_cast<uint32_t>(m_config->max_iterations.Get()) && !m_expired.m_addedEarlyTimeoutDuringExecution)
		{
			const int64_t startSlot = m_queue.m_lastTimeout.GetValue() / 400000LL;
			const int64_t endSlot = now.GetValue() / 400000LL;
			m_queue.m_lastTimeout = now;

			size_t bucketIndex = static_cast<size_t>(startSlot) & 0x7F;
			size_t remainingBuckets = static_cast<size_t>(endSlot + 1 - startSlot);
			if (remainingBuckets > 128)
			{
				remainingBuckets = 128;
			}

			m_queue.m_nextTimeout.SetValue(400000LL * (endSlot + 1));

			while (remainingBuckets != 0)
			{
				UpdateBucket(m_queue.m_buckets[bucketIndex], now);
				bucketIndex = (bucketIndex + 1) & 0x7F;
				--remainingBuckets;
			}

			m_expired.m_addedEarlyTimeoutDuringExecution = false;
			const std::pair<uint32_t, CTimeValue> result = ExecuteCallbacks();
			expiredCount += result.first;

			const CTimeValue delay = now - result.second;
			if (maxDelay < delay)
			{
				maxDelay = delay;
			}

			now = gEnv->pTimer->GetAsyncTime();
			++iterations;

			if (expiredCount >= static_cast<uint32_t>(m_config->max_timers_per_update.Get()))
			{
				break;
			}

			if (now >= deadline || m_queue.m_nextTimeout > now)
			{
				break;
			}
		}
	}

	const uint64_t remaining = m_queue.m_numTimersQueued;
	m_expired.m_addedEarlyTimeoutDuringExecution = false;
	if (remaining == 0)
	{
		m_queue.m_lastTimeout = now;
		m_queue.m_nextTimeout.SetValue(INT64_MAX);
	}

	CIG_PROFILE_TAG_INTEGER("Remaining: ", remaining);
	CIG_PROFILE_TAG_INTEGER("Expired: ", expiredCount);
	CIG_PROFILE_TAG_INTEGER("Iterations: ", iterations);
	if (expiredCount != 0)
	{
		const float delayMs = static_cast<float>(maxDelay.GetSecondsAsDouble() * 1000.0);
		if (delayMs > 0.0f)
		{
			CIG_PROFILE_TAG_FLOAT("Delay (ms): ", delayMs);
		}
	}
}

CTimeValue CNetTimer::GetNextUpdateTime()
{
	CryAutoLock<CIGCriticalSection> queueLock(m_queue.m_lock, "class CTimeValue __cdecl CNetTimer::GetNextUpdateTime(void)", true);
	return m_queue.m_nextTimeout;
}
