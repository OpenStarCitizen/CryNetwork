#pragma once

#include <CryCore/Function/CigFunction.h>
#include <CrySystem/StartupConfig/IConfig.h>
#include <CrySystem/TimeValue.h>
#include <CryThreading/CigCriticalSection.h>
#include <cstdint>
#include <utility>
#include <vector>

struct SNetTimerConfig : public StartupConfig::IConfig
{
	explicit SNetTimerConfig(StartupConfig::IConfigManager* pManager);

	StartupConfig::SValue<int> max_iterations;
	StartupConfig::SValue<int> max_timers_per_update;
	StartupConfig::SValue<float> update_timeout;
};

class CNetTimer
{
public:
	struct SBucket
	{
		std::vector<CigFixedSizeFunction<192, 0, void(CTimeValue)>> m_callbacks;
		std::vector<CTimeValue> m_scheduledTimes;
	};

	CNetTimer();
	explicit CNetTimer(CigFunction<void()>&& wakeup);
	~CNetTimer();

	void AddTimer(CTimeValue scheduledTime, CigFixedSizeFunction<192, 0, void(CTimeValue)>&& callback);
	void Update();
	CTimeValue GetNextUpdateTime();

private:
	void UpdateBucket(SBucket& bucket, CTimeValue now);
	std::pair<uint32_t, CTimeValue> ExecuteCallbacks();

	const SNetTimerConfig* m_config = nullptr;
	const CigFunction<void()> m_wakeup;

	struct
	{
		CIGCriticalSection m_lock;
		CTimeValue m_nextTimeout;
		CTimeValue m_lastTimeout;
		uint64_t m_numTimersQueued = 0;
		std::vector<SBucket> m_buckets;
	} m_queue;

	struct
	{
		CIGCriticalSection m_lock;
		std::vector<std::pair<CTimeValue, CigFixedSizeFunction<192, 0, void(CTimeValue)>>> m_executionList;
		bool m_addedEarlyTimeoutDuringExecution = false;
	} m_expired;
};
