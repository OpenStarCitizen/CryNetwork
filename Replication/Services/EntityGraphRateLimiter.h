#pragma once

#include <cstdint>
#include <CigServices/ICIGPushSystemSubscriptions.h>
#include <CrySystem/TimeValue.h>
#include <CryThreading/CigCriticalSection.h>

namespace sc
{
	namespace external
	{
		namespace common
		{
			namespace api
			{
				namespace v1
				{
					class ServiceOverloadControlMetrics;
				}
			}
		}
	}
}

class CEntityGraphRateLimiter
{
public:
	CEntityGraphRateLimiter() = default;

	void InitControlMetricsListener();
	void UpdateRate(CTimeValue now, uint32_t numMutationsSent, float previousAchievedRate);
	void ProcessOverloadControlMetrics(const sc::external::common::api::v1::ServiceOverloadControlMetrics& metricsNotification);

	float GetRate() const
	{
		return m_currentRate;
	}

	uint32_t GetCachedConsumerLag() const
	{
		return m_cachedConsumerLag;
	}

private:
	SScopedSubscription<unsigned int, ICIGPushSystemSubscriptions> m_metricsSubscription;
	CIGCriticalSection m_lock;
	float m_currentRate = 0.0f;
	uint32_t m_cachedConsumerLag = 0;
	uint32_t m_latestConsumerLag = 0;
	CTimeValue m_lastUpdate;
	uint32_t m_numMutationsSent = 0;
};
