#include "StdAfx.h"
#include "EntityGraphRateLimiter.h"

#include <vector>
#include <CigServices/ICIGServices.h>
#include <CryCore/Assert/CigAssert.h>
#include <CrySystem/ISystem.h>
#include <CrySystem/Profiling/CigProfile.h>
#include <sc/external/common/api/v1/overload_control.pb.h>
#include "NetCVars.h"

static const char* const g_targetQueue = "sc.entitygraph.request.shard";

void CEntityGraphRateLimiter::InitControlMetricsListener()
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	SPushMessageSubscription<sc::external::common::api::v1::ServiceOverloadControlMetrics> subscription;
	SPushSystemTopic topic;
	topic.topic = "entity_graph/worker/metrics/#";
	topic.load_flags = 0;
	subscription.topics.topics.push_back(topic);
	subscription.onMessage = [this](
		unsigned int,
		const sc::external::common::api::v1::ServiceOverloadControlMetrics& metricsNotification,
		const std::vector<SPushSystemNotificationTopic>&)
	{
		ProcessOverloadControlMetrics(metricsNotification);
	};

	m_metricsSubscription = gEnv->pCIGServices->GetExternal()->GetPushSystemSubscriptions()->Subscribe<sc::external::common::api::v1::ServiceOverloadControlMetrics>(subscription);
}

void CEntityGraphRateLimiter::UpdateRate(CTimeValue now, uint32_t numMutationsSent, float previousAchievedRate)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	CryAutoLock<CIGCriticalSection> lock(m_lock);
	m_numMutationsSent += numMutationsSent;

	const float elapsedSeconds = static_cast<float>((now - m_lastUpdate).GetSecondsAsDouble());
	if (m_latestConsumerLag == m_cachedConsumerLag
		&& elapsedSeconds < CNetCVars::Get().net_entity_graph_write_rate_min_update_interval_seconds)
	{
		return;
	}

	const float multiplicativeDecrease = CNetCVars::Get().net_entity_graph_write_rate_multiplicative_decrease;
	const float additiveIncrease = CNetCVars::Get().net_entity_graph_write_rate_additive_increase;
	const bool bRateAchievedTarget = previousAchievedRate >= m_currentRate * multiplicativeDecrease;
	const int64_t drainedCount = static_cast<int64_t>(m_numMutationsSent) + static_cast<int64_t>(m_cachedConsumerLag) - static_cast<int64_t>(m_latestConsumerLag);
	const bool bConsumerQueueDrainingAtLeastAsFastAsSending = drainedCount >= 0;
	CRY_ASSERT(bConsumerQueueDrainingAtLeastAsFastAsSending == (m_latestConsumerLag <= m_cachedConsumerLag + m_numMutationsSent));

	bool bConsumerLagExceedsMax = false;
	if (drainedCount > 0)
	{
		const float estimatedLagSeconds = (static_cast<float>(m_latestConsumerLag) * elapsedSeconds) / static_cast<float>(drainedCount);
		bConsumerLagExceedsMax = estimatedLagSeconds > CNetCVars::Get().net_entity_graph_write_rate_max_consumer_lag_seconds;
	}

	float newRate = m_currentRate;
	if (!bConsumerQueueDrainingAtLeastAsFastAsSending || !bRateAchievedTarget || bConsumerLagExceedsMax)
	{
		newRate = m_currentRate * multiplicativeDecrease;
	}
	else
	{
		newRate = m_currentRate + additiveIncrease;
	}

	if (CNetCVars::Get().net_entity_graph_write_debug != 0 && newRate != m_currentRate)
	{
		CryLogAlways(
			"OldRate: %f | NewRate: %f | PreviousAchievedRate: %f | OldConsumerLag: %u | NewConsumerLag: %u",
			m_currentRate,
			newRate,
			previousAchievedRate,
			m_cachedConsumerLag,
			m_latestConsumerLag);
	}

	m_cachedConsumerLag = m_latestConsumerLag;
	m_lastUpdate = now;
	m_currentRate = newRate;
	m_numMutationsSent = 0;
}

void CEntityGraphRateLimiter::ProcessOverloadControlMetrics(const sc::external::common::api::v1::ServiceOverloadControlMetrics& metricsNotification)
{
	CryAutoLock<CIGCriticalSection> lock(m_lock);

	for (const sc::external::common::api::v1::TopicOverloadControl& topicControl : metricsNotification.topics())
	{
		if (topicControl.topic() == g_targetQueue)
		{
			if (CNetCVars::Get().net_entity_graph_write_debug != 0)
			{
				CryLogAlways("QueueSize: %s:%d", topicControl.topic().c_str(), topicControl.aggregated_lag());
				for (const sc::external::common::api::v1::TopicOverloadControl_PartitionLag& partitionLag : topicControl.lags())
				{
					CryLogAlways("           %d:%d", partitionLag.partition(), partitionLag.lag());
				}
			}

			int32_t consumerLag = topicControl.aggregated_lag();
			if (CNetCVars::Get().net_entity_graph_write_use_mean_lag != 0)
			{
				consumerLag /= topicControl.partitions();
			}
			m_latestConsumerLag = static_cast<uint32_t>(consumerLag);
		}
	}
}
