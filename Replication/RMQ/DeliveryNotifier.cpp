#include "StdAfx.h"
#include "DeliveryNotifier.h"

#include <utility>
#include "CigAssert.h"
#include "Profiling/CigProfile.h"

SRMQDeliveryNotifierConfig::SRMQDeliveryNotifierConfig(StartupConfig::IConfigManager* pManager)
	: StartupConfig::IConfig(pManager, "net_rmq", "delivery", "RMQ Delivery Notifier Configuration")
	, initial_reserve(this, "initial_reserve", "Initial notification reserve count", 100)
	, max_callbacks_to_process(this, "max_callbacks_to_process", "Maximum callbacks to invoke per update", 0x7FFFFFFF)
{
}

static StartupConfig::SAutoRegisterConfig<SRMQDeliveryNotifierConfig> g_AutoRegConfigSRMQDeliveryNotifierConfig;

namespace cig
{
	namespace rmq
	{
		CDeliveryNotifier::SDeliveryNotification::SDeliveryNotification(
			TMsgDeliveryCallbackStorage&& callbacks,
			bool delivered)
			: m_callbacks(std::move(callbacks))
			, m_timestamp(gEnv->pTimer->GetAsyncTime())
			, m_delivered(delivered)
		{
		}

		CDeliveryNotifier::CDeliveryNotifier(const SConnectionInfo& connectionInfo)
			: m_config(&ICigStartupConfig::GetConfig<SRMQDeliveryNotifierConfig>())
			, m_connectionInfo(&connectionInfo)
		{
			const size_t initialReserve = static_cast<size_t>(m_config->initial_reserve.GetValue());
			if (initialReserve != 0)
			{
				m_notifications.reserve(initialReserve);
			}
		}

		CDeliveryNotifier::~CDeliveryNotifier() = default;

		void CDeliveryNotifier::AddPacketDelivery(bool delivered, TMsgDeliveryCallbackStorage&& callbacks)
		{
			if (callbacks.empty())
			{
				return;
			}

			CryAutoLock<CIGCriticalSection> lock(m_lock, CIG_FUNCTION_NAME, true);
			m_numCallbacksQueued += static_cast<uint32_t>(callbacks.size());
			m_notifications.emplace_back(std::move(callbacks), delivered);
			CRY_ASSERT(!m_notifications.empty());
		}

		void CDeliveryNotifier::InvokeDeliveryCallbacks()
		{
			CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

			CryAutoLock<CIGCriticalSection> lock(m_lock, CIG_FUNCTION_NAME, true);
			const CTimeValue now = gEnv->pTimer->GetAsyncTime();
			const uint32_t maxCallbacksToProcess = static_cast<uint32_t>(m_config->max_callbacks_to_process.GetValue());

			uint32_t callbacksProcessed = 0;
			CTimeValue totalDelay;

			eastl::vector<SDeliveryNotification>::iterator eraseFromIt = m_notifications.end();
			for (eastl::vector<SDeliveryNotification>::iterator it = m_notifications.end(); it != m_notifications.begin();)
			{
				SDeliveryNotification& notification = *(it - 1);
				totalDelay += now - notification.m_timestamp;

				TMsgDeliveryCallbackStorage& callbacks = notification.m_callbacks;
				TMsgDeliveryCallbackStorage::iterator cbIt = callbacks.end();
				while (cbIt != callbacks.begin())
				{
					if (callbacksProcessed >= maxCallbacksToProcess)
					{
						callbacks.erase(cbIt, callbacks.end());
						break;
					}
					--cbIt;
					(*cbIt)(notification.m_delivered);
					++callbacksProcessed;
				}

				if (callbacksProcessed >= maxCallbacksToProcess && !callbacks.empty())
				{
					break;
				}

				--it;
				eraseFromIt = it;
			}

			const uint32_t completedNotifications = static_cast<uint32_t>(m_notifications.end() - eraseFromIt);
			m_notifications.erase(eraseFromIt, m_notifications.end());
			m_numCallbacksQueued -= callbacksProcessed;

			CIG_PROFILE_TAG("Callbacks: ", callbacksProcessed);
			CIG_PROFILE_TAG("Remaining: ", m_numCallbacksQueued);
			const float averageDelayMs = (completedNotifications != 0)
				? static_cast<float>((totalDelay.GetSecondsAsDouble() * 1000.0) / static_cast<double>(completedNotifications))
				: 0.0f;
			CIG_PROFILE_TAG("Delay(ms): ", averageDelayMs);
		}
	}
}
