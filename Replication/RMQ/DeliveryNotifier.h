#pragma once

#include <cstdint>
#include <EASTL/vector.h>

#include "CommonDefs.h"
#include "Multithreading/CigCriticalSection.h"
#include "Platform/CryTimeValue.h"
#include "StartupConfig/CigStartupConfig.h"

struct SRMQDeliveryNotifierConfig : public StartupConfig::IConfig
{
	explicit SRMQDeliveryNotifierConfig(StartupConfig::IConfigManager* pManager);

	StartupConfig::SValue<int> initial_reserve;
	StartupConfig::SValue<int> max_callbacks_to_process;
};

namespace cig
{
	namespace rmq
	{
		class CDeliveryNotifier
		{
		public:
			struct SDeliveryNotification
			{
				SDeliveryNotification(TMsgDeliveryCallbackStorage&& callbacks, bool delivered);

				TMsgDeliveryCallbackStorage m_callbacks;
				CTimeValue m_timestamp;
				bool m_delivered = false;
			};

			explicit CDeliveryNotifier(const SConnectionInfo& connectionInfo);
			~CDeliveryNotifier();

			void AddPacketDelivery(bool delivered, TMsgDeliveryCallbackStorage&& callbacks);
			void InvokeDeliveryCallbacks();

		private:
			const SRMQDeliveryNotifierConfig* m_config = nullptr;
			const SConnectionInfo* m_connectionInfo = nullptr;
			CIGCriticalSection m_lock;
			eastl::vector<SDeliveryNotification> m_notifications;
			uint32_t m_numCallbacksQueued = 0;
		};
	}
}
