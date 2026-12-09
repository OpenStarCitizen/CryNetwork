#pragma once

#include <cstdint>
#include <memory>
#include <EASTL/deque.h>
#include <EASTL/span.h>

#include "CommonDefs.h"
#include "TrafficShaper.h"
#include "Gateway/Packet.h"
#include <Network/SequenceNumber.h>
#include "Multithreading/CigCriticalSection.h"
#include "Platform/CryTimeValue.h"
#include "StartupConfig/CigStartupConfig.h"

class CNetChannel;

struct SRMQSenderConfig : public StartupConfig::IConfig
{
	explicit SRMQSenderConfig(StartupConfig::IConfigManager* pManager);

	StartupConfig::SValue<int> max_resends_per_update;
	StartupConfig::SValue<int> max_sends_per_update;
	StartupConfig::SValue<float> drop_unsent_unreliable_round_trips;
	StartupConfig::SValue<float> drop_unsent_unreliable_min_time;
	StartupConfig::SValue<bool> all_fragments_reliable;
	StartupConfig::SValue<int> max_reliable_retries;
	StartupConfig::SValue<float> round_trip_weight;
	StartupConfig::SValue<float> resend_initial;
	StartupConfig::SValue<float> resend_offset;
	StartupConfig::SValue<float> resend_min;
	StartupConfig::SValue<float> retransmission_offset;
	StartupConfig::SValue<float> retransmission_backoff;
	StartupConfig::SValue<float> retransmission_min;
	StartupConfig::SValue<float> retransmission_max;
	StartupConfig::SValue<bool> compress_internal;
};

namespace cig
{
	namespace rmq
	{
		class CDeliveryNotifier;

		class CSender
		{
		public:
			struct SUnsentPacket
			{
				TMsgDeliveryCallbackStorage m_deliveryCallbacks;
				std::unique_ptr<CPacket> m_pPacket;
				CTimeValue m_timestamp;
				uint32_t m_beforeSendBytes = 0;
				bool m_reliable = false;
			};

			struct SSentPacket
			{
				STrafficSendMemento m_trafficMemento;
				TMsgDeliveryCallbackStorage m_deliveryCallbacks;
				std::unique_ptr<CPacket> m_pPacket;
				CTimeValue m_timestampFirstSend;
				CTimeValue m_timestampLastSend;
				uint16_t m_numRetries = 0;
				uint8_t m_inResendQueue : 1;
				uint8_t m_reliable : 1;
				uint8_t m_ackedGoodput : 1;
			};

			struct SAddPacket
			{
				TMsgDeliveryCallbackStorage m_deliveryCallbacks;
				std::unique_ptr<CPacket> m_pPacket;
			};

			class CRetransmitTimer
			{
			public:
				void RestartTimeout(CTimeValue now, const SRMQSenderConfig& config);

				CTimeValue m_timeout;
				float m_filteredMaxRoundTripSeconds = 0.0f;
				float m_retransmissionDelaySeconds = 0.0f;
				float m_resendDelaySeconds = 0.0f;
				bool m_running = false;
			};

			CSender(const SConnectionInfo& connectionInfo, CStats& stats, CDeliveryNotifier& deliveryNotifier);
			~CSender();

			ESendResult AddPackets(bool reliable, bool isFragmented, eastl::span<SAddPacket>&& packets);
			TSendPacketsResult SendPackets(CNetChannel& channel);
			CigOptionalErrorResult<SDisconnectionInfo> OnRecvAck(CTimeValue asyncRecvTime, std::unique_ptr<CPacket>&& packet);

		private:
			CigOptionalErrorResult<SDisconnectionInfo> PollRetransmissionTimeout();
			CigOptionalErrorResult<SDisconnectionInfo> AddResendPacket(uint32_t packetIndex);
			bool SendResendPackets(CNetChannel& channel);
			bool SendUnsentPackets(CNetChannel& channel);
			void OnPacketDeliveredOrExpired(
				CTimeValue now,
				bool delivered,
				bool updateDeliveryRateAndRTT,
				SSentPacket& packet,
				SAckScratch& scratchData);

			const SRMQSenderConfig* m_config = nullptr;
			const SConnectionInfo* m_connectionInfo = nullptr;
			CStats* m_stats = nullptr;
			CDeliveryNotifier* m_deliveryNotifier = nullptr;
			CIGCriticalSection m_lock;
			eastl::deque<SUnsentPacket, eastl::allocator, 512> m_unsentPackets;
			uint64_t m_backlogBytes = 0;
			eastl::deque<SSentPacket, eastl::allocator, 512> m_sentPackets;
			CSequenceNumber<uint32_t> m_seqLeastUnacked;
			CSequenceNumber<uint32_t> m_seqFirstUnsent;
			CTrafficShaper m_trafficShaper;
			CSequenceNumber<uint32_t> m_seqLastReliableSent;
			eastl::deque<CSequenceNumber<uint32_t>, eastl::allocator, 512> m_pendingResends;
			CRetransmitTimer m_retransmitTimer;
			ESendResult m_lastSendResult = ESendResult::None;
		};
	}
}
