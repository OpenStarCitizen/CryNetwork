#pragma once

#include <cstdint>
#include <memory>
#include <EASTL/deque.h>

#include "CommonDefs.h"
#include "Gateway/Packet.h"
#include <Network/SequenceNumber.h>
#include "Utils/MinMaxFilter.h"
#include "Multithreading/CigCriticalSection.h"
#include "Platform/CryTimeValue.h"
#include "StartupConfig/CigStartupConfig.h"

class CNetChannel;

struct SRMQReceiverConfig : public StartupConfig::IConfig
{
	explicit SRMQReceiverConfig(StartupConfig::IConfigManager* pManager);

	StartupConfig::SValue<int> max_queue_size;
	StartupConfig::SValue<int> ack_min_duplicates;
	StartupConfig::SValue<int> ack_min_too_late;
	StartupConfig::SValue<int> ack_min_too_far_ahead;
	StartupConfig::SValue<int> ack_min_new_packets;
	StartupConfig::SValue<int> ack_max_since_last;
	StartupConfig::SValue<bool> enable_blocking_sequence;
	StartupConfig::SValue<int> max_reads;
	StartupConfig::SValue<int> max_ack_bits_per_packet;
	StartupConfig::SValue<int> max_ack_packets;
	StartupConfig::SValue<float> anti_jitter_max_delay;
	StartupConfig::SValue<int> anti_jitter_max_samples;
	StartupConfig::SValue<float> anti_jitter_max_age;
};

namespace cig
{
	namespace rmq
	{
		class CReader;

		class CReceiver
		{
		public:
			struct SRecvPacket
			{
				std::unique_ptr<CPacket> m_pPacket;
				CTimeValue m_timestamp;
				CSequenceNumber<uint32_t> m_precededBy;
				CSequenceNumber<uint32_t> m_seqNextInOrder;
				CSequenceNumber<uint32_t> m_sequence;
				uint8_t m_received : 1;
				uint8_t m_resend : 1;
			};

			CReceiver(const SConnectionInfo& connectionInfo, CStats& stats, CReader& reader);
			~CReceiver() = default;

			CigOptionalErrorResult<SDisconnectionInfo> OnRecvData(CTimeValue now, std::unique_ptr<CPacket>&& packet);
			bool SendAcks(CNetChannel& channel);

		private:
			bool UpdateBlockingSequenceOnRecv(CSequenceNumber<uint32_t> justReceivedPrecededBy);
			void PassPacketsToReader(CTimeValue now);

			const SRMQReceiverConfig* m_config = nullptr;
			const SConnectionInfo* m_connectionInfo = nullptr;
			CStats* m_stats = nullptr;
			CReader* m_reader = nullptr;
			CIGCriticalSection m_lock;
			eastl::deque<SRecvPacket, eastl::allocator, 512> m_packets;
			uint32_t m_numPacketsInQueue = 0;
			CSequenceNumber<uint32_t> m_seqBegin;
			CSequenceNumber<uint32_t> m_seqConsumed;
			CSequenceNumber<uint32_t> m_seqBlocking;
			CSequenceNumber<uint32_t> m_seqLeastUnexpired;
			CMaxFilter m_maxAntiJitterDelay;
			uint32_t m_numDuplicatesSinceLastAckSent = 0;
			uint32_t m_numTooLateSinceLastAckSent = 0;
			uint32_t m_numTooFarAheadSinceLastAckSent = 0;
			uint32_t m_numNewPacketsSinceLastAckSent = 0;
			CTimeValue m_timeLastAckSent;
			bool m_bForceSendAck = false;
		};
	}
}
