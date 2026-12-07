#pragma once

#include <cstdint>
#include <EASTL/vector.h>

#include "Gateway/ConnectionIdManager.h"
#include "Gateway/DisconnectionInfo.h"
#include "Gateway/SequenceNumber.h"
#include "Serialized/BitStream.h"
#include "Serialized/SerializedStream.h"
#include "CigFixedSizeFunction.h"
#include "CigResult.h"
#include "CigTemporaryFunction.h"
#include "CryString/CryString.h"
#include "Multithreading/CigCriticalSection.h"
#include "Platform/CryTimeValue.h"

namespace cig
{
	namespace rmq
	{
		enum class ELogPriority : int32_t
		{
			Notice = 0x1,
		};

		enum ESendResult : int32_t
		{
			None = 0x0,
			QueuedButBackoff = 0x1,
			Dropped = 0x2,
		};

		enum EPacketUserFlags : int32_t
		{
			Resend = 0x1,
		};

		enum ECounterStats : int32_t
		{
			SenderBacklogQueueDroppedPackets = 0x0,
			SenderAcksReceived = 0x1,
			SenderNAcksReceived = 0x2,
			SenderPacketsAckedDelivered = 0x3,
			SenderPacketsNAckedExpired = 0x4,
			SenderPacketsLeastUnackedDelivered = 0x5,
			SenderPacketsLeastUnackedExpired = 0x6,
			ReceiverNewPackets = 0x7,
			ReceiverDuplicatePackets = 0x8,
			ReceiverTooLatePackets = 0x9,
			ReceiverTooFarAheadPackets = 0xA,
			ReceiverNoHeaderPackets = 0xB,
			ReceiverBadHeaderPackets = 0xC,
			ReceiverGoodputPackets = 0xD,
			ReceiverResendPackets = 0xE,
			ReceiverMissingPackets = 0xF,
			ReceiverAcksSent = 0x10,
			ReceiverNAcksSent = 0x11,
		};

		enum EGaugeStats : int32_t
		{
			SenderBacklogQueuePackets = 0x0,
			SenderBacklogQueueBytes = 0x1,
			SenderSendQueuePackets = 0x2,
			SenderSendQueueBytes = 0x3,
			ReceiverPacketsInQueue = 0x4,
		};

		enum ESumAndCountStats : int32_t
		{
			LAST_RESERVED = 0x155,
			SenderReliablePackets = 0x156,
			SenderUnreliablePackets = 0x157,
			SenderResentPackets = 0x158,
			ReceiverAckPacketsSent = 0x159,
		};

		enum EMsgStats : int32_t
		{
			WriterReserializedMsg = 0x0,
			WriterUnfragmentedMsg = 0x1,
			WriterStackFragmentedMsg = 0x2,
			WriterHeapFragmentedMsg = 0x3,
			ReaderUnfragmentedMsg = 0x4,
			ReaderFragmentedMsg = 0x5,
		};

		enum ETimingStats : int32_t
		{
			WriterPacketWriteDelay = 0x0,
			SenderBacklogQueueDelay = 0x1,
			SenderSendQueueDeliveryDelay = 0x2,
			SenderSendQueueExpiryDelay = 0x3,
			SenderPingDelay = 0x4,
			SenderResendDelay = 0x5,
			ReceiverDelayRead = 0x6,
			ReceiverTimeSinceLastAckSent = 0x7,
			END = 0x8,
		};

		using TMsgDeliveryCallback = CigFixedSizeFunction<24, 0, void(bool)>;
		using TMsgDeliveryCallbackStorage = eastl::vector<TMsgDeliveryCallback>;
		using TMsgDispatchCallback = CigFixedSizeFunction<8, 0, CigOptionalErrorResult<SDisconnectionInfo>(unsigned int, CSerializedStreamReader&)>;
		using TMsgWriterCallback = CigTemporaryFunction<void(CSerializedStreamWriter&)>;
		using TMsgDispatchResult = CigResult<bool, SDisconnectionInfo>;
		using TSendPacketsResult = CigResult<CTimeValue, SDisconnectionInfo>;

		struct SConnectionInfo
		{
			const CryStringT<char> m_sessionGuid;
			const CryStringT<char> m_remoteServiceId;
			const EntityId m_playerGEID;
			const SConnectionId m_connectionId;
			const EHostType m_localHostType;
			const EHostType m_remoteHostType;
			SNetworkNodeId m_remoteNetworkNodeId;
			const CryStringT<char> m_unitClaimLabel;
		};

		struct SPayloadHeader
		{
			CSequenceNumber<uint32_t> m_seqLeastUnacked;
			CSequenceNumber<uint32_t> m_sequence;
			CSequenceNumber<uint32_t> m_precededBy;

			template <typename TVisitor>
			void Serialize(TVisitor& visitor)
			{
				visitor.Value(m_seqLeastUnacked.m_value);
				visitor.Value(m_sequence.m_value);
				visitor.Value(m_precededBy.m_value);
			}
		};

		struct SAckHeader
		{
			CSequenceNumber<uint32_t> m_seqLastRead;
			CSequenceNumber<uint32_t> m_sequenceBase;
			uint16_t m_numAcksAndNacks = 0;

			template <typename TVisitor>
			void Serialize(TVisitor& visitor)
			{
				visitor.Value(m_seqLastRead.m_value);
				visitor.Value(m_sequenceBase.m_value);
				visitor.Value(m_numAcksAndNacks);
			}
		};

		struct SMessageHeader
		{
			uint32_t m_msgId = 0;
			uint64_t m_msgBytes = 0;
		};

		struct SAddMsgContext
		{
			const uint32_t m_msgTypeId;
			const char* const m_msgDescription;
			const bool m_sendReliable;
			const TMsgWriterCallback* m_writeMsg;
		};

		struct STrafficSendMemento
		{
			CTimeValue m_lastDeliveryTimeAtSend;
			uint64_t m_deliveredBytesAtSend = 0;
			uint32_t m_packetBytes = 0;
			bool m_applicationRateLimited = false;
		};

		struct SAckScratch
		{
			uint64_t m_deliveredBytes = 0;
			double m_maxDeliveryRateLinkLimited = 0.0;
			double m_maxDeliveryRateApplicationLimited = 0.0;

			struct SInflightScratch
			{
				CTimeValue m_totalDeliveryDelay;
				CTimeValue m_totalExpiryDelay;
				uint32_t m_deliveredPackets = 0;
				uint32_t m_deliveredBytes = 0;
				uint32_t m_expiredPackets = 0;
				uint32_t m_expiredBytes = 0;
			} m_inflight;

			struct SRttScratch
			{
				CTimeValue m_min = CTimeValue(INT64_MAX);
				CTimeValue m_max = CTimeValue(int64_t(0));
				bool m_isValid = false;
			} m_rtt;
		};

		template <typename TStreamWriter>
		void WriteMessageHeader(const SMessageHeader& headerIn, TStreamWriter& writer)
		{
			CBitStream& stream = writer.GetStream();
			stream.WriteVarInt(headerIn.m_msgId);
			stream.WriteByte(static_cast<uint8_t>(headerIn.m_msgBytes & 0xFFu));
			stream.WriteVarInt(headerIn.m_msgBytes >> 8);
		}

		class CStats;
	}
}

template <typename TStruct>
struct SSerializedMetaData;

template <>
struct SSerializedMetaData<cig::rmq::SPayloadHeader>
{
	template <typename TVisitor, typename TInstance>
	static void VisitStruct(TVisitor& visitor, TInstance& instance)
	{
		if constexpr (TVisitor::IsWriter)
		{
			visitor.GetStream().WriteAlignedUInt32(instance.m_seqLeastUnacked.m_value);
			visitor.GetStream().WriteAlignedUInt32(instance.m_sequence.m_value);
			visitor.GetStream().WriteAlignedUInt32(instance.m_precededBy.m_value);
		}
		else
		{
			visitor.GetStream().ReadAlignedUInt32(instance.m_seqLeastUnacked.m_value);
			visitor.GetStream().ReadAlignedUInt32(instance.m_sequence.m_value);
			visitor.GetStream().ReadAlignedUInt32(instance.m_precededBy.m_value);
		}
	}
};

template <>
struct SSerializedMetaData<cig::rmq::SAckHeader>
{
	template <typename TVisitor, typename TInstance>
	static void VisitStruct(TVisitor& visitor, TInstance& instance)
	{
		if constexpr (TVisitor::IsWriter)
		{
			visitor.GetStream().WriteAlignedUInt32(instance.m_seqLastRead.m_value);
			visitor.GetStream().WriteAlignedUInt32(instance.m_sequenceBase.m_value);
			visitor.GetStream().WriteAlignedUInt16(instance.m_numAcksAndNacks);
		}
		else
		{
			visitor.GetStream().ReadAlignedUInt32(instance.m_seqLastRead.m_value);
			visitor.GetStream().ReadAlignedUInt32(instance.m_sequenceBase.m_value);
			visitor.GetStream().ReadAlignedUInt16(instance.m_numAcksAndNacks);
		}
	}
};
