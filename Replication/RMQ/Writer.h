#pragma once

#include <cstdint>
#include <memory>
#include <EASTL/vector.h>

#include "CommonDefs.h"
#include "Gateway/Packet.h"
#include "Multithreading/CigCriticalSection.h"
#include "Platform/CryTimeValue.h"
#include "StartupConfig/CigStartupConfig.h"

struct SRMQWriterConfig : public StartupConfig::IConfig
{
	explicit SRMQWriterConfig(StartupConfig::IConfigManager* pManager);

	StartupConfig::SValue<int> max_msg_per_packet;
	StartupConfig::SValue<int> min_fragment_bytes;
	StartupConfig::SValue<int> heap_fragment_reserve_scale;
	StartupConfig::SValue<bool> isolate_unreliable;
	StartupConfig::SValue<int> delivery_callbacks_reserve;
};

namespace cig
{
	namespace rmq
	{
		class CSender;

		class CWriter
		{
		public:
			CWriter(const SConnectionInfo& connectionInfo, CStats& stats, CSender& sender);
			~CWriter();

			ESendResult AddMsg(const SAddMsgContext& msg, size_t estimatedMinMsgBytes, TMsgDeliveryCallback&& callback);
			void Flush();

		private:
			void PushPacket();
			bool TryWriteMsgToPacket(
				const SAddMsgContext& msg,
				TMsgDeliveryCallback&& callback,
				size_t& estimatedMsgBytesInOut,
				size_t& estimatedHeaderBytesOut);
			bool FragmentMsgToStack(
				const SAddMsgContext& msg,
				TMsgDeliveryCallback&& callback,
				size_t& estimatedMsgBytesInOut,
				size_t& estimatedHeaderBytesOut);
			uint32_t FragmentMsg(
				const SAddMsgContext& msg,
				TMsgDeliveryCallback&& callback,
				CBitStream& fragmentStreamInOut,
				size_t& estimatedMsgBytesInOut,
				size_t& estimatedHeaderBytesOut);
			void FlushStats();

			struct SPacketInProgress
			{
				TMsgDeliveryCallbackStorage m_deliveryCallbacks;
				std::unique_ptr<CPacket> m_pPacket;
				CTimeValue m_firstMessageAddedTime;
				uint32_t m_numMsgs = 0;
				bool m_hasReliableMsgs = false;
			};

			const SRMQWriterConfig* m_config = nullptr;
			const SConnectionInfo* m_connectionInfo = nullptr;
			CStats* m_stats = nullptr;
			CSender* m_sender = nullptr;
			CIGCriticalSection m_lock;
			SPacketInProgress m_packet;
			ESendResult m_lastSendResult = ESendResult::None;
			uint32_t m_lastMsgTypeId = 57;
			uint64_t m_reserializedMsgCount = 0;
			uint64_t m_reserializedMsgBytes = 0;
			uint64_t m_unfragmentedMsgCount = 0;
			uint64_t m_unfragmentedMsgBytes = 0;
			uint64_t m_stackFragmentedMsgCount = 0;
			uint64_t m_stackFragmentedMsgBytes = 0;
			uint64_t m_heapFragmentedMsgCount = 0;
			uint64_t m_heapFragmentedMsgBytes = 0;
			uint64_t m_packetWriteCount = 0;
			CTimeValue m_packetWriteDelay;
		};
	}
}
