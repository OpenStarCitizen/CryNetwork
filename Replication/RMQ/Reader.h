#pragma once

#include <cstdint>
#include <memory>
#include <EASTL/deque.h>
#include <EASTL/queue.h>
#include <EASTL/span.h>

#include "CommonDefs.h"
#include "Gateway/Packet.h"
#include "Multithreading/CigCriticalSection.h"
#include "Platform/CryTimeValue.h"
#include "Serialized/BitStream.h"
#include "StartupConfig/CigStartupConfig.h"

struct SRMQReaderConfig : public StartupConfig::IConfig
{
	explicit SRMQReaderConfig(StartupConfig::IConfigManager* pManager);

	StartupConfig::SValue<int> max_packets_to_process;
};

namespace cig
{
	namespace rmq
	{
		class CReader
		{
		public:
			struct SReadPacket
			{
				std::unique_ptr<CPacket> m_pPacket;
				CTimeValue m_timestamp;
			};

			CReader(const SConnectionInfo& connectionInfo, CStats& stats);
			~CReader();

			void AddPackets(eastl::span<std::unique_ptr<CPacket>>&& packets);
			TMsgDispatchResult DispatchRecvMsgs(const TMsgDispatchCallback& callback);

		private:
			void FlushStats();

			const SRMQReaderConfig* m_config = nullptr;
			const SConnectionInfo* m_connectionInfo = nullptr;
			CStats* m_stats = nullptr;
			CIGCriticalSection m_lock;
			eastl::queue<SReadPacket, eastl::deque<SReadPacket, eastl::allocator, 512>> m_packets;
			SMessageHeader m_currentMsgHeader;
			uint32_t m_currentMsgHeaderBytes = 0;
			uint32_t m_fragmentBufferCapacity = 0;
			std::unique_ptr<uint8_t[]> m_fragmentBuffer;
			CBitStream m_fragmentStream;
			bool m_bProcessingFragment = false;
			uint32_t m_lastMsgTypeId = 57;
			uint64_t m_unfragmentedMsgCount = 0;
			uint64_t m_unfragmentedMsgBytes = 0;
			uint64_t m_fragmentedMsgCount = 0;
			uint64_t m_fragmentedMsgBytes = 0;
		};
	}
}
