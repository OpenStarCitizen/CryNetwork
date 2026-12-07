#include "StdAfx.h"
#include "Reader.h"

#include <algorithm>
#include <utility>
#include "Stats.h"
#include "CigAssert.h"
#include "Profiling/CigProfile.h"
#include "Serialized/SerializedStream.h"

SRMQReaderConfig::SRMQReaderConfig(StartupConfig::IConfigManager* pManager)
	: StartupConfig::IConfig(pManager, "net_rmq", "reader", "RMQ Msg Reader Configuration")
	, max_packets_to_process(this, "max_packets_to_process", "", 30)
{
}

static StartupConfig::SAutoRegisterConfig<SRMQReaderConfig> g_AutoRegConfigSRMQReaderConfig;

namespace cig
{
	namespace rmq
	{
		CReader::CReader(const SConnectionInfo& connectionInfo, CStats& stats)
			: m_config(&ICigStartupConfig::GetConfig<SRMQReaderConfig>())
			, m_connectionInfo(&connectionInfo)
			, m_stats(&stats)
			, m_fragmentStream(nullptr, 0, false)
		{
		}

		CReader::~CReader()
		{
			FlushStats();
		}

		void CReader::AddPackets(eastl::span<std::unique_ptr<CPacket>>&& packets)
		{
			if (packets.empty())
			{
				return;
			}

			CryAutoLock<CIGCriticalSection> lock(m_lock, CIG_FUNCTION_NAME, true);
			const CTimeValue now = gEnv->pTimer->GetAsyncTime();

			for (std::unique_ptr<CPacket>& packet : packets)
			{
				CRY_ASSERT(packet);
				if (packet != nullptr)
				{
					m_packets.push({ std::move(packet), now });
				}
			}
		}

		TMsgDispatchResult CReader::DispatchRecvMsgs(const TMsgDispatchCallback& callback)
		{
			CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

			CryAutoLock<CIGCriticalSection> lock(m_lock, CIG_FUNCTION_NAME, true);
			const CTimeValue now = gEnv->pTimer->GetAsyncTime();
			const uint32_t maxPacketsToProcess = static_cast<uint32_t>(m_config->max_packets_to_process.GetValue());

			uint32_t packetsProcessed = 0;
			uint32_t msgsProcessed = 0;
			CTimeValue totalDelay;

			while (!m_packets.empty() && packetsProcessed < maxPacketsToProcess)
			{
				SReadPacket& frontPacket = m_packets.front();
				CBitStream& packetStream = frontPacket.m_pPacket->GetStream();
				CRY_ASSERT(packetStream.GetBufferBits() >= packetStream.GetBitPos());

				if (m_bProcessingFragment)
				{
					const size_t remainingFragmentBits = m_fragmentStream.GetBufferBits() - m_fragmentStream.GetBitPos();
					const size_t remainingPacketBits = packetStream.GetBufferBits() - packetStream.GetBitPos();
					const uint32_t bitsToCopy = static_cast<uint32_t>(std::min(remainingFragmentBits, remainingPacketBits));
					m_fragmentStream.CopyBits(packetStream, bitsToCopy);

					if (m_fragmentStream.GetBufferBits() == m_fragmentStream.GetBitPos())
					{
						m_bProcessingFragment = false;
						CRY_ASSERT(m_fragmentStream.GetBitPos() == m_fragmentStream.GetBufferBits());
						CRY_ASSERT(m_fragmentStream.GetBitPos() == 8 * m_currentMsgHeader.m_msgBytes);

						m_fragmentStream.SetBitPos(0);
						CSerializedStreamReader reader(m_fragmentStream);
						const CigOptionalErrorResult<SDisconnectionInfo> dispatchResult = callback(m_currentMsgHeader.m_msgId, reader);

						m_fragmentedMsgBytes += m_currentMsgHeader.m_msgBytes + m_currentMsgHeaderBytes;
						++m_fragmentedMsgCount;

						if (!dispatchResult)
						{
							FlushStats();
							return dispatchResult.GetError();
						}
						++msgsProcessed;
					}
				}

				while (packetStream.GetBitPos() < packetStream.GetBufferBits())
				{
					const size_t msgHeaderStartBitPos = packetStream.GetBitPos();
					m_currentMsgHeader.m_msgId = packetStream.ReadVarInt<uint32_t>();
					const uint8_t lowByte = packetStream.ReadByte();
					const uint64_t highBytes = packetStream.ReadVarInt<uint64_t>();
					m_currentMsgHeader.m_msgBytes = lowByte | (highBytes << 8);

					const size_t msgHeaderEndBitPos = packetStream.GetBitPos();
					if (msgHeaderEndBitPos > packetStream.GetBufferBits())
					{
						FlushStats();
						return SDisconnectionInfo(30049, "%s", "RMQ failed to read message header");
					}

					m_currentMsgHeaderBytes = static_cast<uint32_t>((msgHeaderEndBitPos - msgHeaderStartBitPos) >> 3);
					if (m_lastMsgTypeId != m_currentMsgHeader.m_msgId)
					{
						FlushStats();
						m_lastMsgTypeId = m_currentMsgHeader.m_msgId;
					}

					const size_t msgBits = 8 * m_currentMsgHeader.m_msgBytes;
					const size_t msgEndBitPos = msgHeaderEndBitPos + msgBits;
					if (msgEndBitPos > packetStream.GetBufferBits())
					{
						if (m_fragmentBufferCapacity < m_currentMsgHeader.m_msgBytes)
						{
							m_fragmentBuffer = std::make_unique<uint8_t[]>(m_currentMsgHeader.m_msgBytes);
							m_fragmentBufferCapacity = static_cast<uint32_t>(m_currentMsgHeader.m_msgBytes);
						}

						m_fragmentStream = CBitStream(m_fragmentBuffer.get(), msgBits, true);
						const uint32_t availableBits = static_cast<uint32_t>(packetStream.GetBufferBits() - msgHeaderEndBitPos);
						m_fragmentStream.CopyBits(packetStream, availableBits);
						m_bProcessingFragment = true;
						break;
					}

					CBitStream msgStream(packetStream.GetWriteBuffer(), msgEndBitPos, packetStream.AllowsWrites());
					msgStream.SetBitPos(msgHeaderEndBitPos);
					packetStream.AdvanceBits(msgBits);

					CSerializedStreamReader reader(msgStream);
					const CigOptionalErrorResult<SDisconnectionInfo> dispatchResult = callback(m_currentMsgHeader.m_msgId, reader);

					m_unfragmentedMsgBytes += m_currentMsgHeaderBytes + m_currentMsgHeader.m_msgBytes;
					++m_unfragmentedMsgCount;

					if (!dispatchResult)
					{
						FlushStats();
						return dispatchResult.GetError();
					}

					CRY_ASSERT(msgStream.GetBitPos() == msgEndBitPos);
					++msgsProcessed;
				}

				totalDelay += now - frontPacket.m_timestamp;
				m_packets.pop();
				++packetsProcessed;
			}

			CIG_PROFILE_TAG("Packets: ", packetsProcessed);
			CIG_PROFILE_TAG("Msgs: ", msgsProcessed);
			const float averageDelayMs = (packetsProcessed != 0)
				? static_cast<float>((totalDelay.GetSecondsAsDouble() * 1000.0) / static_cast<double>(packetsProcessed))
				: 0.0f;
			CIG_PROFILE_TAG("Delay(ms): ", averageDelayMs);

			FlushStats();
			return !m_packets.empty();
		}

		void CReader::FlushStats()
		{
			if (m_lastMsgTypeId >= 57)
			{
				return;
			}

			{
				CStats::CScopedStatsWriter statsScope = m_stats->StatsWriterScope();
				const size_t baseStatIndex = static_cast<size_t>(m_lastMsgTypeId) * 6;

				CStats::SStatsStore& tlsStats = *statsScope.m_tlsScope.m_pStats;
				CStats::SStatsStore& connStats = *statsScope.m_connectionScope.m_pStats;

				tlsStats.m_sumAndCountPairs[baseStatIndex + EMsgStats::ReaderUnfragmentedMsg].m_total += m_unfragmentedMsgBytes;
				tlsStats.m_sumAndCountPairs[baseStatIndex + EMsgStats::ReaderUnfragmentedMsg].m_count += m_unfragmentedMsgCount;
				connStats.m_sumAndCountPairs[baseStatIndex + EMsgStats::ReaderUnfragmentedMsg].m_total += m_unfragmentedMsgBytes;
				connStats.m_sumAndCountPairs[baseStatIndex + EMsgStats::ReaderUnfragmentedMsg].m_count += m_unfragmentedMsgCount;

				tlsStats.m_sumAndCountPairs[baseStatIndex + EMsgStats::ReaderFragmentedMsg].m_count += m_fragmentedMsgCount;
				tlsStats.m_sumAndCountPairs[baseStatIndex + EMsgStats::ReaderFragmentedMsg].m_total += m_fragmentedMsgBytes;
				connStats.m_sumAndCountPairs[baseStatIndex + EMsgStats::ReaderFragmentedMsg].m_count += m_fragmentedMsgCount;
				connStats.m_sumAndCountPairs[baseStatIndex + EMsgStats::ReaderFragmentedMsg].m_total += m_fragmentedMsgBytes;

				statsScope.m_tlsScope.m_addToDirty = true;
			}

			m_unfragmentedMsgCount = 0;
			m_unfragmentedMsgBytes = 0;
			m_fragmentedMsgCount = 0;
			m_fragmentedMsgBytes = 0;
			m_lastMsgTypeId = 57;
		}
	}
}
