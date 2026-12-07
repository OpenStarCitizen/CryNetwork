#include "StdAfx.h"
#include "Writer.h"

#include <algorithm>
#include <atomic>
#include <utility>
#include <EASTL/fixed_vector.h>
#include <EASTL/span.h>

#include "Sender.h"
#include "Stats.h"
#include "CigAssert.h"
#include "CigTrace/CigTrace.h"
#include "Memory/TempAllocator.h"
#include "Serialized/SerializedStream.h"

SRMQWriterConfig::SRMQWriterConfig(StartupConfig::IConfigManager* pManager)
	: StartupConfig::IConfig(pManager, "net_rmq", "writer", "RMQ Msg Writer Configuration")
	, max_msg_per_packet(this, "max_msg_per_packet", "", 10000)
	, min_fragment_bytes(this, "min_fragment_bytes", "", 1280)
	, heap_fragment_reserve_scale(this, "heap_fragment_reserve_scale", "", 2)
	, isolate_unreliable(this, "isolate_unreliable", "", false)
	, delivery_callbacks_reserve(this, "delivery_callbacks_reserve", "", 16)
{
}

static StartupConfig::SAutoRegisterConfig<SRMQWriterConfig> g_AutoRegConfigSRMQWriterConfig;

namespace cig
{
	namespace rmq
	{
		namespace
		{
			size_t EstimateHeaderBytes(uint32_t msgTypeId, size_t payloadBytes)
			{
				size_t bits = 0;
				uint32_t typeVal = msgTypeId;
				do
				{
					typeVal >>= 7;
					bits += 8;
				}
				while (typeVal != 0);

				size_t roundedBits = (bits + 15) & ~7ull;
				size_t highBytes = payloadBytes >> 8;
				do
				{
					highBytes >>= 7;
					roundedBits += 8;
				}
				while (highBytes != 0);

				return (roundedBits + 7) >> 3;
			}

			struct SSharedFragmentCallbackStorage
			{
				SSharedFragmentCallbackStorage(TMsgDeliveryCallback&& callback, uint32_t numFragments)
					: m_callback(std::move(callback))
					, m_numFragments(numFragments)
				{
				}

				TMsgDeliveryCallback m_callback;
				uint32_t m_numFragments = 0;
				std::atomic<uint64_t> m_deliveryCounts{ 0 };
			};
		}

		CWriter::CWriter(const SConnectionInfo& connectionInfo, CStats& stats, CSender& sender)
			: m_config(&ICigStartupConfig::GetConfig<SRMQWriterConfig>())
			, m_connectionInfo(&connectionInfo)
			, m_stats(&stats)
			, m_sender(&sender)
		{
			PushPacket();
		}

		CWriter::~CWriter()
		{
			FlushStats();
		}

		void CWriter::Flush()
		{
			CryAutoLock<CIGCriticalSection> lock(m_lock, CIG_FUNCTION_NAME, true);
			if (m_packet.m_numMsgs != 0)
			{
				PushPacket();
			}
			if (m_packetWriteCount != 0)
			{
				FlushStats();
			}
		}

		void CWriter::PushPacket()
		{
			CRY_ASSERT(m_packet.m_numMsgs >= m_packet.m_deliveryCallbacks.size());

			if (m_packet.m_pPacket != nullptr && m_packet.m_numMsgs != 0)
			{
				CSender::SAddPacket addPacket;
				addPacket.m_deliveryCallbacks = std::move(m_packet.m_deliveryCallbacks);
				addPacket.m_pPacket = std::move(m_packet.m_pPacket);

				eastl::span<CSender::SAddPacket> packetSpan(&addPacket, 1);
				m_lastSendResult = m_sender->AddPackets(m_packet.m_hasReliableMsgs, false, std::move(packetSpan));

				CRY_ASSERT(!m_packet.m_firstMessageAddedTime.IsZero());
				const CTimeValue now = gEnv->pTimer->GetAsyncTime();
				++m_packetWriteCount;
				m_packetWriteDelay += now - m_packet.m_firstMessageAddedTime;
			}

			m_packet.m_deliveryCallbacks.clear();
			m_packet.m_pPacket = std::make_unique<CPacket>(EPacketType::ReplicationData);
			m_packet.m_numMsgs = 0;
			m_packet.m_hasReliableMsgs = false;

			SPayloadHeader zeroHeader;
			CSerializedStreamWriter writer(m_packet.m_pPacket->GetStream());
			SSerializedMetaData<SPayloadHeader>::VisitStruct(writer, zeroHeader);
			CRY_ASSERT(!writer.GetStream().GetOverflowed());
		}

		bool CWriter::TryWriteMsgToPacket(
			const SAddMsgContext& msg,
			TMsgDeliveryCallback&& callback,
			size_t& estimatedMsgBytesInOut,
			size_t& estimatedHeaderBytesOut)
		{
			CBitStream& packetStream = m_packet.m_pPacket->GetStream();
			CBitStream::CScopedDisableOverflowErrors disableOverflowErrors(packetStream);

			const size_t startBitPos = packetStream.GetBitPos();
			SMessageHeader header;
			header.m_msgId = msg.m_msgTypeId;
			header.m_msgBytes = estimatedMsgBytesInOut;

			CSerializedStreamWriter writer(packetStream);
			WriteMessageHeader(header, writer);

			const size_t payloadStartBitPos = packetStream.GetBitPos();
			(*msg.m_writeMsg)(writer);

			const size_t payloadEndBitPos = (packetStream.GetBitPos() + 7) & ~7ull;
			const size_t actualMsgBytes = (payloadEndBitPos - payloadStartBitPos) >> 3;

			if (actualMsgBytes != estimatedMsgBytesInOut)
			{
				packetStream.SetBitPos(startBitPos);
				header.m_msgId = msg.m_msgTypeId;
				header.m_msgBytes = actualMsgBytes;
				WriteMessageHeader(header, writer);

				const size_t correctedHeaderEndBitPos = packetStream.GetBitPos();
				if (correctedHeaderEndBitPos != payloadStartBitPos)
				{
					estimatedMsgBytesInOut = actualMsgBytes;
					estimatedHeaderBytesOut = (correctedHeaderEndBitPos - startBitPos + 7) >> 3;
					packetStream.SetBitPos(startBitPos);
					return false;
				}
			}

			packetStream.SetBitPos(payloadEndBitPos);
			estimatedMsgBytesInOut = actualMsgBytes;
			estimatedHeaderBytesOut = (payloadStartBitPos - startBitPos + 7) >> 3;

			if (packetStream.GetOverflowed())
			{
				packetStream.SetBitPos(startBitPos);
				return false;
			}

			++m_unfragmentedMsgCount;
			m_unfragmentedMsgBytes += estimatedHeaderBytesOut + estimatedMsgBytesInOut;

			if (callback)
			{
				if (m_packet.m_deliveryCallbacks.capacity() == 0)
				{
					const size_t reserveCount = static_cast<size_t>(m_config->delivery_callbacks_reserve.GetValue());
					if (reserveCount != 0)
					{
						m_packet.m_deliveryCallbacks.reserve(reserveCount);
					}
				}
				m_packet.m_deliveryCallbacks.push_back(std::move(callback));
			}

			m_packet.m_hasReliableMsgs |= msg.m_sendReliable;
			if (++m_packet.m_numMsgs == 1)
			{
				m_packet.m_firstMessageAddedTime = gEnv->pTimer->GetAsyncTime();
			}

			if (m_packet.m_numMsgs >= static_cast<uint32_t>(m_config->max_msg_per_packet.GetValue()))
			{
				PushPacket();
			}

			return true;
		}

		bool CWriter::FragmentMsgToStack(
			const SAddMsgContext& msg,
			TMsgDeliveryCallback&& callback,
			size_t& estimatedMsgBytesInOut,
			size_t& estimatedHeaderBytesInOut)
		{
			constexpr size_t STACK_FRAGMENT_BUFFER_BYTES = 0x21600;
			if (estimatedMsgBytesInOut > STACK_FRAGMENT_BUFFER_BYTES)
			{
				return false;
			}

			uint8_t stackBuffer[STACK_FRAGMENT_BUFFER_BYTES];
			CBitStream stackStream(stackBuffer, STACK_FRAGMENT_BUFFER_BYTES * 8, true);
			if (FragmentMsg(msg, std::move(callback), stackStream, estimatedMsgBytesInOut, estimatedHeaderBytesInOut) == 0)
			{
				return false;
			}

			++m_stackFragmentedMsgCount;
			m_stackFragmentedMsgBytes += estimatedMsgBytesInOut + estimatedHeaderBytesInOut;
			return true;
		}

		uint32_t CWriter::FragmentMsg(
			const SAddMsgContext& msg,
			TMsgDeliveryCallback&& callback,
			CBitStream& fragmentStreamInOut,
			size_t& estimatedMsgBytesInOut,
			size_t& estimatedHeaderBytesInOut)
		{
			CSerializedStreamWriter fragmentWriter(fragmentStreamInOut);
			{
				CBitStream::CScopedDisableOverflowErrors disableOverflowErrors(fragmentStreamInOut);
				(*msg.m_writeMsg)(fragmentWriter);
			}

			const size_t fragmentBitsTotal = fragmentStreamInOut.GetBitPos();
			const size_t fragmentBufferBits = fragmentStreamInOut.GetBufferBits();
			estimatedMsgBytesInOut = (fragmentBitsTotal + 7) >> 3;
			fragmentStreamInOut.SetBitPos(0);

			eastl::fixed_vector<CSender::SAddPacket, 40> fragmentPackets;
			const EPacketType frameType = m_packet.m_pPacket->GetFrameType();

			for (uint32_t attempt = 0; attempt < 2; ++attempt)
			{
				CBitStream& firstPacketStream = m_packet.m_pPacket->GetStream();
				const size_t headerStartBitPos = firstPacketStream.GetBitPos();
				{
					CBitStream::CScopedDisableOverflowErrors disablePacketOverflowErrors(firstPacketStream);
					SMessageHeader header;
					header.m_msgId = msg.m_msgTypeId;
					header.m_msgBytes = estimatedMsgBytesInOut;
					CSerializedStreamWriter packetWriter(firstPacketStream);
					WriteMessageHeader(header, packetWriter);
				}

				estimatedHeaderBytesInOut = (firstPacketStream.GetBitPos() - headerStartBitPos + 7) >> 3;

				if (fragmentBitsTotal > fragmentBufferBits)
				{
					firstPacketStream.SetBitPos(headerStartBitPos);
					return 0;
				}

				if (firstPacketStream.GetOverflowed())
				{
					CRY_ASSERT(m_packet.m_numMsgs > 0);
					firstPacketStream.SetBitPos(headerStartBitPos);
					PushPacket();
					continue;
				}

				if (m_packet.m_numMsgs == 0)
				{
					m_packet.m_firstMessageAddedTime = gEnv->pTimer->GetAsyncTime();
				}

				const size_t bitsToCopyFirst = std::min(fragmentBitsTotal, firstPacketStream.GetBufferBits() - firstPacketStream.GetBitPos());
				firstPacketStream.CopyBits(fragmentStreamInOut, static_cast<uint32_t>(bitsToCopyFirst));
				size_t bitsRemaining = fragmentBitsTotal - bitsToCopyFirst;

				CSender::SAddPacket firstAddPacket;
				firstAddPacket.m_deliveryCallbacks = std::move(m_packet.m_deliveryCallbacks);
				firstAddPacket.m_pPacket = std::move(m_packet.m_pPacket);
				fragmentPackets.push_back(std::move(firstAddPacket));

				while (bitsRemaining != 0)
				{
					std::unique_ptr<CPacket> nextPacket = std::make_unique<CPacket>(frameType);
					SPayloadHeader zeroHeader;
					CSerializedStreamWriter writer(nextPacket->GetStream());
					SSerializedMetaData<SPayloadHeader>::VisitStruct(writer, zeroHeader);
					CRY_ASSERT(!writer.GetStream().GetOverflowed());

					CBitStream& nextStream = nextPacket->GetStream();
					const size_t bitsToCopy = std::min(bitsRemaining, nextStream.GetBufferBits() - nextStream.GetBitPos());
					nextStream.CopyBits(fragmentStreamInOut, static_cast<uint32_t>(bitsToCopy));
					bitsRemaining -= bitsToCopy;

					CSender::SAddPacket nextAddPacket;
					nextAddPacket.m_pPacket = std::move(nextPacket);
					fragmentPackets.push_back(std::move(nextAddPacket));
				}

				break;
			}

			if (fragmentPackets.empty())
			{
				CRY_ASSERT(false, "Something went wrong and the fragmented message header could not be written");
				return 0;
			}

			CRY_ASSERT(fragmentBitsTotal == fragmentStreamInOut.GetBitPos());

			const size_t numFragments = fragmentPackets.size();
			const bool isFragmented = numFragments > 1;
			if (callback)
			{
				if (!isFragmented)
				{
					fragmentPackets.front().m_deliveryCallbacks.push_back(std::move(callback));
				}
				else
				{
					std::shared_ptr<SSharedFragmentCallbackStorage> sharedStorage =
						std::make_shared<SSharedFragmentCallbackStorage>(std::move(callback), static_cast<uint32_t>(numFragments));
					TMsgDeliveryCallback fragmentCallback(
						[sharedStorage](bool delivered)
						{
							const uint64_t delta = delivered ? 1ull : (1ull << 32);
							const uint64_t prev = sharedStorage->m_deliveryCounts.fetch_add(delta);
							const uint64_t updated = prev + delta;
							const uint32_t deliveredCount = static_cast<uint32_t>(updated & 0xFFFFFFFFull);
							const uint32_t failedCount = static_cast<uint32_t>(updated >> 32);
							if (deliveredCount + failedCount == sharedStorage->m_numFragments)
							{
								sharedStorage->m_callback(failedCount == 0);
							}
						});

					for (CSender::SAddPacket& packet : fragmentPackets)
					{
						packet.m_deliveryCallbacks.push_back(fragmentCallback);
					}
				}
			}

			const bool isReliable = m_packet.m_hasReliableMsgs || msg.m_sendReliable || isFragmented;
			eastl::span<CSender::SAddPacket> packetsSpan(fragmentPackets.data(), fragmentPackets.size());
			m_lastSendResult = m_sender->AddPackets(isReliable, isFragmented, std::move(packetsSpan));
			CRY_ASSERT(!m_packet.m_pPacket);
			PushPacket();

			return static_cast<uint32_t>(fragmentPackets.size());
		}

		ESendResult CWriter::AddMsg(
			const SAddMsgContext& msg,
			size_t estimatedMinMsgBytes,
			TMsgDeliveryCallback&& callback)
		{
			size_t estimatedMsgBytes = estimatedMinMsgBytes;
			size_t estimatedHeaderBytes = EstimateHeaderBytes(msg.m_msgTypeId, estimatedMsgBytes);

			CryAutoLock<CIGCriticalSection> lock(m_lock, CIG_FUNCTION_NAME, true);
			CRY_ASSERT(m_packet.m_pPacket);

			if (m_config->isolate_unreliable.GetValue()
				&& m_packet.m_numMsgs != 0
				&& m_packet.m_hasReliableMsgs != msg.m_sendReliable)
			{
				PushPacket();
			}

			if (m_lastMsgTypeId != msg.m_msgTypeId)
			{
				FlushStats();
				m_lastMsgTypeId = msg.m_msgTypeId;
			}

			for (uint32_t attempt = 0; attempt < 3; ++attempt)
			{
				const CBitStream& packetStream = m_packet.m_pPacket->GetStream();
				CRY_ASSERT(!packetStream.GetOverflowed());

				const size_t currentBitPos = packetStream.GetBitPos();
				const size_t maxBits = packetStream.GetBufferBits();
				const size_t requiredBits = 8 * (estimatedMsgBytes + estimatedHeaderBytes);

				if (currentBitPos + requiredBits <= maxBits)
				{
					if (TryWriteMsgToPacket(msg, std::move(callback), estimatedMsgBytes, estimatedHeaderBytes))
					{
						return m_lastSendResult;
					}
					++m_reserializedMsgCount;
					m_reserializedMsgBytes += estimatedMsgBytes + estimatedHeaderBytes;
					PushPacket();
					continue;
				}

				if (estimatedMsgBytes > static_cast<size_t>(m_config->min_fragment_bytes.GetValue())
					&& currentBitPos + 8 * estimatedHeaderBytes <= maxBits
					&& (!m_packet.m_hasReliableMsgs || msg.m_sendReliable))
				{
					if (FragmentMsgToStack(msg, std::move(callback), estimatedMsgBytes, estimatedHeaderBytes))
					{
						return m_lastSendResult;
					}

					const size_t heapBufferBytes = estimatedMsgBytes * static_cast<size_t>(m_config->heap_fragment_reserve_scale.GetValue());
					TempAllocator<uint8_t> tempAllocator;
					uint8_t* pHeapBuffer = tempAllocator.allocate(heapBufferBytes);
					CBitStream heapStream(pHeapBuffer, heapBufferBytes * 8, true);
					const uint32_t fragmentsWritten = FragmentMsg(
						msg,
						std::move(callback),
						heapStream,
						estimatedMsgBytes,
						estimatedHeaderBytes);
					tempAllocator.deallocate(pHeapBuffer, heapBufferBytes);

					if (fragmentsWritten != 0)
					{
						m_heapFragmentedMsgBytes += estimatedMsgBytes + estimatedHeaderBytes;
						++m_heapFragmentedMsgCount;
						return m_lastSendResult;
					}

					++m_reserializedMsgCount;
					m_reserializedMsgBytes += estimatedMsgBytes + estimatedHeaderBytes;
				}

				PushPacket();
			}

			CIG_LOG_WARNING(
				"RMQ Failed To Write Msg",
				"Failed to write msg {}( {}) with estimated payload {} bytes, header bytes {}",
				msg.m_msgDescription,
				msg.m_msgTypeId,
				estimatedMsgBytes,
				estimatedHeaderBytes);

			return ESendResult::Dropped;
		}

		void CWriter::FlushStats()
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

				tlsStats.m_sumAndCountPairs[baseStatIndex + EMsgStats::WriterReserializedMsg].m_total += m_reserializedMsgBytes;
				tlsStats.m_sumAndCountPairs[baseStatIndex + EMsgStats::WriterReserializedMsg].m_count += m_reserializedMsgCount;
				connStats.m_sumAndCountPairs[baseStatIndex + EMsgStats::WriterReserializedMsg].m_total += m_reserializedMsgBytes;
				connStats.m_sumAndCountPairs[baseStatIndex + EMsgStats::WriterReserializedMsg].m_count += m_reserializedMsgCount;

				tlsStats.m_sumAndCountPairs[baseStatIndex + EMsgStats::WriterUnfragmentedMsg].m_total += m_unfragmentedMsgBytes;
				tlsStats.m_sumAndCountPairs[baseStatIndex + EMsgStats::WriterUnfragmentedMsg].m_count += m_unfragmentedMsgCount;
				connStats.m_sumAndCountPairs[baseStatIndex + EMsgStats::WriterUnfragmentedMsg].m_total += m_unfragmentedMsgBytes;
				connStats.m_sumAndCountPairs[baseStatIndex + EMsgStats::WriterUnfragmentedMsg].m_count += m_unfragmentedMsgCount;

				tlsStats.m_sumAndCountPairs[baseStatIndex + EMsgStats::WriterStackFragmentedMsg].m_total += m_stackFragmentedMsgBytes;
				tlsStats.m_sumAndCountPairs[baseStatIndex + EMsgStats::WriterStackFragmentedMsg].m_count += m_stackFragmentedMsgCount;
				connStats.m_sumAndCountPairs[baseStatIndex + EMsgStats::WriterStackFragmentedMsg].m_total += m_stackFragmentedMsgBytes;
				connStats.m_sumAndCountPairs[baseStatIndex + EMsgStats::WriterStackFragmentedMsg].m_count += m_stackFragmentedMsgCount;

				tlsStats.m_sumAndCountPairs[baseStatIndex + EMsgStats::WriterHeapFragmentedMsg].m_total += m_heapFragmentedMsgBytes;
				tlsStats.m_sumAndCountPairs[baseStatIndex + EMsgStats::WriterHeapFragmentedMsg].m_count += m_heapFragmentedMsgCount;
				connStats.m_sumAndCountPairs[baseStatIndex + EMsgStats::WriterHeapFragmentedMsg].m_total += m_heapFragmentedMsgBytes;
				connStats.m_sumAndCountPairs[baseStatIndex + EMsgStats::WriterHeapFragmentedMsg].m_count += m_heapFragmentedMsgCount;

				tlsStats.m_timings[ETimingStats::WriterPacketWriteDelay].m_count += m_packetWriteCount;
				tlsStats.m_timings[ETimingStats::WriterPacketWriteDelay].m_total += m_packetWriteDelay;
				connStats.m_timings[ETimingStats::WriterPacketWriteDelay].m_count += m_packetWriteCount;
				connStats.m_timings[ETimingStats::WriterPacketWriteDelay].m_total += m_packetWriteDelay;

				statsScope.m_tlsScope.m_addToDirty = true;
			}

			m_reserializedMsgCount = 0;
			m_reserializedMsgBytes = 0;
			m_unfragmentedMsgCount = 0;
			m_unfragmentedMsgBytes = 0;
			m_stackFragmentedMsgCount = 0;
			m_stackFragmentedMsgBytes = 0;
			m_heapFragmentedMsgCount = 0;
			m_heapFragmentedMsgBytes = 0;
			m_packetWriteCount = 0;
			m_packetWriteDelay = CTimeValue();
			m_lastMsgTypeId = 57;
		}
	}
}
