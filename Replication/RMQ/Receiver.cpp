#include "StdAfx.h"
#include "Receiver.h"

#include <algorithm>
#include <utility>
#include <EASTL/fixed_vector.h>
#include <EASTL/span.h>

#include "Reader.h"
#include "Stats.h"
#include "CigAssert.h"
#include "Gateway/NetChannel.h"
#include "Profiling/CigProfile.h"
#include "Serialized/SerializedStream.h"

SRMQReceiverConfig::SRMQReceiverConfig(StartupConfig::IConfigManager* pManager)
	: StartupConfig::IConfig(pManager, "net_rmq", "receiver", "RMQ Receiver Configuration")
	, max_queue_size(this, "max_queue_size", "", 0x7FFFFFFF)
	, ack_min_duplicates(this, "ack_min_duplicates", "", 0x7FFFFFFF)
	, ack_min_too_late(this, "ack_min_too_late", "", 0x7FFFFFFF)
	, ack_min_too_far_ahead(this, "ack_min_too_far_ahead", "", 1)
	, ack_min_new_packets(this, "ack_min_new_packets", "", 1)
	, ack_max_since_last(this, "ack_max_since_last", "", 500)
	, enable_blocking_sequence(this, "enable_blocking_sequence", "", true)
	, max_reads(this, "max_reads", "", 0x7FFFFFFF)
	, max_ack_bits_per_packet(this, "max_ack_bits_per_packet", "", 0x7FFFFFFF)
	, max_ack_packets(this, "max_ack_packets", "", 0x7FFFFFFF)
	, anti_jitter_max_delay(this, "anti_jitter_max_delay", "", 3.4028235e38f)
	, anti_jitter_max_samples(this, "anti_jitter_max_samples", "", 0x7FFFFFFF)
	, anti_jitter_max_age(this, "anti_jitter_max_age", "", 1.0f)
{
}

static StartupConfig::SAutoRegisterConfig<SRMQReceiverConfig> g_AutoRegConfigSRMQReceiverConfig;

namespace cig
{
	namespace rmq
	{
		CReceiver::CReceiver(const SConnectionInfo& connectionInfo, CStats& stats, CReader& reader)
			: m_config(&ICigStartupConfig::GetConfig<SRMQReceiverConfig>())
			, m_connectionInfo(&connectionInfo)
			, m_stats(&stats)
			, m_reader(&reader)
			, m_seqConsumed(static_cast<uint32_t>(-1))
			, m_timeLastAckSent(gEnv->pTimer->GetAsyncTime())
		{
		}

		CigOptionalErrorResult<SDisconnectionInfo> CReceiver::OnRecvData(CTimeValue now, std::unique_ptr<CPacket>&& packet)
		{
			CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

			if (packet == nullptr)
			{
				return CigOptionalErrorResult<SDisconnectionInfo>::Success();
			}

			SPayloadHeader header;
			{
				CBitStream& stream = packet->GetStream();
				CBitStream::CScopedDisableOverflowErrors disableOverflowErrors(stream);
				CSerializedStreamReader reader(stream);
				SSerializedMetaData<SPayloadHeader>::VisitStruct(reader, header);

				if (stream.GetOverflowed())
				{
					CRY_ASSERT_MESSAGE(false, "Payload header missing or incomplete");
					CStats::CScopedStatsWriter statsScope = m_stats->StatsWriterScope();
					++statsScope.m_tlsScope.m_pStats->m_counters[ECounterStats::ReceiverNoHeaderPackets];
					++statsScope.m_connectionScope.m_pStats->m_counters[ECounterStats::ReceiverNoHeaderPackets];
					statsScope.m_tlsScope.m_addToDirty = true;
					return CigOptionalErrorResult<SDisconnectionInfo>::Success();
				}
			}

			if (header.m_seqLeastUnacked > header.m_sequence || header.m_precededBy > header.m_sequence)
			{
				CRY_ASSERT_MESSAGE(false, "Payload header has bad sequence numbers");
				CStats::CScopedStatsWriter statsScope = m_stats->StatsWriterScope();
				++statsScope.m_tlsScope.m_pStats->m_counters[ECounterStats::ReceiverBadHeaderPackets];
				++statsScope.m_connectionScope.m_pStats->m_counters[ECounterStats::ReceiverBadHeaderPackets];
				statsScope.m_tlsScope.m_addToDirty = true;
				return CigOptionalErrorResult<SDisconnectionInfo>::Success();
			}

			const bool isResend = ((packet->GetHeader().m_flags >> 3) & EPacketUserFlags::Resend) != 0;

			CryAutoLock<CIGCriticalSection> lock(m_lock, CIG_FUNCTION_NAME, true);

			CRY_ASSERT(m_packets.empty() || m_packets.front().m_sequence == m_seqBegin);
			CRY_ASSERT(m_seqBegin <= m_seqConsumed + 1);
			CRY_ASSERT(m_seqConsumed <= m_seqBlocking);
			CRY_ASSERT(m_seqBlocking <= m_seqBegin + static_cast<uint32_t>(m_packets.size()));

			m_seqLeastUnexpired = std::max(m_seqLeastUnexpired, header.m_seqLeastUnacked);

			if (header.m_sequence <= m_seqConsumed)
			{
				if (!isResend)
				{
					float sampleDelaySeconds = 0.0f;
					if (!m_packets.empty())
					{
						const CSequenceNumber<uint32_t> nextSeq = m_seqConsumed + 1;
						const size_t nextIndex = static_cast<uint32_t>(nextSeq - m_seqBegin);
						if (nextIndex < m_packets.size() && m_packets[nextIndex].m_received)
						{
							const double deltaSeconds = (now - m_packets[nextIndex].m_timestamp).GetSecondsAsDouble();
							sampleDelaySeconds = std::max(0.0f, static_cast<float>(deltaSeconds));
						}
					}
					m_maxAntiJitterDelay.AddSample(
						now,
						static_cast<double>(sampleDelaySeconds),
						static_cast<uint32_t>(m_config->anti_jitter_max_samples.GetValue()),
						m_config->anti_jitter_max_age.GetValue());
				}

				++m_numTooLateSinceLastAckSent;
				if (m_numTooLateSinceLastAckSent >= static_cast<uint32_t>(m_config->ack_min_too_late.GetValue()))
				{
					m_bForceSendAck = true;
				}
				return CigOptionalErrorResult<SDisconnectionInfo>::Success();
			}

			if (m_seqBegin < header.m_seqLeastUnacked)
			{
				CRY_ASSERT(m_packets.size() >= m_numPacketsInQueue);
				while (m_seqBegin < header.m_seqLeastUnacked)
				{
					if (!m_packets.empty())
					{
						SRecvPacket& frontRecv = m_packets.front();
						CRY_ASSERT(frontRecv.m_sequence == m_seqBegin);
						if (frontRecv.m_pPacket != nullptr)
						{
							if (frontRecv.m_precededBy > m_seqConsumed && frontRecv.m_precededBy != m_seqBegin)
							{
								return SDisconnectionInfo(
									30050,
									"RMQ Unread Packet Dropped - Remote sender wants to drop packets up to %u but %u is preceeded by unread packet %u and last consumed packet was %u",
									header.m_seqLeastUnacked.m_value,
									m_seqBegin.m_value,
									frontRecv.m_precededBy.m_value,
									m_seqConsumed.m_value);
							}

							frontRecv.m_pPacket.reset();
							CRY_ASSERT(m_numPacketsInQueue > 0);
							--m_numPacketsInQueue;
							CStats::CScopedStatsWriter statsScope = m_stats->StatsWriterScope();
							--statsScope.m_tlsScope.m_pStats->m_gauges[EGaugeStats::ReceiverPacketsInQueue];
							--statsScope.m_connectionScope.m_pStats->m_gauges[EGaugeStats::ReceiverPacketsInQueue];
							--statsScope.m_stats->m_gaugeValues[EGaugeStats::ReceiverPacketsInQueue];
							statsScope.m_tlsScope.m_addToDirty = true;
						}
						m_packets.pop_front();
					}
					++m_seqBegin;
				}

				if (m_seqConsumed < m_seqBegin - 1)
				{
					m_seqConsumed = m_seqBegin - 1;
				}
				if (m_seqBlocking < m_seqConsumed)
				{
					m_seqBlocking = m_seqConsumed;
				}
			}

			const int32_t relativeQueueOffset = static_cast<int32_t>(header.m_sequence - m_seqBegin);
			if (relativeQueueOffset > m_config->max_queue_size.GetValue())
			{
				++m_numTooFarAheadSinceLastAckSent;
				if (m_numTooFarAheadSinceLastAckSent >= static_cast<uint32_t>(m_config->ack_min_too_far_ahead.GetValue()))
				{
					m_bForceSendAck = true;
				}
				return CigOptionalErrorResult<SDisconnectionInfo>::Success();
			}

			const size_t targetIndex = static_cast<size_t>(relativeQueueOffset);
			while (m_packets.size() <= targetIndex)
			{
				SRecvPacket slot;
				slot.m_sequence = m_seqBegin + static_cast<uint32_t>(m_packets.size());
				slot.m_seqNextInOrder = header.m_sequence;
				slot.m_received = 0;
				slot.m_resend = 0;
				m_packets.push_back(std::move(slot));
			}

			SRecvPacket& targetSlot = m_packets[targetIndex];
			if (targetSlot.m_received != 0)
			{
				++m_numDuplicatesSinceLastAckSent;
				if (m_numDuplicatesSinceLastAckSent >= static_cast<uint32_t>(m_config->ack_min_duplicates.GetValue()))
				{
					m_bForceSendAck = true;
				}
			}
			else
			{
				targetSlot.m_pPacket = std::move(packet);
				targetSlot.m_precededBy = header.m_precededBy;
				targetSlot.m_timestamp = now;
				targetSlot.m_received = 1;
				targetSlot.m_resend = isResend ? 1 : 0;
				++m_numPacketsInQueue;
				CRY_ASSERT(m_packets.size() >= m_numPacketsInQueue);

				if (!isResend)
				{
					float sampleDelaySeconds = 0.0f;
					if (targetIndex + 1 < m_packets.size())
					{
						const size_t nextInOrderIndex = static_cast<uint32_t>(targetSlot.m_seqNextInOrder - m_seqBegin);
						CRY_ASSERT(nextInOrderIndex < m_packets.size());
						const SRecvPacket& nextInOrderPacket = m_packets[nextInOrderIndex];
						CRY_ASSERT(nextInOrderPacket.m_received != 0);
						const double deltaSeconds = (now - nextInOrderPacket.m_timestamp).GetSecondsAsDouble();
						sampleDelaySeconds = std::max(0.0f, static_cast<float>(deltaSeconds));
					}
					m_maxAntiJitterDelay.AddSample(
						now,
						static_cast<double>(sampleDelaySeconds),
						static_cast<uint32_t>(m_config->anti_jitter_max_samples.GetValue()),
						m_config->anti_jitter_max_age.GetValue());
				}

				{
					CStats::CScopedStatsWriter statsScope = m_stats->StatsWriterScope();
					++statsScope.m_tlsScope.m_pStats->m_gauges[EGaugeStats::ReceiverPacketsInQueue];
					++statsScope.m_connectionScope.m_pStats->m_gauges[EGaugeStats::ReceiverPacketsInQueue];
					++statsScope.m_stats->m_gaugeValues[EGaugeStats::ReceiverPacketsInQueue];
					statsScope.m_tlsScope.m_addToDirty = true;
				}

				++m_numNewPacketsSinceLastAckSent;
				if (m_numNewPacketsSinceLastAckSent >= static_cast<uint32_t>(m_config->ack_min_new_packets.GetValue()))
				{
					m_bForceSendAck = true;
				}

				if (!m_config->enable_blocking_sequence.GetValue() || UpdateBlockingSequenceOnRecv(header.m_precededBy))
				{
					PassPacketsToReader(now);
				}
			}

			CIG_PROFILE_TAG("Queue Size: ", static_cast<uint32_t>(m_packets.size()));
			CIG_PROFILE_TAG("Packets Qd: ", m_numPacketsInQueue);
			return CigOptionalErrorResult<SDisconnectionInfo>::Success();
		}

		bool CReceiver::UpdateBlockingSequenceOnRecv(CSequenceNumber<uint32_t> justReceivedPrecededBy)
		{
			CRY_ASSERT(m_packets.empty() || m_packets.front().m_sequence == m_seqBegin);
			CRY_ASSERT(m_seqBegin <= m_seqConsumed + 1);
			CRY_ASSERT(m_seqConsumed <= m_seqBlocking);
			CRY_ASSERT(m_seqBlocking <= m_seqBegin + static_cast<uint32_t>(m_packets.size()));

			if (m_seqBlocking <= justReceivedPrecededBy)
			{
				return m_seqBlocking == m_seqConsumed;
			}

			m_seqBlocking = justReceivedPrecededBy;
			while (m_seqBlocking > m_seqConsumed)
			{
				const size_t blockingIndex = static_cast<uint32_t>(m_seqBlocking - m_seqBegin);
				if (blockingIndex >= m_packets.size() || m_packets[blockingIndex].m_pPacket == nullptr)
				{
					CRY_ASSERT(m_packets.empty() || m_packets.front().m_sequence == m_seqBegin);
					CRY_ASSERT(m_seqBegin <= m_seqConsumed + 1);
					CRY_ASSERT(m_seqConsumed <= m_seqBlocking);
					CRY_ASSERT(m_seqBlocking <= m_seqBegin + static_cast<uint32_t>(m_packets.size()));
					return m_seqBlocking == m_seqConsumed;
				}
				m_seqBlocking = m_packets[blockingIndex].m_precededBy;
			}

			m_seqBlocking = m_seqConsumed;
			CRY_ASSERT(m_packets.empty() || m_packets.front().m_sequence == m_seqBegin);
			CRY_ASSERT(m_seqBegin <= m_seqConsumed + 1);
			CRY_ASSERT(m_seqConsumed <= m_seqBlocking);
			CRY_ASSERT(m_seqBlocking <= m_seqBegin + static_cast<uint32_t>(m_packets.size()));
			return true;
		}

		void CReceiver::PassPacketsToReader(CTimeValue now)
		{
			CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

			CRY_ASSERT(m_packets.empty() || m_packets.front().m_sequence == m_seqBegin);
			CRY_ASSERT(m_seqBegin <= m_seqConsumed + 1);
			CRY_ASSERT(m_seqConsumed <= m_seqBlocking);
			CRY_ASSERT(m_seqBlocking <= m_seqBegin + static_cast<uint32_t>(m_packets.size()));

			double maxDelaySeconds = static_cast<double>(m_config->anti_jitter_max_delay.GetValue());
			if (!m_maxAntiJitterDelay.IsEmpty())
			{
				maxDelaySeconds = std::min(maxDelaySeconds, m_maxAntiJitterDelay.GetMax());
			}

			eastl::fixed_vector<std::unique_ptr<CPacket>, 8> packetsToRead;
			uint32_t numReads = 0;
			uint32_t numResendPackets = 0;
			uint32_t numSkippedGaps = 0;
			CTimeValue totalReadDelay;
			CSequenceNumber<uint32_t> lastRead = m_seqConsumed;
			CSequenceNumber<uint32_t> seqCurrent = m_seqConsumed + 1;

			for (size_t index = static_cast<uint32_t>(seqCurrent - m_seqBegin);
				index < m_packets.size() && numReads < static_cast<uint32_t>(m_config->max_reads.GetValue());
				++index, ++seqCurrent)
			{
				SRecvPacket& recv = m_packets[index];
				if (recv.m_pPacket == nullptr)
				{
					CRY_ASSERT(recv.m_received == 0);
					continue;
				}

				const CTimeValue delay = now - recv.m_timestamp;
				const uint32_t inOrderDelayPackets = static_cast<uint32_t>(seqCurrent - lastRead) - 1;

				if (recv.m_precededBy != seqCurrent)
				{
					if (recv.m_precededBy > lastRead)
					{
						m_seqBlocking = seqCurrent;
						break;
					}

					if (inOrderDelayPackets > 0
						&& delay <= CTimeValue::FromSeconds(maxDelaySeconds)
						&& seqCurrent >= m_seqLeastUnexpired)
					{
						break;
					}
				}

				++numReads;
				numSkippedGaps += inOrderDelayPackets;
				if (recv.m_resend != 0)
				{
					++numResendPackets;
				}

				if (packetsToRead.size() >= packetsToRead.capacity() && packetsToRead.size() == 256)
				{
					eastl::span<std::unique_ptr<CPacket>> spanPackets(packetsToRead.data(), packetsToRead.size());
					m_reader->AddPackets(std::move(spanPackets));
					packetsToRead.clear();
				}

				packetsToRead.push_back(std::move(recv.m_pPacket));
				totalReadDelay += delay;
				lastRead = seqCurrent;
			}

			if (!packetsToRead.empty())
			{
				eastl::span<std::unique_ptr<CPacket>> spanPackets(packetsToRead.data(), packetsToRead.size());
				m_reader->AddPackets(std::move(spanPackets));
				packetsToRead.clear();
			}

			if (numReads != 0)
			{
				CRY_ASSERT(m_numPacketsInQueue >= numReads);
				m_numPacketsInQueue -= numReads;

				CStats::CScopedStatsWriter statsScope = m_stats->StatsWriterScope();
				statsScope.m_tlsScope.m_pStats->m_gauges[EGaugeStats::ReceiverPacketsInQueue] -= numReads;
				statsScope.m_connectionScope.m_pStats->m_gauges[EGaugeStats::ReceiverPacketsInQueue] -= numReads;
				statsScope.m_stats->m_gaugeValues[EGaugeStats::ReceiverPacketsInQueue] -= numReads;

				const uint32_t numGoodputPackets = numReads - numResendPackets;
				statsScope.m_tlsScope.m_pStats->m_counters[ECounterStats::ReceiverGoodputPackets] += numGoodputPackets;
				statsScope.m_connectionScope.m_pStats->m_counters[ECounterStats::ReceiverGoodputPackets] += numGoodputPackets;

				statsScope.m_tlsScope.m_pStats->m_counters[ECounterStats::ReceiverResendPackets] += numResendPackets;
				statsScope.m_connectionScope.m_pStats->m_counters[ECounterStats::ReceiverResendPackets] += numResendPackets;

				statsScope.m_tlsScope.m_pStats->m_counters[ECounterStats::ReceiverMissingPackets] += numSkippedGaps;
				statsScope.m_connectionScope.m_pStats->m_counters[ECounterStats::ReceiverMissingPackets] += numSkippedGaps;

				statsScope.m_tlsScope.m_pStats->m_timings[ETimingStats::ReceiverDelayRead].m_count += numReads;
				statsScope.m_tlsScope.m_pStats->m_timings[ETimingStats::ReceiverDelayRead].m_total += totalReadDelay;
				statsScope.m_connectionScope.m_pStats->m_timings[ETimingStats::ReceiverDelayRead].m_count += numReads;
				statsScope.m_connectionScope.m_pStats->m_timings[ETimingStats::ReceiverDelayRead].m_total += totalReadDelay;
				statsScope.m_tlsScope.m_addToDirty = true;
			}

			m_seqConsumed = lastRead;
			if (m_seqBlocking < m_seqConsumed)
			{
				m_seqBlocking = m_seqConsumed;
			}
		}

		bool CReceiver::SendAcks(CNetChannel& channel)
		{
			CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

			const CTimeValue now = gEnv->pTimer->GetAsyncTime();
			CryAutoLock<CIGCriticalSection> lock(m_lock, CIG_FUNCTION_NAME, true);

			CRY_ASSERT(m_packets.empty() || m_packets.front().m_sequence == m_seqBegin);
			CRY_ASSERT(m_seqBegin <= m_seqConsumed + 1);
			CRY_ASSERT(m_seqConsumed <= m_seqBlocking);
			CRY_ASSERT(m_seqBlocking <= m_seqBegin + static_cast<uint32_t>(m_packets.size()));

			if ((now - m_timeLastAckSent).GetMilliSecondsAsInt64() >= static_cast<int64_t>(m_config->ack_max_since_last.GetValue()))
			{
				m_bForceSendAck = true;
			}

			if (!m_bForceSendAck)
			{
				return true;
			}

			uint32_t numAckPacketsSent = 0;
			uint64_t totalAckBytesSent = 0;
			uint32_t numAcksSentTotal = 0;
			uint32_t numNacksSentTotal = 0;

			CPacket ackPacket(EPacketType::ReplicationAck);
			CBitStream& stream = ackPacket.GetStream();
			CSerializedStreamWriter writer(stream);

			SAckHeader ackHeader;
			ackHeader.m_seqLastRead = 0;
			ackHeader.m_sequenceBase = 0;
			ackHeader.m_numAcksAndNacks = 0;
			SSerializedMetaData<SAckHeader>::VisitStruct(writer, ackHeader);

			const size_t remainingBits = stream.GetBufferBits() - stream.GetBitPos();
			const size_t maxAckBits = std::max<size_t>(
				2,
				std::min<size_t>(static_cast<size_t>(m_config->max_ack_bits_per_packet.GetValue()), remainingBits));
			const uint32_t maxAckPackets = std::max<uint32_t>(1u, static_cast<uint32_t>(m_config->max_ack_packets.GetValue()));

			uint16_t numAcksInPacket = 0;
			uint16_t numNacksInPacket = 0;
			size_t bitsWritten = 0;

			for (const SRecvPacket& packet : m_packets)
			{
				CRY_ASSERT(packet.m_sequence == m_seqBegin + numAcksSentTotal + numAcksInPacket + numNacksSentTotal + numNacksInPacket);

				const bool received = packet.m_received != 0;
				stream.WriteBit(received);
				if (received)
				{
					stream.WriteBit(packet.m_resend != 0);
					++numAcksInPacket;
					bitsWritten += 2;
				}
				else
				{
					++numNacksInPacket;
					++bitsWritten;
				}

				if (bitsWritten + 2 >= maxAckBits)
				{
					const size_t endBitPos = stream.GetBitPos();
					stream.SetBitPos(0);
					ackHeader.m_seqLastRead = m_seqConsumed;
					ackHeader.m_sequenceBase = m_seqBegin + numAcksSentTotal + numNacksSentTotal;
					ackHeader.m_numAcksAndNacks = numAcksInPacket + numNacksInPacket;
					SSerializedMetaData<SAckHeader>::VisitStruct(writer, ackHeader);
					stream.SetBitPos(endBitPos);

					if (channel.SendEncrypted(ackPacket) != ESocketResult::eSR_Ok)
					{
						break;
					}

					++numAckPacketsSent;
					numAcksSentTotal += numAcksInPacket;
					numNacksSentTotal += numNacksInPacket;
					totalAckBytesSent += ackPacket.GetSendInfo().m_numBytes;
					numAcksInPacket = 0;
					numNacksInPacket = 0;
					bitsWritten = 0;

					if (numAckPacketsSent >= maxAckPackets)
					{
						break;
					}

					ackPacket.ResetForSend(ackPacket.GetFrameType());
					ackHeader.m_seqLastRead = 0;
					ackHeader.m_sequenceBase = 0;
					ackHeader.m_numAcksAndNacks = 0;
					SSerializedMetaData<SAckHeader>::VisitStruct(writer, ackHeader);
				}
			}

			if (numAcksInPacket + numNacksInPacket > 0)
			{
				CRY_ASSERT(numAckPacketsSent < maxAckPackets);

				const size_t endBitPos = stream.GetBitPos();
				stream.SetBitPos(0);
				ackHeader.m_seqLastRead = m_seqConsumed;
				ackHeader.m_sequenceBase = m_seqBegin + numAcksSentTotal + numNacksSentTotal;
				ackHeader.m_numAcksAndNacks = numAcksInPacket + numNacksInPacket;
				SSerializedMetaData<SAckHeader>::VisitStruct(writer, ackHeader);
				stream.SetBitPos(endBitPos);

				if (channel.SendEncrypted(ackPacket) == ESocketResult::eSR_Ok)
				{
					++numAckPacketsSent;
					numAcksSentTotal += numAcksInPacket;
					numNacksSentTotal += numNacksInPacket;
					totalAckBytesSent += ackPacket.GetSendInfo().m_numBytes;
				}
			}

			if (m_packets.empty())
			{
				CRY_ASSERT(numAckPacketsSent == 0);

				stream.SetBitPos(0);
				ackHeader.m_seqLastRead = m_seqConsumed;
				ackHeader.m_sequenceBase = m_seqConsumed + 1;
				ackHeader.m_numAcksAndNacks = 1;
				SSerializedMetaData<SAckHeader>::VisitStruct(writer, ackHeader);
				stream.WriteBit(false);

				if (channel.SendEncrypted(ackPacket) == ESocketResult::eSR_Ok)
				{
					numNacksSentTotal = 1;
					numAckPacketsSent = 1;
					totalAckBytesSent = ackPacket.GetSendInfo().m_numBytes;
				}
			}

			totalAckBytesSent += 94ull * numAckPacketsSent;

			{
				CStats::CScopedStatsWriter statsScope = m_stats->StatsWriterScope();
				statsScope.m_tlsScope.m_pStats->m_counters[ECounterStats::ReceiverNewPackets] += m_numNewPacketsSinceLastAckSent;
				statsScope.m_connectionScope.m_pStats->m_counters[ECounterStats::ReceiverNewPackets] += m_numNewPacketsSinceLastAckSent;

				statsScope.m_tlsScope.m_pStats->m_counters[ECounterStats::ReceiverDuplicatePackets] += m_numDuplicatesSinceLastAckSent;
				statsScope.m_connectionScope.m_pStats->m_counters[ECounterStats::ReceiverDuplicatePackets] += m_numDuplicatesSinceLastAckSent;

				statsScope.m_tlsScope.m_pStats->m_counters[ECounterStats::ReceiverTooLatePackets] += m_numTooLateSinceLastAckSent;
				statsScope.m_connectionScope.m_pStats->m_counters[ECounterStats::ReceiverTooLatePackets] += m_numTooLateSinceLastAckSent;

				statsScope.m_tlsScope.m_pStats->m_counters[ECounterStats::ReceiverTooFarAheadPackets] += m_numTooFarAheadSinceLastAckSent;
				statsScope.m_connectionScope.m_pStats->m_counters[ECounterStats::ReceiverTooFarAheadPackets] += m_numTooFarAheadSinceLastAckSent;

				statsScope.m_tlsScope.m_pStats->m_counters[ECounterStats::ReceiverAcksSent] += numAcksSentTotal;
				statsScope.m_connectionScope.m_pStats->m_counters[ECounterStats::ReceiverAcksSent] += numAcksSentTotal;

				statsScope.m_tlsScope.m_pStats->m_counters[ECounterStats::ReceiverNAcksSent] += numNacksSentTotal;
				statsScope.m_connectionScope.m_pStats->m_counters[ECounterStats::ReceiverNAcksSent] += numNacksSentTotal;

				statsScope.m_tlsScope.m_pStats->m_sumAndCountPairs[ESumAndCountStats::ReceiverAckPacketsSent].m_total += totalAckBytesSent;
				statsScope.m_tlsScope.m_pStats->m_sumAndCountPairs[ESumAndCountStats::ReceiverAckPacketsSent].m_count += numAckPacketsSent;
				statsScope.m_connectionScope.m_pStats->m_sumAndCountPairs[ESumAndCountStats::ReceiverAckPacketsSent].m_total += totalAckBytesSent;
				statsScope.m_connectionScope.m_pStats->m_sumAndCountPairs[ESumAndCountStats::ReceiverAckPacketsSent].m_count += numAckPacketsSent;

				const CTimeValue elapsedSinceLastAck = now - m_timeLastAckSent;
				++statsScope.m_tlsScope.m_pStats->m_timings[ETimingStats::ReceiverTimeSinceLastAckSent].m_count;
				statsScope.m_tlsScope.m_pStats->m_timings[ETimingStats::ReceiverTimeSinceLastAckSent].m_total += elapsedSinceLastAck;
				++statsScope.m_connectionScope.m_pStats->m_timings[ETimingStats::ReceiverTimeSinceLastAckSent].m_count;
				statsScope.m_connectionScope.m_pStats->m_timings[ETimingStats::ReceiverTimeSinceLastAckSent].m_total += elapsedSinceLastAck;

				statsScope.m_tlsScope.m_addToDirty = true;
			}

			CIG_PROFILE_TAG("Sent: ", numAckPacketsSent);
			CIG_PROFILE_TAG("Acks: ", numAcksSentTotal);
			CIG_PROFILE_TAG("NAcks: ", numNacksSentTotal);

			m_numNewPacketsSinceLastAckSent = 0;
			m_numDuplicatesSinceLastAckSent = 0;
			m_numTooLateSinceLastAckSent = 0;
			m_numTooFarAheadSinceLastAckSent = 0;

			if (numAckPacketsSent > 0)
			{
				m_timeLastAckSent = now;
				if (numAcksSentTotal + numNacksSentTotal >= m_packets.size())
				{
					m_bForceSendAck = false;
				}
			}

			return !m_bForceSendAck;
		}
	}
}
