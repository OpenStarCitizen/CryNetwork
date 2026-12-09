#include "StdAfx.h"
#include "Sender.h"

#include <algorithm>
#include <cfloat>
#include <utility>

#include "DeliveryNotifier.h"
#include "Stats.h"
#include "CigAssert.h"
#include "CigTrace/CigTrace.h"
#include "Gateway/NetChannel.h"
#include "Profiling/CigProfile.h"
#include "Serialized/SerializedStream.h"

SRMQSenderConfig::SRMQSenderConfig(StartupConfig::IConfigManager* pManager)
	: StartupConfig::IConfig(pManager, "net_rmq", "sender", "RMQ Packet Sender Configuration")
	, max_resends_per_update(this, "max_resends_per_update", "", 0x7FFFFFFF)
	, max_sends_per_update(this, "max_sends_per_update", "", 0x7FFFFFFF)
	, drop_unsent_unreliable_round_trips(this, "drop_unsent_unreliable_round_trips", "", 4.0f)
	, drop_unsent_unreliable_min_time(this, "drop_unsent_unreliable_min_time", "", 2.0f)
	, all_fragments_reliable(this, "all_fragments_reliable", "", true)
	, max_reliable_retries(this, "max_reliable_retries", "", 10000000)
	, round_trip_weight(this, "round_trip_weight", "", 0.125f)
	, resend_initial(this, "resend_initial", "", 0.2f)
	, resend_offset(this, "resend_offset", "", 0.002f)
	, resend_min(this, "resend_min", "", 0.01f)
	, retransmission_offset(this, "retransmission_offset", "", 0.1f)
	, retransmission_backoff(this, "retransmission_backoff", "", 2.0f)
	, retransmission_min(this, "retransmission_min", "", 1.0f)
	, retransmission_max(this, "retransmission_max", "", 10.0f)
	, compress_internal(this, "compress_internal", "", false)
{
}

static StartupConfig::SAutoRegisterConfig<SRMQSenderConfig> g_AutoRegConfigSRMQSenderConfig;

namespace cig
{
	namespace rmq
	{
		namespace
		{
			uint32_t GetPacketSendBytes(const std::unique_ptr<CPacket>& pPacket)
			{
				return pPacket != nullptr ? static_cast<uint32_t>(pPacket->GetSendInfo().m_numBytes + 94) : 0u;
			}
		}

		void CSender::CRetransmitTimer::RestartTimeout(CTimeValue now, const SRMQSenderConfig& config)
		{
			m_retransmissionDelaySeconds = std::max(m_retransmissionDelaySeconds, config.retransmission_min.GetValue());
			if (m_resendDelaySeconds <= 0.0f)
			{
				m_resendDelaySeconds = config.resend_initial.GetValue();
			}
			m_timeout = now + CTimeValue::FromSeconds(static_cast<double>(m_retransmissionDelaySeconds));
			m_running = true;
		}

		CSender::CSender(const SConnectionInfo& connectionInfo, CStats& stats, CDeliveryNotifier& deliveryNotifier)
			: m_config(&ICigStartupConfig::GetConfig<SRMQSenderConfig>())
			, m_connectionInfo(&connectionInfo)
			, m_stats(&stats)
			, m_deliveryNotifier(&deliveryNotifier)
			, m_trafficShaper(connectionInfo)
		{
			m_retransmitTimer.m_retransmissionDelaySeconds = m_config->retransmission_min.GetValue();
			m_retransmitTimer.m_resendDelaySeconds = m_config->resend_initial.GetValue();
		}

		CSender::~CSender() = default;

		ESendResult CSender::AddPackets(bool reliable, bool isFragmented, eastl::span<SAddPacket>&& packets)
		{
			CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

			if (packets.empty())
			{
				return m_lastSendResult;
			}

			if (isFragmented && m_config->all_fragments_reliable.GetValue())
			{
				reliable = true;
			}

			const CTimeValue now = gEnv->pTimer->GetAsyncTime();
			CryAutoLock<CIGCriticalSection> lock(m_lock, CIG_FUNCTION_NAME, true);

			uint32_t addedBytes = 0;
			const uint32_t addedPackets = static_cast<uint32_t>(packets.size());

			for (SAddPacket& addPacket : packets)
			{
				CRY_ASSERT(addPacket.m_pPacket != nullptr);
				const uint32_t packetBytes = GetPacketSendBytes(addPacket.m_pPacket);
				addedBytes += packetBytes;

				SUnsentPacket unsent;
				unsent.m_deliveryCallbacks = std::move(addPacket.m_deliveryCallbacks);
				unsent.m_pPacket = std::move(addPacket.m_pPacket);
				unsent.m_timestamp = now;
				unsent.m_beforeSendBytes = packetBytes;
				unsent.m_reliable = reliable;
				m_unsentPackets.push_back(std::move(unsent));
			}

			m_backlogBytes += addedBytes;

			{
				CStats::CScopedStatsWriter statsScope = m_stats->StatsWriterScope();
				statsScope.m_tlsScope.m_pStats->m_gauges[EGaugeStats::SenderBacklogQueuePackets] += addedPackets;
				statsScope.m_connectionScope.m_pStats->m_gauges[EGaugeStats::SenderBacklogQueuePackets] += addedPackets;
				statsScope.m_stats->m_gaugeValues[EGaugeStats::SenderBacklogQueuePackets] += addedPackets;

				statsScope.m_tlsScope.m_pStats->m_gauges[EGaugeStats::SenderBacklogQueueBytes] += addedBytes;
				statsScope.m_connectionScope.m_pStats->m_gauges[EGaugeStats::SenderBacklogQueueBytes] += addedBytes;
				statsScope.m_stats->m_gaugeValues[EGaugeStats::SenderBacklogQueueBytes] += addedBytes;
				statsScope.m_tlsScope.m_addToDirty = true;
			}

			return m_lastSendResult;
		}

		CigOptionalErrorResult<SDisconnectionInfo> CSender::PollRetransmissionTimeout()
		{
			CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

			const CTimeValue now = gEnv->pTimer->GetAsyncTime();
			if (!m_retransmitTimer.m_running || now < m_retransmitTimer.m_timeout)
			{
				return CigOptionalErrorResult<SDisconnectionInfo>::Success();
			}

			CRY_ASSERT(m_seqFirstUnsent >= m_seqLeastUnacked);
			const uint32_t totalInflightPackets =
				m_trafficShaper.m_inflight.m_numReliablePackets + m_trafficShaper.m_inflight.m_numUnreliablePackets;
			if (m_seqFirstUnsent == m_seqLeastUnacked || totalInflightPackets == 0)
			{
				m_retransmitTimer.m_running = false;
				return CigOptionalErrorResult<SDisconnectionInfo>::Success();
			}

			const CTimeValue cutoff = now - CTimeValue::FromSeconds(static_cast<double>(m_retransmitTimer.m_retransmissionDelaySeconds));

			SAckScratch scratch;
			uint32_t numReliableQueuedForResend = 0;
			uint32_t numExpiredUnreliable = 0;
			const size_t sentCount = m_sentPackets.size();

			for (size_t index = 0; index < sentCount; ++index)
			{
				SSentPacket& sentPacket = m_sentPackets[index];
				if (cutoff < sentPacket.m_timestampFirstSend)
				{
					break;
				}

				if (sentPacket.m_timestampLastSend <= cutoff && sentPacket.m_pPacket != nullptr && sentPacket.m_inResendQueue == 0)
				{
					if (sentPacket.m_reliable != 0)
					{
						CigOptionalErrorResult<SDisconnectionInfo> resendResult = AddResendPacket(static_cast<uint32_t>(index));
						if (!resendResult)
						{
							return resendResult;
						}
						++numReliableQueuedForResend;
					}
					else
					{
						OnPacketDeliveredOrExpired(now, false, false, sentPacket, scratch);
						++numExpiredUnreliable;
					}
				}
			}

			const uint32_t totalTimedOut = numReliableQueuedForResend + numExpiredUnreliable;
			if (totalTimedOut != 0)
			{
				const uint64_t inflightBytes =
					m_trafficShaper.m_inflight.m_numReliableBytes + m_trafficShaper.m_inflight.m_numUnreliableBytes;
				const uint32_t inflightPackets =
					m_trafficShaper.m_inflight.m_numReliablePackets + m_trafficShaper.m_inflight.m_numUnreliablePackets;

				CIG_LOG_NOTICE(
					"RMQ Retransmission Timeout",
					"Dropped $$ unreliable packets and queued $$ reliable packets for resend after timeout of $$ seconds - backlogBytes=$$ inflightBytes=$$ inflightPackets=$$ localHost=$$ remoteHost=$$ connection={$$, $$} session=$$ node_id=$$ playerGEID=$$",
					numExpiredUnreliable,
					numReliableQueuedForResend,
					m_retransmitTimer.m_retransmissionDelaySeconds,
					m_backlogBytes,
					inflightBytes,
					inflightPackets,
					GetHostTypeAsString(m_connectionInfo->m_localHostType),
					GetHostTypeAsString(m_connectionInfo->m_remoteHostType),
					m_connectionInfo->m_connectionId.m_type,
					m_connectionInfo->m_connectionId.m_index,
					m_connectionInfo->m_sessionGuid.c_str(),
					m_connectionInfo->m_remoteNetworkNodeId,
					m_connectionInfo->m_playerGEID);

				m_retransmitTimer.m_retransmissionDelaySeconds = std::min(
					m_config->retransmission_max.GetValue(),
					m_config->retransmission_backoff.GetValue() * m_retransmitTimer.m_retransmissionDelaySeconds);
				m_retransmitTimer.m_timeout = now + CTimeValue::FromSeconds(static_cast<double>(m_retransmitTimer.m_retransmissionDelaySeconds));
			}
			else
			{
				const uint32_t remainingInflight =
					m_trafficShaper.m_inflight.m_numReliablePackets + m_trafficShaper.m_inflight.m_numUnreliablePackets;
				if (remainingInflight != 0)
				{
					m_retransmitTimer.RestartTimeout(now, *m_config);
				}
				else
				{
					m_retransmitTimer.m_running = false;
				}
			}

			if (scratch.m_inflight.m_expiredPackets != 0)
			{
				CStats::CScopedStatsWriter statsScope = m_stats->StatsWriterScope();
				statsScope.m_tlsScope.m_pStats->m_gauges[EGaugeStats::SenderSendQueuePackets] -= scratch.m_inflight.m_expiredPackets;
				statsScope.m_connectionScope.m_pStats->m_gauges[EGaugeStats::SenderSendQueuePackets] -= scratch.m_inflight.m_expiredPackets;
				statsScope.m_stats->m_gaugeValues[EGaugeStats::SenderSendQueuePackets] -= scratch.m_inflight.m_expiredPackets;

				statsScope.m_tlsScope.m_pStats->m_gauges[EGaugeStats::SenderSendQueueBytes] -= scratch.m_inflight.m_expiredBytes;
				statsScope.m_connectionScope.m_pStats->m_gauges[EGaugeStats::SenderSendQueueBytes] -= scratch.m_inflight.m_expiredBytes;
				statsScope.m_stats->m_gaugeValues[EGaugeStats::SenderSendQueueBytes] -= scratch.m_inflight.m_expiredBytes;

				statsScope.m_tlsScope.m_pStats->m_counters[ECounterStats::SenderPacketsNAckedExpired] += scratch.m_inflight.m_expiredPackets;
				statsScope.m_connectionScope.m_pStats->m_counters[ECounterStats::SenderPacketsNAckedExpired] += scratch.m_inflight.m_expiredPackets;

				statsScope.m_tlsScope.m_pStats->m_timings[ETimingStats::SenderSendQueueExpiryDelay].m_count += scratch.m_inflight.m_expiredPackets;
				statsScope.m_tlsScope.m_pStats->m_timings[ETimingStats::SenderSendQueueExpiryDelay].m_total += scratch.m_inflight.m_totalExpiryDelay;
				statsScope.m_connectionScope.m_pStats->m_timings[ETimingStats::SenderSendQueueExpiryDelay].m_count += scratch.m_inflight.m_expiredPackets;
				statsScope.m_connectionScope.m_pStats->m_timings[ETimingStats::SenderSendQueueExpiryDelay].m_total += scratch.m_inflight.m_totalExpiryDelay;
				statsScope.m_tlsScope.m_addToDirty = true;
			}

			return CigOptionalErrorResult<SDisconnectionInfo>::Success();
		}

		CigOptionalErrorResult<SDisconnectionInfo> CSender::AddResendPacket(uint32_t packetIndex)
		{
			if (packetIndex >= m_sentPackets.size())
			{
				return CigOptionalErrorResult<SDisconnectionInfo>::Success();
			}

			SSentPacket& sentPacket = m_sentPackets[packetIndex];
			if (sentPacket.m_pPacket == nullptr || sentPacket.m_reliable == 0 || sentPacket.m_inResendQueue != 0)
			{
				return CigOptionalErrorResult<SDisconnectionInfo>::Success();
			}

			if (sentPacket.m_numRetries >= static_cast<uint32_t>(m_config->max_reliable_retries.GetValue()))
			{
				return SDisconnectionInfo(
					30019,
					"Reliable packet failed to deliver after %u retries",
					sentPacket.m_numRetries);
			}

			m_pendingResends.push_back(m_seqLeastUnacked + packetIndex);
			sentPacket.m_inResendQueue = 1;
			return CigOptionalErrorResult<SDisconnectionInfo>::Success();
		}

		bool CSender::SendResendPackets(CNetChannel& channel)
		{
			CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

			const CTimeValue now = gEnv->pTimer->GetAsyncTime();
			const uint32_t maxResends = static_cast<uint32_t>(m_config->max_resends_per_update.GetValue());
			const int rateLimitMode = m_trafficShaper.m_config->rate_limit_mode.GetValue();

			uint32_t numResent = 0;
			uint64_t resentBytes = 0;
			CTimeValue totalResendDelay;

			while (!m_pendingResends.empty() && numResent < maxResends)
			{
				const CSequenceNumber<uint32_t> seqToResend = m_pendingResends.front();
				const int32_t index = static_cast<int32_t>(seqToResend - m_seqLeastUnacked);
				if (index < 0 || static_cast<size_t>(index) >= m_sentPackets.size())
				{
					m_pendingResends.pop_front();
					continue;
				}

				SSentPacket& sentPacket = m_sentPackets[static_cast<size_t>(index)];
				if (sentPacket.m_pPacket == nullptr)
				{
					m_pendingResends.pop_front();
					continue;
				}

				if ((rateLimitMode == 1 || rateLimitMode == 3) && m_trafficShaper.m_rateAllowance <= 0.0)
				{
					break;
				}

				sentPacket.m_pPacket->GetHeader().m_flags |= static_cast<uint8_t>(EPacketUserFlags::Resend << 3);
				if (channel.Send(*sentPacket.m_pPacket) != ESocketResult::eSR_Ok)
				{
					break;
				}

				const uint32_t packetBytes = GetPacketSendBytes(sentPacket.m_pPacket);
				m_trafficShaper.m_rateAllowance -= static_cast<double>(packetBytes);

				++sentPacket.m_numRetries;
				sentPacket.m_inResendQueue = 0;
				totalResendDelay += now - sentPacket.m_timestampLastSend;
				sentPacket.m_timestampLastSend = now;
				m_pendingResends.pop_front();

				++numResent;
				resentBytes += packetBytes;
			}

			if (numResent != 0)
			{
				CStats::CScopedStatsWriter statsScope = m_stats->StatsWriterScope();
				statsScope.m_tlsScope.m_pStats->m_sumAndCountPairs[ESumAndCountStats::SenderResentPackets].m_count += numResent;
				statsScope.m_tlsScope.m_pStats->m_sumAndCountPairs[ESumAndCountStats::SenderResentPackets].m_total += resentBytes;
				statsScope.m_connectionScope.m_pStats->m_sumAndCountPairs[ESumAndCountStats::SenderResentPackets].m_count += numResent;
				statsScope.m_connectionScope.m_pStats->m_sumAndCountPairs[ESumAndCountStats::SenderResentPackets].m_total += resentBytes;

				statsScope.m_tlsScope.m_pStats->m_timings[ETimingStats::SenderResendDelay].m_count += numResent;
				statsScope.m_tlsScope.m_pStats->m_timings[ETimingStats::SenderResendDelay].m_total += totalResendDelay;
				statsScope.m_connectionScope.m_pStats->m_timings[ETimingStats::SenderResendDelay].m_count += numResent;
				statsScope.m_connectionScope.m_pStats->m_timings[ETimingStats::SenderResendDelay].m_total += totalResendDelay;
				statsScope.m_tlsScope.m_addToDirty = true;
			}

			CIG_PROFILE_TAG("Sent: ", numResent);
			CIG_PROFILE_TAG("Queued: ", static_cast<uint32_t>(m_pendingResends.size()));
			return numResent != 0;
		}

		bool CSender::SendUnsentPackets(CNetChannel& channel)
		{
			CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

			const CTimeValue now = gEnv->pTimer->GetAsyncTime();
			const float maxUnreliableAgeSeconds = std::max(
				m_config->drop_unsent_unreliable_round_trips.GetValue() * m_retransmitTimer.m_filteredMaxRoundTripSeconds,
				m_config->drop_unsent_unreliable_min_time.GetValue());
			const CTimeValue unreliableCutoff = now - CTimeValue::FromSeconds(static_cast<double>(maxUnreliableAgeSeconds));

			const uint32_t maxSends = static_cast<uint32_t>(m_config->max_sends_per_update.GetValue());
			const int rateLimitMode = m_trafficShaper.m_config->rate_limit_mode.GetValue();

			uint32_t numDroppedPackets = 0;
			uint32_t numDroppedBytes = 0;
			uint32_t numSentReliablePackets = 0;
			uint64_t numSentReliableBytes = 0;
			uint32_t numSentUnreliablePackets = 0;
			uint64_t numSentUnreliableBytes = 0;
			CTimeValue totalBacklogDelay;
			uint32_t numSentTotal = 0;

			while (!m_unsentPackets.empty() && numSentTotal < maxSends)
			{
				SUnsentPacket& frontUnsent = m_unsentPackets.front();
				if (!frontUnsent.m_reliable && frontUnsent.m_timestamp < unreliableCutoff)
				{
					CRY_ASSERT(m_backlogBytes >= frontUnsent.m_beforeSendBytes);
					m_backlogBytes -= frontUnsent.m_beforeSendBytes;
					++numDroppedPackets;
					numDroppedBytes += frontUnsent.m_beforeSendBytes;

					m_deliveryNotifier->AddPacketDelivery(false, std::move(frontUnsent.m_deliveryCallbacks));
					m_unsentPackets.pop_front();
					continue;
				}

				if (m_sentPackets.size() >= 0x7FFFFFFF)
				{
					break;
				}

				bool canSend = true;
				switch (rateLimitMode)
				{
				case 1:
					canSend = m_trafficShaper.m_rateAllowance > 0.0;
					break;
				case 2:
					canSend = m_trafficShaper.m_inflightAllowance > 0;
					break;
				case 3:
					canSend = m_trafficShaper.m_rateAllowance > 0.0 && m_trafficShaper.m_inflightAllowance > 0;
					break;
				default:
					break;
				}

				if (!canSend)
				{
					break;
				}

				std::unique_ptr<CPacket>& packet = frontUnsent.m_pPacket;
				if ((packet->GetHeader().m_flags & 7u) == 0)
				{
					CBitStream& stream = packet->GetStream();
					const size_t savedBitPos = stream.GetBitPos();
					stream.SetBitPos(0);

					SPayloadHeader payloadHeader;
					payloadHeader.m_seqLeastUnacked = m_seqLeastUnacked;
					payloadHeader.m_sequence = m_seqFirstUnsent;
					payloadHeader.m_precededBy = m_seqLastReliableSent;

					CSerializedStreamWriter writer(stream);
					SSerializedMetaData<SPayloadHeader>::VisitStruct(writer, payloadHeader);
					stream.SetBitPos(savedBitPos);
				}

				const ESocketResult socketResult =
					(m_config->compress_internal.GetValue()
						|| m_connectionInfo->m_localHostType == EHostType::GameClient
						|| m_connectionInfo->m_remoteHostType == EHostType::GameClient)
					? channel.SendCompressedAndEncrypted(*packet)
					: channel.SendEncrypted(*packet);

				if (socketResult != ESocketResult::eSR_Ok)
				{
					break;
				}

				const uint32_t afterSendBytes = GetPacketSendBytes(packet);
				CRY_ASSERT(m_backlogBytes >= frontUnsent.m_beforeSendBytes);
				m_backlogBytes -= frontUnsent.m_beforeSendBytes;
				totalBacklogDelay += now - frontUnsent.m_timestamp;

				const bool wasInflightEmpty =
					(m_trafficShaper.m_inflight.m_numReliablePackets + m_trafficShaper.m_inflight.m_numUnreliablePackets) == 0;

				const bool isReliable = frontUnsent.m_reliable;
				if (isReliable)
				{
					++m_trafficShaper.m_inflight.m_numReliablePackets;
					m_trafficShaper.m_inflight.m_numReliableBytes += afterSendBytes;
					m_seqLastReliableSent = m_seqFirstUnsent;
					++numSentReliablePackets;
					numSentReliableBytes += afterSendBytes;
				}
				else
				{
					++m_trafficShaper.m_inflight.m_numUnreliablePackets;
					m_trafficShaper.m_inflight.m_numUnreliableBytes += afterSendBytes;
					++numSentUnreliablePackets;
					numSentUnreliableBytes += afterSendBytes;
				}

				m_trafficShaper.m_rateAllowance -= static_cast<double>(afterSendBytes);
				m_trafficShaper.m_inflightAllowance -= static_cast<int64_t>(afterSendBytes);

				SSentPacket sent;
				sent.m_deliveryCallbacks = std::move(frontUnsent.m_deliveryCallbacks);
				sent.m_pPacket = std::move(frontUnsent.m_pPacket);
				sent.m_trafficMemento.m_lastDeliveryTimeAtSend = m_trafficShaper.m_goodput.m_lastDeliveryTime;
				sent.m_trafficMemento.m_deliveredBytesAtSend = m_trafficShaper.m_goodput.m_deliveredBytes;
				sent.m_trafficMemento.m_packetBytes = afterSendBytes;
				sent.m_trafficMemento.m_applicationRateLimited = m_trafficShaper.m_applicationLimitedUntil > 0;
				sent.m_timestampFirstSend = now;
				sent.m_timestampLastSend = now;
				sent.m_numRetries = 0;
				sent.m_inResendQueue = 0;
				sent.m_reliable = isReliable ? 1 : 0;
				sent.m_ackedGoodput = 0;
				m_sentPackets.push_back(std::move(sent));

				if (wasInflightEmpty)
				{
					m_retransmitTimer.RestartTimeout(now, *m_config);
				}

				++m_seqFirstUnsent;
				++numSentTotal;
				m_unsentPackets.pop_front();
			}

			if (numDroppedPackets != 0 || numSentTotal != 0)
			{
				CStats::CScopedStatsWriter statsScope = m_stats->StatsWriterScope();
				const uint32_t removedFromBacklogPackets = numDroppedPackets + numSentTotal;
				const uint32_t removedFromBacklogBytes = numDroppedBytes;

				statsScope.m_tlsScope.m_pStats->m_gauges[EGaugeStats::SenderBacklogQueuePackets] -= removedFromBacklogPackets;
				statsScope.m_connectionScope.m_pStats->m_gauges[EGaugeStats::SenderBacklogQueuePackets] -= removedFromBacklogPackets;
				statsScope.m_stats->m_gaugeValues[EGaugeStats::SenderBacklogQueuePackets] -= removedFromBacklogPackets;

				const int64_t backlogDeltaBytes =
					static_cast<int64_t>(m_backlogBytes) - statsScope.m_stats->m_gaugeValues[EGaugeStats::SenderBacklogQueueBytes];
				statsScope.m_tlsScope.m_pStats->m_gauges[EGaugeStats::SenderBacklogQueueBytes] += backlogDeltaBytes;
				statsScope.m_connectionScope.m_pStats->m_gauges[EGaugeStats::SenderBacklogQueueBytes] += backlogDeltaBytes;
				statsScope.m_stats->m_gaugeValues[EGaugeStats::SenderBacklogQueueBytes] = static_cast<int64_t>(m_backlogBytes);

				if (numDroppedPackets != 0)
				{
					statsScope.m_tlsScope.m_pStats->m_counters[ECounterStats::SenderBacklogQueueDroppedPackets] += numDroppedPackets;
					statsScope.m_connectionScope.m_pStats->m_counters[ECounterStats::SenderBacklogQueueDroppedPackets] += numDroppedPackets;
					(void)removedFromBacklogBytes;
				}

				if (numSentTotal != 0)
				{
					const uint64_t sentTotalBytes = numSentReliableBytes + numSentUnreliableBytes;
					statsScope.m_tlsScope.m_pStats->m_gauges[EGaugeStats::SenderSendQueuePackets] += numSentTotal;
					statsScope.m_connectionScope.m_pStats->m_gauges[EGaugeStats::SenderSendQueuePackets] += numSentTotal;
					statsScope.m_stats->m_gaugeValues[EGaugeStats::SenderSendQueuePackets] += numSentTotal;

					statsScope.m_tlsScope.m_pStats->m_gauges[EGaugeStats::SenderSendQueueBytes] += sentTotalBytes;
					statsScope.m_connectionScope.m_pStats->m_gauges[EGaugeStats::SenderSendQueueBytes] += sentTotalBytes;
					statsScope.m_stats->m_gaugeValues[EGaugeStats::SenderSendQueueBytes] += sentTotalBytes;

					statsScope.m_tlsScope.m_pStats->m_sumAndCountPairs[ESumAndCountStats::SenderReliablePackets].m_count += numSentReliablePackets;
					statsScope.m_tlsScope.m_pStats->m_sumAndCountPairs[ESumAndCountStats::SenderReliablePackets].m_total += numSentReliableBytes;
					statsScope.m_connectionScope.m_pStats->m_sumAndCountPairs[ESumAndCountStats::SenderReliablePackets].m_count += numSentReliablePackets;
					statsScope.m_connectionScope.m_pStats->m_sumAndCountPairs[ESumAndCountStats::SenderReliablePackets].m_total += numSentReliableBytes;

					statsScope.m_tlsScope.m_pStats->m_sumAndCountPairs[ESumAndCountStats::SenderUnreliablePackets].m_count += numSentUnreliablePackets;
					statsScope.m_tlsScope.m_pStats->m_sumAndCountPairs[ESumAndCountStats::SenderUnreliablePackets].m_total += numSentUnreliableBytes;
					statsScope.m_connectionScope.m_pStats->m_sumAndCountPairs[ESumAndCountStats::SenderUnreliablePackets].m_count += numSentUnreliablePackets;
					statsScope.m_connectionScope.m_pStats->m_sumAndCountPairs[ESumAndCountStats::SenderUnreliablePackets].m_total += numSentUnreliableBytes;

					statsScope.m_tlsScope.m_pStats->m_timings[ETimingStats::SenderBacklogQueueDelay].m_count += numSentTotal;
					statsScope.m_tlsScope.m_pStats->m_timings[ETimingStats::SenderBacklogQueueDelay].m_total += totalBacklogDelay;
					statsScope.m_connectionScope.m_pStats->m_timings[ETimingStats::SenderBacklogQueueDelay].m_count += numSentTotal;
					statsScope.m_connectionScope.m_pStats->m_timings[ETimingStats::SenderBacklogQueueDelay].m_total += totalBacklogDelay;
				}

				statsScope.m_tlsScope.m_addToDirty = true;
			}

			CIG_PROFILE_TAG("Reliable: ", numSentReliablePackets);
			CIG_PROFILE_TAG("Unreliable: ", numSentUnreliablePackets);
			CIG_PROFILE_TAG("Queued: ", static_cast<uint32_t>(m_unsentPackets.size()));
			return numSentTotal != 0;
		}

		TSendPacketsResult CSender::SendPackets(CNetChannel& channel)
		{
			CryAutoLock<CIGCriticalSection> lock(m_lock, CIG_FUNCTION_NAME, true);

			CigOptionalErrorResult<SDisconnectionInfo> timeoutResult = PollRetransmissionTimeout();
			if (!timeoutResult)
			{
				return timeoutResult.GetError();
			}

			m_trafficShaper.OnSendsBegin(m_backlogBytes);

			const bool sentAnyResends = SendResendPackets(channel);
			const bool sentAnyUnsent = SendUnsentPackets(channel);
			const bool sentAnything = sentAnyResends || sentAnyUnsent;

			if (m_unsentPackets.empty()
				&& m_trafficShaper.m_rateAllowance > 0.0
				&& m_trafficShaper.m_inflightAllowance > 0)
			{
				m_trafficShaper.m_applicationLimitedUntil = static_cast<int64_t>(
					m_trafficShaper.m_inflight.m_numReliableBytes + m_trafficShaper.m_inflight.m_numUnreliableBytes);
			}

			if (sentAnything)
			{
				m_trafficShaper.m_rateAllowanceAtLastSend = std::min(0.0, m_trafficShaper.m_rateAllowance);
				m_trafficShaper.m_lastSendTime = m_trafficShaper.m_lastSendBeginTime;

				const int rateLimitMode = m_trafficShaper.m_config->rate_limit_mode.GetValue();
				if (rateLimitMode != 1 && rateLimitMode != 3)
				{
					m_trafficShaper.m_rateAllowanceAtLastSend = 0.0;
				}
			}

			CTimeValue nextSendTime(INT64_MAX);
			const bool hasPendingWork = !m_pendingResends.empty()
				|| (!m_unsentPackets.empty() && m_trafficShaper.m_inflightAllowance > 0);
			if (hasPendingWork && m_trafficShaper.m_rateAllowanceAtLastSend <= 0.0)
			{
				const double minPacingBytes = static_cast<double>(m_trafficShaper.m_config->send_pacing_min_bytes.GetValue());
				const double maxSendRate = m_trafficShaper.GetMaxSendRate();
				if (minPacingBytes > m_trafficShaper.m_rateAllowanceAtLastSend && maxSendRate > DBL_EPSILON)
				{
					const double delaySeconds = (minPacingBytes - m_trafficShaper.m_rateAllowanceAtLastSend) / maxSendRate;
					nextSendTime = m_trafficShaper.m_lastSendTime + CTimeValue::FromSeconds(delaySeconds);
				}
			}

			const CTimeValue nextRetransmitTime =
				m_retransmitTimer.m_running ? m_retransmitTimer.m_timeout : CTimeValue(INT64_MAX);
			return std::min(nextRetransmitTime, nextSendTime);
		}

		void CSender::OnPacketDeliveredOrExpired(
			CTimeValue now,
			bool delivered,
			bool updateDeliveryRateAndRTT,
			SSentPacket& packet,
			SAckScratch& scratchData)
		{
			CRY_ASSERT(packet.m_trafficMemento.m_packetBytes == GetPacketSendBytes(packet.m_pPacket));

			const CTimeValue elapsed = now - packet.m_timestampFirstSend;

			if (delivered && updateDeliveryRateAndRTT && packet.m_ackedGoodput == 0)
			{
				packet.m_ackedGoodput = 1;
				scratchData.m_deliveredBytes += packet.m_trafficMemento.m_packetBytes;

				const CTimeValue deliveryInterval = now - packet.m_trafficMemento.m_lastDeliveryTimeAtSend;
				if (deliveryInterval > CTimeValue(static_cast<int64_t>(0)))
				{
					const double deliveredDelta =
						static_cast<double>(scratchData.m_deliveredBytes - packet.m_trafficMemento.m_deliveredBytesAtSend);
					const double deliveryRate = deliveredDelta / deliveryInterval.GetSecondsAsDouble();
					if (packet.m_trafficMemento.m_applicationRateLimited)
					{
						scratchData.m_maxDeliveryRateApplicationLimited =
							std::max(scratchData.m_maxDeliveryRateApplicationLimited, deliveryRate);
					}
					else
					{
						scratchData.m_maxDeliveryRateLinkLimited =
							std::max(scratchData.m_maxDeliveryRateLinkLimited, deliveryRate);
					}
				}
				else
				{
					CRY_ASSERT_MESSAGE(false, "deliveryInterval should always be greater than zero");
				}

				if (elapsed >= CTimeValue(static_cast<int64_t>(0)))
				{
					scratchData.m_rtt.m_isValid = true;
					scratchData.m_rtt.m_max = std::max(scratchData.m_rtt.m_max, elapsed);
					scratchData.m_rtt.m_min = std::min(scratchData.m_rtt.m_min, elapsed);
				}
			}

			if (delivered)
			{
				scratchData.m_inflight.m_totalDeliveryDelay += elapsed;
				++scratchData.m_inflight.m_deliveredPackets;
				scratchData.m_inflight.m_deliveredBytes += packet.m_trafficMemento.m_packetBytes;
			}
			else
			{
				scratchData.m_inflight.m_totalExpiryDelay += elapsed;
				++scratchData.m_inflight.m_expiredPackets;
				scratchData.m_inflight.m_expiredBytes += packet.m_trafficMemento.m_packetBytes;
			}

			m_trafficShaper.RemoveInflightPacket(packet.m_trafficMemento.m_packetBytes, packet.m_reliable != 0);
			m_deliveryNotifier->AddPacketDelivery(delivered, std::move(packet.m_deliveryCallbacks));
			packet.m_pPacket.reset();
		}

		CigOptionalErrorResult<SDisconnectionInfo> CSender::OnRecvAck(CTimeValue asyncRecvTime, std::unique_ptr<CPacket>&& packet)
		{
			CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

			if (packet == nullptr)
			{
				return CigOptionalErrorResult<SDisconnectionInfo>::Success();
			}

			SAckHeader ackHeader;
			CBitStream& stream = packet->GetStream();
			{
				CBitStream::CScopedDisableOverflowErrors disableOverflowErrors(stream);
				CSerializedStreamReader reader(stream);
				SSerializedMetaData<SAckHeader>::VisitStruct(reader, ackHeader);

				if (stream.GetOverflowed())
				{
					CRY_ASSERT_MESSAGE(false, "Ack header missing or incomplete");
					return CigOptionalErrorResult<SDisconnectionInfo>::Success();
				}
			}

			CryAutoLock<CIGCriticalSection> lock(m_lock, CIG_FUNCTION_NAME, true);

			SAckScratch scratch;
			scratch.m_deliveredBytes = m_trafficShaper.m_goodput.m_deliveredBytes;
			uint32_t numAcksReceived = 0;
			uint32_t numNacksReceived = 0;
			uint32_t numAckedDelivered = 0;
			uint32_t numNackedExpired = 0;
			uint32_t numLeastUnackedDelivered = 0;
			uint32_t numLeastUnackedExpired = 0;
			CTimeValue minPingDelay;

			struct SStatsFlusher
			{
				~SStatsFlusher()
				{
					CStats::CScopedStatsWriter statsScope = m_stats->StatsWriterScope();
					const uint32_t removedPackets =
						m_scratch->m_inflight.m_deliveredPackets + m_scratch->m_inflight.m_expiredPackets;
					const uint32_t removedBytes =
						m_scratch->m_inflight.m_deliveredBytes + m_scratch->m_inflight.m_expiredBytes;

					statsScope.m_tlsScope.m_pStats->m_gauges[EGaugeStats::SenderSendQueuePackets] -= removedPackets;
					statsScope.m_connectionScope.m_pStats->m_gauges[EGaugeStats::SenderSendQueuePackets] -= removedPackets;
					m_stats->m_gaugeValues[EGaugeStats::SenderSendQueuePackets] -= removedPackets;

					statsScope.m_tlsScope.m_pStats->m_gauges[EGaugeStats::SenderSendQueueBytes] -= removedBytes;
					statsScope.m_connectionScope.m_pStats->m_gauges[EGaugeStats::SenderSendQueueBytes] -= removedBytes;
					m_stats->m_gaugeValues[EGaugeStats::SenderSendQueueBytes] -= removedBytes;

					statsScope.m_tlsScope.m_pStats->m_counters[ECounterStats::SenderAcksReceived] += *m_numAcksReceived;
					statsScope.m_connectionScope.m_pStats->m_counters[ECounterStats::SenderAcksReceived] += *m_numAcksReceived;

					statsScope.m_tlsScope.m_pStats->m_counters[ECounterStats::SenderNAcksReceived] += *m_numNacksReceived;
					statsScope.m_connectionScope.m_pStats->m_counters[ECounterStats::SenderNAcksReceived] += *m_numNacksReceived;

					statsScope.m_tlsScope.m_pStats->m_counters[ECounterStats::SenderPacketsAckedDelivered] += *m_numAckedDelivered;
					statsScope.m_connectionScope.m_pStats->m_counters[ECounterStats::SenderPacketsAckedDelivered] += *m_numAckedDelivered;

					statsScope.m_tlsScope.m_pStats->m_counters[ECounterStats::SenderPacketsNAckedExpired] += *m_numNackedExpired;
					statsScope.m_connectionScope.m_pStats->m_counters[ECounterStats::SenderPacketsNAckedExpired] += *m_numNackedExpired;

					statsScope.m_tlsScope.m_pStats->m_counters[ECounterStats::SenderPacketsLeastUnackedDelivered] += *m_numLeastUnackedDelivered;
					statsScope.m_connectionScope.m_pStats->m_counters[ECounterStats::SenderPacketsLeastUnackedDelivered] += *m_numLeastUnackedDelivered;

					statsScope.m_tlsScope.m_pStats->m_counters[ECounterStats::SenderPacketsLeastUnackedExpired] += *m_numLeastUnackedExpired;
					statsScope.m_connectionScope.m_pStats->m_counters[ECounterStats::SenderPacketsLeastUnackedExpired] += *m_numLeastUnackedExpired;

					statsScope.m_tlsScope.m_pStats->m_timings[ETimingStats::SenderSendQueueDeliveryDelay].m_count += m_scratch->m_inflight.m_deliveredPackets;
					statsScope.m_tlsScope.m_pStats->m_timings[ETimingStats::SenderSendQueueDeliveryDelay].m_total += m_scratch->m_inflight.m_totalDeliveryDelay;
					statsScope.m_connectionScope.m_pStats->m_timings[ETimingStats::SenderSendQueueDeliveryDelay].m_count += m_scratch->m_inflight.m_deliveredPackets;
					statsScope.m_connectionScope.m_pStats->m_timings[ETimingStats::SenderSendQueueDeliveryDelay].m_total += m_scratch->m_inflight.m_totalDeliveryDelay;

					statsScope.m_tlsScope.m_pStats->m_timings[ETimingStats::SenderSendQueueExpiryDelay].m_count += m_scratch->m_inflight.m_expiredPackets;
					statsScope.m_tlsScope.m_pStats->m_timings[ETimingStats::SenderSendQueueExpiryDelay].m_total += m_scratch->m_inflight.m_totalExpiryDelay;
					statsScope.m_connectionScope.m_pStats->m_timings[ETimingStats::SenderSendQueueExpiryDelay].m_count += m_scratch->m_inflight.m_expiredPackets;
					statsScope.m_connectionScope.m_pStats->m_timings[ETimingStats::SenderSendQueueExpiryDelay].m_total += m_scratch->m_inflight.m_totalExpiryDelay;

					if (m_scratch->m_rtt.m_isValid)
					{
						++statsScope.m_tlsScope.m_pStats->m_timings[ETimingStats::SenderPingDelay].m_count;
						statsScope.m_tlsScope.m_pStats->m_timings[ETimingStats::SenderPingDelay].m_total += m_scratch->m_rtt.m_min;
						++statsScope.m_connectionScope.m_pStats->m_timings[ETimingStats::SenderPingDelay].m_count;
						statsScope.m_connectionScope.m_pStats->m_timings[ETimingStats::SenderPingDelay].m_total += m_scratch->m_rtt.m_min;
					}

					++statsScope.m_tlsScope.m_pStats->m_timings[ETimingStats::SenderResendDelay].m_count;
					statsScope.m_tlsScope.m_pStats->m_timings[ETimingStats::SenderResendDelay].m_total += *m_minPingDelay;
					++statsScope.m_connectionScope.m_pStats->m_timings[ETimingStats::SenderResendDelay].m_count;
					statsScope.m_connectionScope.m_pStats->m_timings[ETimingStats::SenderResendDelay].m_total += *m_minPingDelay;

					statsScope.m_tlsScope.m_addToDirty = true;
				}

				CStats* m_stats;
				const SAckScratch* m_scratch;
				const uint32_t* m_numAcksReceived;
				const uint32_t* m_numNacksReceived;
				const uint32_t* m_numAckedDelivered;
				const uint32_t* m_numNackedExpired;
				const uint32_t* m_numLeastUnackedDelivered;
				const uint32_t* m_numLeastUnackedExpired;
				const CTimeValue* m_minPingDelay;
			};

			SStatsFlusher statsFlusher{
				m_stats,
				&scratch,
				&numAcksReceived,
				&numNacksReceived,
				&numAckedDelivered,
				&numNackedExpired,
				&numLeastUnackedDelivered,
				&numLeastUnackedExpired,
				&minPingDelay
			};

			const CSequenceNumber<uint32_t> seqAckEnd = ackHeader.m_sequenceBase + ackHeader.m_numAcksAndNacks;
			const CSequenceNumber<uint32_t> seqProcessEnd =
				(seqAckEnd <= m_seqFirstUnsent) ? seqAckEnd : m_seqFirstUnsent;

			const CTimeValue resendDelayThreshold = CTimeValue::FromSeconds(static_cast<double>(m_retransmitTimer.m_resendDelaySeconds));
			const CTimeValue resendCutoff = asyncRecvTime - resendDelayThreshold;

			CBitStream::CScopedDisableOverflowErrors disableBitOverflow(stream);
			CSequenceNumber<uint32_t> seqCurrent = ackHeader.m_sequenceBase;
			while (seqCurrent < seqProcessEnd)
			{
				const bool isAck = stream.ReadBit();
				if (stream.GetOverflowed())
				{
					break;
				}

				bool isResendAck = false;
				if (isAck)
				{
					isResendAck = stream.ReadBit();
					if (stream.GetOverflowed())
					{
						break;
					}
					++numAcksReceived;
				}
				else
				{
					++numNacksReceived;
				}

				if (seqCurrent >= m_seqLeastUnacked)
				{
					const uint32_t index = static_cast<uint32_t>(seqCurrent - m_seqLeastUnacked);
					if (index < m_sentPackets.size())
					{
						SSentPacket& sentPacket = m_sentPackets[index];
						if (sentPacket.m_pPacket != nullptr)
						{
							if (isAck)
							{
								const bool updateRateAndRtt = (sentPacket.m_numRetries == 0) || isResendAck;
								OnPacketDeliveredOrExpired(asyncRecvTime, true, updateRateAndRtt, sentPacket, scratch);
								++numAckedDelivered;
							}
							else
							{
								if (sentPacket.m_reliable != 0)
								{
									if (sentPacket.m_inResendQueue == 0 && sentPacket.m_timestampLastSend <= resendCutoff)
									{
										CigOptionalErrorResult<SDisconnectionInfo> resendResult = AddResendPacket(index);
										if (!resendResult)
										{
											return resendResult;
										}
										minPingDelay += asyncRecvTime - sentPacket.m_timestampLastSend;
									}
								}
								else
								{
									OnPacketDeliveredOrExpired(asyncRecvTime, false, false, sentPacket, scratch);
									++numNackedExpired;
								}
							}
						}
					}
				}

				++seqCurrent;
			}

			const CSequenceNumber<uint32_t> seqLastReadPlusOne = ackHeader.m_seqLastRead + 1;
			const CSequenceNumber<uint32_t> seqUnackedEnd =
				(seqLastReadPlusOne <= m_seqFirstUnsent) ? seqLastReadPlusOne : m_seqFirstUnsent;

			const int32_t unackedExpireCount = static_cast<int32_t>(seqUnackedEnd - m_seqLeastUnacked);
			for (int32_t i = 0; i < unackedExpireCount; ++i)
			{
				SSentPacket& sentPacket = m_sentPackets[static_cast<size_t>(i)];
				if (sentPacket.m_pPacket != nullptr)
				{
					if (sentPacket.m_reliable != 0)
					{
						OnPacketDeliveredOrExpired(asyncRecvTime, true, sentPacket.m_numRetries == 0, sentPacket, scratch);
						++numLeastUnackedDelivered;
					}
					else
					{
						OnPacketDeliveredOrExpired(asyncRecvTime, false, false, sentPacket, scratch);
						++numLeastUnackedExpired;
					}
				}
			}

			if (m_trafficShaper.m_inflight.m_numReliablePackets != 0)
			{
				const CSequenceNumber<uint32_t> seqDeliveredEnd =
					(seqLastReadPlusOne <= m_seqFirstUnsent) ? seqLastReadPlusOne : m_seqFirstUnsent;
				const int32_t checkCount = static_cast<int32_t>(seqDeliveredEnd - m_seqLeastUnacked);
				for (int32_t i = 0; i < checkCount; ++i)
				{
					SSentPacket& sentPacket = m_sentPackets[static_cast<size_t>(i)];
					if (sentPacket.m_pPacket != nullptr && sentPacket.m_reliable != 0)
					{
						++numLeastUnackedDelivered;
						OnPacketDeliveredOrExpired(asyncRecvTime, true, sentPacket.m_numRetries == 0, sentPacket, scratch);
						if (m_trafficShaper.m_inflight.m_numReliablePackets == 0)
						{
							break;
						}
					}
				}
			}

			if (m_seqLeastUnacked < seqUnackedEnd)
			{
				while (m_seqLeastUnacked < seqUnackedEnd)
				{
					if (m_sentPackets.empty() || m_sentPackets.front().m_pPacket != nullptr)
					{
						break;
					}
					m_sentPackets.pop_front();
					++m_seqLeastUnacked;
				}
			}

			while (!m_sentPackets.empty() && m_sentPackets.front().m_pPacket == nullptr)
			{
				m_sentPackets.pop_front();
				++m_seqLeastUnacked;
			}

			if (m_seqLastReliableSent < m_seqLeastUnacked)
			{
				m_seqLastReliableSent = m_seqLeastUnacked - 1;
			}

			CRY_ASSERT(m_seqLeastUnacked <= m_seqFirstUnsent);
			CRY_ASSERT(m_seqLastReliableSent < m_seqFirstUnsent);

			if (scratch.m_rtt.m_isValid && scratch.m_rtt.m_max > CTimeValue(static_cast<int64_t>(0)))
			{
				float maxRttSeconds = static_cast<float>(scratch.m_rtt.m_max.GetSecondsAsDouble());
				if (maxRttSeconds < m_retransmitTimer.m_filteredMaxRoundTripSeconds)
				{
					const float weight = m_config->round_trip_weight.GetValue();
					maxRttSeconds = (1.0f - weight) * m_retransmitTimer.m_filteredMaxRoundTripSeconds + weight * maxRttSeconds;
				}
				m_retransmitTimer.m_filteredMaxRoundTripSeconds = maxRttSeconds;
				m_retransmitTimer.m_resendDelaySeconds = std::max(
					m_config->resend_min.GetValue(),
					m_retransmitTimer.m_filteredMaxRoundTripSeconds + m_config->resend_offset.GetValue());
				m_retransmitTimer.m_retransmissionDelaySeconds = std::clamp(
					m_retransmitTimer.m_filteredMaxRoundTripSeconds + m_config->retransmission_offset.GetValue(),
					m_config->retransmission_min.GetValue(),
					m_config->retransmission_max.GetValue());
			}

			if (m_trafficShaper.m_inflight.m_numReliablePackets + m_trafficShaper.m_inflight.m_numUnreliablePackets != 0)
			{
				if (numAckedDelivered != 0 || numLeastUnackedDelivered != 0)
				{
					CRY_ASSERT(asyncRecvTime >= gEnv->pTimer->GetAsyncTime() - CTimeValue::FromSeconds(1.0));
					m_retransmitTimer.m_retransmissionDelaySeconds = std::max(
						m_retransmitTimer.m_retransmissionDelaySeconds,
						m_config->retransmission_min.GetValue());
					if (m_retransmitTimer.m_resendDelaySeconds <= 0.0f)
					{
						m_retransmitTimer.m_resendDelaySeconds = m_config->resend_initial.GetValue();
					}
					m_retransmitTimer.m_timeout = asyncRecvTime + CTimeValue::FromSeconds(static_cast<double>(m_retransmitTimer.m_retransmissionDelaySeconds));
					m_retransmitTimer.m_running = true;
				}
			}
			else
			{
				m_retransmitTimer.m_running = false;
			}

			if (scratch.m_deliveredBytes != m_trafficShaper.m_goodput.m_deliveredBytes)
			{
				const SRMQTrafficShaperConfig& tsConfig = *m_trafficShaper.m_config;
				const double minRttSeconds = scratch.m_rtt.m_min.GetSecondsAsDouble();
				const double prevMinRtt =
					m_trafficShaper.m_goodput.m_minRoundTrip.IsEmpty() ? 0.0 : m_trafficShaper.m_goodput.m_minRoundTrip.GetMax();
				const float rttScale = static_cast<float>(std::max(prevMinRtt, minRttSeconds));

				const float rttMaxAge = std::min(
					tsConfig.round_trip_max_age.GetValue(),
					rttScale * tsConfig.round_trip_max_round_trips.GetValue());
				m_trafficShaper.m_goodput.m_minRoundTrip.AddSample(
					asyncRecvTime,
					minRttSeconds,
					static_cast<uint32_t>(tsConfig.round_trip_max_samples.GetValue()),
					rttMaxAge);

				double deliveryRate = scratch.m_maxDeliveryRateLinkLimited;
				const double currentMaxDeliveryRate =
					m_trafficShaper.m_goodput.m_maxDeliveryRate.IsEmpty() ? 0.0 : m_trafficShaper.m_goodput.m_maxDeliveryRate.GetMax();
				if (deliveryRate <= 0.0 || (scratch.m_maxDeliveryRateApplicationLimited > currentMaxDeliveryRate
					&& scratch.m_maxDeliveryRateApplicationLimited > 0.0))
				{
					deliveryRate = std::max(deliveryRate, scratch.m_maxDeliveryRateApplicationLimited);
				}

				if (deliveryRate > 0.0)
				{
					const float rateMaxAge = std::min(
						tsConfig.delivery_rate_max_age.GetValue(),
						rttScale * tsConfig.delivery_rate_max_round_trips.GetValue());
					m_trafficShaper.m_goodput.m_maxDeliveryRate.AddSample(
						asyncRecvTime,
						deliveryRate,
						static_cast<uint32_t>(tsConfig.delivery_rate_max_samples.GetValue()),
						rateMaxAge);
				}

				m_trafficShaper.m_goodput.m_deliveredBytes = scratch.m_deliveredBytes;
				m_trafficShaper.m_goodput.m_lastDeliveryTime = asyncRecvTime;
			}

			return CigOptionalErrorResult<SDisconnectionInfo>::Success();
		}
	}
}
